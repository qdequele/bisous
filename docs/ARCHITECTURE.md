# Architecture

meili-connect keeps Meilisearch indexes in sync with a database by following
its change stream (CDC). It runs standalone and as the **Connect** data plane
of the Meilisearch Lab, next to Gateway (Lumen), Pipelines (glutony) and
Crawler (scrapix).

## Guarantees

- **At-least-once, idempotent.** A checkpoint is saved only after Meilisearch
  reports the tasks of every change before it as succeeded. A crash replays
  from the last checkpoint; replays are harmless because the document id is a
  pure function of the source key (`core::document_id`).
- **Gapless first sync.** The stream position is captured before the snapshot
  reads anything (`Source::open` → `Opened::Fresh { start }`), so changes made
  during the snapshot are replayed after it.
- **The origin is never held hostage.** Replication slots and consumer offsets
  advance only to acknowledged checkpoints, and a stalled sync is detected and
  reported before it bloats the origin (slot lag guard).
- **Position loss is a normal event.** `SourceError::PositionLost` triggers a
  resync into shadow indexes that are swapped in when complete; search keeps
  serving the old data meanwhile.

## Crates

| Crate | Role |
|---|---|
| `core` | Contracts only: `Change`, `Checkpoint`, `Source` (with `report_lag` and `retention`), `SourceFactory` (with `endpoints`), `Sink`, `StateStore` (`record_progress` takes a `Progress` with its `Usage`), `SyncSpec`, errors, `Secret`, `document_id`, `Lag` / `LagReporter`, and `HostPolicy`. No I/O but the DNS lookup of `HostPolicy`. |
| `sink` | `MeiliSink`: NDJSON batches, task polling, poison-document bisection, swap, settings copy. |
| `engine` | `run_sync`: drives one sync through its lifecycle; `Supervisor`: runs many, restarts with backoff. Depends on the three traits only. |
| `store` | Postgres (`sqlx`): sync specs with sealed secrets, `SyncState`, dead letters, progress counters and units, pending usage, what each sync has seen at its origin (`SyncDiscovery`), the events outbox (one lane per consumer). Also an in-memory store for tests and single-node trials. |
| `sources/*` | One crate per origin, each exporting a `SourceFactory`. |
| `server` | Binary `meili-connect`: axum API, auth, supervisor wiring, Lab seams. |

Dependency rule: `sources/*`, `sink`, `engine` and `store` depend on `core`
and never on each other. Only `server` sees everything.

## The sync loop (`engine`)

```
load SyncState
backfill(state.backfill)  when a PUT added or changed streams
open(resume = state.checkpoint)
  Resumed            -> copy state.backfill alone (snapshot, into live or
                        shadow indexes), then stream
  Fresh{start}       -> snapshot (if capable) into live or shadow indexes
                        save checkpoint = start, phase = Streaming -> stream
  Err(PositionLost)  -> resync: shadow indexes, open(None), snapshot, swap
stream: read events into a batch until max_docs / max_bytes / max_delay
        or a Checkpoint event when the batch is non-empty and old enough
  map     Change -> DocOp per StreamMapping (select, rename, vector, id)
  coalesce by (index, id): last write wins, Patch folded into prior Upsert
  apply   sink.apply per index, in order
  dead-letter rejected docs
  save    state.checkpoint = last Checkpoint event fully covered by the batch
  ack     publish it on the ack channel
```

Rules the engine enforces:

- A `Checkpoint` event is only eligible once every change received before it
  has been applied. Changes after the last checkpoint in a batch are applied
  but not acknowledged until a later checkpoint covers them.
- `Truncate`, or a batch whose deletes exceed `mass_delete_guard` of the
  index's document count, sets the sync to `Held` with a message instead of
  applying. A user action releases it.
- A collection the source reports gone after `open` (`Source::dropped`: a
  table dropped since the sync started) is saved in `SyncState::dropped`,
  set again on every open. The sync streams the others; the index of a
  dropped collection keeps the documents it had and is never rebuilt (a
  resync builds no shadow for it and never empties it). A sync that never
  completed a first copy (no checkpoint) has nothing to keep: a missing
  collection there is a mistake in the spec, a `Config` error.
- Streams a `PUT` added or changed are in `SyncState::backfill`, with the
  checkpoint kept. The next run asks the source to copy them alone
  (`Source::backfill`, before `open`): after `Opened::Resumed` the source's
  `snapshot` sends the rows of those collections only, which go through the
  same targets as a first copy (a shadow where the live index holds
  documents, in place and recorded in `filling` where it is empty), then
  every collection streams from the checkpoint. That position is older than
  the copy, so the stream replays changes the copy already holds: each
  document ends at its latest state, and may show an older one for a moment
  while the replay catches up. The copy is metered as `documents_snapshot`,
  never marked `resyncing`, and `backfill` is cleared by the save that ends
  it: an interrupted one starts again. A source that answers `false` (the
  default) cannot keep its position: the engine clears the checkpoint and
  copies everything, as a first sync.
- Errors map to phases by variant only: `Transient` → retry with jittered
  exponential backoff (cap 60 s); `Paused` → `SourcePaused`, retry every
  60 s; `Config` → `Held`; `Fatal` → `Failed`; `PositionLost` → resync.
- Shadow index name: `{index}__connect_{sync_id_short}`. On completion:
  `copy_settings(live → shadow)` happens before the snapshot,
  `swap(live, shadow)` after, then `delete_index(shadow)`.
- A snapshot writes straight into a live index that holds no document, and
  into a shadow of one that does. The indexes it fills from empty are saved
  in `SyncState::filling` before the first document is written, and cleared
  with the checkpoint that ends the snapshot. An interrupted snapshot (a
  crash, a deploy, a hold) leaves them half filled: the next run finds them
  in `filling`, empties them (`delete_all_documents`) and fills them again in
  place. No shadow means no `copy_settings`, which Meilisearch makes
  impossible for an index whose embedder has an API key the spec does not
  name (it only returns the key redacted; see `embedder_keys` under
  "Meilisearch writes"). An index that held documents before the sync started, or
  that a snapshot has completed, is never in `filling`: it is only ever
  rebuilt aside. A `PUT` that starts the sync over keeps the entries still
  mapped on the same Meilisearch (`server::manager`). Two things this
  accepts:
  - The engine takes every document of such an index for this sync's own,
    and nothing checks it: what another writer added meanwhile (a second
    sync mapped to the same index, a script) is emptied with the rest, at the
    start of the run. A shadow replaced it too, but only at the swap.
  - A run that dies after the last row of the snapshot and before the
    checkpoint is saved leaves a complete copy that never streamed. It is in
    `filling`, so it is emptied and copied again, and searches see it empty
    then partial meanwhile; a shadow would have kept it serving.

## Metering

The units of `docs/LAB_INTEGRATION.md` ("Pricing") are measured in the
engine and recorded with each batch's progress (`core::Progress`, carrying a
`core::Usage`):

- `documents_streamed` / `documents_snapshot` / `documents_resync`: the
  documents Meilisearch accepted (`ApplyReport.written + deleted`, never the
  rejected or skipped ones), by why they were written: the change stream, a
  first sync or a resync the user asked for, a resync the engine started
  after `PositionLost`. Why a resync runs is persisted with it
  (`SyncState::resync_reason`), so a crash in the middle of it does not
  change how the rest is metered.
- `bytes`: `ApplyReport.bytes`, the uncompressed wire form of each accepted
  document plus a separator, counted once whatever the retries.
- `sync_seconds`: time in `snapshotting` or `streaming`, accumulated by the
  run monitor and recorded by the supervisor every `seconds_interval` and at
  the end of each run. A paused or held sync accrues nothing.

`Progress::batch_age` (first event of the batch to tasks succeeded) feeds
`connect_batch_seconds` and is never stored.

## Lag

`Source::report_lag` hands a source a `LagReporter` (a `watch` cell, shared
by the attempts of one supervised sync) before `open`: publishing never
blocks and reading needs nothing from a source busy streaming. The default
implementation ignores it (lag unknown: MySQL today). Postgres reports the
WAL between the slot's confirmed position and the server's (from
keep-alives, data and commits; no extra query) and the age of the last
commit; MongoDB the age of each event's cluster time; Kafka the records
behind the high watermarks (measured every 15 s off the event loop: the
watermark requests block) and the last record's age; DynamoDB the worst
shard's `ApproximateCreationDateTime` age; Firestore the age of the last
consistent snapshot's read time. Each reports 0 once caught up.
The engine clears it whenever a run stops streaming; `SyncStatus` carries it
with the time since the last checkpoint, which the server's lag guard
(`MAX_LAG_HOLD_*`) uses to warn about a stuck sync. Nothing is dropped
automatically.

`Source::retention` measures what a sync keeps on its origin in any phase,
on a fresh value that is never opened and a short-lived connection of its
own (Postgres: `pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)` of the
sync's slot, its `wal_status`, `max_slot_wal_keep_size`). The default keeps
nothing measurable. The server's health probe (`crate::sync_health`) calls
it through the guarded registry (host policy applied) for Lab tenants'
Postgres and Supabase syncs, a few at a time with a time limit, and
reports `sync.health_changed`.

## New collections (`server::sync_discovery`)

Logical replication carries no DDL: a table created at the origin never
shows in the stream. So the server asks. Every
`SYNC_DISCOVERY_INTERVAL_SECS` it calls `Source::discover` for each
Postgres or Supabase sync that is streaming or snapshotting, tenant's or
global, the way the health probe measures a slot: a fresh source value that
is never opened, through the guarded registry (host policy applied), a few
at a time with a time limit. The running source is never touched.

What a sync has seen is one row per sync in the store
(`store::SyncDiscovery`, table `sync_discovery`):

- `seen`: every collection listed at the first probe, which proposes
  nothing (what existed before is never announced), then each new one once
  it can be synced. A name gone from the origin leaves.
- `discovered`: the proposals. A collection enters when it has a key, was
  not in `seen`, is not mapped, and lives where the sync already reads (a
  schema of one of its mapped tables). It leaves when it is mapped (a `PUT`
  prunes it at once) or dropped. The 100 newest are kept; an origin listing
  more than 10 000 collections is not tracked.

The proposals are `discovered_collections` on the status, with or without
the Lab. For a Lab tenant's sync they are also sent once as
`sync.collections_discovered`, straight into the events outbox
(`SyncEvents::enqueue_now`, no settle window); a proposal is marked
announced only when that enqueue succeeded, so a full outbox delays the
event to the next probe instead of losing it. At least once: a crash
between the enqueue and the save sends it again.

The row is reconciled under the sync's lock (`SyncManager::locked_row`),
and the result is dropped when the origin changed while it was listed. A
`PUT` to another origin deletes the row (the next probe seeds again); a
deleted sync takes it along (foreign key).

Other connectors could follow with the same code and no new contract:
MySQL and PlanetScale (tables of the mapped database), MongoDB
(collections of the mapped database), Firestore (root collections).
`supported` and `namespace` in `sync_discovery` are the two places to
extend. Kafka and DynamoDB list a whole cluster or account, where "new"
means little without a scope rule of their own.

## Sources

| Kind | Mechanism | Checkpoint | Snapshot |
|---|---|---|---|
| `postgres`, `supabase` | Logical replication, `pgoutput`, one slot + publication per sync | LSN | `COPY`/keyset reads in a `REPEATABLE READ` snapshot exported at slot creation |
| `mysql` | Row binlog (`binlog_row_image=FULL`), GTID | GTID set (file+pos fallback) | Consistent read with the GTID captured first |
| `mongodb` | Change streams, `fullDocument: updateLookup` | Resume token | `find` per collection after capturing the cluster time |
| `kafka` | Consumer, manual offset commit | `{topic: {partition: offset}}` | None |
| `dynamodb` | DynamoDB Streams, shards read in lineage order | `{shard_id: sequence_number}` | `Scan` |
| `firestore` | Realtime `Listen`, one target per collection | Resume token of the last consistent snapshot (a read time before the first) | `RunQuery` pages in name order |
| `planetscale` | Vitess `VStream` over gRPC (PlanetScale MySQL has no external binlog) | `{shards: [{keyspace, shard, gtid}]}` | Keyset reads over the MySQL protocol, after capturing every shard's current position |

Firestore's `Listen` sends deltas, except after a `RESET` (a token too
old, and always on the emulator): the whole result set again, where a
document not re-sent was deleted. Applying one needs the set of documents
the index holds, which the source keeps in memory per collection (paths,
capped by `stream.max_tracked_documents`) from its snapshot and its
changes. A restarted source does not know it: a reset, or an existence
filter it cannot check, is `PositionLost`. Its service account key goes
only to Google's token endpoint (the key's `token_uri` is dropped).

Supabase is the Postgres connector plus setup rules: direct connection (not
the transaction pooler), IPv6, a paused project maps to `SourceError::Paused`,
an invalidated slot maps to `PositionLost`, and the `supabase_realtime`
publication is never reused. With `manage_publication: false` the publication
belongs to someone else (the Lab, for Supabase OAuth): the connector only
verifies it covers the mapped tables and never changes or drops it.

`Source::backfill` is answered `true` by the sources whose checkpoint is
one position for the whole origin: Postgres and Supabase (LSN), MySQL
(GTID set or file and offset), PlanetScale (a GTID per shard of the
keyspace) and MongoDB (resume token). A resumed stream there carries every
mapped collection from the saved position, so a collection can be read
again on the side. Postgres first adds a new table to the publication it
manages (a publication managed elsewhere, `manage_publication: false`, is
never changed: `Config`, "add them to it"), then reads the tables in a
`REPEATABLE READ` transaction of its own, since the slot's exported
snapshot only exists at its creation. Rows written before the table was
published come from that read, rows written after from the stream. A
transaction that wrote to the table before and is still open would be in
neither (pgoutput decodes its changes as not published, and a read started
before its commit does not see them), so the read first waits for every
write transaction open on the server to end, as the creation of a slot
does; a long transaction delays the copy, it never blocks a writer.
DynamoDB (a position per shard of each table), Firestore (the checkpoint
names its collections) and Kafka (no snapshot) keep the default.

A mapped table that no longer exists when the Postgres source opens
(dropped since the sync started: Postgres takes it out of every publication
with it) is reported by `Source::dropped` and left out of everything else:
the resume check of the publication, the publication a managed sync sets,
the snapshot. The open fails (`Config`) only when none of the mapped tables
is left. A drop while the stream runs sends nothing on the wire, so it shows
at the next open. The check still fails a missing table (it cannot tell a
drop from a typo); `POST /syncs/{id}/check` turns the line into a warning
for a table in the sync's `dropped`. The other connectors keep the default
(no `dropped`): a missing collection still stops their sync.

`Source::check` built without mappings is a connection-level pre-flight:
the setup UI tests the connection before the user picks anything. It checks
what does not depend on the mappings and reports the per-collection checks
as one `Ok` item (`CheckReport::push_none_selected`: `tables`,
`collections` or `topics`), never `Failed` or `Warning` for their absence.
A sync still needs at least one mapping (`SyncSpec::validate`), and `open`
refuses none.

## Meilisearch writes (`sink`)

- `Replace` → `POST /indexes/{uid}/documents`, `Merge` → `PUT`, `Delete` →
  `POST /indexes/{uid}/documents/delete-batch`. Consecutive ops of one kind
  form one request; order across kinds is preserved.
- NDJSON, gzip, payload split under the instance's payload limit.
- Every task is polled to a terminal state. A failed document task is
  bisected until the offending documents are isolated and returned as
  `rejected`.
- `ensure_index` refuses an existing index with another primary key. A
  missing index is created by a settings update that carries the creation
  defaults, then given its primary key (`PATCH /indexes/{uid}`), so it never
  exists without them: a failure in between leaves an index without a
  primary key, which the next run completes.
  - The defaults: `proximityPrecision: byAttribute` and
    `wordPosition.enabled: false`. A lighter index, paid for in search: a
    phrase search matches any document with the words in the same attribute
    (no order, no distance), proximity ranks on that alone, and the
    `wordPosition` rule sorts nothing.
  - A Meilisearch that does not know a setting (400 `bad_request` naming
    the field) gets the older ones only, and a bare `POST /indexes` when it
    knows none. Any other refusal fails the creation: a default is never
    dropped silently.
  - An index that exists is left as it is. A settings update, unlike `POST
    /indexes`, does not fail on an index that appears before it runs, so
    work still queued on the uid (`GET /tasks?indexUids=…&statuses=enqueued,
    processing`) is waited for first and the index read again. What is left
    is a creation somebody enqueues between that check and the sink's own
    request: it gets the defaults.
  - A shadow is created with the defaults, then `copy_settings` replaces
    them with the live index's (it sends the whole `GET /settings`).
  - Only `ensure_index` creates indexes on purpose (when a sync starts). An
    index deleted while its sync streams is recreated by the next document
    write, with Meilisearch's defaults.
- `copy_settings` reads the live index's settings and writes them to the
  shadow. Meilisearch returns an embedder's `apiKey` redacted, so the key is
  put back from `MeiliDestination::embedder_keys` (embedder `url` → key),
  which the sink holds from the sync's spec. Only an embedder holds a key
  Meilisearch redacts: the object under its name, and the `searchEmbedder`
  and `indexingEmbedder` of a composite one. Its `apiKey` gets the key
  named for the `url` written next to it, compared byte for byte.
  Meilisearch sends an embedder's key to its `url`, so a key is never
  written next to another URL, nor anywhere else in the embedder
  (`headers`, `request` and fragments go as they are to wherever the
  embedder points). Refused with `SinkError::Config`, since the redacted
  key would be installed as is: an embedder holding a key the spec does not
  name, a key whose readable start (Meilisearch leaves a few characters) is
  not the named key's, or an `apiKey` anywhere a key is not restored. The
  keys are stored and redacted like the Meilisearch key, and removed from
  the errors of a settings copy and of document writes (the embedding
  server's refusal, quoted by Meilisearch, may repeat one).

## Tenancy and the Lab

Standalone works with none of the `LAB_*` variables set. With them:

- **Management auth** follows glutony: `Authorization: Bearer
  <LAB_SERVICE_TOKEN>` plus a required `X-Connect-Tenant-Id`, or
  `ADMIN_API_KEY`, or open mode for local development. Tokens are compared in
  constant time.
- **Every sync belongs to a tenant** (or the global scope standalone). All
  store queries are tenant-scoped.
- **Usage events** go to the Lab through an outbox: `usage.recorded` with
  `product: "connect"`, `operation: "sync"`, the five units of
  `docs/LAB_INTEGRATION.md`, `job_id` (the sync) and a description, signed
  `X-Lab-Signature: sha256=HMAC(LAB_INSTANCE_SECRET, "<ts>.<body>")`, batches
  of at most 500. The Lab must add `connect` to `lab-events.schema.json`
  first (Lab-owned contract). Usage is durable end to end
  (`store::UsageLedger`): `record_progress` adds a batch's units to a
  `usage_pending` row per lane (Lab, Tinybird) in the same transaction as
  the progress counters, and the flush moves the due pending rows into the
  lane's outbox in one transaction: billable usage at once, an idle sync's
  `sync_seconds` alone once the row is `USAGE_IDLE_FLUSH_SECS` old
  (`usage_pending.pending_since`), a stopped sync's tail at once
  (`store::UsageDrain`). The one double count left: a crash after
  Meilisearch accepted a batch and before its progress and checkpoint were
  saved replays (and records) that batch once more.
- **Secrets at rest** are sealed with ChaCha20-Poly1305
  (`version(1)‖nonce(12)‖ciphertext`, key from `CONNECT_SECRET_KEY`), same
  layout as glutony's connections.
- **A tenant's DynamoDB role** is assumed with an external ID the server
  derives for that tenant (see "Host policy", confused deputy), shown by
  `GET /sources/dynamodb/trust`.

## Telemetry (`server::metrics`)

`GET /metrics` is Prometheus text from a registry per server (the
`prometheus` crate, no global recorder). Counters are updated where things
happen (`MeteredStore` for documents, bytes, seconds, batch time and dead
letters, `InstrumentedSink` for sink errors, `GuardedSource` for source
errors, the senders for their results); the phases, the outbox backlogs and
the `connect_lag_seconds` histogram are computed when scraped. No label
carries a tenant or a sync id. Only `METRICS_TOKEN` is accepted.

## Credits (`server::credits`, Lab mode)

A Lab tenant is a Lab project: its id (a UUID) is the `X-Connect-Tenant-Id`
the Lab sends, and every Lab event names it as `project_id`. Tenants that are
not UUIDs (standalone use) are never checked with the Lab nor reported to it.
`CreditCache` asks `GET <LAB_URL>/internal/projects/{id}` (30 s fresh; when
the Lab cannot answer, the last known answer stands, quietly for 300 s then
with a warning, and a project never answered for runs). A project can spend
while `active && can_spend` (a deleted project answers `active: false`); the
answer's optional `reason` (`balance`, `budget`, `inactive`) only words the
`402` (`Refusal`): the hold and its message are the same for every cause.
Every `CREDITS_CHECK_INTERVAL_SECS` the manager holds the running syncs of a
project that cannot spend (`Held`, message `out_of_credits`, supervisor
stopped, nothing torn down) and restarts the syncs it held once the project
can spend; the state survives a restart (boot leaves them idle). Starting a
sync of such a project (`resume`, `resync`, `release`) answers `402`.

## Host policy

Sources and destinations are tenant-supplied addresses that the server
connects to from inside its network. `core::HostPolicy`
(`CONNECT_HOST_POLICY`: `public` by default with `LAB_SERVICE_TOKEN`, `any`
standalone, `allowlist`) decides which addresses may be used; every resolved
address of a name must pass. The state database is refused as a source origin
in every mode.

- Each connector declares where it connects: `SourceFactory::endpoints`
  (Postgres/MySQL host, every MongoDB seed host and the hosts of a
  `mongodb+srv` SRV record, every Kafka bootstrap server, DynamoDB's
  `endpoint_url`, Firestore's `emulator_host`).
- The server vets them at `check`, `discover`, `POST` and `PUT`, and wraps
  the registry (`server::guard::GuardedSources`) so that every source the
  engine builds, one per attempt, vets them again before its first call
  that may connect. A refusal is a `Config` error: the sync is held.
- The sink resolves through the policy (a custom reqwest resolver), so its
  connections go to the vetted addresses only; literal IPs are vetted when
  the sink is built; no proxy, no redirects.
- Errors of a tenant's source and sink, and of Lab calls, are reduced to
  their class and a fixed description (`server::guard`).

Residual risk: database drivers resolve DNS themselves, so between vetting
and the driver's connect a rebinding window remains for sources (not for the
sink); Kafka brokers advertised in metadata and MongoDB members discovered
from the seeds are not vetted. A hosted deployment must also restrict egress
at the network level.

On a hosted server (`LAB_SERVICE_TOKEN` or `CONNECT_HOST_POLICY=public`) a
tenant's source may not use the server's own identity, files or
environment (`server::ambient`: DynamoDB `credentials: default`, MongoDB URI
file options and host-identity auth mechanisms, Postgres URL file
parameters). Refused by the API (`422 ambient_credentials`) and, for a sync
stored earlier, by `GuardedSources` before its first connection (held).

**Lending the server's identity to a tenant-named resource** (confused
deputy). A DynamoDB `credentials: assume_role` source makes the server call
`sts:AssumeRole` with its own AWS identity on a role ARN the tenant names.
Every role that trusts that identity would be reachable by every tenant who
learns its ARN, so the external ID of a tenant's role is chosen by the
server, never by the tenant (`server::external_id`):
`"mc-" + hex(HMAC-SHA256(k, "dynamodb-external-id:v1:" + tenant))[..32]`,
with `k = SecretKey::derive_subkey("dynamodb-external-id")` (HMAC-SHA256 of
`CONNECT_SECRET_KEY` under a fixed label; the sealing key itself is never
used). It is stable per tenant, different between tenants, and no tenant can
compute another's.

- Check, discover, create and update refuse another `external_id`
  (`422 external_id_not_allowed`) and drop the tenant's own: a stored spec
  holds none.
- `GuardedSources` builds every source of a tenant's sync (probes and each
  engine start) with the tenant's external ID; a spec stored earlier with
  another one is held before its first connection, with a message naming
  the new external ID to put in the role's trust policy.
- `GET /sources/dynamodb/trust` gives a tenant its external ID, the server's
  principal (`sts:GetCallerIdentity`, cached) and the trust policy to paste.
- Without `CONNECT_SECRET_KEY` (in-memory store) there is no key: a tenant's
  assume-role is refused (`422 external_id_unavailable`).
- The global scope (standalone admin) and a server that is not hosted keep a
  free-form `external_id`: the operator owns both sides.
- Rotating `CONNECT_SECRET_KEY` changes every tenant's external ID: their
  assume-role syncs fail until the trust policies follow.

The same shape elsewhere is refused by `server::ambient`: MongoDB
`authMechanism=MONGODB-AWS` (and `MONGODB-OIDC`, `GSSAPI`, `MONGODB-X509`)
would authenticate with the host's identity. Kafka offers only `PLAIN` and
`SCRAM-*` (no MSK IAM, no `OAUTHBEARER`), and neither Postgres nor MySQL has
RDS IAM authentication: nothing else lends the server's identity.

## Changes to a sync (`server::manager`)

Every mutation (create, update, delete, pause, resume, resync, release) is
one `SyncManager` entry point: it takes the sync's lock, reads the stored row
again inside it, writes, then starts or stops the supervisor. The HTTP
handler runs it detached from the request, so a client that hangs up (or the
request timeout) never leaves a change half done. Stopping a sync inside the
lock is bounded by `SHUTDOWN_GRACE_SECS`.

`PUT` diffs the old and the new spec inside the lock: a new origin is torn
down with the old spec first (nothing changes when that fails, unless
`force`), then the checkpoint is cleared; another Meilisearch URL clears the
checkpoint (full snapshot, into shadow indexes where the live ones hold
data, in place for the indexes an interrupted first copy was filling:
`SyncState::filling` is kept for those still mapped on the same
Meilisearch); other streams keep the checkpoint and name the new and the
changed ones in `SyncState::backfill` (`SpecChange::Streams`: a mapping not
found as it is in the old spec), added to what was still waiting, and a
stream taken out or reordered only restarts. A sync that has no checkpoint
yet, is in the middle of a resync, or whose source answers `false` to
`Source::backfill` (asked on a source built for the question, never
connected) is reset as for another Meilisearch URL: everything is copied.
Anything else restarts. A paused sync stays paused.

Bounds: `MAX_SYNCS_PER_TENANT`, probe slots (global and per tenant), a
request timeout, dead letters per sync (enforced by the store, overflow
counted in `sync_progress.dead_letters_dropped`), and the Lab outbox
(per-event backoff, sender backoff, backlog cap on the enqueue side).

## Not in the first version

Resumable snapshots, joins across tables, transforms beyond field selection
and renames, a web UI (the Lab console owns it), Supabase OAuth setup.
