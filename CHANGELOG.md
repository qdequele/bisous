# Changelog

All notable changes to meili-connect are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Unreleased

### Security

- serde_json 1.0.157 (was 1.0.154), for RUSTSEC-2026-0649, RUSTSEC-2026-0650
  and RUSTSEC-2026-0659 (a `RawValue` that skips JSON validation, a stack
  overflow on crafted input, and undefined behaviour on `bool` map keys).
- Host policy (`CONNECT_HOST_POLICY`, `CONNECT_HOST_ALLOWLIST`): `public`
  (default with `LAB_SERVICE_TOKEN`) refuses sources and Meilisearch
  destinations on loopback, private, CGNAT, link-local (cloud metadata), ULA
  and other non-public addresses, for every address a name resolves to;
  `allowlist` allows only listed hosts and networks; `any` is the standalone
  default. The state database is refused as a source in every mode. Applied
  at check, discover, create, update and every sync (re)start
  (`422 host_not_allowed`). The Meilisearch client connects only to vetted
  addresses, uses no proxy and follows no redirects.
- A `PUT` may no longer send `"<redacted>"` for a secret whose connection
  changed (new source host, port, URL, user, database or TLS settings, new
  Meilisearch URL): the stored secret would have gone to the new host.
  `422 secret_required` asks for it again.
- No more open mode by accident: without `ADMIN_API_KEY` or
  `LAB_SERVICE_TOKEN` the server refuses to start unless it listens on a
  loopback address or `ALLOW_OPEN_MODE=true`; a blank auth variable is a
  startup error. `compose.yaml` binds `127.0.0.1` and sets a development
  `ADMIN_API_KEY`.
- Errors returned to the Lab and stored for a tenant's sync are reduced to
  their class and a fixed description; non-Meilisearch response bodies are
  never echoed in errors.
- On a hosted server (`LAB_SERVICE_TOKEN`, or `CONNECT_HOST_POLICY=public`) a
  tenant's source may no longer use the server's own identity or files:
  DynamoDB `credentials: default` (the server's AWS identity), MongoDB URI
  options reading local files or falling back to the host's identity
  (`tlsCAFile`, `tlsCertificateKeyFile`, `MONGODB-AWS`, `GSSAPI`,
  `MONGODB-X509`, `MONGODB-OIDC`, …) and Postgres URL file parameters
  (`sslrootcert`, `passfile`, `service`, …) answer
  `422 ambient_credentials`; a stored one is held at its next start. The
  standalone global scope keeps them.
- On a hosted server the external ID of a tenant's DynamoDB role
  (`credentials: assume_role`) is chosen by the server, one per tenant,
  derived from `CONNECT_SECRET_KEY`: a tenant could otherwise name another
  team's role with that team's external ID and read its table through the
  server's own AWS identity. Another `external_id` answers
  `422 external_id_not_allowed`; a stored one is held at its next start
  until the role's trust policy uses the new external ID; without
  `CONNECT_SECRET_KEY`, `assume_role` answers `422 external_id_unavailable`.
  New `GET /sources/dynamodb/trust` gives a tenant its external ID, the
  server's AWS principal and the trust policy to paste. The standalone global
  scope keeps a free-form `external_id`.

### Added

- `POST /syncs/{id}/discover`: what a saved sync's origin can sync, listed
  with its stored source, so a client can offer every table without sending
  the credentials again.
- `POST /syncs/{id}/check`: the pre-flight checks of a saved sync, run as
  the sync runs (its stored source with its secrets, its mappings, its own
  replication slot and publication names). A sync held on its source said
  "run the source check for details", but `POST /sources/check` needs the
  secrets again and checks a new sync's names, so it could pass while the
  sync stayed held. Stores nothing and leaves the sync as it is.
- `GET /syncs/{id}/status` (and the answer of every sync action) carries
  `reason`: the stable code of `message` while the sync is paused,
  source-paused, held or failed (`destination_auth`, `source_config`,
  `delete_guard`, …; `null` otherwise), the same code as the Lab's
  `sync.state_changed` event. A client can tell why a sync stopped without
  reading the message.
- When Meilisearch refuses a request of a Lab tenant's sync (the API key, the
  index, the documents: the errors that stop the sync), the server logs what
  Meilisearch answered at `warn`, with the sync id and the reason code, at
  most once a minute per sync, cut at 1,000 bytes and escaped on one line.
  The tenant still sees only the fixed description, and this detail was
  logged at `debug` only, so at the default `LOG_LEVEL=info` nothing said
  which error it was.
- `planetscale` source: PlanetScale's MySQL (Vitess), which has no binlog
  for outside readers, through Vitess's VStream API (gRPC over TLS, the
  database's user and password). The first copy reads keyset pages over the
  MySQL protocol after capturing every shard's position; the stream emits
  inserts, updates (a key change deletes the old document), deletes and
  `TRUNCATE`, with every shard's GTID set as the checkpoint. Documents are
  the `mysql` source's JSON. New `SourceKind::Planetscale` in `core`.

- Hosted-database hints: `postgres` and `mysql` configs take an optional
  `provider` (`neon`, `rds`, `aurora`, `cloud_sql`, `azure`; MySQL without
  `neon`), also detected from RDS, Aurora, Neon and Azure host names. A
  failed check then names that provider's fix: the parameter group, database
  flag or server parameter for `wal_level` / the binlog settings, the grant
  (`rds_replication`, `WITH REPLICATION`), binlog retention
  (`mysql.rds_set_configuration`, Azure's `binlog_expire_logs_seconds = 0`
  now warns), and the network allow-list on a connection failure. A Neon
  pooled host (`-pooler`) is refused with the direct host to use instead.
- PlanetScale Postgres: `provider: planetscale` (detected from
  `*.horizon.psdb.cloud`) creates the replication slot failover-enabled
  (`FAILOVER true`, Postgres 17+), as PlanetScale requires to keep it across
  a switchover; `check` reports the slot's failover state and how to fix an
  older one, names PlanetScale's settings, and refuses PgBouncer's port 6432.
  `sslrootcert=system` in a Postgres URL (the system trust store) is no longer
  refused as a file parameter on a hosted server.
- `GET /network` lists the server's egress addresses (`CONNECT_EGRESS_IPS`)
  for database allow-lists.
- Firestore source (`"kind": "firestore"`): a service account JSON key
  (redacted like every secret; sent only to Google's token endpoint),
  `project_id` (the key's by default) and `database_id`. A mapping names a
  top-level collection, a subcollection path or a `**/<id>` collection
  group. The snapshot reads every document in pages, then realtime
  listeners (`Listen`) stream inserts, updates and deletes; the resume
  token is the checkpoint. A server reset is applied from the document set
  the source tracks, or resyncs when it cannot be (after a restart, or past
  `stream.max_tracked_documents`). Document id: the Firestore document id
  (the path for a collection group); every document carries `_path`.
  Timestamps, geopoints (`{"lat", "lng"}`), references (paths), bytes,
  maps and arrays map to JSON. `check` reports a missing role
  (`roles/datastore.viewer`) or database, `discover` lists collections with
  counts and collection groups found under sampled documents. Live tests
  run against the Firestore emulator (`FIRESTORE_TEST_EMULATOR_HOST`).
- Lab mode: a `sync.state_changed` event tells the Lab when a tenant's sync
  changes phase (`pending`, `snapshotting`, `streaming`, `paused`,
  `source_paused`, `held`, `failed`, `deleted`), including the end of a
  snapshot (`resync: true` for a resync), with a stable `reason` code
  (`source_auth`, `source_unreachable`, `source_config`,
  `insufficient_credits`, `delete_guard`, `resync_budget_spent`,
  `destination_auth`, …) next to the coarse message. A change is reported
  once its phase held for `SYNC_EVENTS_SETTLE_SECS` (default 30 s), so a
  flapping sync sends one event, not one per flap. The Lab events schema is
  vendored in `contracts/vendor/lab/` and drift-checked in CI. See
  `docs/LAB_INTEGRATION.md`, "Sync state event".
- Lab mode: a `sync.health_changed` event warns the Lab when a tenant's
  sync gets dangerous for its source, and says when it is fine again:
  `lag` (a streaming sync behind by `SYNC_LAG_WARN_SECS`, default 900 s) and
  `wal_retained` (the WAL a Postgres or Supabase replication slot keeps on
  the customer's database reaches `SYNC_WAL_WARN_BYTES`, default 1 GiB, or
  half of a positive `max_slot_wal_keep_size`). The slot is measured every
  `SYNC_HEALTH_INTERVAL_SECS` (default 300 s, `0` turns the probe off) in
  every phase where it exists, paused, held and failed included: a stopped
  sync's slot keeps WAL until the disk fills or the slot is invalidated.
  `ok` comes back only under 80 % of the threshold, and changes settle like
  state changes. See `docs/LAB_INTEGRATION.md`, "Sync health event".
- A table created at the origin of a running Postgres or Supabase sync is
  now noticed and proposed. Logical replication carries no DDL, so the
  server lists each running sync's origin every
  `SYNC_DISCOVERY_INTERVAL_SECS` (default 600 s, `0` turns it off) on a
  short-lived connection of its own, behind the host policy, at most 4 at a
  time and 20 s each. The first listing records what exists and proposes
  nothing; after that, a table that can be synced (it has a key), is not
  mapped by the sync and lives in a schema the sync already reads is listed
  in the new `discovered_collections` of `GET /syncs/{id}/status`, until it
  is added to the sync or dropped. Standalone included. In Lab mode each
  one is also reported once to the Lab in a `sync.collections_discovered`
  event (at most 50 names per event), which the Lab must know first: see
  `docs/LAB_INTEGRATION.md`, "New collections event". What a sync has seen
  is kept in the store, so a restart announces nothing twice, and forgotten
  when the sync is pointed at another origin. Upgrade note: the state store
  gets a `sync_discovery` table (additive migration, applied at boot).
- `Source::retention` (core): what a sync keeps on its origin, read on a
  short-lived connection in any phase; Postgres reads its slot's retained
  WAL, `wal_status` and `max_slot_wal_keep_size`.
- The coarse errors a Lab tenant sees name their cause more precisely
  (credentials refused, host not found, configuration, API key refused,
  index refused) without adding any detail from the driver or the server.
- Postgres and Supabase: `manage_publication: false` (default `true`) uses a
  publication managed elsewhere, named by the then required
  `publication_name`. The sync never creates, alters or drops it and needs
  no marker on it; `check` fails when it is missing or does not cover a
  mapped table (without asking for table ownership or `CREATE` on the
  database), `open` refuses it with a config error, and deleting the sync
  drops only its slot. Changing it is a new origin. The Lab uses it for
  Connect with Supabase (OAuth).
- Postgres and Supabase: `check` fails a mapped table with row-level
  security when the role neither owns it (or RLS is forced), nor is a
  superuser, nor has `BYPASSRLS`: the snapshot would silently copy only the
  rows its policies allow.
- `meili-connect` server binary: the HTTP API (`docs/openapi.yaml`) to check
  and discover sources, create, read, list, update and delete syncs, pause,
  resume, resync and release them, and read their status, daily progress and
  dead letters.
- Management auth: `LAB_SERVICE_TOKEN` with a required `X-Connect-Tenant-Id`,
  `ADMIN_API_KEY` (global, may act for a tenant), or open mode. Every route is
  tenant-scoped.
- Secrets are write-only: responses redact the Meilisearch key and the
  source's secrets as `"<redacted>"`; a `PUT` sending `"<redacted>"` keeps the
  stored value.
- Sources: Postgres, Supabase, MySQL/MariaDB, MongoDB, Kafka and DynamoDB.
- State in Postgres (`DATABASE_URL`, specs sealed with `CONNECT_SECRET_KEY`),
  or in memory for trials.
- Lab usage events: `usage.recorded` (`product: "connect"`) per tenant-owned
  sync, delivered from an outbox with signed batches (`LAB_URL`,
  `LAB_INSTANCE_ID`, `LAB_INSTANCE_SECRET`).
- Metering of the contract's units (`docs/LAB_INTEGRATION.md`):
  `documents_streamed`, `documents_snapshot` (first sync or a user resync),
  `documents_resync` (a resync the engine started; free), `bytes` and
  `sync_seconds`, recorded per batch with the progress (additive migration).
  Usage events carry all five with `job_id` and a `postgres → products`
  description. Usage is durable end to end: recorded in the same transaction
  as the progress and moved into the outbox in one transaction.
- `GET /syncs/{id}/status` adds `documents` (per unit), `bytes`,
  `sync_seconds`, `lag` (`{"seconds", "bytes"}` while streaming, when the
  source can tell; `records` for Kafka), `lag_warning` and `dead_letters`.
- `GET /usage?from=&to=&group_by=day|sync`: the caller's units per day or
  per sync with totals, from Tinybird when configured, else from the state
  database.
- Out of credits (Lab mode): a team the Lab says cannot spend has its syncs
  held with `out_of_credits` (nothing torn down) and resumed when it can;
  new syncs start held; `release`, `resume` and `resync` answer `402
  out_of_credits` (`CREDITS_CHECK_INTERVAL_SECS`, `CREDITS_CACHE_FRESH_SECS`,
  `CREDITS_CACHE_STALE_SECS`).
- `GET /metrics` (Prometheus) behind `METRICS_TOKEN`: syncs per phase,
  documents per kind, bytes, batch time, sink and source errors by class,
  lag, dead letters, outbox backlog, Lab sender results.
- Tinybird analytics (`TINYBIRD_URL`, `TINYBIRD_TOKEN`): every usage flush is
  appended to `connect_usage` from its own outbox lane; `tinybird/` holds the
  data sources, a daily materialized view and the per-tenant usage pipe.
- Lag guard (`MAX_LAG_HOLD_BYTES`, `MAX_LAG_HOLD_SECS`): a sync past them
  that makes no progress gets a `lag_warning`; nothing is dropped
  automatically.
- Graceful shutdown on SIGTERM/SIGINT; syncs resume where they stopped on the
  next start, paused syncs stay paused.
- Dockerfile, `compose.yaml` with a demo origin, CI, and `scripts/e2e.sh`
  (Postgres and MongoDB scenarios against real containers).
- `destination.embedder_keys`: the API keys of embedders on the destination's
  indexes, by the exact `url` the embedder calls. Meilisearch never returns
  an embedder's key, so an index that holds documents and has such an
  embedder could not be rebuilt in a shadow index: every resync of it was
  held. The engine now puts a named key back when it copies the index's
  settings to the shadow, only as the `apiKey` of an embedder whose `url` is
  exactly the one named: never next to another URL, never in its headers or
  request. An embedder with a key that is not named, or whose key does not
  start like the named one, still holds the sync. The keys are stored
  and redacted like `api_key`, a `"<redacted>"` placeholder only stands for
  the key stored under the same embedder URL on the same Meilisearch, they
  are removed from the errors Meilisearch answers, and changing them is a
  plain restart (the checkpoint is kept). The Lab sends
  the key of a team instance's Lumen embedders this way.

### Changed

- Lab mode: a start refused because the project cannot spend (`402
  out_of_credits`, unchanged code) says why, from the optional `reason` of
  `GET /internal/projects/{id}`: the team has no balance left, the project is
  over its monthly budget, or it is inactive. The hold itself is unchanged
  (message `out_of_credits`, reason `insufficient_credits`: the events schema
  has no code for a budget). Messages and docs say "balance" instead of
  "credits". The vendored Lab events schema follows the Lab's.

- Lab tenants are Lab projects (Lab contract with projects): the
  `X-Connect-Tenant-Id` the Lab sends is a project id, every Lab event
  (`usage.recorded`, `sync.state_changed`, `sync.health_changed`,
  `sync.collections_discovered`) names it as `project_id` instead of
  `account_id`, and whether a project's syncs run is asked from
  `GET /internal/projects/{id}` (held while `!(active && can_spend)`, so a
  deleted project's syncs stop) instead of `GET /internal/accounts/{id}`.
  `MAX_SYNCS_PER_TENANT` now counts per project. Needs a Lab that serves
  the projects contract.
- A tenant that is not a UUID (standalone use) is never reported to the Lab:
  its usage and sync events are dropped from the Lab lane instead of being
  sent and refused forever. Tinybird still gets its usage.

- Adding a table to a sync, or changing how one is mapped (index, primary
  key, fields, renames, vector), now copies that table alone. A `PUT` that
  changed the streams used to clear the checkpoint and copy every table
  again, billed as a snapshot of the whole sync. Now the new and the
  changed tables are read in full (into a shadow index swapped in at the
  end where the live one holds documents) while the sync keeps its
  position: the other tables are not read again and resume streaming once
  the copy is done. `GET /syncs/{id}/status` lists what is waiting or being
  copied in the new `backfilling_collections`. A table taken out of a sync
  no longer triggers any copy. For Postgres, Supabase, MySQL, PlanetScale
  and MongoDB; DynamoDB, Firestore and Kafka still copy everything, and so
  does a sync that has not finished its first copy. On Postgres the new
  table is added to the publication the sync manages; with
  `manage_publication: false` the sync is held (`source_config`) until the
  table is in the publication. Upgrade note: the state store gets a
  `backfill` column (additive migration, applied at boot).
- A Postgres or Supabase table dropped after its sync started no longer
  stops the sync. It used to: at the next reconnect the publication no longer
  covered it, so the sync started a full resync of every table, then held
  with `source_config`. Now the sync keeps streaming the other tables, lists
  the dropped one in `dropped_collections` on `GET /syncs/{id}/status`, and
  keeps its index as it is (a resync never rebuilds it).
  `POST /syncs/{id}/check` shows it as a `warning` that says to remove it
  from the sync. A first sync still refuses a mapped table that does not
  exist, and a sync with none of its tables left is still held. Upgrade
  note: the state store gets a `dropped` column (additive migration, applied
  at startup).
- An index the engine creates when a sync starts gets
  `proximityPrecision: byAttribute` and `wordPosition.enabled: false`
  instead of Meilisearch's defaults: a lighter index for tables that can be
  large. The cost is in search: a phrase search is no longer exact (on
  Meilisearch 1.58, `"new york"` matches every document with both words in
  the same attribute, in any order and at any distance), proximity only
  ranks on "same attribute", and the `wordPosition` ranking rule no longer
  sorts anything.
  - The settings go in the request that creates the index (a settings
    update, then its primary key), so it never exists without them. A
    Meilisearch that does not know `wordPosition` gets `proximityPrecision`
    only (checked on 1.34, which does not know it, and 1.58, which does).
  - An index that already exists keeps its settings, and so does one
    rebuilt by a resync. Create the index yourself first, or change its
    settings afterwards, to choose otherwise. Work still queued on an index
    is waited for before it is created, so an index being created by
    somebody else is not given these settings.
  - The Meilisearch key needs `settings.update` and `indexes.update` from
    the first sync on (the Lab's `lab-connect` key has both). A key with
    `indexes.create` only could create indexes before; it is now refused at
    creation.
- Dependencies upgraded: reqwest 0.13, RustCrypto `sha2` 0.11, `hmac` 0.13
  and `chacha20poly1305` 0.11, `rand` 0.10, `base64` 0.23, `webpki-roots` 1,
  the AWS SDK and MongoDB driver patch releases, and the lockfile. The HTTP
  client (the Meilisearch sink, the Lab, Tinybird) now verifies TLS
  certificates against the operating system's trust store instead of a
  bundled Mozilla list; the image already ships `ca-certificates`. Sealed
  specs are unchanged on disk. rdkafka stays on 0.39 (librdkafka 2.12). CI
  actions and the compose / e2e Meilisearch image (v1.59.0) were bumped.

### Fixed

- A Postgres or Supabase table dropped after its sync started was never
  listed in `dropped_collections`: the wrapper every running source goes
  through (host policy, error scrubbing) did not pass the source's answer
  on. The sync kept streaming the other tables, but nothing flagged the
  dropped one, and a resync could replace its index with an empty one.
- A first sync interrupted while it copied into an index whose embedder has
  an API key no longer stays held. On restart the engine found the index
  half filled, took it for somebody else's data and rebuilt it in a shadow
  index, whose settings it cannot copy (Meilisearch only returns the
  embedder's key redacted): `held`, on every resume. The indexes a snapshot
  fills from empty are now remembered (`filling` in the sync's state, new
  column `sync_state.filling`, migration `20261124000001`), and an
  interrupted snapshot empties them and fills them again in place: no shadow
  index, no settings copy. An index that held documents before the sync, or
  a completed one that is resynced, is still rebuilt aside and swapped in,
  and still held when its embedder has an API key: the hold now says so and
  what to do (empty the index, whose settings are kept, or remove the key,
  then resume), instead of "check the index and its primary key". A sync
  interrupted before this version has no record of what it was filling:
  empty its index once, then resume.
- A `PUT` that writes the same Meilisearch URL another way (a trailing
  slash, the host in another case, the default port) no longer counts as
  another destination: the sync restarted from scratch and copied, and
  metered, every document again. The Lab's key repair writes a sync back
  with its instance's URL, so a different spelling there was enough.
- Only Meilisearch's own codes (`invalid_api_key`,
  `missing_authorization_header`, `invalid_tenant_token`) give a held sync
  the reason `destination_auth`. Any error whose text mentioned an API key
  did, such as the refusal to copy the settings of an index whose embedder
  has one, which is now `destination_rejected`.
- Postgres and Supabase: a table nobody has analyzed yet (created or
  filled recently, before autovacuum ran) now gets a row estimate from the
  live-row statistics, so the setup UI shows its first-sync cost instead
  of "Unknown". A partitioned table sums its partitions. A table whose
  statistics were reset still reads as unknown, never as empty.
- An idle sync no longer sends a `usage.recorded` event (and a Tinybird row)
  every flush interval carrying only its free `sync_seconds`: about 1,440
  zero-amount ledger rows a day per sync. Its seconds accumulate (none is
  lost) and go with its next billable usage, when it stops (pause, hold,
  failure, deletion, graceful shutdown), or after `USAGE_IDLE_FLUSH_SECS`
  (new, default 3600). `GET /usage` from Tinybird adds what is not sent yet.
  Migration `20261119000007` adds `usage_pending.pending_since`.
- `POST /sources/check` without `streams` is a connection-level pre-flight,
  as the Lab console's wizard sends it before the tables are picked: it no
  longer fails a healthy origin with `tables: no table is mapped`. Every
  connector reports the per-collection checks as one `ok` item (`tables`,
  `collections` or `topics`: "no table selected yet: table checks run once
  you pick them"); MongoDB and DynamoDB no longer warn either. Kafka accepts
  a check or a discovery without topics (it answered `422 source_config`).
  With streams nothing changes, and a sync still needs at least one.
- Every change to a sync (create, update, delete, pause, resume, resync,
  release) runs under the sync's lock on the row read inside it: a `PUT`
  racing a `DELETE` no longer restarts a deleted sync, and a `resume` racing a
  `PUT` no longer brings back the old spec.
- `PUT` acts on what changed: a new origin is torn down with the old spec
  first (`502 teardown_failed` and nothing changed when that fails, unless
  `?force=true`) and synced fresh; new streams or another Meilisearch URL
  clear the checkpoint so the data is backfilled; anything else restarts.
  A paused sync stays paused.
- A `DELETE` whose teardown fails now persists the sync as `paused` with
  the reason, so it stays stopped across restarts as the answer says.
- A stored sync whose spec cannot be unsealed no longer fails `GET /syncs` for
  the whole scope: it is listed (and returned by `GET /syncs/{id}`) flagged
  `unreadable`, refuses changes with `409 sync_unreadable`, and can be
  deleted with `?force=true`.
- Stopping one sync (update, pause, delete) waits at most
  `SHUTDOWN_GRACE_SECS` while holding its lock; a sync that does not stop is
  abandoned (it is already cancelled) instead of blocking every later call on
  it.
- `POST /syncs` is all or nothing: a sync that cannot be started is removed
  again and the error returned, instead of being kept and started
  unannounced at the next boot.
- Bounded growth: Lab events that fail are deferred with exponential backoff
  (additive migration: `attempts`, `next_attempt_at`), the sender backs off
  and rate-limits its logs, and past `LAB_OUTBOX_MAX_PENDING` unsent events
  usage stays counted in memory. Dead letters are capped per sync
  (`DEAD_LETTERS_MAX_PER_SYNC`, default 10,000; `dead_letters_overflow` in the
  status) and payloads over 64 KiB are truncated. Tenants own at most
  `MAX_SYNCS_PER_TENANT` syncs (default 20), `check`/`discover` run under
  global and per-tenant concurrency limits, and every request is bounded by
  `REQUEST_TIMEOUT_SECS`.
