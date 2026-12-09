//! "A new table appeared at the origin": lists the collections of each
//! running Postgres or Supabase sync's origin from time to time and
//! proposes the ones created since the sync first looked.
//!
//! Logical replication carries no DDL, so a `CREATE TABLE` never shows in
//! the stream: the origin has to be asked. Every
//! `SYNC_DISCOVERY_INTERVAL_SECS` the probe calls [`Source::discover`] on a
//! fresh source value (never the running one), behind the host policy like
//! every connection of the sync, at most
//! [`crate::sync_health::PROBE_CONCURRENCY`] at a time, each bounded by
//! [`crate::sync_health::PROBE_TIMEOUT`]. A probe that fails is logged and
//! skipped: an unreachable source is the state event's business.
//!
//! What a sync has seen is kept per sync in the store
//! ([`SyncDiscovery`], table `sync_discovery`), so a restart announces
//! nothing twice:
//!
//! - **The first probe seeds silently.** It records every collection the
//!   origin lists and proposes none: what existed before the sync was
//!   looked at is never announced.
//! - **Later probes propose what is new**: a collection that can be synced
//!   (a non-empty key), was never seen, is not mapped by the sync, and
//!   lives where the sync already reads ([`in_scope`]: for Postgres, a
//!   schema one of its mapped tables is in, so a provider's own schemas
//!   never show up). A table created without a key is proposed once it has
//!   one. A proposal goes away when the collection is mapped or dropped.
//! - **Bounds**: an origin listing more than [`MAX_SEEN`] collections is
//!   not tracked; a sync keeps its [`MAX_PROPOSED`] newest proposals.
//!
//! The proposals are on `GET /syncs/{id}/status`
//! (`discovered_collections`), with or without the Lab. For a Lab tenant's
//! sync they are also reported once as [`EVENT_TYPE`] through the events
//! outbox, enqueued when found (no settle window: a table does not flap). A
//! proposal counts as announced only once its event is in the outbox;
//! until then the next probe tries again. A crash between the enqueue and
//! the save announces it twice, which the Lab takes (same sync, same
//! collection).
//!
//! The reconciliation runs under the sync's lock
//! ([`SyncManager::locked_row`]) and is dropped when the origin changed
//! while the probe ran: a `PUT` to another origin forgets what was seen
//! (`SyncManager::update`), and the next probe seeds again.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use meili_connect_core::{CollectionInfo, Source, SourceFactory, SourceKind, SyncPhase, SyncSpec};
use meili_connect_store::{DiscoveredCollection, RepoError, SyncDiscovery};
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::manager::SyncManager;
use crate::redact::same_origin;
use crate::sync_health::{PROBE_CONCURRENCY, PROBE_TIMEOUT};
use crate::usage::PRODUCT;

/// The Lab event type.
pub const EVENT_TYPE: &str = "sync.collections_discovered";
/// How often the origins are listed by default
/// (`SYNC_DISCOVERY_INTERVAL_SECS`).
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(600);
/// An origin listing more collections than this is not tracked.
pub const MAX_SEEN: usize = 10_000;
/// Proposals kept per sync (the newest).
pub const MAX_PROPOSED: usize = 100;
/// Collection names carried by one event; `total` says how many there were.
pub const MAX_EVENT_COLLECTIONS: usize = 50;
/// A longer collection name is never proposed (nor sent).
pub const MAX_NAME_BYTES: usize = 512;

/// Whether the probe lists the collections of this kind of origin.
pub fn supported(kind: SourceKind) -> bool {
    matches!(kind, SourceKind::Postgres | SourceKind::Supabase)
}

/// Where a collection lives, when its kind of origin has such a thing: the
/// schema of a Postgres table (`schema.table`).
fn namespace(kind: SourceKind, collection: &str) -> Option<&str> {
    match kind {
        SourceKind::Postgres | SourceKind::Supabase => collection.split_once('.').map(|(s, _)| s),
        _ => None,
    }
}

/// Whether a new collection is worth proposing to a sync mapping `mapped`:
/// it lives where the sync already reads. A Postgres origin carries
/// schemas nobody syncs (Supabase's `auth` and `storage`, an extension's
/// own); a table created there is noise.
pub fn in_scope(kind: SourceKind, collection: &str, mapped: &[&str]) -> bool {
    match namespace(kind, collection) {
        Some(ns) => mapped.iter().any(|m| namespace(kind, m) == Some(ns)),
        None => true,
    }
}

/// What a sync has seen once the origin listed `listed`. `previous` is
/// `None` at the first probe, which records everything and proposes
/// nothing. `None` when the origin lists too much to track.
pub fn reconcile(
    previous: Option<&SyncDiscovery>,
    listed: &[CollectionInfo],
    kind: SourceKind,
    mapped: &[&str],
    now: DateTime<Utc>,
) -> Option<SyncDiscovery> {
    if listed.len() > MAX_SEEN {
        return None;
    }
    let mut all: Vec<&str> = listed.iter().map(|c| c.name.as_str()).collect();
    all.sort_unstable();
    all.dedup();
    let Some(previous) = previous else {
        return Some(SyncDiscovery {
            seen: all.into_iter().map(str::to_owned).collect(),
            discovered: Vec::new(),
            probed_at: now,
        });
    };
    let syncable: HashSet<&str> = listed
        .iter()
        .filter(|c| !c.key.is_empty())
        .map(|c| c.name.as_str())
        .collect();
    let known: HashSet<&str> = previous.seen.iter().map(String::as_str).collect();
    let is_mapped = |name: &str| mapped.contains(&name);
    // Still there, still syncable, still not mapped.
    let mut discovered: Vec<DiscoveredCollection> = previous
        .discovered
        .iter()
        .filter(|d| syncable.contains(d.name.as_str()) && !is_mapped(&d.name))
        .cloned()
        .collect();
    // `all` is sorted: one probe's proposals are in name order.
    for name in all.iter().copied() {
        if known.contains(name) || !syncable.contains(name) {
            continue;
        }
        if name.len() <= MAX_NAME_BYTES && !is_mapped(name) && in_scope(kind, name, mapped) {
            discovered.push(DiscoveredCollection {
                name: name.to_owned(),
                discovered_at: now,
                announced: false,
            });
        }
    }
    if discovered.len() > MAX_PROPOSED {
        discovered.drain(..discovered.len() - MAX_PROPOSED);
    }
    // A name gone from the origin leaves; one that cannot be synced yet
    // stays out, so it is proposed the day it gets a key.
    let seen = all
        .into_iter()
        .filter(|name| known.contains(name) || syncable.contains(name))
        .map(str::to_owned)
        .collect();
    Some(SyncDiscovery {
        seen,
        discovered,
        probed_at: now,
    })
}

/// The proposals of a sync as `GET /syncs/{id}/status` gives them.
pub fn status_json(discovery: Option<&SyncDiscovery>) -> Value {
    Value::Array(
        discovery
            .map(|d| d.discovered.as_slice())
            .unwrap_or_default()
            .iter()
            .map(|d| {
                json!({
                    "name": d.name,
                    "discovered_at": d.discovered_at.to_rfc3339_opts(SecondsFormat::Millis, true),
                })
            })
            .collect(),
    )
}

/// The `sync.collections_discovered` event, without its `id` (the outbox
/// row id). Names only: no host, no column, no row count.
pub(crate) fn event(
    sync_id: &str,
    tenant: &str,
    label: &str,
    kind: SourceKind,
    names: &[&str],
    at: DateTime<Utc>,
) -> Value {
    let sent = &names[..names.len().min(MAX_EVENT_COLLECTIONS)];
    json!({
        "type": EVENT_TYPE,
        "occurred_at": at.to_rfc3339_opts(SecondsFormat::Millis, true),
        "account_id": tenant,
        "api_key_id": null,
        "product": PRODUCT,
        "data": {
            "sync_id": sync_id,
            "sync_name": label,
            "source_kind": kind.as_str(),
            "collections": sent,
            "total": names.len(),
        },
    })
}

/// What one probe did with one sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Recorded {
    /// Proposals this probe found.
    pub found: usize,
    /// Proposals the Lab was told about by this probe.
    pub announced: usize,
}

/// Record what `listed` (the origin of `probed`, just listed) adds to the
/// sync's discovery, and tell the Lab about the proposals it does not know
/// yet. `None` when there is nothing to record: the sync is gone, its
/// origin changed while it was listed, or it lists too much.
pub(crate) async fn record(
    manager: &SyncManager,
    probed: &SyncSpec,
    listed: &[CollectionInfo],
) -> Result<Option<Recorded>, RepoError> {
    let (_op, current) = manager
        .locked_row(probed.tenant.as_deref(), &probed.id)
        .await?;
    let Some(current) = current else {
        return Ok(None);
    };
    let spec = &current.spec;
    if !same_origin(&probed.source, &spec.source) {
        return Ok(None);
    }
    let backend = manager.backend();
    let previous = backend.discovery(&spec.id).await?;
    let mapped: Vec<&str> = spec.streams.iter().map(|s| s.collection.as_str()).collect();
    let now = Utc::now();
    let Some(mut next) = reconcile(previous.as_ref(), listed, spec.source.kind, &mapped, now)
    else {
        tracing::debug!(sync_id = %spec.id, listed = listed.len(),
            "the origin lists too many collections; new ones are not proposed");
        return Ok(None);
    };
    let found = next
        .discovered
        .iter()
        .filter(|d| d.discovered_at == now)
        .count();
    let waiting: Vec<&str> = next
        .discovered
        .iter()
        .filter(|d| !d.announced)
        .map(|d| d.name.as_str())
        .collect();
    let mut announced = 0;
    if !waiting.is_empty() {
        let kind = spec.source.kind;
        let told = manager
            .sync_events()
            .enqueue_now(&spec.id, |tenant, label| {
                event(&spec.id, tenant, label, kind, &waiting, now)
            })
            .await;
        if told {
            announced = waiting.len();
            for d in &mut next.discovered {
                d.announced = true;
            }
        }
    }
    backend.save_discovery(&spec.id, &next).await?;
    if found > 0 {
        tracing::info!(sync_id = %spec.id, found, announced, "new collections at the origin");
    }
    Ok(Some(Recorded { found, announced }))
}

/// List the origin of every running Postgres or Supabase sync, tenant's or
/// global, and record what is new. Returns how many were listed.
pub async fn probe(manager: &Arc<SyncManager>, cancel: &CancellationToken) -> usize {
    let rows = match manager.backend().list_all_for_boot().await {
        Ok(rows) => rows,
        Err(e) => {
            tracing::debug!(error = %e, "cannot list the syncs; their origins are listed next time");
            return 0;
        }
    };
    let slots = Arc::new(Semaphore::new(PROBE_CONCURRENCY));
    let mut probes = JoinSet::new();
    for row in rows {
        let Ok(spec) = row.spec else { continue };
        if !supported(spec.source.kind) {
            continue;
        }
        let (manager, slots) = (Arc::clone(manager), Arc::clone(&slots));
        probes.spawn(async move {
            let Ok(_slot) = slots.acquire_owned().await else {
                return false;
            };
            // Running syncs only: a stopped one has nobody waiting for a
            // proposal, and its origin may be the reason it stopped.
            if !matches!(
                manager.state_phase(&spec.id).await,
                Some(SyncPhase::Streaming | SyncPhase::Snapshotting)
            ) {
                return false;
            }
            let list = async {
                let mut source: Box<dyn Source> =
                    manager
                        .guarded_sources(&spec)
                        .build(&spec.id, &spec.source, &spec.streams)?;
                source.discover().await
            };
            let listed = match tokio::time::timeout(PROBE_TIMEOUT, list).await {
                Ok(Ok(listed)) => listed,
                Ok(Err(e)) => {
                    tracing::debug!(sync_id = %spec.id, error = %e,
                        "cannot list the origin's collections; skipped");
                    return false;
                }
                Err(_) => {
                    tracing::debug!(sync_id = %spec.id,
                        "listing the origin's collections timed out; skipped");
                    return false;
                }
            };
            match record(&manager, &spec, &listed).await {
                Ok(recorded) => recorded.is_some(),
                Err(e) => {
                    tracing::debug!(sync_id = %spec.id, error = %e,
                        "cannot record the origin's collections; listed again next time");
                    false
                }
            }
        });
    }
    let mut listed = 0;
    loop {
        tokio::select! {
            // Dropping the set aborts what still runs.
            _ = cancel.cancelled() => return listed,
            next = probes.join_next() => match next {
                Some(Ok(true)) => listed += 1,
                Some(_) => {}
                None => return listed,
            },
        }
    }
}

/// Probe every `interval` until `cancel`. Zero turns it off.
pub async fn run(manager: Arc<SyncManager>, interval: Duration, cancel: CancellationToken) {
    if interval.is_zero() {
        return;
    }
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(interval) => {}
        }
        probe(&manager, &cancel).await;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const PG: SourceKind = SourceKind::Postgres;

    fn table(name: &str) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            key: vec!["id".into()],
            fields: Vec::new(),
            estimated_rows: None,
        }
    }

    fn keyless(name: &str) -> CollectionInfo {
        CollectionInfo {
            key: Vec::new(),
            ..table(name)
        }
    }

    fn names(d: &SyncDiscovery) -> Vec<&str> {
        d.discovered.iter().map(|c| c.name.as_str()).collect()
    }

    fn step(prev: &SyncDiscovery, listed: &[CollectionInfo], mapped: &[&str]) -> SyncDiscovery {
        reconcile(Some(prev), listed, PG, mapped, Utc::now()).unwrap()
    }

    #[test]
    fn the_first_probe_records_everything_and_proposes_nothing() {
        let listed = [
            table("public.orders"),
            table("public.users"),
            keyless("public.logs"),
        ];
        let seeded = reconcile(None, &listed, PG, &["public.orders"], Utc::now()).unwrap();
        assert_eq!(
            seeded.seen,
            ["public.logs", "public.orders", "public.users"]
        );
        assert!(seeded.discovered.is_empty());
        // Nothing changed: still nothing.
        let again = step(&seeded, &listed, &["public.orders"]);
        assert!(again.discovered.is_empty());
        assert_eq!(again.seen, seeded.seen);
    }

    #[test]
    fn a_new_syncable_table_is_proposed_once() {
        let mapped = ["public.orders"];
        let seeded = reconcile(None, &[table("public.orders")], PG, &mapped, Utc::now()).unwrap();
        let listed = [table("public.orders"), table("public.invoices")];
        let found = step(&seeded, &listed, &mapped);
        assert_eq!(names(&found), ["public.invoices"]);
        assert!(!found.discovered[0].announced);
        assert_eq!(found.seen, ["public.invoices", "public.orders"]);
        // The next probe keeps the proposal, its date and its flag.
        let mut told = found.clone();
        told.discovered[0].announced = true;
        let again = step(&told, &listed, &mapped);
        assert_eq!(again.discovered, told.discovered);
    }

    #[test]
    fn a_table_without_a_key_waits_until_it_has_one() {
        let mapped = ["public.orders"];
        let seeded = reconcile(None, &[table("public.orders")], PG, &mapped, Utc::now()).unwrap();
        let no_key = step(
            &seeded,
            &[table("public.orders"), keyless("public.events")],
            &mapped,
        );
        assert!(no_key.discovered.is_empty());
        assert_eq!(no_key.seen, ["public.orders"], "not accounted for yet");
        let keyed = step(
            &no_key,
            &[table("public.orders"), table("public.events")],
            &mapped,
        );
        assert_eq!(names(&keyed), ["public.events"]);
        // A table that had no key when the sync first looked existed
        // before: getting one later proposes nothing.
        let seeded = reconcile(
            None,
            &[table("public.orders"), keyless("public.old")],
            PG,
            &mapped,
            Utc::now(),
        )
        .unwrap();
        let keyed = step(
            &seeded,
            &[table("public.orders"), table("public.old")],
            &mapped,
        );
        assert!(keyed.discovered.is_empty());
    }

    #[test]
    fn mapped_dropped_and_out_of_scope_tables_are_not_proposed() {
        let mapped = ["public.orders"];
        let seeded = reconcile(None, &[table("public.orders")], PG, &mapped, Utc::now()).unwrap();
        let listed = [
            table("public.orders"),
            table("public.invoices"),
            table("public.refunds"),
            table("auth.sessions"),
        ];
        let found = step(&seeded, &listed, &mapped);
        assert_eq!(
            names(&found),
            ["public.invoices", "public.refunds"],
            "auth is not a schema the sync reads"
        );
        assert!(
            found.seen.contains(&"auth.sessions".to_owned()),
            "seen all the same"
        );
        // Mapped since (the proposal was accepted): gone, and not back
        // when it is unmapped later.
        let accepted = step(&found, &listed, &["public.orders", "public.invoices"]);
        assert_eq!(names(&accepted), ["public.refunds"]);
        assert_eq!(
            names(&step(&accepted, &listed, &mapped)),
            ["public.refunds"]
        );
        // Dropped: gone. Created again: a new table, proposed again.
        let dropped = step(&accepted, &listed[..2], &mapped);
        assert!(dropped.discovered.is_empty());
        assert_eq!(names(&step(&dropped, &listed, &mapped)), ["public.refunds"]);
        // A table created already mapped (the user added it by hand first).
        let by_hand = step(&seeded, &listed, &["public.orders", "public.refunds"]);
        assert_eq!(names(&by_hand), ["public.invoices"]);
        // Mapping something in auth later proposes nothing old.
        let wider = step(&found, &listed, &["public.orders", "auth.users"]);
        assert_eq!(names(&wider), ["public.invoices", "public.refunds"]);
    }

    #[test]
    fn scope_follows_the_mapped_schemas_only_where_there_are_schemas() {
        assert!(in_scope(PG, "public.a", &["public.b"]));
        assert!(!in_scope(PG, "auth.a", &["public.b"]));
        assert!(in_scope(
            SourceKind::Supabase,
            "app.a",
            &["public.b", "app.c"]
        ));
        assert!(!in_scope(PG, "public.a", &[]));
        // No schema in the name, or a kind without namespaces: in scope.
        assert!(in_scope(PG, "odd", &["public.b"]));
        assert!(in_scope(SourceKind::Kafka, "orders.v1", &["payments.v1"]));
    }

    #[test]
    fn bounds() {
        let mapped = ["public.orders"];
        let seeded = reconcile(None, &[table("public.orders")], PG, &mapped, Utc::now()).unwrap();
        // More new tables than a sync keeps: the newest (last by name
        // within one probe) are kept, all are accounted for.
        let mut listed = vec![table("public.orders")];
        listed.extend((0..MAX_PROPOSED + 5).map(|i| table(&format!("public.t{i:04}"))));
        let many = step(&seeded, &listed, &mapped);
        assert_eq!(many.discovered.len(), MAX_PROPOSED);
        assert_eq!(many.discovered[0].name, "public.t0005");
        assert_eq!(many.seen.len(), MAX_PROPOSED + 6);
        assert!(step(&many, &listed, &mapped).discovered.len() == MAX_PROPOSED);
        // A name too long to carry is accounted for, never proposed.
        let long = format!("public.{}", "x".repeat(MAX_NAME_BYTES));
        let found = step(&seeded, &[table("public.orders"), table(&long)], &mapped);
        assert!(found.discovered.is_empty());
        assert!(found.seen.contains(&long));
        // Too many collections to track: nothing recorded.
        let huge: Vec<CollectionInfo> = (0..=MAX_SEEN)
            .map(|i| table(&format!("public.t{i}")))
            .collect();
        assert!(reconcile(Some(&seeded), &huge, PG, &mapped, Utc::now()).is_none());
        assert!(reconcile(None, &huge, PG, &mapped, Utc::now()).is_none());
    }

    #[test]
    fn the_event_names_the_collections_capped() {
        let names: Vec<String> = (0..MAX_EVENT_COLLECTIONS + 7)
            .map(|i| format!("public.t{i}"))
            .collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let e = event("s1", "t", "postgres → orders", PG, &refs, Utc::now());
        assert_eq!(e["type"], EVENT_TYPE);
        assert_eq!(e["product"], "connect");
        assert_eq!(e["data"]["sync_id"], "s1");
        assert_eq!(e["data"]["source_kind"], "postgres");
        assert_eq!(
            e["data"]["collections"].as_array().unwrap().len(),
            MAX_EVENT_COLLECTIONS
        );
        assert_eq!(e["data"]["total"], MAX_EVENT_COLLECTIONS + 7);
        let e = event(
            "s1",
            "t",
            "l",
            SourceKind::Supabase,
            &["public.a"],
            Utc::now(),
        );
        assert_eq!(e["data"]["collections"], json!(["public.a"]));
        assert_eq!(e["data"]["total"], 1);
    }

    #[test]
    fn the_status_lists_names_and_dates() {
        assert_eq!(status_json(None), json!([]));
        let at = DateTime::parse_from_rfc3339("2026-12-09T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let d = SyncDiscovery {
            seen: vec!["public.a".into()],
            discovered: vec![DiscoveredCollection {
                name: "public.a".into(),
                discovered_at: at,
                announced: true,
            }],
            probed_at: at,
        };
        assert_eq!(
            status_json(Some(&d)),
            json!([{"name": "public.a", "discovered_at": "2026-12-09T10:00:00.000Z"}])
        );
    }
}
