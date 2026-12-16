//! Usage metering: the units of `docs/LAB_INTEGRATION.md` ("Pricing"),
//! turned into events, at least once and without loss.
//!
//! The engine records every batch's units with its progress
//! (`StateStore::record_progress`); the store adds them to a pending row per
//! enabled lane ([`Lane::Lab`], [`Lane::Tinybird`]) and sync **in the same
//! transaction** as the progress counters. Every `USAGE_FLUSH_INTERVAL_SECS`,
//! [`UsageEvents::flush`] drains each lane: one transaction takes the
//! pending rows that are due and enqueues one event per sync into the
//! lane's outbox, from which that lane's sender delivers them at least once
//! (deduplicated downstream by event id). So what is sent is exactly what
//! progress recorded, and a crash at any point loses nothing.
//!
//! When an event is due (the Lab writes one ledger row per event):
//!
//! - a billable unit (documents or bytes) is pending: at the next flush,
//!   carrying the `sync_seconds` accumulated so far;
//! - only `sync_seconds` is pending (an idle sync): once the row is
//!   `USAGE_IDLE_FLUSH_SECS` old, so an idle sync sends about one event per
//!   period instead of one per flush. The row's age is stored with it;
//! - the sync stopped (paused, held, failed, deleted, out of credits):
//!   its tail goes at once ([`UsageEvents::flush_sync`]) or at the next
//!   flush (it is not among the running syncs), and everything goes when
//!   the server stops gracefully ([`UsageEvents::flush_all`]).
//!
//! `GET /usage` and the status read the progress counters, which hold the
//! pending part too.
//!
//! Remaining double count, bounded: a crash after Meilisearch accepted a
//! batch and before the engine recorded it and saved its checkpoint replays
//! that one batch from the last checkpoint, and its units are recorded once
//! more. At most one batch per index per crash (`docs/LAB_INTEGRATION.md`
//! accepts it).
//!
//! Only Lab projects' syncs are sent to the Lab, as `project_id`: global
//! syncs are not even accumulated on its lane, and a tenant that is not a
//! Lab project id (a UUID, [`is_lab_project`]) is dropped from it when it
//! is drained. Tinybird gets every sync, the global ones with
//! `tenant_id ""`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use meili_connect_core::{DeadLetter, Progress, StateStore, StoreError, SyncSpec, SyncState};
use meili_connect_store::{DrainOutcome, Lane, PendingUsage, RepoError, UsageDrain, UsageLedger};
use serde_json::{Value, json};

use crate::lab::is_lab_project;
use crate::limits::LogLimiter;
use crate::metrics::Metrics;
use crate::sync_events::SyncEvents;

/// Lab product name of meili-connect.
pub const PRODUCT: &str = "connect";
/// The Lab operation of a sync's usage.
pub const OPERATION: &str = "sync";

/// `"postgres → products"`: the source kind and the indexes it feeds.
pub fn description(spec: &SyncSpec) -> String {
    let indexes: Vec<&str> = spec.streams.iter().map(|s| s.index.as_str()).collect();
    format!("{} → {}", spec.source.kind.as_str(), indexes.join(", "))
}

/// The units map of an event: the five unit names of the contract.
fn units(p: &PendingUsage) -> Value {
    json!({
        "documents_streamed": p.usage.documents_streamed,
        "documents_snapshot": p.usage.documents_snapshot,
        "documents_resync": p.usage.documents_resync,
        "bytes": p.usage.bytes,
        "sync_seconds": p.usage.sync_seconds,
    })
}

fn now_rfc3339() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The Lab `usage.recorded` event, without its `id`: the outbox row id (a
/// UUIDv7, stable across retries) is set as the event id when it is sent.
pub fn lab_event(p: &PendingUsage, description: &str) -> Value {
    json!({
        "type": "usage.recorded",
        "occurred_at": now_rfc3339(),
        "project_id": p.tenant,
        "api_key_id": null,
        "product": PRODUCT,
        "data": {
            "operation": OPERATION,
            "units": units(p),
            "job_id": p.sync_id,
            "description": description,
        },
    })
}

/// A row of the Tinybird `connect_usage` data source, without its
/// `event_id` (the outbox row id, set when it is sent). Column names never
/// change: see `tinybird/README.md`.
pub fn tinybird_row(p: &PendingUsage) -> Value {
    json!({
        "occurred_at": now_rfc3339(),
        "tenant_id": p.tenant.as_deref().unwrap_or(""),
        "sync_id": p.sync_id,
        "source_kind": p.source_kind,
        "operation": OPERATION,
        "documents_streamed": p.usage.documents_streamed,
        "documents_snapshot": p.usage.documents_snapshot,
        "documents_resync": p.usage.documents_resync,
        "bytes": p.usage.bytes,
        "sync_seconds": p.usage.sync_seconds,
    })
}

/// Turns pending usage into events, lane by lane. Knows the description of
/// every registered sync (bounded by the syncs); a sync deleted meanwhile
/// is described from what the store kept (`kind → name`).
#[derive(Debug)]
pub struct UsageEvents {
    lanes: Vec<Lane>,
    descriptions: Mutex<HashMap<String, String>>,
    /// Unsent events of a lane beyond which its usage stays pending
    /// (`LAB_OUTBOX_MAX_PENDING`; 0: no cap).
    backlog_cap: u64,
    /// How long a running sync's `sync_seconds` alone may stay pending
    /// (`USAGE_IDLE_FLUSH_SECS`).
    idle_after: Duration,
    backlog_log: Mutex<LogLimiter>,
}

/// Default of `USAGE_IDLE_FLUSH_SECS`.
pub const DEFAULT_IDLE_FLUSH: Duration = Duration::from_secs(3600);

impl UsageEvents {
    pub fn new(lanes: Vec<Lane>) -> Self {
        Self {
            lanes,
            descriptions: Mutex::new(HashMap::new()),
            backlog_cap: 0,
            idle_after: DEFAULT_IDLE_FLUSH,
            backlog_log: Mutex::new(LogLimiter::new(Duration::from_secs(300))),
        }
    }

    /// Keep a lane's usage pending while it holds `cap` unsent events.
    pub fn with_backlog_cap(mut self, cap: u64) -> Self {
        self.backlog_cap = cap;
        self
    }

    /// Send a running sync's `sync_seconds` alone once they are this old.
    pub fn with_idle_flush(mut self, idle_after: Duration) -> Self {
        self.idle_after = idle_after;
        self
    }

    /// Where usage goes (none: nothing is metered into events).
    pub fn lanes(&self) -> &[Lane] {
        &self.lanes
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, String>> {
        self.descriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Remember how to describe a sync (idempotent; a new spec replaces).
    pub fn register(&self, spec: &SyncSpec) {
        self.lock().insert(spec.id.clone(), description(spec));
    }

    pub fn forget(&self, sync_id: &str) {
        self.lock().remove(sync_id);
    }

    pub fn description(&self, p: &PendingUsage) -> String {
        self.lock()
            .get(&p.sync_id)
            .cloned()
            .unwrap_or_else(|| format!("{} → {}", p.source_kind, p.sync_name))
    }

    /// The event of `p` on `lane`. `None` on the Lab lane for a tenant that
    /// is not a Lab project (the Lab would refuse it): that usage is dropped
    /// from the lane, and still reaches Tinybird.
    pub fn event(&self, lane: Lane, p: &PendingUsage) -> Option<Value> {
        match lane {
            Lane::Lab => p
                .tenant
                .as_deref()
                .is_some_and(is_lab_project)
                .then(|| lab_event(p, &self.description(p))),
            Lane::Tinybird => Some(tinybird_row(p)),
        }
    }

    async fn drain(
        &self,
        ledger: &dyn UsageLedger,
        lane: Lane,
        which: UsageDrain<'_>,
    ) -> Result<usize, RepoError> {
        let build = |p: &PendingUsage| self.event(lane, p);
        match ledger
            .drain_usage(lane, which, self.backlog_cap, &build)
            .await?
        {
            DrainOutcome::Enqueued(n) => Ok(n),
            DrainOutcome::Backlogged(backlog) => {
                let allowed = self
                    .backlog_log
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .allow();
                if let Some(suppressed) = allowed {
                    tracing::warn!(
                        lane = lane.as_str(),
                        backlog,
                        cap = self.backlog_cap,
                        suppressed,
                        "an events outbox lane is full (LAB_OUTBOX_MAX_PENDING): usage stays \
                         pending in the state database and is enqueued once the lane drains"
                    );
                }
                Ok(0)
            }
        }
    }

    /// Enqueue the usage that is due on every lane: billable usage, the
    /// seconds of the syncs not in `active` (they stopped), and seconds
    /// pending for `USAGE_IDLE_FLUSH_SECS`. `active` is the syncs running
    /// now. Lanes are independent: one failing does not keep the others
    /// from being drained; the first error is returned after trying all.
    /// Returns how many events were enqueued.
    pub async fn flush(
        &self,
        ledger: &dyn UsageLedger,
        active: &[String],
    ) -> Result<usize, RepoError> {
        self.drain_lanes(
            ledger,
            UsageDrain::Due {
                idle_after: self.idle_after,
                active,
            },
        )
        .await
    }

    /// Enqueue everything pending (the server stops).
    pub async fn flush_all(&self, ledger: &dyn UsageLedger) -> Result<usize, RepoError> {
        self.drain_lanes(ledger, UsageDrain::All(None)).await
    }

    async fn drain_lanes(
        &self,
        ledger: &dyn UsageLedger,
        which: UsageDrain<'_>,
    ) -> Result<usize, RepoError> {
        let mut total = 0;
        let mut first_error = None;
        for &lane in &self.lanes {
            match self.drain(ledger, lane, which).await {
                Ok(n) => total += n,
                Err(e) => {
                    tracing::warn!(lane = lane.as_str(), error = %e, "cannot enqueue usage events");
                    first_error.get_or_insert(e);
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(total),
        }
    }

    /// Enqueue the pending usage of one sync now (it stopped, or it is
    /// being deleted). When this fails the usage stays pending and goes
    /// with the next flush: nothing is lost.
    pub async fn flush_sync(&self, ledger: &dyn UsageLedger, sync_id: &str) {
        for &lane in &self.lanes {
            if let Err(e) = self
                .drain(ledger, lane, UsageDrain::All(Some(sync_id)))
                .await
            {
                tracing::warn!(sync_id, lane = lane.as_str(), error = %e,
                    "usage of a stopped sync could not be enqueued yet; it stays pending");
            }
        }
    }
}

/// The engine's store as the server gives it to the engine: what it
/// records is also counted in the Prometheus metrics, and every phase it
/// saves is reported to [`SyncEvents`] (`sync.state_changed`).
pub struct MeteredStore {
    inner: Arc<dyn StateStore>,
    metrics: Arc<Metrics>,
    events: Arc<SyncEvents>,
}

impl MeteredStore {
    pub fn new(inner: Arc<dyn StateStore>, metrics: Arc<Metrics>) -> Self {
        Self {
            inner,
            metrics,
            events: Arc::new(SyncEvents::disabled()),
        }
    }

    /// Report the phases it saves.
    pub fn with_sync_events(mut self, events: Arc<SyncEvents>) -> Self {
        self.events = events;
        self
    }
}

#[async_trait]
impl StateStore for MeteredStore {
    async fn load(&self, sync_id: &str) -> Result<Option<SyncState>, StoreError> {
        self.inner.load(sync_id).await
    }

    async fn save(&self, state: &SyncState) -> Result<(), StoreError> {
        // The phase before the first save of a tracked sync since boot.
        if self.events.needs_baseline(&state.sync_id) {
            match self.inner.load(&state.sync_id).await {
                Ok(saved) => self.events.baseline(&state.sync_id, saved.as_ref()),
                Err(e) => {
                    tracing::debug!(sync_id = %state.sync_id, error = %e,
                        "cannot read the previous phase; this save is the baseline");
                }
            }
        }
        self.inner.save(state).await?;
        self.events.observe(state);
        Ok(())
    }

    async fn push_dead_letters(&self, letters: &[DeadLetter]) -> Result<(), StoreError> {
        self.inner.push_dead_letters(letters).await?;
        self.metrics.dead_letters(letters.len() as u64);
        Ok(())
    }

    async fn record_progress(&self, sync_id: &str, progress: &Progress) -> Result<(), StoreError> {
        self.inner.record_progress(sync_id, progress).await?;
        self.metrics.record_usage(&progress.usage);
        if let Some(age) = progress.batch_age {
            self.metrics.batch(age);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use meili_connect_core::{
        MeiliDestination, Secret, SourceKind, SourceSpec, StreamMapping, Usage,
    };
    use meili_connect_store::{LabOutbox, MemStore, SyncRepository};

    /// A Lab project id (the contract wants a UUID).
    const PROJECT: &str = "0190c5a0-0000-7000-8000-0000000000aa";

    fn spec(id: &str, tenant: Option<&str>) -> SyncSpec {
        SyncSpec {
            id: id.into(),
            tenant: tenant.map(str::to_owned),
            name: format!("sync {id}"),
            source: SourceSpec {
                kind: SourceKind::Postgres,
                config: json!({}),
            },
            destination: MeiliDestination {
                url: "http://meili:7700".into(),
                api_key: Secret::new("k"),
                embedder_keys: Default::default(),
            },
            streams: vec![
                serde_json::from_value::<StreamMapping>(
                    json!({"collection": "public.p", "index": "products"}),
                )
                .unwrap(),
            ],
            mass_delete_guard: None,
        }
    }

    fn progress(streamed: u64, snapshot: u64, bytes: u64, seconds: u64) -> Progress {
        Progress {
            written: streamed + snapshot,
            usage: Usage {
                documents_streamed: streamed,
                documents_snapshot: snapshot,
                documents_resync: 0,
                bytes,
                sync_seconds: seconds,
            },
            ..Progress::default()
        }
    }

    #[tokio::test]
    async fn the_lab_event_has_the_contract_shape() {
        let store = MemStore::new();
        let events = UsageEvents::new(vec![Lane::Lab]);
        store.set_usage_lanes(events.lanes());
        let s = spec("s1", Some(PROJECT));
        store.create_sync(Some(PROJECT), &s).await.unwrap();
        events.register(&s);
        store
            .record_progress("s1", &progress(1200, 0, 1_482_113, 60))
            .await
            .unwrap();
        assert_eq!(events.flush(&store, &[]).await.unwrap(), 1);
        assert_eq!(events.flush(&store, &[]).await.unwrap(), 0, "nothing new");

        let lease = store
            .lease_events(10, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(lease.events.len(), 1);
        let e = &lease.events[0].payload;
        assert_eq!(e["type"], "usage.recorded");
        assert_eq!(e["product"], "connect");
        assert_eq!(e["project_id"], PROJECT);
        assert!(e["api_key_id"].is_null());
        assert!(e["occurred_at"].as_str().unwrap().ends_with('Z'));
        assert_eq!(
            e["data"],
            json!({
                "operation": "sync",
                "units": {
                    "documents_streamed": 1200,
                    "documents_snapshot": 0,
                    "documents_resync": 0,
                    "bytes": 1_482_113,
                    "sync_seconds": 60,
                },
                "job_id": "s1",
                "description": "postgres → products",
            })
        );
        // Exactly the fields of the contract (the id is added on send).
        let mut keys: Vec<&str> = e.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "api_key_id",
                "data",
                "occurred_at",
                "product",
                "project_id",
                "type"
            ]
        );
    }

    #[tokio::test]
    async fn global_syncs_are_never_sent_to_the_lab_but_reach_tinybird() {
        let store = MemStore::new();
        let events = UsageEvents::new(vec![Lane::Lab, Lane::Tinybird]);
        store.set_usage_lanes(events.lanes());
        let g = spec("g", None);
        store.create_sync(None, &g).await.unwrap();
        events.register(&g);
        store
            .record_progress("g", &progress(5, 0, 50, 0))
            .await
            .unwrap();
        assert_eq!(events.flush(&store, &[]).await.unwrap(), 1);
        assert_eq!(
            store.count_unsent().await.unwrap(),
            0,
            "nothing for the Lab"
        );
        let tb = store.outbox(Lane::Tinybird);
        let lease = tb.lease_events(10, Duration::from_secs(30)).await.unwrap();
        let row = &lease.events[0].payload;
        assert_eq!(row["tenant_id"], "");
        assert_eq!(row["sync_id"], "g");
        assert_eq!(row["source_kind"], "postgres");
        assert_eq!(row["operation"], "sync");
        assert_eq!(row["documents_streamed"], 5);
        assert_eq!(row["bytes"], 50);
    }

    #[tokio::test]
    async fn a_tenant_that_is_not_a_lab_project_never_reaches_the_lab() {
        let store = MemStore::new();
        let events = UsageEvents::new(vec![Lane::Lab, Lane::Tinybird]);
        store.set_usage_lanes(events.lanes());
        let s = spec("s1", Some("team-a"));
        store.create_sync(Some("team-a"), &s).await.unwrap();
        events.register(&s);
        store
            .record_progress("s1", &progress(5, 0, 50, 0))
            .await
            .unwrap();
        assert_eq!(
            events.flush(&store, &[]).await.unwrap(),
            1,
            "Tinybird's only"
        );
        assert_eq!(
            store.count_unsent().await.unwrap(),
            0,
            "nothing for the Lab"
        );
        assert!(
            store.pending_usage(Lane::Lab).await.unwrap().is_empty(),
            "dropped, not kept pending forever"
        );
        let tb = store.outbox(Lane::Tinybird);
        let lease = tb.lease_events(10, Duration::from_secs(30)).await.unwrap();
        assert_eq!(lease.events[0].payload["tenant_id"], "team-a");
    }

    #[tokio::test]
    async fn a_deleted_sync_is_flushed_then_described_from_the_store() {
        let store = MemStore::new();
        let events = UsageEvents::new(vec![Lane::Lab]);
        store.set_usage_lanes(events.lanes());
        let s = spec("s1", Some(PROJECT));
        store.create_sync(Some(PROJECT), &s).await.unwrap();
        events.register(&s);
        store
            .record_progress("s1", &progress(2, 0, 0, 0))
            .await
            .unwrap();
        events.flush_sync(&store, "s1").await;
        events.forget("s1");
        store.delete_sync(Some(PROJECT), "s1").await.unwrap();
        let lease = store
            .lease_events(10, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(lease.events.len(), 1);
        assert_eq!(
            lease.events[0].payload["data"]["description"],
            "postgres → products"
        );
        // Unknown to the registry: described from what the store kept.
        let p = PendingUsage {
            sync_id: "gone".into(),
            tenant: Some(PROJECT.into()),
            source_kind: "mongodb".into(),
            sync_name: "orders".into(),
            usage: Usage::default(),
        };
        assert_eq!(events.description(&p), "mongodb → orders");
    }

    #[tokio::test]
    async fn a_full_lab_lane_does_not_hold_tinybird_back() {
        let store = MemStore::new();
        let events = UsageEvents::new(vec![Lane::Lab, Lane::Tinybird]).with_backlog_cap(1);
        store.set_usage_lanes(events.lanes());
        let s = spec("s1", Some(PROJECT));
        store.create_sync(Some(PROJECT), &s).await.unwrap();
        // The Lab is down: its lane is full.
        store
            .enqueue_event(Some(PROJECT), &json!({}))
            .await
            .unwrap();
        store
            .record_progress("s1", &progress(5, 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(
            events.flush(&store, &[]).await.unwrap(),
            1,
            "Tinybird's only"
        );
        assert_eq!(store.pending_usage(Lane::Lab).await.unwrap().len(), 1);
        assert_eq!(
            store.outbox(Lane::Tinybird).count_unsent().await.unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn a_full_lane_keeps_the_usage_pending() {
        let store = MemStore::new();
        let events = UsageEvents::new(vec![Lane::Lab]).with_backlog_cap(2);
        store.set_usage_lanes(events.lanes());
        let s = spec("s1", Some(PROJECT));
        store.create_sync(Some(PROJECT), &s).await.unwrap();
        for _ in 0..2 {
            store
                .enqueue_event(Some(PROJECT), &json!({}))
                .await
                .unwrap();
        }
        store
            .record_progress("s1", &progress(5, 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(events.flush(&store, &[]).await.unwrap(), 0);
        assert_eq!(store.pending_usage(Lane::Lab).await.unwrap().len(), 1);
        store
            .record_progress("s1", &progress(1, 0, 0, 0))
            .await
            .unwrap();
        // Room again: the whole count goes out at once.
        let roomy = UsageEvents::new(vec![Lane::Lab]).with_backlog_cap(10);
        assert_eq!(roomy.flush(&store, &[]).await.unwrap(), 1);
        let lease = store
            .lease_events(10, Duration::from_secs(30))
            .await
            .unwrap();
        let sent = lease.events.last().unwrap();
        assert_eq!(sent.payload["data"]["units"]["documents_streamed"], 6);
    }
}
