//! Can a Lab project still spend? (Lab mode only.)
//!
//! The tenant a Lab caller acts for is a Lab project (its id is the
//! `X-Connect-Tenant-Id` the Lab sends). `GET {LAB_URL}/internal/projects/{id}`
//! with the instance credentials (`X-Lab-Instance-Id` +
//! `Authorization: Bearer <LAB_INSTANCE_SECRET>`), like glutony's credit
//! cache: an answer younger than [`FRESH_FOR`] is reused without asking.
//! The project's syncs are held while the answer is not `active &&
//! can_spend` (a deleted project answers `active: false`); the answer's
//! optional `reason` (`balance`, `budget`, `inactive`) only words the
//! refusal ([`Refusal`]). When the Lab
//! cannot answer, the last known answer is used, whatever its age: within
//! [`STALE_FOR`] quietly, past it with a warning. A project the Lab never
//! answered for is allowed: an unreachable Lab never holds every sync.
//! After a failed call the Lab is not asked again for [`FAILURE_BACKOFF`]
//! (any project), so a hung Lab costs one timeout per backoff, not one per
//! check.
//!
//! Only tenant ids shaped like a Lab project id (a UUID,
//! [`is_lab_project`]) are checked; any other tenant (standalone,
//! admin-chosen ids) can always spend.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::config::LabEventsConfig;
use crate::lab::{H_INSTANCE_ID, is_lab_project};
use crate::limits::LogLimiter;

/// A lookup younger than this is reused without asking the Lab.
pub const FRESH_FOR: Duration = Duration::from_secs(30);
/// Past this age, a lookup still answers when the Lab cannot, with a
/// warning.
pub const STALE_FOR: Duration = Duration::from_secs(300);
/// After a failed call, the Lab is not asked again for this long.
pub const FAILURE_BACKOFF: Duration = Duration::from_secs(10);
/// The `message` of a sync held because its project cannot spend (its
/// team's balance is used up, the project is over its monthly budget, or it
/// was deleted). A stable marker the Lab console reads, whatever the cause.
pub const OUT_OF_CREDITS: &str = "out_of_credits";

/// Why a Lab project cannot spend, for the wording of a refusal only: the
/// hold itself is the same whatever the cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The team's balance is used up (also a Lab answer without `reason`).
    Balance,
    /// The project reached its monthly budget.
    Budget,
    /// The project was deleted, or its team is inactive.
    Inactive,
}

impl Refusal {
    /// What a client is told when a start is refused.
    pub fn message(self) -> &'static str {
        match self {
            Self::Balance => {
                "this project's team has no balance left: its syncs are held and resume by \
                 themselves once the balance is topped up in the Lab console"
            }
            Self::Budget => {
                "this project is over its monthly budget: its syncs are held and resume by \
                 themselves once the budget is raised in the Lab console or the next month \
                 starts"
            }
            Self::Inactive => {
                "this project is not active in the Lab (deleted, or its team is inactive): \
                 its syncs are held"
            }
        }
    }

    /// A short label for logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Balance => "balance",
            Self::Budget => "budget",
            Self::Inactive => "inactive",
        }
    }
}

/// `GET /internal/projects/{id}`: only what the hold decision needs (the
/// contract's other fields are ignored). `active` and `can_spend` are
/// required: an answer without them is malformed, and the last known answer
/// stands. `reason` is optional and only words the refusal.
#[derive(Debug, Clone, Deserialize)]
struct ProjectLookup {
    active: bool,
    can_spend: bool,
    #[serde(default)]
    reason: Option<String>,
}

impl ProjectLookup {
    /// `None` while the project may spend. Inactive wins over any reason; a
    /// missing or unknown reason is the balance, the only cause a Lab that
    /// predates `reason` had.
    fn refusal(&self) -> Option<Refusal> {
        if self.active && self.can_spend {
            return None;
        }
        if !self.active {
            return Some(Refusal::Inactive);
        }
        Some(match self.reason.as_deref() {
            Some("budget") => Refusal::Budget,
            Some("inactive") => Refusal::Inactive,
            _ => Refusal::Balance,
        })
    }
}

#[derive(Debug, Clone, Copy)]
struct Cached {
    at: Instant,
    refusal: Option<Refusal>,
}

impl Cached {
    fn can_spend(&self) -> bool {
        self.refusal.is_none()
    }
}

pub struct CreditCache {
    lab: LabEventsConfig,
    http: reqwest::Client,
    fresh: Duration,
    stale: Duration,
    entries: Mutex<HashMap<String, Cached>>,
    last_failure: Mutex<Option<Instant>>,
    log: Mutex<LogLimiter>,
}

impl std::fmt::Debug for CreditCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreditCache")
            .field("lab", &self.lab)
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl CreditCache {
    pub fn new(lab: LabEventsConfig) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            lab,
            http,
            fresh: FRESH_FOR,
            stale: STALE_FOR,
            entries: Mutex::new(HashMap::new()),
            last_failure: Mutex::new(None),
            log: Mutex::new(LogLimiter::new(Duration::from_secs(300))),
        })
    }

    /// Other cache windows (tests, the end-to-end script).
    pub fn with_windows(mut self, fresh: Duration, stale: Duration) -> Self {
        self.fresh = fresh;
        self.stale = stale.max(fresh);
        self
    }

    fn url(&self, project: &str) -> String {
        format!("{}/internal/projects/{project}", self.lab.url)
    }

    async fn fetch(&self, project: &str) -> Result<Option<Refusal>, String> {
        let resp = self
            .http
            .get(self.url(project))
            .header(H_INSTANCE_ID, &self.lab.instance_id)
            .bearer_auth(self.lab.instance_secret.expose())
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    "timeout".to_owned()
                } else {
                    "unreachable".to_owned()
                }
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("status {}", status.as_u16()));
        }
        let lookup: ProjectLookup = resp
            .json()
            .await
            .map_err(|_| "malformed answer".to_owned())?;
        Ok(lookup.refusal())
    }

    /// Why the project `tenant` was last refused, from the last answer the
    /// Lab gave (never asks): `None` when it may spend or was never asked.
    pub fn refusal(&self, tenant: &str) -> Option<Refusal> {
        lock(&self.entries).get(tenant).and_then(|c| c.refusal)
    }

    /// May the project `tenant` keep spending? Never fails: see the module
    /// documentation for what an unreachable Lab means.
    pub async fn can_spend(&self, tenant: &str) -> bool {
        if !is_lab_project(tenant) {
            return true;
        }
        let cached = lock(&self.entries).get(tenant).copied();
        if let Some(c) = cached
            && c.at.elapsed() < self.fresh
        {
            return c.can_spend();
        }
        let backing_off = lock(&self.last_failure).is_some_and(|t| t.elapsed() < FAILURE_BACKOFF);
        let fetched = if backing_off {
            Err("backing off after a failed call".to_owned())
        } else {
            self.fetch(tenant).await
        };
        match fetched {
            Ok(refusal) => {
                *lock(&self.last_failure) = None;
                lock(&self.entries).insert(
                    tenant.to_owned(),
                    Cached {
                        at: Instant::now(),
                        refusal,
                    },
                );
                refusal.is_none()
            }
            Err(reason) => {
                if !backing_off {
                    *lock(&self.last_failure) = Some(Instant::now());
                }
                match cached {
                    Some(c) if c.at.elapsed() < self.stale => c.can_spend(),
                    Some(c) => {
                        if let Some(suppressed) = lock(&self.log).allow() {
                            tracing::warn!(
                                tenant,
                                reason,
                                suppressed,
                                age_secs = c.at.elapsed().as_secs(),
                                can_spend = c.can_spend(),
                                "the Lab cannot tell whether this project can spend; keeping \
                                 the last known answer"
                            );
                        }
                        c.can_spend()
                    }
                    None => {
                        if let Some(suppressed) = lock(&self.log).allow() {
                            tracing::warn!(
                                tenant,
                                reason,
                                suppressed,
                                "the Lab cannot tell whether this project can spend and never \
                                 did; letting its syncs run"
                            );
                        }
                        true
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use meili_connect_core::Secret;
    use serde_json::json;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const PROJECT: &str = "11111111-2222-3333-4444-555555555555";

    fn cache(server: &MockServer) -> CreditCache {
        CreditCache::new(LabEventsConfig {
            url: server.uri(),
            instance_id: "inst-1".into(),
            instance_secret: Secret::new("instance-secret"),
        })
        .unwrap()
    }

    async fn answer(server: &MockServer, body: serde_json::Value) {
        server.reset().await;
        Mock::given(method("GET"))
            .and(path(format!("/internal/projects/{PROJECT}")))
            .and(header("x-lab-instance-id", "inst-1"))
            .and(header("authorization", "Bearer instance-secret"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
    }

    /// The Lab's answer, as `GET /internal/projects/{id}` gives it.
    fn project(active: bool, can_spend: bool) -> serde_json::Value {
        json!({
            "project_id": PROJECT,
            "account_id": "99999999-8888-7777-6666-555555555555",
            "active": active,
            "can_spend": can_spend,
            "balance_micro_usd": if can_spend { 5_000_000 } else { 0 },
            "tier": "free",
            "limits": {"concurrent_jobs": 1},
            "cache_ttl": 30,
        })
    }

    #[test]
    fn only_lab_project_ids_are_checked() {
        assert!(is_lab_project(PROJECT));
        assert!(is_lab_project(&PROJECT.to_uppercase()));
        for id in [
            "team-a",
            "..",
            "11111111-2222-3333-4444-55555555555",
            "x".repeat(36).as_str(),
        ] {
            assert!(!is_lab_project(id), "{id}");
        }
    }

    #[tokio::test]
    async fn the_answer_follows_the_lab_and_is_cached_while_fresh() {
        let server = MockServer::start().await;
        answer(&server, project(true, true)).await;
        let c = cache(&server).with_windows(Duration::from_millis(200), Duration::from_secs(5));
        assert!(c.can_spend(PROJECT).await);
        answer(&server, project(true, false)).await;
        assert!(c.can_spend(PROJECT).await, "still fresh");
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(!c.can_spend(PROJECT).await, "asked again once stale");
        answer(&server, project(true, true)).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(c.can_spend(PROJECT).await);
        // A deleted project (or an inactive team) is held, whatever
        // `can_spend` says.
        answer(&server, project(false, true)).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(!c.can_spend(PROJECT).await);
        // Not a Lab project: never asked.
        server.reset().await;
        assert!(c.can_spend("team-a").await);
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_refusal_follows_the_labs_reason() {
        let server = MockServer::start().await;
        let c = cache(&server).with_windows(Duration::ZERO, Duration::from_secs(5));
        for (reason, expected) in [
            (json!("budget"), Refusal::Budget),
            (json!("balance"), Refusal::Balance),
            (json!("inactive"), Refusal::Inactive),
            // A Lab that predates `reason`, or a reason this engine does not
            // know: the balance.
            (serde_json::Value::Null, Refusal::Balance),
            (json!("quota"), Refusal::Balance),
        ] {
            let mut body = project(true, false);
            body["reason"] = reason.clone();
            answer(&server, body).await;
            assert!(!c.can_spend(PROJECT).await);
            assert_eq!(c.refusal(PROJECT), Some(expected), "{reason}");
        }
        // Inactive wins over any reason.
        let mut body = project(false, false);
        body["reason"] = json!("budget");
        answer(&server, body).await;
        assert!(!c.can_spend(PROJECT).await);
        assert_eq!(c.refusal(PROJECT), Some(Refusal::Inactive));
        // Spending again: no refusal.
        answer(&server, project(true, true)).await;
        assert!(c.can_spend(PROJECT).await);
        assert_eq!(c.refusal(PROJECT), None);
        // Never asked: nothing known.
        assert_eq!(c.refusal("99999999-2222-3333-4444-555555555555"), None);
        assert!(Refusal::Budget.message().contains("monthly budget"));
        assert!(Refusal::Balance.message().contains("balance"));
        for r in [Refusal::Balance, Refusal::Budget, Refusal::Inactive] {
            assert!(!r.message().contains("credit"), "{r:?}");
        }
    }

    #[tokio::test]
    async fn an_unreachable_lab_keeps_the_last_answer_and_never_holds_the_unknown() {
        let server = MockServer::start().await;
        answer(&server, project(true, false)).await;
        let c = cache(&server).with_windows(Duration::from_millis(50), Duration::from_millis(100));
        assert!(!c.can_spend(PROJECT).await);
        // The Lab fails: within the stale window, then past it, the last
        // known answer holds.
        server.reset().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!c.can_spend(PROJECT).await, "stale but known");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!c.can_spend(PROJECT).await, "past the stale window: kept");
        // Never answered for this one: allowed.
        let other = "99999999-2222-3333-4444-555555555555";
        assert!(c.can_spend(other).await);
        // One failed call, then the backoff: no hammering.
        let calls = server.received_requests().await.unwrap().len();
        for _ in 0..5 {
            c.can_spend(other).await;
        }
        assert_eq!(server.received_requests().await.unwrap().len(), calls);
    }

    #[tokio::test]
    async fn an_answer_without_active_and_can_spend_keeps_the_last_one() {
        let server = MockServer::start().await;
        answer(&server, project(true, false)).await;
        let c = cache(&server).with_windows(Duration::ZERO, Duration::from_secs(5));
        assert!(!c.can_spend(PROJECT).await);
        // The pre-projects answer shape: malformed now.
        answer(&server, json!({"active": true, "credits": {"balance": 12}})).await;
        assert!(!c.can_spend(PROJECT).await, "the last known answer stands");
        assert_eq!(server.received_requests().await.unwrap().len(), 1, "asked");
    }

    #[tokio::test]
    async fn a_dead_lab_lets_everything_run() {
        let c = CreditCache::new(LabEventsConfig {
            url: "http://127.0.0.1:9".into(),
            instance_id: "i".into(),
            instance_secret: Secret::new("s"),
        })
        .unwrap();
        assert!(c.can_spend(PROJECT).await);
    }
}
