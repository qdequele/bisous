//! HTTP handlers. Every route but `/health` takes a [`Scope`] and only ever
//! sees the syncs of that scope: a sync of another tenant is a 404, on
//! every route.

use std::sync::Arc;

use axum::Json;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Days, NaiveDate, Utc};
use meili_connect_core::{
    CheckReport, CheckStatus, MeiliDestination, Source, SourceFactory, SourceSpec, StreamMapping,
    SyncPhase, SyncSpec,
};
use meili_connect_store::{DeadLetterPage, Lane, StoredSync, SyncRow};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::auth::{Principal, Scope};
use crate::error::{ApiError, source_error};
use crate::external_id::Refusal;
use crate::guard::{VetError, coarse_source_error, vet_destination, vet_source};
use crate::redact::{
    REDACTED, check_placeholders, contains_redacted, redact_spec, restore_redacted,
};
use crate::state::AppState;

type ApiResult<T> = Result<T, ApiError>;

/// Id used to build a source for `check` and `discover`; nothing is
/// created on the origin under it.
const PROBE_ID: &str = "preflight";

const MAX_NAME_LEN: usize = 200;
const MAX_PROGRESS_DAYS: u64 = 366;

fn body(input: Result<Json<Value>, JsonRejection>) -> ApiResult<Value> {
    input.map(|Json(v)| v).map_err(ApiError::from)
}

// ---------------------------------------------------------------- health

pub async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

// ---------------------------------------------------------------- sources

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeRequest {
    pub source: SourceSpec,
    #[serde(default)]
    pub streams: Vec<StreamMapping>,
}

fn probe_request(input: Result<Json<Value>, JsonRejection>) -> ApiResult<ProbeRequest> {
    let value = body(input)?;
    if let Some(path) = contains_redacted(&value) {
        return Err(ApiError::invalid(format!(
            "`{path}` is \"{REDACTED}\": send the real value"
        )));
    }
    serde_json::from_value(value).map_err(|e| ApiError::invalid(e.to_string()))
}

/// Builds the source (its config errors are the connector's own words),
/// then vets its endpoints against the host policy.
async fn probe_source(
    state: &AppState,
    req: &ProbeRequest,
    scope: &Scope,
) -> ApiResult<Box<dyn Source>> {
    let coarse = coarse(scope);
    let tenant = scope.tenant.as_deref();
    refuse_ambient(state, tenant.is_some(), &req.source)?;
    let mut source = req.source.clone();
    take_external_id(state, tenant, &mut source)?;
    let sources = state.sources(coarse, tenant);
    state
        .registry
        .build(PROBE_ID, &source, &req.streams)
        .map_err(|e| source_error(&e))?;
    vet(state, &source, coarse).await?;
    sources
        .build_vetted(PROBE_ID, &source, &req.streams)
        .map_err(|e| source_error(&e))
}

/// On a hosted server, a tenant's DynamoDB role is assumed with the
/// external ID this server derives for it (`crate::external_id`): refuse
/// another one, drop the tenant's own (it is put back at every build).
fn take_external_id(
    state: &AppState,
    tenant: Option<&str>,
    source: &mut SourceSpec,
) -> ApiResult<()> {
    let Some(binding) = state.external_id_binding(tenant) else {
        return Ok(());
    };
    crate::external_id::take_requested(source, &binding).map_err(|refusal| match refusal {
        Refusal::Mismatch { .. } => ApiError::external_id_not_allowed(),
        Refusal::Unavailable => ApiError::external_id_unavailable(),
    })
}

/// Every endpoint of the source passes the host policy.
async fn vet(state: &AppState, source: &SourceSpec, coarse: bool) -> ApiResult<()> {
    match vet_source(&*state.registry, &state.policy, source).await {
        Ok(_) => Ok(()),
        Err(VetError::Policy(e)) => Err(ApiError::host_not_allowed(e.to_string())),
        Err(VetError::Source(e)) if coarse => Err(source_error(&coarse_source_error(e))),
        Err(VetError::Source(e)) => Err(source_error(&e)),
    }
}

/// On a hosted server, a tenant's source may not use the server's own
/// identity, files or environment (`crate::ambient`).
fn refuse_ambient(state: &AppState, tenant_owned: bool, source: &SourceSpec) -> ApiResult<()> {
    if state.hosted
        && tenant_owned
        && let Some(why) = crate::ambient::ambient_identity(source)
    {
        return Err(ApiError::ambient_credentials(why));
    }
    Ok(())
}

/// Lab callers get coarse source and sink errors.
fn coarse(scope: &Scope) -> bool {
    scope.principal == Principal::Lab
}

/// Run a change to a sync to completion even if the request goes away (a
/// client hanging up, the request timeout): a mutation half done would
/// leave the sync between two states.
async fn detached<T: Send + 'static>(
    op: impl Future<Output = ApiResult<T>> + Send + 'static,
) -> ApiResult<T> {
    tokio::spawn(op)
        .await
        .map_err(|_| ApiError::internal("the operation ended abnormally"))?
}

fn probe_timeout(state: &AppState) -> ApiError {
    ApiError::new(
        StatusCode::GATEWAY_TIMEOUT,
        "source_timeout",
        format!(
            "the source did not answer within {} s",
            state.probe_timeout.as_secs()
        ),
    )
}

pub async fn check_source(
    State(state): State<AppState>,
    scope: Scope,
    input: Result<Json<Value>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    let req = probe_request(input)?;
    let _slot = state.probes.try_acquire(scope.tenant())?;
    let report = tokio::time::timeout(state.probe_timeout, async {
        let mut source = probe_source(&state, &req, &scope).await?;
        source.check().await.map_err(|e| source_error(&e))
    })
    .await
    .map_err(|_| probe_timeout(&state))??;
    Ok(Json(json!({
        "passed": report.passed(),
        "items": report.items,
    })))
}

/// The pre-flight checks of a saved sync, as the sync runs: its stored
/// source (secrets included), its mappings and its own id, so the names
/// derived from it (a Postgres slot, a managed publication) are the sync's.
/// What a sync held on its source is refused for shows here.
pub async fn check_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let SyncRow::Readable(stored) = owned(&state, &scope, &id).await? else {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "sync_unreadable",
            UNREADABLE,
        ));
    };
    let _slot = state.probes.try_acquire(scope.tenant())?;
    let spec = &stored.spec;
    let report = tokio::time::timeout(state.probe_timeout, async {
        // Unvetted: `check` vets the endpoints before it connects.
        let mut source = state
            .manager
            .guarded_sources(spec)
            .build(&spec.id, &spec.source, &spec.streams)
            .map_err(|e| source_error(&e))?;
        source.check().await.map_err(|e| source_error(&e))
    })
    .await
    .map_err(|_| probe_timeout(&state))??;
    let dropped = state
        .state_store()
        .load(&id)
        .await?
        .map(|s| s.dropped)
        .unwrap_or_default();
    let report = flag_dropped(report, &dropped);
    Ok(Json(json!({
        "passed": report.passed(),
        "items": report.items,
    })))
}

/// The failed lines of a saved sync's check about a collection the sync
/// found dropped (`SyncState::dropped`): warnings, since the sync streams
/// the others. A line is about a collection when its name ends with it, as
/// the connectors name them (`table public.items`), or with its unqualified
/// form for a collection mapped without its schema.
pub(crate) fn flag_dropped(mut report: CheckReport, dropped: &[String]) -> CheckReport {
    for item in &mut report.items {
        if item.status != CheckStatus::Failed {
            continue;
        }
        let Some(collection) = dropped.iter().find(|c| {
            item.name.ends_with(&format!(" {c}")) || item.name.ends_with(&format!(".{c}"))
        }) else {
            continue;
        };
        item.status = CheckStatus::Warning;
        item.message = format!(
            "dropped at the origin: the sync streams the others and keeps the index of \
             {collection} as it is, with the documents it had. Remove it from the sync"
        );
    }
    report
}

pub async fn discover_source(
    State(state): State<AppState>,
    scope: Scope,
    input: Result<Json<Value>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    let req = probe_request(input)?;
    let _slot = state.probes.try_acquire(scope.tenant())?;
    let collections = tokio::time::timeout(state.probe_timeout, async {
        let mut source = probe_source(&state, &req, &scope).await?;
        source.discover().await.map_err(|e| source_error(&e))
    })
    .await
    .map_err(|_| probe_timeout(&state))??;
    Ok(Json(json!({ "collections": collections })))
}

/// What the origin of a saved sync can sync, listed with its stored source
/// (secrets included, nothing to send again): the tables, collections or
/// topics the sync could map, mapped or not. Creates and stores nothing.
pub async fn discover_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let SyncRow::Readable(stored) = owned(&state, &scope, &id).await? else {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "sync_unreadable",
            UNREADABLE,
        ));
    };
    let _slot = state.probes.try_acquire(scope.tenant())?;
    let spec = &stored.spec;
    let collections = tokio::time::timeout(state.probe_timeout, async {
        // Unvetted: `discover` vets the endpoints before it connects.
        let mut source = state
            .manager
            .guarded_sources(spec)
            .build(&spec.id, &spec.source, &spec.streams)
            .map_err(|e| source_error(&e))?;
        source.discover().await.map_err(|e| source_error(&e))
    })
    .await
    .map_err(|_| probe_timeout(&state))??;
    Ok(Json(json!({ "collections": collections })))
}

/// What a tenant puts in its DynamoDB role's trust policy: the external ID
/// this server assumes the role with for it, and the server's principal.
pub async fn dynamodb_trust(State(state): State<AppState>, scope: Scope) -> ApiResult<Json<Value>> {
    let Some(binding) = state.external_id_binding(scope.tenant.as_deref()) else {
        return Err(ApiError::invalid(
            "the external ID is chosen by this server only for a tenant's syncs on a hosted \
             server: here, choose your own `external_id`",
        ));
    };
    let ids = binding.ids.ok_or_else(ApiError::external_id_unavailable)?;
    let external_id = ids.for_tenant(&binding.tenant);
    let principal = state.aws_principal.get().await;
    Ok(Json(json!({
        "external_id": external_id,
        "principal": principal,
        "trust_policy": crate::external_id::trust_policy(principal.as_deref(), &external_id),
        "note": principal.is_none().then_some(crate::external_id::PRINCIPAL_UNKNOWN),
    })))
}

/// Where this server's connections come from: the addresses a database's
/// network allow-list (security group, authorized networks, firewall
/// rules) must admit. Empty when the operator has not published them.
pub async fn network(State(state): State<AppState>, _scope: Scope) -> Json<Value> {
    Json(json!({ "egress_ips": &*state.egress_ips }))
}

// ---------------------------------------------------------------- syncs

/// The writable part of a sync. `id`, `tenant`, `created_at` and
/// `updated_at` are accepted (so a `GET` body can be sent back as is) and
/// ignored.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncInput {
    name: String,
    source: SourceSpec,
    destination: MeiliDestination,
    streams: Vec<StreamMapping>,
    #[serde(default = "default_guard")]
    mass_delete_guard: Option<f64>,
    #[serde(default, rename = "id")]
    _id: Option<Value>,
    #[serde(default, rename = "tenant")]
    _tenant: Option<Value>,
    #[serde(default, rename = "created_at")]
    _created_at: Option<Value>,
    #[serde(default, rename = "updated_at")]
    _updated_at: Option<Value>,
}

fn default_guard() -> Option<f64> {
    Some(0.5)
}

impl SyncInput {
    fn into_spec(self, id: String, tenant: Option<String>) -> SyncSpec {
        SyncSpec {
            id,
            tenant,
            name: self.name.trim().to_owned(),
            source: self.source,
            destination: self.destination,
            streams: self.streams,
            mass_delete_guard: self.mass_delete_guard,
        }
    }
}

/// `SyncSpec::validate` plus what the server needs: a name, a
/// Meilisearch URL, a source config its connector accepts, and a source and
/// a destination the host policy allows (resolved now, so a refusal is
/// immediate; vetted again on every start). A tenant's DynamoDB
/// `external_id` is checked and dropped (`crate::external_id`).
async fn validate(state: &AppState, spec: &mut SyncSpec, coarse: bool) -> ApiResult<()> {
    if spec.name.is_empty() || spec.name.len() > MAX_NAME_LEN {
        return Err(ApiError::invalid(format!(
            "name must be 1 to {MAX_NAME_LEN} characters"
        )));
    }
    spec.validate().map_err(ApiError::invalid)?;
    let url = spec.destination.url.trim();
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(ApiError::invalid("destination.url must be an http(s) URL"));
    }
    // Before the sink is built: it refuses a literal address of its own,
    // with a less precise error.
    vet_destination(&state.policy, url)
        .await
        .map_err(ApiError::host_not_allowed)?;
    refuse_ambient(state, spec.tenant.is_some(), &spec.source)?;
    take_external_id(state, spec.tenant.as_deref(), &mut spec.source)?;
    validate_shape(state, spec)?;
    vet(state, &spec.source, coarse).await
}

/// The sink and the source accept their config.
fn validate_shape(state: &AppState, spec: &SyncSpec) -> ApiResult<()> {
    (state.sinks)(&spec.destination).map_err(|e| ApiError::invalid(e.to_string()))?;
    // Builds the source without connecting: the connector checks its
    // config shape and the mappings.
    state
        .registry
        .build(&spec.id, &spec.source, &spec.streams)
        .map_err(|e| source_error(&e))?;
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct SyncView {
    #[serde(flatten)]
    spec: Value,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

/// The only way a spec leaves the server: with every secret redacted.
pub fn view(stored: &StoredSync) -> ApiResult<SyncView> {
    let mut spec = serde_json::to_value(&stored.spec)
        .map_err(|_| ApiError::internal("cannot serialize the sync"))?;
    redact_spec(&mut spec);
    Ok(SyncView {
        spec,
        created_at: stored.created_at,
        updated_at: stored.updated_at,
    })
}

/// What the API shows of a row: the redacted spec, or, for a row whose spec
/// cannot be read, its id, name and kind flagged `unreadable`.
fn row_view(row: &SyncRow) -> ApiResult<Value> {
    match row {
        SyncRow::Readable(stored) => serde_json::to_value(view(stored)?)
            .map_err(|_| ApiError::internal("cannot serialize the sync")),
        SyncRow::Unreadable(u) => Ok(json!({
            "id": u.id,
            "tenant": u.tenant,
            "name": u.name,
            "source": { "kind": u.kind },
            "unreadable": true,
            "error": UNREADABLE,
            "created_at": u.created_at,
            "updated_at": u.updated_at,
        })),
    }
}

/// Fixed text for an unreadable row: the cause is in the server log.
pub const UNREADABLE: &str = "the stored spec of this sync cannot be read (another \
     CONNECT_SECRET_KEY, or a damaged row); it can only be deleted, with ?force=true";

/// The sync exists in the caller's scope (readable or not).
async fn owned(state: &AppState, scope: &Scope, id: &str) -> ApiResult<SyncRow> {
    state
        .repo()
        .get_sync(scope.tenant(), id)
        .await?
        .ok_or_else(|| ApiError::sync_not_found(id))
}

pub async fn create_sync(
    State(state): State<AppState>,
    scope: Scope,
    input: Result<Json<Value>, JsonRejection>,
) -> ApiResult<Response> {
    let value = body(input)?;
    if let Some(path) = contains_redacted(&value) {
        return Err(ApiError::invalid(format!(
            "`{path}` is \"{REDACTED}\": send the real value"
        )));
    }
    let input: SyncInput =
        serde_json::from_value(value).map_err(|e| ApiError::invalid(e.to_string()))?;
    let id = uuid::Uuid::now_v7().to_string();
    let mut spec = input.into_spec(id, scope.tenant.clone());
    validate(&state, &mut spec, coarse(&scope)).await?;
    let manager = Arc::clone(&state.manager);
    let stored = detached(async move { manager.create(spec).await }).await?;
    tracing::info!(sync_id = %stored.spec.id, tenant = ?scope.tenant(), "sync created");
    Ok((StatusCode::CREATED, Json(view(&stored)?)).into_response())
}

pub async fn list_syncs(State(state): State<AppState>, scope: Scope) -> ApiResult<Json<Value>> {
    let syncs = state.repo().list_syncs(scope.tenant()).await?;
    let views = syncs.iter().map(row_view).collect::<ApiResult<Vec<_>>>()?;
    Ok(Json(json!({ "syncs": views })))
}

pub async fn get_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    Ok(Json(row_view(&owned(&state, &scope, &id).await?)?))
}

pub async fn update_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
    query: Result<Query<ForceQuery>, QueryRejection>,
    input: Result<Json<Value>, JsonRejection>,
) -> ApiResult<Json<SyncView>> {
    let Query(query) = query?;
    let mut value = body(input)?;
    let coarse = coarse(&scope);
    let tenant = scope.tenant.clone();
    let stored = detached(async move {
        // Everything that depends on the stored spec runs inside the sync's
        // lock, on the row read there.
        let prepare = async |current: &StoredSync| -> ApiResult<SyncSpec> {
            let stored_json = serde_json::to_value(&current.spec)
                .map_err(|_| ApiError::internal("cannot serialize the sync"))?;
            check_placeholders(&value, &stored_json).map_err(ApiError::secret_required)?;
            restore_redacted(&mut value, &stored_json).map_err(ApiError::invalid)?;
            let input: SyncInput = serde_json::from_value(std::mem::take(&mut value))
                .map_err(|e| ApiError::invalid(e.to_string()))?;
            let mut spec = input.into_spec(current.spec.id.clone(), current.spec.tenant.clone());
            validate(&state, &mut spec, coarse).await?;
            Ok(spec)
        };
        state
            .manager
            .update(tenant.as_deref(), &id, query.force, prepare)
            .await
    })
    .await?;
    Ok(Json(view(&stored)?))
}

/// `?force=true`: go on when the origin cannot be cleaned up.
#[derive(Debug, Deserialize)]
pub struct ForceQuery {
    #[serde(default)]
    force: bool,
}

pub async fn delete_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
    query: Result<Query<ForceQuery>, QueryRejection>,
) -> ApiResult<StatusCode> {
    let Query(query) = query?;
    let manager = Arc::clone(&state.manager);
    let tenant = scope.tenant.clone();
    detached(async move { manager.delete(tenant.as_deref(), &id, query.force).await }).await?;
    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------- actions

pub async fn pause_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (manager, tenant, sync) = (Arc::clone(&state.manager), scope.tenant.clone(), id.clone());
    detached(async move { manager.pause(tenant.as_deref(), &sync).await }).await?;
    status_json(&state, &scope, &id).await.map(Json)
}

pub async fn resume_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (manager, tenant, sync) = (Arc::clone(&state.manager), scope.tenant.clone(), id.clone());
    detached(async move { manager.resume(tenant.as_deref(), &sync).await }).await?;
    status_json(&state, &scope, &id).await.map(Json)
}

pub async fn resync_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (manager, tenant, sync) = (Arc::clone(&state.manager), scope.tenant.clone(), id.clone());
    detached(async move { manager.resync(tenant.as_deref(), &sync).await }).await?;
    status_json(&state, &scope, &id).await.map(Json)
}

pub async fn release_sync(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (manager, tenant, sync) = (Arc::clone(&state.manager), scope.tenant.clone(), id.clone());
    detached(async move { manager.release(tenant.as_deref(), &sync).await }).await?;
    status_json(&state, &scope, &id).await.map(Json)
}

// ---------------------------------------------------------------- status

async fn status_json(state: &AppState, scope: &Scope, id: &str) -> ApiResult<Value> {
    let saved = state.state_store().load(id).await?;
    let live = state.manager.status(id).await?;
    let first_day = NaiveDate::from_ymd_opt(2000, 1, 1).unwrap_or_default();
    let today = Utc::now().date_naive();
    let days = state
        .repo()
        .progress(scope.tenant(), id, first_day, today)
        .await?;
    let (mut written, mut deleted, mut rejected, mut dropped) = (0u64, 0u64, 0u64, 0u64);
    let mut units = meili_connect_core::Usage::default();
    let dead_letters = state.repo().count_dead_letters(scope.tenant(), id).await?;
    let discovery = state.repo().discovery(id).await?;
    let lag = live.as_ref().and_then(|s| s.lag);
    let lag_warning = state
        .lag_guard
        .warning(lag.as_ref(), live.as_ref().and_then(|s| s.since_checkpoint));
    for d in &days {
        written = written.saturating_add(d.written);
        deleted = deleted.saturating_add(d.deleted);
        rejected = rejected.saturating_add(d.rejected);
        dropped = dropped.saturating_add(d.dead_letters_dropped);
        units.add(&d.usage);
    }
    let phase = saved.as_ref().map_or(SyncPhase::Pending, |s| s.phase);
    let message = saved.as_ref().and_then(|s| s.message.as_deref());
    Ok(json!({
        "sync_id": id,
        "phase": phase,
        "message": message,
        // The stable code of `message` while the sync is stopped (the
        // `reason` of `sync.state_changed`).
        "reason": crate::reason::for_phase(phase, message).map(crate::reason::Reason::code),
        "has_checkpoint": saved.as_ref().is_some_and(|s| s.checkpoint.is_some()),
        "resyncing": saved.as_ref().is_some_and(|s| s.resyncing),
        // Mapped collections gone from the origin (a dropped table): the
        // sync streams the others and keeps their indexes as they are.
        "dropped_collections": saved.as_ref().map(|s| s.dropped.clone()).unwrap_or_default(),
        // Streams added or changed by an update, waiting for their copy or
        // being copied: the others keep their position.
        "backfilling_collections": saved.as_ref().map(|s| s.backfill.clone()).unwrap_or_default(),
        // Collections created at the origin since the sync first looked,
        // that it could sync and does not (`crate::sync_discovery`).
        "discovered_collections": crate::sync_discovery::status_json(discovery.as_ref()),
        "updated_at": saved.as_ref().map(|s| s.updated_at),
        "running": live.as_ref().is_some_and(|s| s.running),
        "consecutive_failures": live.as_ref().map_or(0, |s| s.consecutive_failures),
        "last_error": live.as_ref().and_then(|s| s.last_error.clone()),
        "progress": { "written": written, "deleted": deleted, "rejected": rejected },
        // The metered units since the sync was created.
        "documents": {
            "documents_streamed": units.documents_streamed,
            "documents_snapshot": units.documents_snapshot,
            "documents_resync": units.documents_resync,
        },
        "bytes": units.bytes,
        "sync_seconds": units.sync_seconds,
        // How far behind the origin, while streaming and when the source
        // can tell.
        "lag": lag,
        "lag_warning": lag_warning,
        "dead_letters": dead_letters,
        // Rejected documents not kept as dead letters: the sync reached
        // DEAD_LETTERS_MAX_PER_SYNC. Clear the dead letters to keep more.
        "dead_letters_overflow": dropped,
    }))
}

pub async fn sync_status(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    owned(&state, &scope, &id).await?;
    status_json(&state, &scope, &id).await.map(Json)
}

#[derive(Debug, Deserialize)]
pub struct ProgressQuery {
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
}

pub async fn sync_progress(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
    query: Result<Query<ProgressQuery>, QueryRejection>,
) -> ApiResult<Json<Value>> {
    let Query(q) = query?;
    owned(&state, &scope, &id).await?;
    let to = q.to.unwrap_or_else(|| Utc::now().date_naive());
    let from = match q.from {
        Some(f) => f,
        None => to.checked_sub_days(Days::new(29)).unwrap_or(to),
    };
    if from > to {
        return Err(ApiError::invalid("`from` is after `to`"));
    }
    if (to - from).num_days() >= MAX_PROGRESS_DAYS as i64 {
        return Err(ApiError::invalid(format!(
            "the range spans more than {MAX_PROGRESS_DAYS} days"
        )));
    }
    let days = state.repo().progress(scope.tenant(), &id, from, to).await?;
    Ok(Json(json!({ "from": from, "to": to, "days": days })))
}

#[derive(Debug, Deserialize)]
pub struct DeadLetterQuery {
    after: Option<i64>,
    limit: Option<u32>,
}

pub async fn list_dead_letters(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
    query: Result<Query<DeadLetterQuery>, QueryRejection>,
) -> ApiResult<Json<Value>> {
    let Query(q) = query?;
    owned(&state, &scope, &id).await?;
    let limit = q.limit.unwrap_or(100).clamp(1, 1000);
    let letters = state
        .repo()
        .list_dead_letters(
            scope.tenant(),
            &id,
            DeadLetterPage {
                after: q.after,
                limit,
            },
        )
        .await?;
    let next_after = (letters.len() as u32 == limit)
        .then(|| letters.last().map(|l| l.id))
        .flatten();
    let items: Vec<Value> = letters
        .into_iter()
        .map(|l| {
            json!({
                "id": l.id,
                "index": l.letter.index,
                "document_id": l.letter.document_id,
                "payload": l.letter.payload,
                "reason": l.letter.reason,
                "created_at": l.letter.created_at,
            })
        })
        .collect();
    Ok(Json(json!({ "items": items, "next_after": next_after })))
}

pub async fn clear_dead_letters(
    State(state): State<AppState>,
    scope: Scope,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    owned(&state, &scope, &id).await?;
    let deleted = state.repo().clear_dead_letters(scope.tenant(), &id).await?;
    Ok(Json(json!({ "deleted": deleted })))
}

// ---------------------------------------------------------------- usage

#[derive(Debug, Deserialize)]
pub struct UsageQuery {
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
    group_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GroupBy {
    Day,
    Sync,
}

fn units_json(u: &meili_connect_core::Usage) -> Value {
    json!({
        "documents_streamed": u.documents_streamed,
        "documents_snapshot": u.documents_snapshot,
        "documents_resync": u.documents_resync,
        "bytes": u.bytes,
        "sync_seconds": u.sync_seconds,
    })
}

/// `GET /usage?from=&to=&group_by=day|sync`: the caller's usage per UTC day
/// or per sync, with totals. From the Tinybird pipe when configured (the
/// state database when it cannot answer), else from the state database's
/// progress table; the same shape either way. Days and syncs without usage
/// are absent.
pub async fn usage(
    State(state): State<AppState>,
    scope: Scope,
    query: Result<Query<UsageQuery>, QueryRejection>,
) -> ApiResult<Json<Value>> {
    let Query(q) = query?;
    let group_by = match q.group_by.as_deref() {
        None | Some("day") => GroupBy::Day,
        Some("sync") => GroupBy::Sync,
        Some(_) => return Err(ApiError::invalid("`group_by` must be `day` or `sync`")),
    };
    let to = q.to.unwrap_or_else(|| Utc::now().date_naive());
    let from = match q.from {
        Some(f) => f,
        None => to.checked_sub_days(Days::new(29)).unwrap_or(to),
    };
    if from > to {
        return Err(ApiError::invalid("`from` is after `to`"));
    }
    if (to - from).num_days() >= MAX_PROGRESS_DAYS as i64 {
        return Err(ApiError::invalid(format!(
            "the range spans more than {MAX_PROGRESS_DAYS} days"
        )));
    }

    // (day, sync, units) rows from Tinybird or the state database.
    let mut source = "state";
    let mut rows: Option<Vec<(NaiveDate, String, meili_connect_core::Usage)>> = None;
    if let Some(reader) = &state.usage_reader {
        match reader.usage(scope.tenant().unwrap_or(""), from, to).await {
            Ok(found) => {
                source = "tinybird";
                rows = Some(
                    found
                        .into_iter()
                        .map(|r| (r.day, r.sync_id, r.usage))
                        .collect(),
                );
            }
            Err(reason) => {
                tracing::warn!(
                    reason,
                    "Tinybird cannot answer GET /usage; reading the state database"
                );
            }
        }
    }
    let rows = match rows {
        Some(mut rows) => {
            // Tinybird has what was sent; the usage not sent yet (an idle
            // sync's seconds wait up to USAGE_IDLE_FLUSH_SECS) counts today.
            let today = Utc::now().date_naive();
            if (from..=to).contains(&today) {
                for p in state.backend.pending_usage(Lane::Tinybird).await? {
                    if p.tenant.as_deref() == scope.tenant() {
                        rows.push((today, p.sync_id, p.usage));
                    }
                }
            }
            rows
        }
        None => state
            .backend
            .usage(scope.tenant(), from, to)
            .await?
            .into_iter()
            .map(|r| (r.day, r.sync_id, r.usage))
            .collect(),
    };

    let mut totals = meili_connect_core::Usage::default();
    let mut grouped: std::collections::BTreeMap<String, meili_connect_core::Usage> =
        std::collections::BTreeMap::new();
    for (day, sync_id, units) in &rows {
        totals.add(units);
        let key = match group_by {
            GroupBy::Day => day.to_string(),
            GroupBy::Sync => sync_id.clone(),
        };
        grouped.entry(key).or_default().add(units);
    }
    let names: std::collections::HashMap<String, String> = match group_by {
        GroupBy::Sync => state
            .repo()
            .list_syncs(scope.tenant())
            .await?
            .into_iter()
            .map(|row| match row {
                SyncRow::Readable(s) => (s.spec.id, s.spec.name),
                SyncRow::Unreadable(u) => (u.id, u.name),
            })
            .collect(),
        GroupBy::Day => Default::default(),
    };
    let out: Vec<Value> = grouped
        .iter()
        .filter(|(_, u)| !u.is_zero())
        .map(|(key, u)| match group_by {
            GroupBy::Day => json!({ "day": key, "units": units_json(u) }),
            GroupBy::Sync => json!({
                "sync_id": key,
                // Absent for a sync deleted since.
                "name": names.get(key),
                "units": units_json(u),
            }),
        })
        .collect();
    Ok(Json(json!({
        "from": from,
        "to": to,
        "group_by": match group_by { GroupBy::Day => "day", GroupBy::Sync => "sync" },
        "source": source,
        "rows": out,
        "totals": units_json(&totals),
    })))
}

/// Unknown routes answer with the standard error body.
pub async fn fallback() -> ApiError {
    ApiError::not_found("no such route")
}
