use super::deployment::{unavailable, SessionDeployment};
use super::json::{decode, invalid_fields, SessionJson};
use super::{admission, response::session_error};
use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use platform_contracts_sandbox::ProviderKind;
use platform_sandbox::{quota::InstanceManager, ProviderInstanceLedger};
use serde::Deserialize;
use serde_json::Value;
use session_contract::{
    SessionCancelRequest, SessionCheckpointDeleteRequest, SessionCheckpointRequest,
    SessionCloseRequest, SessionDetachRequest, SessionEvent, SessionExecRequest,
    SessionFileReadRequest, SessionFileWriteRequest, SessionForkRequest, SessionHeartbeatRequest,
    SessionInteractionRequest, SessionLoadRequest, SessionTurnRequest, SessionWireError,
};
use session_core::{
    project_session_error, SecurityContext, SessionApplication, SessionDomainError,
};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Mutex};
use tokio_stream::wrappers::ReceiverStream;

const DEFAULT_STREAM_ENTRY_TTL: Duration = Duration::from_secs(30);
const STREAM_SWEEP_INTERVAL: Duration = Duration::from_secs(10);
/// Cap on `GET /api/v1/sessions` — v1 has no real pagination
/// (`session/docs/tenancy_design.md` §4 addendum): callers get the most-recent N
/// active sessions, full stop.
const DEFAULT_SESSION_LIST_LIMIT: usize = 100;
const DEFAULT_CHECKPOINT_LIST_LIMIT: usize = 100;
const MAX_CHECKPOINT_LIST_LIMIT: usize = 200;

#[derive(Debug, Deserialize)]
struct CheckpointListQuery {
    limit: Option<usize>,
    offset: Option<usize>,
}

impl CheckpointListQuery {
    fn validated_limit(&self) -> Result<usize, SessionWireError> {
        let limit = self.limit.unwrap_or(DEFAULT_CHECKPOINT_LIST_LIMIT);
        if !(1..=MAX_CHECKPOINT_LIST_LIMIT).contains(&limit) {
            return Err(SessionWireError::InvalidRequest {
                message: format!(
                    "Field 'limit' must be between 1 and {MAX_CHECKPOINT_LIST_LIMIT}."
                ),
            });
        }
        Ok(limit)
    }
}

/// One pending stream: the receiving half of a turn's forwarded eventx w
/// channel, plus when it was registered (for TTL expiry).
struct StreamEntry {
    receiver: mpsc::Receiver<SessionEvent>,
    registered_at: Instant,
}

#[derive(Clone)]
pub struct SessionHttpState {
    application: SessionApplication,
    deployment: Arc<SessionDeployment>,
    provider_ledger: Option<Arc<dyn ProviderInstanceLedger>>,
    stream_entry_ttl: Duration,
    streams: Arc<Mutex<HashMap<String, HashMap<String, StreamEntry>>>>,
    pub(super) hosted_runs: Option<Arc<crate::run_entry::SessionRunApplication>>,
    pub(super) mcp_origin: Option<String>,
}

impl SessionHttpState {
    pub fn new(application: SessionApplication) -> Result<Self, String> {
        let deployment = Arc::new(SessionDeployment::from_env()?);
        let (turn_timeout, interaction_timeout) = deployment.turn_timeouts();
        Ok(Self::with_deployment(
            application
                .with_turn_timeouts(turn_timeout, interaction_timeout)
                .with_startup_timeout(deployment.limits().startup),
            deployment,
        ))
    }

    pub fn with_deployment(
        application: SessionApplication,
        deployment: Arc<SessionDeployment>,
    ) -> Self {
        Self {
            application,
            deployment,
            provider_ledger: None,
            stream_entry_ttl: DEFAULT_STREAM_ENTRY_TTL,
            streams: Arc::new(Mutex::new(HashMap::new())),
            hosted_runs: None,
            mcp_origin: None,
        }
    }

    #[cfg(test)]
    pub(super) fn for_test(application: SessionApplication) -> Self {
        Self::with_deployment(application, Arc::new(SessionDeployment::for_test()))
    }

    /// Configure how long an unclaimed turn event stream is retained.
    /// The default is 30 seconds; the sweeper checks every 10 seconds.
    pub fn application(&self) -> &SessionApplication {
        &self.application
    }

    pub(super) fn limits(&self) -> crate::limits::SessionLimits {
        self.deployment.limits()
    }

    pub(super) fn deployment_error(&self) -> Option<&str> {
        self.deployment.model_configuration_error()
    }

    pub fn with_stream_entry_ttl(mut self, ttl: Duration) -> Self {
        assert!(!ttl.is_zero(), "stream entry TTL must be positive");
        self.stream_entry_ttl = ttl;
        self
    }

    pub fn with_provider_ledger(mut self, ledger: Arc<dyn ProviderInstanceLedger>) -> Self {
        self.provider_ledger = Some(ledger);
        self
    }

    pub fn with_hosted_runs(
        mut self,
        app: Arc<crate::run_entry::SessionRunApplication>,
        mcp_origin: Option<String>,
    ) -> Self {
        self.hosted_runs = Some(app);
        self.mcp_origin = mcp_origin;
        self
    }

    pub fn spawn_stream_sweeper(&self) -> tokio::task::JoinHandle<()> {
        let streams = Arc::clone(&self.streams);
        let ttl = self.stream_entry_ttl;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(STREAM_SWEEP_INTERVAL);
            loop {
                ticker.tick().await;
                sweep_expired_streams(&streams, ttl).await;
            }
        })
    }
}

async fn register_stream(
    streams: &Mutex<HashMap<String, HashMap<String, StreamEntry>>>,
    runtime_id: &str,
    turn_id: &str,
    events: mpsc::Receiver<SessionEvent>,
) {
    streams
        .lock()
        .await
        .entry(runtime_id.into())
        .or_default()
        .insert(
            turn_id.into(),
            StreamEntry {
                receiver: events,
                registered_at: Instant::now(),
            },
        );
}

/// One sweep pass: drops every stream entry whose SSE consumer has not
/// attached within the configured `ttl` of `submit_turn` registering it.
/// Split out from [`SessionHttpState::spawn_stream_sweeper`] so a test can
/// drive exactly one pass synchronously (mirrors
/// `session_core::orphan_reaper::sweep_once`).
async fn sweep_expired_streams(
    streams: &Mutex<HashMap<String, HashMap<String, StreamEntry>>>,
    ttl: Duration,
) {
    let mut streams = streams.lock().await;
    let mut expired = 0usize;
    streams.retain(|_runtime_id, turns| {
        let before = turns.len();
        turns.retain(|_turn_id, entry| entry.registered_at.elapsed() < ttl);
        expired += before - turns.len();
        !turns.is_empty()
    });
    if expired > 0 {
        tracing::debug!(
            expired,
            ttl_secs = ttl.as_secs(),
            "stream sweeper expired unclaimed turn event streams"
        );
    }
}

pub fn session_router(state: Arc<SessionHttpState>) -> Router {
    Router::new()
        .route("/api/v1/sessions/open", post(open_session))
        .route("/api/v1/sessions/exec", post(exec_session))
        .route("/api/v1/sessions/files/read", post(read_session_file))
        .route("/api/v1/sessions/files/write", post(write_session_file))
        .route("/api/v1/sessions/turns", post(submit_turn))
        .route("/api/v1/sessions/interactions", post(answer_interaction))
        .route("/api/v1/sessions/close", post(close_session))
        .route("/api/v1/sessions/detach", post(detach_session))
        .route("/api/v1/sessions/heartbeat", post(heartbeat_session))
        .route("/api/v1/sessions/cancel", post(cancel_turn))
        .route("/api/v1/sessions/fork", post(fork_session))
        .route("/api/v1/sessions/checkpoint", post(checkpoint_session))
        .route(
            "/api/v1/sessions/checkpoint/delete",
            post(delete_checkpoint),
        )
        .route("/api/v1/sessions/load", post(load_checkpoint))
        .route(
            "/api/v1/sessions/:runtime_id/turns/:turn_id/events",
            get(stream_turn_events),
        )
        .route("/api/v1/sessions", get(list_sessions))
        .route("/api/v1/checkpoints", get(list_checkpoints))
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_deployment,
        ))
        .route(
            "/api/v1/provider-instances/quarantined",
            get(list_quarantined_instances),
        )
        .with_state(state)
}

async fn list_quarantined_instances(State(state): State<Arc<SessionHttpState>>) -> Response {
    let items = if let Some(ledger) = &state.provider_ledger {
        let mut items = Vec::new();
        for backend in ["docker", "e2b", "local"] {
            let kind = ProviderKind(backend.into());
            let deployments = state.deployment.provider_deployments(backend);
            let result =
                InstanceManager::quarantined_in_ledger(ledger.as_ref(), &kind, &deployments).await;
            match result {
                Ok(entries) => items.extend(
                    entries
                        .into_iter()
                        .map(|(runtime, instance)| (backend.to_owned(), runtime, instance)),
                ),
                Err(error) => {
                    tracing::warn!(%error, "Could not read quarantined provider instances");
                    return session_error(unavailable("Provider instance ledger is unavailable."));
                }
            }
        }
        items.sort_unstable();
        Ok(items)
    } else {
        state.application.quarantined_provider_instances().await
    };
    match items {
        Ok(items) => Json(serde_json::json!({"instances": items.into_iter().map(|(backend, runtime_id, instance_id)| {
            serde_json::json!({"backend":backend,"runtime_id":runtime_id,"instance_id":instance_id})
        }).collect::<Vec<_>>()})).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn require_deployment(
    State(state): State<Arc<SessionHttpState>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    match state.deployment.require_models() {
        Ok(()) => next.run(request).await,
        Err(error) => session_error(error),
    }
}

async fn exec_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionExecRequest>,
) -> Response {
    match state.application.exec(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(SessionDomainError::ExecInterrupted {
            message,
            stdout,
            stderr,
            exit_code,
            timed_out,
        }) => {
            let error = project_session_error(SessionDomainError::Unavailable { message });
            let status = StatusCode::from_u16(error.http_status()).expect("session error status");
            let mut body = serde_json::to_value(error).expect("serialize session error");
            body["stdout"] = stdout.into();
            body["stderr"] = stderr.into();
            body["exit_code"] = serde_json::json!(exit_code);
            body["timed_out"] = serde_json::json!(timed_out);
            (status, Json(body)).into_response()
        }
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn read_session_file(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionFileReadRequest>,
) -> Response {
    match state.application.read_file(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn write_session_file(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionFileWriteRequest>,
) -> Response {
    match state.application.write_file(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn open_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(body): SessionJson<Value>,
) -> Response {
    let (request, _) = match admission::open(body, &state.deployment) {
        Ok(input) => input,
        Err(error) => return session_error(error),
    };
    match state.application.open(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

/// Body for an accepted turn whose event stream could not be registered
/// because the pending-stream table is at capacity. The turn itself keeps
/// running, so the status code stays `202`; the extra fields explain why a
/// later `GET .../events` will answer `404`.

fn leading_xg_go_goal(text: &str) -> Option<String> {
    const COMMAND: &str = "/xg-go";
    let trimmed = text.trim_start();
    let head = trimmed.get(..COMMAND.len())?;
    if !head.eq_ignore_ascii_case(COMMAND) {
        return None;
    }
    let rest = &trimmed[COMMAND.len()..];
    let boundary_ok = rest.is_empty()
        || rest
            .chars()
            .next()
            .map(|c| c.is_whitespace())
            .unwrap_or(true);
    if !boundary_ok {
        return None;
    }
    Some(rest.trim_start().to_string())
}

async fn handle_xg_go_turn(
    state: &Arc<SessionHttpState>,
    ctx: &SecurityContext,
    request: SessionTurnRequest,
    goal: &str,
    algorithm: Option<&str>,
    options: Option<crate::run_entry::SlashOptions>,
    stream: bool,
) -> Response {
    use crate::run_entry::EntryError;

    let Some(hosted) = &state.hosted_runs else {
        return session_error(unavailable(
            "Configure the xg-go worker for hosted session runs.",
        ));
    };
    let binding = (request.runtime_id.clone(), request.lease.clone());
    match hosted.slash(ctx, request, goal, algorithm, options).await {
        Ok(receipt) => {
            let explicit = receipt.get("after_sequence").is_some();
            if let Some(run) = receipt["run_id"]
                .as_str()
                .filter(|_| stream && (explicit || receipt["algorithm"] == "mcts"))
            {
                let client = hosted.client(ctx.clone(), Some(binding));
                let first = if explicit {
                    serde_json::json!({"run_id":run})
                } else {
                    receipt.clone()
                };
                let mut opening = vec![Event::default()
                    .event("receipt")
                    .json_data(first)
                    .expect("serializable receipt")];
                let after = if explicit {
                    opening.push(
                        Event::default()
                            .event("progress")
                            .id(receipt["next_sequence"].to_string())
                            .json_data(&receipt)
                            .expect("serializable follow page"),
                    );
                    receipt["next_sequence"].as_u64()
                } else {
                    Some(0)
                };
                let delay = if explicit && receipt["has_more"] == false {
                    orchestration_mcp::follow::REFRESH
                } else {
                    Duration::ZERO
                };
                let state = (receipt["terminal"] != true).then(|| {
                    (
                        client,
                        run.to_owned(),
                        orchestration_mcp::follow::Follow::default(),
                        after,
                        delay,
                    )
                });
                let updates = futures_util::stream::unfold(state, |state| async move {
                    let (client, run, mut follow, after, delay) = state?;
                    tokio::time::sleep(delay).await;
                    let (event, next) = match follow.read(&client, &run, after).await {
                        Ok(page) => {
                            let delay = if page.has_more {
                                Duration::ZERO
                            } else {
                                orchestration_mcp::follow::REFRESH
                            };
                            let next = (!page.terminal).then_some((
                                client,
                                run,
                                follow,
                                Some(page.next_sequence),
                                delay,
                            ));
                            (
                                Event::default()
                                    .event("progress")
                                    .id(page.next_sequence.to_string())
                                    .json_data(page)
                                    .expect("serializable follow update"),
                                next,
                            )
                        }
                        Err(error) => (Event::default().event("error").data(error), None),
                    };
                    Some((Ok::<_, Infallible>(event), next))
                });
                return Sse::new(
                    futures_util::stream::iter(opening.into_iter().map(Ok)).chain(updates),
                )
                .keep_alive(KeepAlive::default())
                .into_response();
            }
            let status = if receipt.get("run_id").is_some() || receipt["status"] == "preparing" {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            (status, Json(receipt)).into_response()
        }
        Err(EntryError::Session(error)) => session_error(project_session_error(error)),
        Err(EntryError::Run(error)) => {
            use orchestration_contract::run::RunErrorCode;
            let status = match error.code {
                RunErrorCode::StartKeyConflict => StatusCode::CONFLICT,
                RunErrorCode::InvalidRequest | RunErrorCode::CapabilityMismatch => {
                    StatusCode::BAD_REQUEST
                }
                _ => StatusCode::UNPROCESSABLE_ENTITY,
            };
            (status, Json(error)).into_response()
        }
        Err(EntryError::Unavailable) => session_error(unavailable(
            "The hosted session run is temporarily unavailable.",
        )),
    }
}

async fn submit_turn(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    headers: HeaderMap,
    SessionJson(body): SessionJson<Value>,
) -> Response {
    let mut body = body;
    let validated = (|| {
        let profile = admission::take_model(&mut body)?;
        admission::check_extensions(&body, false)?;
        let request: SessionTurnRequest = decode(body)?;
        SessionApplication::validate_runtime_id(&request.runtime_id)
            .map_err(project_session_error)?;
        let options =
            crate::run_entry::SlashOptions::from_turn(&request).map_err(|_| invalid_fields())?;
        let trigger = leading_xg_go_goal(&request.text)
            .map(|goal| (goal, None))
            .or_else(|| state.hosted_runs.as_ref()?.algorithm_trigger(&request.text));
        if trigger.is_some() && profile.is_some() {
            return Err(SessionWireError::InvalidRequest {
                message: "llm.profile cannot select a run solver; configure the model on the run backend.".into(),
            });
        }
        Ok((request, options, trigger))
    })();
    let (request, options, trigger) = match validated {
        Ok(input) => input,
        Err(error) => return session_error(error),
    };
    if let Some((goal, algorithm)) = trigger {
        if goal.is_empty() {
            return session_error(SessionWireError::InvalidRequest {
                message: "Provide a task goal after /xg-go.".into(),
            });
        }
        let stream = headers
            .get(header::ACCEPT)
            .and_then(|h| h.to_str().ok())
            .is_some_and(|accept| accept.trim().eq_ignore_ascii_case("text/event-stream"));
        return handle_xg_go_turn(
            &state,
            &ctx,
            request,
            &goal,
            algorithm.as_deref(),
            options,
            stream,
        )
        .await;
    }
    match state.application.submit_turn(&ctx, request).await {
        Ok(submission) => {
            if let Some(events) = submission.events {
                register_stream(
                    &state.streams,
                    &submission.receipt.runtime_id,
                    &submission.receipt.turn_id,
                    events,
                )
                .await;
            }
            (StatusCode::ACCEPTED, Json(submission.receipt)).into_response()
        }
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn answer_interaction(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(body): SessionJson<Value>,
) -> Response {
    let checked = (|| {
        admission::check_extensions(&body, false)?;
        decode(body)
    })();
    let request: SessionInteractionRequest = match checked {
        Ok(request) => request,
        Err(error) => return session_error(error),
    };
    match state.application.answer_interaction(&ctx, request).await {
        Ok(receipt) => (StatusCode::ACCEPTED, Json(receipt)).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn close_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionCloseRequest>,
) -> Response {
    let result = state
        .application
        .close(&ctx, &request.runtime_id, request.lease)
        .await;
    match result {
        Ok(response) => {
            // A successful close releases unclaimed streams immediately. On error,
            // the owner may still claim them; the existing TTL bounds retention.
            state.streams.lock().await.remove(&request.runtime_id);
            Json(response).into_response()
        }
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn detach_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionDetachRequest>,
) -> Response {
    match state
        .application
        .detach(&ctx, &request.runtime_id, request.lease)
        .await
    {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn heartbeat_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionHeartbeatRequest>,
) -> Response {
    match state
        .application
        .heartbeat(&ctx, &request.runtime_id, request.lease)
        .await
    {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

/// `SessionCancelRequest.lease` is accepted on the wire for symmetry with the
/// other control requests but is not forwarded: `SessionApplication::cancel`
/// deliberately performs no lease check (interrupting your own in-flight turn
/// does not require holding the single-writer lease). There is also no
/// dedicated wire response type for cancel in `session-protocol` yet (unlike
/// close/detach/heartbeat) since cancel does not return a session-lifecycle
/// fact worth projecting; a bare 202 marks the request as accepted.
async fn cancel_turn(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionCancelRequest>,
) -> Response {
    match state
        .application
        .cancel(&ctx, &request.runtime_id, request.turn_id.as_deref())
        .await
    {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn fork_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(body): SessionJson<Value>,
) -> Response {
    let checked = (|| {
        admission::check_restore_options(&body)?;
        decode(body)
    })();
    let request: SessionForkRequest = match checked {
        Ok(request) => request,
        Err(error) => return session_error(error),
    };
    match state.application.fork(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn checkpoint_session(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionCheckpointRequest>,
) -> Response {
    match state.application.checkpoint(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn load_checkpoint(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(body): SessionJson<Value>,
) -> Response {
    let mut body = body;
    let checked = (|| {
        admission::take_model(&mut body)?;
        admission::check_restore_options(&body)?;
        let request: SessionLoadRequest = decode(body)?;
        Ok(request)
    })();
    let request: SessionLoadRequest = match checked {
        Ok(request) => request,
        Err(error) => return session_error(error),
    };
    match state.application.load_checkpoint(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn delete_checkpoint(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    SessionJson(request): SessionJson<SessionCheckpointDeleteRequest>,
) -> Response {
    match state.application.delete_checkpoint(&ctx, request).await {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn list_sessions(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
) -> Response {
    match state
        .application
        .list_sessions(&ctx, DEFAULT_SESSION_LIST_LIMIT)
        .await
    {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn list_checkpoints(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    query: Result<Query<CheckpointListQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return session_error(invalid_fields());
    };
    let limit = match query.validated_limit() {
        Ok(limit) => limit,
        Err(error) => return session_error(error),
    };
    let offset = query.offset.unwrap_or(0);
    match state
        .application
        .list_checkpoints(&ctx, limit, offset)
        .await
    {
        Ok(response) => Json(response).into_response(),
        Err(error) => session_error(project_session_error(error)),
    }
}

async fn stream_turn_events(
    State(state): State<Arc<SessionHttpState>>,
    Extension(ctx): Extension<SecurityContext>,
    path: Result<Path<(String, String)>, axum::extract::rejection::PathRejection>,
) -> Response {
    let Ok(Path((runtime_id, turn_id))) = path else {
        return session_error(invalid_fields());
    };
    // Ownership must be checked before the stream table is touched at all:
    // otherwise a cross-tenant caller could learn whether a `runtime_id`
    // exists (and had a live stream) purely from a 404-vs-nothing-consumed
    // timing/side-channel, even though the eventual response is the same
    // `NotFound`. `check_visible` reuses `require_session`'s 404-not-403
    // semantics (`session/docs/tenancy_design.md` §3).
    if let Err(error) = state.application.check_visible(&ctx, &runtime_id).await {
        return session_error(project_session_error(error));
    }
    let mut streams = state.streams.lock().await;
    let entry = streams
        .get_mut(&runtime_id)
        .and_then(|turns| turns.remove(&turn_id));
    if streams
        .get(&runtime_id)
        .is_some_and(|turns| turns.is_empty())
    {
        streams.remove(&runtime_id);
    }
    drop(streams);
    let events: std::pin::Pin<Box<dyn futures_util::Stream<Item = SessionEvent> + Send>> =
        if let Some(entry) = entry {
            Box::pin(ReceiverStream::new(entry.receiver))
        } else {
            let pending = match state
                .application
                .pending_interactions(&ctx, &runtime_id, &turn_id)
                .await
            {
                Ok(pending) => pending,
                Err(error) => return session_error(project_session_error(error)),
            };
            if pending.is_empty() {
                return session_error(SessionWireError::NotFound {
                    runtime_id: format!("{runtime_id}/turns/{turn_id}"),
                });
            }
            Box::pin(futures_util::stream::iter(pending))
        };
    let stream = events.map(move |event| {
        let event_name = session_event_name(&event);
        let data = serde_json::to_string(&event).unwrap_or_else(|error| {
            serde_json::json!({
                "kind": "turn_failed",
                "runtime_id": runtime_id,
                "turn_id": turn_id,
                "error": {
                    "code": "serialization_failed",
                    "message": error.to_string(),
                    "retryable": false,
                    "details": null
                },
                "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}
            })
            .to_string()
        });
        Ok::<_, Infallible>(Event::default().event(event_name).data(data))
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

fn session_event_name(event: &SessionEvent) -> &'static str {
    match event {
        SessionEvent::OutputDelta { .. } => "output_delta",
        SessionEvent::ToolActivity { .. } => "tool_activity",
        SessionEvent::InteractionRequested { .. } => "interaction_requested",
        SessionEvent::TurnCompleted { .. } => "turn_completed",
        SessionEvent::TurnFailed { .. } => "turn_failed",
        SessionEvent::Extension { .. } => "extension",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slash_command_requires_a_leading_whole_word_and_ignores_case() {
        assert_eq!(
            leading_xg_go_goal("/Xg-Go fix it").as_deref(),
            Some("fix it")
        );
        assert_eq!(leading_xg_go_goal("/xg-gox fix it"), None);
        assert_eq!(leading_xg_go_goal("please /xg-go fix it"), None);
    }

    #[tokio::test]
    async fn stream_sweeper_honors_configured_ttl() {
        let streams = Mutex::new(HashMap::new());
        let (sender, receiver) = mpsc::channel(1);
        register_stream(&streams, "runtime", "turn", receiver).await;
        streams
            .lock()
            .await
            .get_mut("runtime")
            .unwrap()
            .get_mut("turn")
            .unwrap()
            .registered_at = Instant::now() - Duration::from_secs(60);

        // A longer configured TTL preserves streams older than the default.
        sweep_expired_streams(&streams, Duration::from_secs(300)).await;
        assert_eq!(streams.lock().await["runtime"].len(), 1);
        assert!(!sender.is_closed());

        sweep_expired_streams(&streams, DEFAULT_STREAM_ENTRY_TTL).await;
        assert!(streams.lock().await.is_empty());
        assert!(sender.is_closed());
    }

    #[tokio::test]
    async fn stream_sweeper_supports_ttl_shorter_than_default() {
        let streams = Mutex::new(HashMap::new());
        let (_sender, receiver) = mpsc::channel(1);
        register_stream(&streams, "runtime", "turn", receiver).await;
        streams
            .lock()
            .await
            .get_mut("runtime")
            .unwrap()
            .get_mut("turn")
            .unwrap()
            .registered_at = Instant::now() - Duration::from_secs(5);

        sweep_expired_streams(&streams, DEFAULT_STREAM_ENTRY_TTL).await;
        assert_eq!(streams.lock().await["runtime"].len(), 1);
        sweep_expired_streams(&streams, Duration::from_secs(1)).await;
        assert!(streams.lock().await.is_empty());
    }
}

#[cfg(test)]
#[path = "session_http_tests.rs"]
mod restored_http_tests;
