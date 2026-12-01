use super::auth::{security_layer, ServiceToken};
use super::mcts::{mcts_router, MctsHttpState, MctsLaunchConfig};
use super::session::{session_router, SessionHttpState};
use axum::{http::StatusCode, routing::get, Json, Router};
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tower::{limit::ConcurrencyLimit, Layer};
use tower_http::limit::RequestBodyLimitLayer;

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
}

/// Request body size ceiling for every non-SSE route (item 3 of the
/// transport-layer defenses, alongside the streams-table TTL/cap). `/health` and every `session_router` route today
/// includes base64 file transfers: 2 MiB accommodates a 1 MiB binary chunk.
const MAX_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

fn request_body_limit() -> usize {
    std::env::var("XGOVERNOR_DOCKER_FILE_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|bytes| bytes.min(64 * 1024 * 1024) * 2 + 1024 * 1024)
        .unwrap_or(MAX_REQUEST_BODY_BYTES)
}

/// Per-request timeout for every non-SSE route. The SSE event-stream route
/// is composed *outside* this layer entirely — see
/// [`session::sse_session_router`]'s doc comment for why.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// In-flight request ceiling for every non-SSE route — bounds concurrent
/// open/submit_turn/close/etc. calls, not concurrent SSE connections (which
/// never pass through this layer).
const MAX_CONCURRENT_REQUESTS: usize = 512;

/// [`tower::limit::ConcurrencyLimitLayer`] constructs a brand-new
/// `Arc<Semaphore>` *every time* its `Layer::layer` method runs — and axum's
/// `Router::layer` invokes that method far more than once per router (each
/// clone triggers additional invocations; confirmed empirically: 10 calls
/// for a single route across 6 concurrent clones in a standalone repro).
/// Using `ConcurrencyLimitLayer` directly therefore silently hands out an
/// independent semaphore per invocation, so the ceiling is never actually
/// shared and never actually enforced. This wrapper builds the `Semaphore`
/// exactly once (in [`SharedConcurrencyLimitLayer::new`]) and hands every
/// subsequent `.layer()` invocation a clone of the same `Arc`, via
/// `ConcurrencyLimit::with_semaphore`, so the ceiling is genuinely global
/// across every `Router` clone.
#[derive(Clone)]
struct SharedConcurrencyLimitLayer {
    semaphore: Arc<Semaphore>,
}

impl SharedConcurrencyLimitLayer {
    fn new(max: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max)),
        }
    }
}

impl<S> Layer<S> for SharedConcurrencyLimitLayer {
    type Service = ConcurrencyLimit<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ConcurrencyLimit::with_semaphore(inner, self.semaphore.clone())
    }
}

async fn operation_timeout(
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let budget = match request.uri().path() {
        "/api/v1/sessions/exec" => {
            let (parts, body) = request.into_parts();
            let bytes = match axum::body::to_bytes(body, request_body_limit()).await {
                Ok(bytes) => bytes,
                Err(_) => {
                    return (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "exec request body exceeds configured limit",
                    )
                        .into_response()
                }
            };
            let requested = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .and_then(|v| v.get("timeout_ms").and_then(serde_json::Value::as_u64))
                .unwrap_or(60_000);
            request = axum::http::Request::from_parts(parts, axum::body::Body::from(bytes));
            Duration::from_millis(requested.min(3_600_000).saturating_add(30_000))
        }
        "/api/v1/sessions/open"
        | "/api/v1/sessions/load"
        | "/api/v1/sessions/checkpoint"
        | "/api/v1/sessions/fork" => Duration::from_secs(900),
        "/api/v1/mcts/runs" => Duration::from_secs(900),
        _ => REQUEST_TIMEOUT,
    };
    match tokio::time::timeout(budget, next.run(request)).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            format!("request did not complete within {}s", budget.as_secs()),
        )
            .into_response(),
    }
}

fn apply_transport_defenses(router: Router) -> Router {
    router
        .layer(SharedConcurrencyLimitLayer::new(MAX_CONCURRENT_REQUESTS))
        .layer(RequestBodyLimitLayer::new(request_body_limit()))
        .layer(axum::middleware::from_fn(operation_timeout))
}

/// Compose the daemon HTTP surface. Feature routers are merged here; handlers
/// do not know about one another or about authentication middleware.
pub fn create_router(session_state: SessionHttpState, token: ServiceToken) -> Router {
    let mcts_state = MctsHttpState::with_session(
        MctsLaunchConfig::default(),
        session_state.application().clone(),
    );
    let state = Arc::new(session_state.with_mcts(mcts_state.clone()));
    let router = Router::new()
        .route("/api/v1/health", get(health))
        .merge(session_router(state.clone()))
        .merge(mcts_router(mcts_state));
    security_layer(apply_transport_defenses(router), token)
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

#[cfg(test)]
mod tests;
