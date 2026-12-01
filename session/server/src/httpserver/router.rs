use super::auth::{security_layer, ServiceToken};
use super::session::{session_router, SessionHttpState};
use crate::limits::{SessionLimits, HTTP_BODY_VAR, HTTP_CONCURRENCY_VAR, HTTP_TIMEOUT_VAR};
use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use futures_util::StreamExt;
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
}

async fn concurrency_limit(
    State((semaphore, maximum)): State<(Arc<Semaphore>, usize)>,
    request: Request,
    next: Next,
) -> Response {
    let Ok(_permit) = semaphore.try_acquire_owned() else {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            format!("{HTTP_CONCURRENCY_VAR}={maximum}; actual={}", maximum + 1),
        )
            .into_response();
    };
    next.run(request).await
}

async fn request_body_limit(
    State(maximum): State<usize>,
    request: Request,
    next: Next,
) -> Response {
    let (parts, body) = request.into_parts();
    let mut stream = body.into_data_stream();
    let mut bytes = Vec::new();
    let mut actual = 0usize;
    while let Some(piece) = stream.next().await {
        let Ok(piece) = piece else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        actual = actual.saturating_add(piece.len());
        if actual <= maximum {
            bytes.extend_from_slice(&piece);
        }
    }
    if actual > maximum {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("{HTTP_BODY_VAR}={maximum}; actual={actual}"),
        )
            .into_response();
    }
    next.run(Request::from_parts(parts, Body::from(bytes)))
        .await
}

async fn operation_timeout(
    axum::extract::State(limit): axum::extract::State<Duration>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let deadline = tokio::time::Instant::now() + limit;
    let response =
        session_core::application::with_request_deadline(deadline.into_std(), next.run(request));
    match tokio::time::timeout_at(deadline, response).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            format!(
                "{HTTP_TIMEOUT_VAR}={}; elapsed_ms={}",
                limit.as_secs(),
                limit.as_millis()
            ),
        )
            .into_response(),
    }
}

fn apply_transport_limits(mut router: Router, limits: SessionLimits) -> Router {
    router = router.layer(DefaultBodyLimit::disable());
    if let Some(maximum) = limits.http_body_bytes {
        router = router.layer(axum::middleware::from_fn_with_state(
            maximum,
            request_body_limit,
        ));
    }
    if let Some(maximum) = limits.http_concurrency {
        let state = (Arc::new(Semaphore::new(maximum)), maximum);
        router = router.layer(axum::middleware::from_fn_with_state(
            state,
            concurrency_limit,
        ));
    }
    if let Some(limit) = limits.http {
        router = router.layer(axum::middleware::from_fn_with_state(
            limit,
            operation_timeout,
        ));
    }
    router
}

/// Compose the daemon HTTP surface. Feature routers are merged here; handlers
/// do not know about one another or about authentication middleware.
pub fn create_router(session_state: SessionHttpState, token: ServiceToken) -> Router {
    let limits = session_state.limits();
    let mcp = super::run_mcp::router(
        session_state.hosted_runs.clone(),
        session_state.mcp_origin.clone(),
        session_state.deployment_error(),
    );
    let router = Router::new()
        .route("/api/v1/health", get(health))
        .merge(session_router(Arc::new(session_state)))
        .merge(mcp);
    security_layer(apply_transport_limits(router, limits), token)
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

#[cfg(test)]
mod tests;
