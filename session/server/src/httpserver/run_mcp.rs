use std::sync::Arc;

use axum::{
    body::to_bytes,
    extract::{Extension, Path, Request, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Json, Router,
};
use orchestration_mcp::{supports_protocol, McpServer};
use serde_json::Value;
use session_contract::SessionLeaseClaim;
use session_core::SecurityContext;

use crate::run_entry::SessionRunApplication;

use super::{deployment::unavailable, json::invalid_fields, response::session_error};

#[derive(Clone)]
struct McpHttpState {
    app: Option<Arc<SessionRunApplication>>,
    allowed_origin: Option<String>,
    deployment_error: Option<String>,
}

pub(super) fn router(
    app: Option<Arc<SessionRunApplication>>,
    allowed_origin: Option<String>,
    deployment_error: Option<&str>,
) -> Router {
    Router::new()
        .route("/api/v1/mcp", any(standalone))
        .route("/api/v1/sessions/:runtime_id/mcp", any(bound))
        .with_state(McpHttpState {
            app,
            allowed_origin,
            deployment_error: deployment_error.map(str::to_owned),
        })
}

async fn standalone(
    State(state): State<McpHttpState>,
    Extension(ctx): Extension<SecurityContext>,
    request: Request,
) -> Response {
    handle(state, ctx, None, request).await
}

async fn bound(
    State(state): State<McpHttpState>,
    path: Result<Path<String>, axum::extract::rejection::PathRejection>,
    Extension(ctx): Extension<SecurityContext>,
    request: Request,
) -> Response {
    let Ok(Path(runtime_id)) = path else {
        return session_error(invalid_fields());
    };
    if let Some(message) = state.deployment_error.as_deref() {
        return session_error(unavailable(message));
    }
    handle(state, ctx, Some(runtime_id), request).await
}

async fn handle(
    state: McpHttpState,
    ctx: SecurityContext,
    runtime_id: Option<String>,
    request: Request,
) -> Response {
    let headers = request.headers();
    if let Some(origin) = headers.get(header::ORIGIN) {
        if headers.get_all(header::ORIGIN).iter().count() != 1
            || origin.to_str().ok().filter(|origin| *origin != "null")
                != state.allowed_origin.as_deref()
            || state.allowed_origin.is_none()
        {
            return (StatusCode::FORBIDDEN, "MCP Origin is not allowed").into_response();
        }
    }
    if request.method() != Method::POST {
        return (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response();
    }
    if let Some(protocol) = headers.get("mcp-protocol-version") {
        if headers.get_all("mcp-protocol-version").iter().count() != 1
            || !protocol
                .to_str()
                .ok()
                .is_some_and(|version| version != "2024-11-05" && supports_protocol(version))
        {
            return (StatusCode::BAD_REQUEST, "unsupported MCP protocol version").into_response();
        }
    }
    let json_body = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|media| {
            media
                .split(';')
                .next()
                .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json"))
        });
    if !json_body {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "MCP requires application/json",
        )
            .into_response();
    }
    if !accepts(headers, "application/json") || !accepts(headers, "text/event-stream") {
        return (
            StatusCode::NOT_ACCEPTABLE,
            "MCP requires JSON and event-stream in Accept",
        )
            .into_response();
    }
    let binding = if let Some(runtime_id) = runtime_id {
        let client_id = headers
            .get("x-xgovernor-client-id")
            .and_then(|value| value.to_str().ok())
            .filter(|value| {
                !value.trim().is_empty() && *value == value.trim() && value.len() <= 256
            });
        let Some(client_id) =
            client_id.filter(|_| headers.get_all("x-xgovernor-client-id").iter().count() == 1)
        else {
            return (
                StatusCode::BAD_REQUEST,
                "bound MCP requires X-XGovernor-Client-Id",
            )
                .into_response();
        };
        Some((
            runtime_id,
            SessionLeaseClaim {
                client_id: Some(client_id.into()),
                ..Default::default()
            },
        ))
    } else {
        None
    };
    let Some(app) = state.app else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "xg-go worker configuration is unavailable",
        )
            .into_response();
    };
    let Ok(body) = to_bytes(request.into_body(), 1024 * 1024).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let Ok(mut message) = serde_json::from_slice::<Value>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}})),
        ).into_response();
    };
    // The stdio adapter also speaks the revision that predates Streamable HTTP.
    if message["method"] == "initialize" && message["params"]["protocolVersion"] == "2024-11-05" {
        message["params"]["protocolVersion"] = Value::Null;
    }
    let server = McpServer::new(app.client(ctx, binding));
    match server.handle(message).await {
        Some(response) => Json(response).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

fn accepts(headers: &HeaderMap, required: &str) -> bool {
    headers.get_all(header::ACCEPT).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value.split(',').any(|entry| {
                let mut fields = entry.split(';').map(str::trim);
                fields
                    .next()
                    .is_some_and(|media| media.eq_ignore_ascii_case(required))
                    && fields.all(|parameter| {
                        !parameter
                            .strip_prefix("q=")
                            .is_some_and(|q| q.parse::<f32>().map_or(true, |q| q <= 0.0))
                    })
            })
        })
    })
}
