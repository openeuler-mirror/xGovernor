use std::sync::Arc;

use axum::{
    body::to_bytes,
    extract::{Extension, Path, Request, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Json, Router,
};
use orchestration_mcp::{McpServer, StartScope, UniqueJson};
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
    let scope = if runtime_id.is_some() {
        StartScope::BoundSession
    } else {
        StartScope::Http {
            local_repositories: state
                .app
                .as_ref()
                .is_some_and(|app| app.has_workspace_roots()),
        }
    };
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
                .is_some_and(|version| scope.supports_protocol(version))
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
    let Ok(body) = to_bytes(request.into_body(), usize::MAX).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(UniqueJson(message)) = serde_json::from_slice(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}})),
        ).into_response();
    };
    let server = McpServer::with_scope(app.client(ctx, binding), scope);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::httpserver::session::{session_router, SessionHttpState};
    use axum::body::Body;
    use serde_json::{json, Value};
    use session_core::{
        Clock, NormalizedSessionEnvironment, RuntimeIdGenerator, SessionApplication,
        SessionDomainError, SessionEnvironmentNormalizer, SessionLeaseTable, SessionRepository,
        SqliteSessionRepository, TurnIdGenerator,
    };
    use tower::ServiceExt;

    struct Unused;

    impl TurnIdGenerator for Unused {
        fn next_turn_id(&self) -> String {
            unreachable!("a rejected run cannot start a turn")
        }
    }

    impl RuntimeIdGenerator for Unused {
        fn next_runtime_id(&self) -> String {
            unreachable!("a rejected run cannot create a runtime")
        }
    }

    impl Clock for Unused {
        fn now_ms(&self) -> u64 {
            1
        }
    }

    #[async_trait::async_trait]
    impl SessionEnvironmentNormalizer for Unused {
        async fn normalize(
            &self,
            _: &SecurityContext,
            _: &session_contract::SessionOpenRequest,
        ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
            unreachable!("a rejected run cannot create an environment")
        }
    }

    #[tokio::test]
    async fn http_mcp_and_slash_share_start_rejection_codes() {
        let files = tempfile::tempdir().unwrap();
        let config = files.path().join("runs.json");
        std::fs::write(
            &config,
            r#"{"runs_dir":"runs","algorithms_dir":"algorithms","limits":{"goal_max_bytes": 16384}, "models":{}}"#,
        )
        .unwrap();
        let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
        records.save(serde_json::from_value(json!({
            "runtime_id":"source-session","conversation_id":"conversation","sender_id":"sender",
            "status":"idle","created_at_ms":1,"updated_at_ms":1,
            "workspace":{"workspace_id":"work","root":".","access":"read_write"},
            "isolation":{"boundary":"host","workspace_access":"read_write","network":"none"},
            "capabilities":{},"runtime":{"runtime_kind":"xiaoo","schema_version":1,"state":null},
        })).unwrap()).await.unwrap();
        let leases = Arc::new(SessionLeaseTable::new());
        leases.acquire("source-session", "writer", None, None).await;
        let database = files.path().join("preparations.sqlite");
        let sessions = SessionApplication::new(
            Arc::new(platform_agent_xiaoo::XiaooRuntime::new()),
            Default::default(),
            records,
            Arc::new(Unused),
            Arc::new(Unused),
            Arc::new(Unused),
            Arc::new(Unused),
        )
        .with_lease_table(leases);
        let hosted = Arc::new(
            SessionRunApplication::open(
                sessions.clone(),
                &config,
                "/bin/false".into(),
                &database,
                Vec::new(),
            )
            .unwrap(),
        );
        let state = SessionHttpState::for_test(sessions).with_hosted_runs(hosted.clone(), None);
        let routes = router(Some(hosted), None, None)
            .merge(session_router(Arc::new(state)))
            .layer(Extension(SecurityContext::new("service")));
        let post = |path: &'static str, body: String| {
            let routes = routes.clone();
            async move {
                let request = Request::post(path)
                    .header("content-type", "application/json")
                    .header("accept", "application/json, text/event-stream")
                    .header("x-xgovernor-client-id", "writer")
                    .body(Body::from(body))
                    .unwrap();
                let response = routes.oneshot(request).await.unwrap();
                let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
                serde_json::from_slice::<Value>(&bytes).unwrap()
            }
        };
        let manager = {
            use orchestration_contract::{execution::*, run::BackendKind};
            use orchestration_run_manager::{config::BackendRegistration, RunManager};
            RunManager::open(
                files.path().join("runs"),
                vec![BackendRegistration {
                    kind: BackendKind::E2b,
                    capabilities: BackendCapabilities {
                        capabilities: Default::default(),
                        network_policies: [NetworkPolicy::Offline].into(),
                        isolation: Isolation::Sandbox,
                        joint_snapshots: true,
                        independent_branches: true,
                        can_reset_history: true,
                    },
                }],
            )
            .unwrap()
        };
        let started = manager
            .start_run(
                serde_json::from_value(json!({
                    "start_key":"follow-progress", "goal":"repair", "content":"",
                    "code_source":{"kind":"task","task":"generic","reference":"fixture"},
                    "config":{
                        "network_policy":"offline",
                        "backend":{"selection":"explicit","backend":"e2b"},
                        "requirements":{"capabilities":[],"isolation":"sandbox",
                            "joint_snapshots":true,"independent_branches":true},
                        "algorithm":{"namespace":"mcts","version":"1","schema":"1","parameters":{}}
                    },
                    "approval":{}
                }))
                .unwrap(),
            )
            .unwrap();
        manager.claim(&started.run_id).unwrap();
        let read = |name, after_sequence| {
            post("/api/v1/mcp", json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":name,"arguments":{"run_id":started.run_id,"after_sequence":after_sequence,"limit":1}}
        }).to_string())
        };
        let follow = read("run_follow", 0).await;
        let follow = &follow["result"]["structuredContent"]["result"];
        assert!(
            follow["text"].is_string() && follow["frame"].is_string(),
            "{follow}"
        );
        assert!(follow["rows"].is_array() && follow.get("details").is_none());
        assert!(follow.get("events").is_none());
        let first = read("run_status", 0).await;
        let first = &first["result"]["structuredContent"]["result"];
        assert_eq!(first["has_more"], true, "{first}");
        assert_eq!(first["next_sequence"], follow["next_sequence"]);
        let second = read("run_status", first["next_sequence"].as_u64().unwrap()).await;
        let second = &second["result"]["structuredContent"]["result"];
        assert_eq!(second["has_more"], false, "{second}");
        for (page, status) in [(first, "accepted"), (second, "running")] {
            let event = &page["events"][0];
            assert_eq!(event["sequence"], page["next_sequence"]);
            assert_eq!(event["type"], "lifecycle");
            assert_eq!(event["payload"]["status"], status);
        }

        let budget = json!({"max_tokens":1,"max_time_ms":1000});
        for (goal, approval, code, unknown) in [
            (
                "x".repeat(16 * 1024 + 1),
                budget.clone(),
                "invalid_request",
                false,
            ),
            ("repair".into(), budget.clone(), "invalid_request", true),
            (
                "repair".into(),
                json!({"max_tokens":2,"max_time_ms":1000}),
                "budget_approval_mismatch",
                false,
            ),
        ] {
            let mut raw = json!({
                "start_key":"parity","goal":goal,"content":"",
                "code_source":{"kind":"snapshot","state_id":"session_workspace"},
                "config":{"budget":budget},"approval":{"budget":approval},
            });
            if unknown {
                raw["config"]["budget"]["max_token"] = json!(2);
            }
            let mcp = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":"run_start","arguments":raw}});
            let slash = json!({
                "runtime_id":"source-session","text":format!("/xg-go {goal}"),
                "client_request_id":"parity","ext":{"xg_go":{
                    "config":raw["config"],"approval":raw["approval"],
                }},
            });
            for (path, body) in [
                ("/api/v1/mcp", &mcp),
                ("/api/v1/sessions/source-session/mcp", &mcp),
                ("/api/v1/sessions/turns", &slash),
            ] {
                let value = post(path, body.to_string()).await;
                let rejection = value.pointer("/error/data/code").unwrap_or(&value["code"]);
                assert_eq!(rejection, code, "{path}");
                if unknown {
                    assert_eq!(
                        value
                            .pointer("/error/data/message")
                            .unwrap_or(&value["message"]),
                        "unknown field $.config.budget.max_token",
                        "{path}"
                    );
                }
            }
        }
        let bound = "/api/v1/sessions/source-session/mcp";
        let turns = "/api/v1/sessions/turns";
        let raw = json!({
            "start_key":"known-rejection","goal":"repair","content":"",
            "code_source":{"kind":"snapshot","state_id":"session_workspace"},
            "config":{"budget":budget},"approval":{"budget":budget},
        });
        let mcp = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":"run_start","arguments":raw}})
        .to_string();
        let mut slash = json!({"runtime_id":"source-session","text":"/xg-go repair",
            "client_request_id":"known-rejection","lease":{"client_id":"writer"},
            "ext":{"xg_go":{"config":raw["config"],"approval":raw["approval"]}}});
        assert_eq!(
            post(bound, mcp.clone()).await["result"]["structuredContent"]["result"]["status"],
            "preparing"
        );
        let rejection =
            json!({"code":"backend_unavailable","message":"selected backend model is unavailable"});
        rusqlite::Connection::open(database)
            .unwrap()
            .execute(
                "UPDATE hosted_run_preparations SET record=json_set(record,'$.rejection',json(?1))",
                [rejection.to_string()],
            )
            .unwrap();
        assert_eq!(post(turns, slash.to_string()).await, rejection);
        let response = post(bound, mcp.clone()).await;
        assert_eq!(response["result"]["isError"], true);
        assert_eq!(
            serde_json::from_str::<Value>(
                response["result"]["content"][0]["text"].as_str().unwrap()
            )
            .unwrap(),
            rejection
        );
        slash["llm"] = json!({"profile":"absent"});
        let reply = post(turns, slash.to_string()).await;
        assert_eq!(reply["code"], "invalid_request");
        assert!(reply["message"].as_str().unwrap().contains("run backend"));
        let duplicate = mcp.replace("\"max_tokens\":1", "\"max_tokens\":1,\"max_tokens\":1");
        for path in ["/api/v1/mcp", bound] {
            assert_eq!(post(path, duplicate.clone()).await["error"]["code"], -32700);
        }
    }
}
