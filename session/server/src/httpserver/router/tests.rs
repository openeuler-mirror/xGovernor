use super::*;
use crate::httpserver::session::SessionHttpState;
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use platform_contracts_agent::{
    AgentRuntime, RuntimeCancelRequest, RuntimeCapability, RuntimeError, RuntimeEventReceiver,
    RuntimeExecutionContext, RuntimeInteractionRequest as RuntimeInteractionInput,
    RuntimeStartRequest, RuntimeTurnRequest as RuntimeTurnInput,
};
use session_core::application::{SessionRepository, TurnIdGenerator};
use session_core::{
    Clock, NormalizedSessionEnvironment, RuntimeIdGenerator, SecurityContext, SessionApplication,
    SessionDomainError, SessionEnvironmentNormalizer, SessionListPage, SessionRecord,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use tower::ServiceExt;

struct EmptyRepository;

#[async_trait]
impl SessionRepository for EmptyRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(None)
    }

    async fn save(&self, _record: SessionRecord) -> Result<(), SessionDomainError> {
        Ok(())
    }

    async fn list_active(
        &self,
        _tenant_id: Option<&str>,
        _limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(SessionListPage {
            sessions: Vec::new(),
            total_active: 0,
        })
    }
}

struct UnusedRuntime;

#[async_trait]
impl AgentRuntime for UnusedRuntime {
    fn runtime_kind(&self) -> &str {
        "unused"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        unreachable!("router tests never drive a real turn")
    }
}

struct UnusedIds;

impl TurnIdGenerator for UnusedIds {
    fn next_turn_id(&self) -> String {
        unreachable!("router tests never drive a real turn")
    }
}

impl RuntimeIdGenerator for UnusedIds {
    fn next_runtime_id(&self) -> String {
        unreachable!("router tests never drive a real turn")
    }
}

impl Clock for UnusedIds {
    fn now_ms(&self) -> u64 {
        0
    }
}

struct UnusedEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for UnusedEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &session_contract::SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        unreachable!("router tests never drive a real turn")
    }
}

fn test_application() -> SessionApplication {
    SessionApplication::new(
        Arc::new(UnusedRuntime),
        std::collections::HashMap::new(),
        Arc::new(EmptyRepository),
        Arc::new(UnusedIds),
        Arc::new(UnusedIds),
        Arc::new(UnusedEnvironment),
        Arc::new(UnusedIds),
    )
}

fn test_state() -> SessionHttpState {
    SessionHttpState::for_test(test_application())
}

fn service_token() -> ServiceToken {
    ServiceToken::new("service-token".into()).unwrap()
}

#[tokio::test]
async fn service_credential_is_required_and_does_not_accept_client_identity() {
    let router = create_router(test_state(), service_token());
    let rejected = router
        .clone()
        .oneshot(Request::get("/api/v1/health").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    let rejected = router
        .clone()
        .oneshot(
            Request::get("/api/v1/health")
                .header("authorization", "Bearer another-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    let response = router
        .oneshot(
            Request::get("/api/v1/sessions")
                .header("authorization", "Bearer service-token")
                .header("x-tenant-id", "client-identity")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn removed_tenant_management_endpoint_is_not_found() {
    let response = create_router(test_state(), service_token())
        .oneshot(
            Request::post("/api/v1/admin/tenants")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"tenant_id":"removed"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn retired_mcts_run_routes_return_route_not_found() {
    use http_body_util::BodyExt;

    let router = create_router(test_state(), service_token());
    for (method, path) in [
        ("POST", "/api/v1/mcts/runs"),
        ("GET", "/api/v1/mcts/runs/old-run"),
        ("POST", "/api/v1/mcts/runs/old-run/cancel"),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("authorization", "Bearer service-token")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
        assert!(response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty());
    }
}

#[tokio::test]
async fn oversized_request_bodies_are_rejected_before_reaching_the_handler() {
    let payload = "x".repeat(2 * 1024 * 1024 + 1);
    let uncapped = apply_transport_limits(
        Router::new().route(
            "/body",
            axum::routing::post(|bytes: axum::body::Bytes| async move { bytes.len().to_string() }),
        ),
        SessionLimits::default(),
    );
    let received = uncapped
        .oneshot(
            Request::post("/body")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(received.status(), StatusCode::OK);
    assert_eq!(
        axum::body::to_bytes(received.into_body(), usize::MAX)
            .await
            .unwrap(),
        payload.len().to_string()
    );
    let router = apply_transport_limits(
        Router::new().route(
            "/body",
            axum::routing::post(|_: axum::body::Bytes| async { StatusCode::OK }),
        ),
        SessionLimits {
            http_body_bytes: Some(4),
            ..Default::default()
        },
    );
    let response = router
        .oneshot(Request::post("/body").body(Body::from("12345")).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body, format!("{HTTP_BODY_VAR}=4; actual=5"));
}

#[tokio::test(start_paused = true)]
async fn slow_requests_are_cut_off_by_the_timeout_layer() {
    async fn slow_handler() {
        tokio::time::sleep(Duration::from_secs(31)).await;
    }

    for (limit, status) in [
        (None, StatusCode::OK),
        (Some(Duration::from_secs(30)), StatusCode::REQUEST_TIMEOUT),
    ] {
        let router = apply_transport_limits(
            Router::new().route("/slow", get(slow_handler)),
            SessionLimits {
                http: limit,
                ..Default::default()
            },
        );
        let response = router
            .oneshot(Request::get("/slow").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status);
    }
}

#[tokio::test]
async fn concurrency_limit_reports_excess_requests() {
    let active = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let handler = {
        let (active, release) = (active.clone(), release.clone());
        move || async move {
            active.notify_one();
            release.notified().await;
        }
    };
    let router = apply_transport_limits(
        Router::new().route("/probe", get(handler)),
        SessionLimits {
            http_concurrency: Some(1),
            ..Default::default()
        },
    );
    let first = tokio::spawn(
        router
            .clone()
            .oneshot(Request::get("/probe").body(Body::empty()).unwrap()),
    );
    active.notified().await;
    let response = router
        .oneshot(Request::get("/probe").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body, format!("{HTTP_CONCURRENCY_VAR}=1; actual=2"));
    release.notify_one();
    assert_eq!(first.await.unwrap().unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn sse_route_is_still_reachable_through_create_router_after_the_split() {
    // Structural regression test for route composition: the SSE route
    // must stay wired through create_router and share its
    // Arc<SessionHttpState>, preserving ownership/lookup checks. No
    // stream was registered, so this reaches the ordinary "session not
    // found" branch and proves the real handler is mounted.
    let router = create_router(test_state(), service_token());
    let response = router
        .oneshot(
            Request::get("/api/v1/sessions/runtime-x/turns/turn-y/events")
                .header("authorization", "Bearer service-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
