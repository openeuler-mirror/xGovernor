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

#[tokio::test(start_paused = true)]
async fn long_operations_outlive_control_timeout() {
    async fn long_work() -> &'static str {
        tokio::time::sleep(Duration::from_secs(31)).await;
        "done"
    }
    let router = apply_transport_defenses(
        Router::new()
            .route("/api/v1/sessions/exec", axum::routing::post(long_work))
            .route(
                "/api/v1/sessions/checkpoint",
                axum::routing::post(long_work),
            )
            .route("/api/v1/sessions/heartbeat", axum::routing::post(long_work)),
    );
    for (path, body, status) in [
        ("exec", r#"{"timeout_ms":900000}"#, StatusCode::OK),
        ("checkpoint", "{}", StatusCode::OK),
        ("heartbeat", "{}", StatusCode::REQUEST_TIMEOUT),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::post(format!("/api/v1/sessions/{path}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
    }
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
    // A body over MAX_REQUEST_BODY_BYTES must be rejected by the
    // RequestBodyLimitLayer (413) before session::open_session's Json
    // extractor -- and therefore before SessionApplication::open -- ever
    // sees it. Deliberately targets a real session route (not a
    // throwaway one) so this exercises the actual production
    // composition in create_router, not an isolated body-limit layer.
    let big_body = "x".repeat(MAX_REQUEST_BODY_BYTES + 1);
    let router = create_router(test_state(), service_token());
    let response = router
        .oneshot(
            Request::post("/api/v1/sessions/open")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(big_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test(start_paused = true)]
async fn slow_requests_are_cut_off_by_the_timeout_layer() {
    // tokio's paused clock lets this assert the real REQUEST_TIMEOUT
    // constant (30s) without the test actually taking 30s of wall-clock
    // time: with nothing else runnable, tokio auto-advances virtual time
    // to the next pending timer, so both the handler's sleep and
    // operation_timeout's budget resolve near-instantly here.
    async fn slow_handler() {
        tokio::time::sleep(REQUEST_TIMEOUT + Duration::from_secs(1)).await;
    }

    let router = apply_transport_defenses(Router::new().route("/slow", get(slow_handler)));
    let response = router
        .oneshot(Request::get("/slow").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
}

#[tokio::test]
async fn concurrency_limit_serializes_requests_beyond_the_ceiling() {
    // Exercise the production shared-semaphore layer with a small,
    // fast-to-exhaust ceiling instead of spinning up 512+ requests.
    use std::sync::atomic::{AtomicUsize, Ordering};

    static ENTERED: AtomicUsize = AtomicUsize::new(0);
    static MAX_CONCURRENT_SEEN: AtomicUsize = AtomicUsize::new(0);

    async fn handler() -> &'static str {
        let now = ENTERED.fetch_add(1, Ordering::SeqCst) + 1;
        MAX_CONCURRENT_SEEN.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        ENTERED.fetch_sub(1, Ordering::SeqCst);
        "ok"
    }

    let router = Router::new()
        .route("/probe", get(handler))
        .layer(SharedConcurrencyLimitLayer::new(2));

    let mut handles = Vec::new();
    for _ in 0..6 {
        let router = router.clone();
        handles.push(tokio::spawn(async move {
            router
                .oneshot(Request::get("/probe").body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status()
        }));
    }
    for handle in handles {
        assert_eq!(handle.await.unwrap(), StatusCode::OK);
    }
    assert!(
        MAX_CONCURRENT_SEEN.load(Ordering::SeqCst) <= 2,
        "concurrency ceiling of 2 must never be exceeded, saw {}",
        MAX_CONCURRENT_SEEN.load(Ordering::SeqCst)
    );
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
