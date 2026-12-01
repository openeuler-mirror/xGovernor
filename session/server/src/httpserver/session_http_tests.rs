use super::*;
use crate::httpserver::{deployment::SessionDeployment, session::SessionHttpState};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use platform_contracts_agent::RuntimeEvent;
use platform_contracts_agent::{
    AgentRuntime, RuntimeCancelRequest, RuntimeCapability, RuntimeError, RuntimeEventReceiver,
    RuntimeExecutionContext, RuntimeInteractionRequest as RuntimeInteractionInput,
    RuntimeStartRequest, RuntimeTurnRequest as RuntimeTurnInput,
};
use platform_contracts_sandbox::ProviderLifecycle;
use session_contract::{SessionOpenRequest, SessionSubmitReceipt};
use session_core::application::{SessionRepository, TurnIdGenerator};
use session_core::{
    Clock, NormalizedSessionEnvironment, RuntimeIdGenerator, SecurityContext, SessionApplication,
    SessionDomainError, SessionEnvironmentNormalizer, SessionListPage, SessionRecord,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use tower::ServiceExt;
fn service_token() -> super::super::auth::ServiceToken {
    super::super::auth::ServiceToken::new("service-token".into()).unwrap()
}

struct EmptyRepository;
#[async_trait]
impl SessionRepository for EmptyRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(Some(test_record()))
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

fn test_record() -> SessionRecord {
    SessionRecord {
        runtime_id: "runtime-1".into(),
        conversation_id: "conversation-1".into(),
        sender_id: "sender-1".into(),
        status: session_core::SessionStatus::Idle,
        created_at_ms: 1,
        updated_at_ms: 1,
        workspace: session_core::WorkspaceFacts {
            workspace_id: "workspace-1".into(),
            root: ".".into(),
            access: session_core::WorkspaceAccess::ReadWrite,
            revision: None,
            metadata: serde_json::Value::Null,
        },
        isolation: session_core::IsolationFacts {
            boundary: session_core::IsolationBoundary::Host,
            workspace_access: session_core::WorkspaceAccess::ReadWrite,
            network: session_core::NetworkIsolation::None,
            metadata: serde_json::Value::Null,
        },
        capabilities: session_core::EffectiveCapabilities {
            sandbox: Default::default(),
            runtime: [
                session_core::RuntimeCapability::ModelOverride,
                session_core::RuntimeCapability::ReasoningControl,
                session_core::RuntimeCapability::Interaction,
            ]
            .into_iter()
            .collect(),
        },
        runtime: session_core::OpaqueRuntimeState {
            runtime_kind: "test".into(),
            schema_version: 1,
            state: serde_json::Value::Null,
        },
        llm: None,
        lease: None,
        lineage: None,
        last_error: None,
        tenant_id: None,
        created_by: "test".to_string(),
    }
}

/// A repository containing a pre-existing session.
struct ExistingRepository;

#[async_trait]
impl SessionRepository for ExistingRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        let record = test_record();
        Ok(Some(record))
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

struct FixedTurnId;

impl TurnIdGenerator for FixedTurnId {
    fn next_turn_id(&self) -> String {
        "turn-http".into()
    }
}

impl RuntimeIdGenerator for FixedTurnId {
    fn next_runtime_id(&self) -> String {
        "runtime-http".into()
    }
}

impl Clock for FixedTurnId {
    fn now_ms(&self) -> u64 {
        42
    }
}

struct UnusedEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for UnusedEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        unreachable!("HTTP turn test does not open a session")
    }
}

#[derive(Default)]
struct CompletingRuntime {
    checkpoint_exports: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

#[async_trait]
impl AgentRuntime for CompletingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::new()
    }

    async fn export_checkpoint_state(
        &self,
        _runtime_id: &str,
    ) -> Result<platform_contracts_agent::RuntimeStateSnapshot, RuntimeError> {
        if let Some(counter) = &self.checkpoint_exports {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Err(RuntimeError::UnsupportedCapability {
            capability: "checkpoint".into(),
        })
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = mpsc::channel(1);
        tx.send(RuntimeEvent::Completed {
            outcome: platform_contracts_agent::RuntimeTurnOutcome::Complete,
            usage: platform_contracts_agent::RuntimeUsage::default(),
        })
        .await
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

fn test_router() -> Router {
    test_router_with_deployment(SessionDeployment::for_test())
}

fn test_router_with_deployment(deployment: SessionDeployment) -> Router {
    let router = session_router(Arc::new(SessionHttpState::with_deployment(
        SessionApplication::new(
            Arc::new(CompletingRuntime::default()),
            std::collections::HashMap::new(),
            Arc::new(EmptyRepository),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(UnusedEnvironment),
            Arc::new(FixedTurnId),
        ),
        Arc::new(deployment),
    )));
    super::super::auth::security_layer(router, service_token())
}

#[cfg(unix)]
#[tokio::test]
async fn named_session_open_returns_a_redacted_catalog_entry_error() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("models.json");
    std::fs::write(&path, br#"{"schema":1,"models":{"solver":{
        "provider":"openai","model":"example","api":"openai-completions",
        "api_base":"http://user:credential-canary@models.invalid/v1","credential_ref":"env:MODEL_KEY"
    }}}"#).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let app = test_router_with_deployment(SessionDeployment::for_test_with_model_catalog(&path));
    let response = app.oneshot(
        Request::post("/api/v1/sessions/open")
            .header("authorization", "Bearer service-token")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"conversation_id":"conversation-1","sender_id":"sender-1","llm":{"profile":"solver"}}"#))
            .unwrap(),
    ).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let raw = response.into_body().collect().await.unwrap().to_bytes();
    let error: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    let message = error["message"].as_str().unwrap();
    assert!(message.contains("'solver'") && message.contains("api_base must not contain userinfo"));
    assert!(!message.contains("credential-canary") && !message.contains("models.invalid"));
}

fn test_router_with_record() -> Router {
    let router = session_router(Arc::new(SessionHttpState::for_test(
        SessionApplication::new(
            Arc::new(CompletingRuntime::default()),
            std::collections::HashMap::new(),
            Arc::new(ExistingRepository),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(UnusedEnvironment),
            Arc::new(FixedTurnId),
        ),
    )));
    super::super::auth::security_layer(router, service_token())
}

#[test]
fn every_terminal_event_has_an_explicit_sse_name() {
    let failed = SessionEvent::TurnFailed {
        runtime_id: "runtime-1".into(),
        turn_id: "turn-1".into(),
        error: session_contract::SessionTurnFailure {
            code: "failed".into(),
            message: "failed".into(),
            retryable: false,
            details: serde_json::Value::Null,
        },
        usage: session_contract::SessionUsage::default().into(),
    };
    assert_eq!(session_event_name(&failed), "turn_failed");
}

#[test]
fn transport_error_uses_protocol_status_and_body() {
    let response = session_error(SessionWireError::NotFound {
        runtime_id: "missing".into(),
    });
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[test]
fn receipt_type_is_the_protocol_contract() {
    let receipt = SessionSubmitReceipt {
        runtime_id: "runtime-1".into(),
        turn_id: "turn-1".into(),
        accepted_kind: session_contract::SessionAcceptedInputKind::Turn,
    };
    assert_eq!(receipt.turn_id, "turn-1");
}

#[tokio::test]
async fn http_receipt_links_to_sse_terminal_event() {
    let app = test_router();
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sessions/turns")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1","text":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let receipt: SessionSubmitReceipt = serde_json::from_slice(&body).unwrap();
    assert_eq!(receipt.turn_id, "turn-http");

    let response = app
        .oneshot(
            Request::get(format!(
                "/api/v1/sessions/{}/turns/{}/events",
                receipt.runtime_id, receipt.turn_id
            ))
            .header("authorization", "Bearer service-token")
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert!(body.contains("event: turn_completed"));
    assert!(body.contains(r#""runtime_id":"runtime-1""#));
    assert!(body.contains(r#""turn_id":"turn-http""#));
}

#[tokio::test]
async fn close_detach_and_heartbeat_are_reachable_over_http() {
    let app = test_router();

    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sessions/heartbeat")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let heartbeat: session_contract::SessionHeartbeatResponse =
        serde_json::from_slice(&body).unwrap();
    assert!(
        heartbeat.accepted,
        "no lease table wired: heartbeat is a no-op accept"
    );

    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sessions/detach")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let response = app
        .oneshot(
            Request::post("/api/v1/sessions/close")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let control: session_contract::SessionControlResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        control.status,
        session_contract::SessionLifecycleStatus::Closed
    );
}

#[tokio::test]
async fn external_operation_routes_reach_the_application() {
    for (route, body) in [
        ("exec", r#"{"runtime_id":"runtime-1","command":["true"]}"#),
        ("files/read", r#"{"runtime_id":"runtime-1","path":"file"}"#),
        (
            "files/write",
            r#"{"runtime_id":"runtime-1","path":"file","content_base64":""}"#,
        ),
    ] {
        let response = test_router_with_record()
            .oneshot(
                Request::post(format!("/api/v1/sessions/{route}"))
                    .header("authorization", "Bearer service-token")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }
}

#[tokio::test]
async fn cancel_accepts_without_requiring_a_lease() {
    let app = test_router();
    let response = app
        .oneshot(
            Request::post("/api/v1/sessions/cancel")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn fork_surfaces_unsupported_capability_when_the_adapter_cannot_export_state() {
    let app = test_router();
    let response = app
        .oneshot(
            Request::post("/api/v1/sessions/fork")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"parent_runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    // CompletingRuntime does not override `export_state`, so the trait's
    // default `UnsupportedCapability` should surface as a 422 over HTTP.
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

/// `get` always misses — models a fresh deployment with no prior
/// sessions, so `open()` always takes the create path (not the
/// re-attach-to-an-existing-record path).
struct NoRecordRepository;

#[async_trait]
impl SessionRepository for NoRecordRepository {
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

struct RecordingProvider {
    local: Arc<platform_sandbox::local::LocalProvider>,
    creates: std::sync::Mutex<Vec<serde_json::Value>>,
}

#[async_trait]
impl ProviderLifecycle for RecordingProvider {
    async fn create(
        &self,
        mut request: platform_contracts_sandbox::ProviderCreateRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderInstance,
        platform_contracts_sandbox::ProviderControlError,
    > {
        self.creates.lock().unwrap().push(request.provider_options);
        request.provider_options = serde_json::json!({"workspace_root":std::env::temp_dir()});
        self.local.create(request).await
    }

    async fn load(
        &self,
        _: platform_contracts_sandbox::ProviderLoadRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderInstance,
        platform_contracts_sandbox::ProviderControlError,
    > {
        unreachable!()
    }

    async fn pause(
        &self,
        _: platform_contracts_sandbox::ProviderPauseRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderSnapshot,
        platform_contracts_sandbox::ProviderControlError,
    > {
        unreachable!()
    }

    async fn checkpoint(
        &self,
        _: platform_contracts_sandbox::ProviderCheckpointRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderSnapshot,
        platform_contracts_sandbox::ProviderControlError,
    > {
        unreachable!()
    }

    async fn delete(
        &self,
        request: platform_contracts_sandbox::ProviderDeleteRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderDeleteOutcome,
        platform_contracts_sandbox::ProviderControlError,
    > {
        self.local.delete(request).await
    }

    async fn inspect(
        &self,
        _: platform_contracts_sandbox::ProviderInspectRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderInstanceStatus,
        platform_contracts_sandbox::ProviderControlError,
    > {
        unreachable!()
    }

    async fn list_instances(
        &self,
    ) -> Result<
        Vec<platform_contracts_sandbox::ProviderInstance>,
        platform_contracts_sandbox::ProviderControlError,
    > {
        unreachable!()
    }
}

fn recording_manager() -> (
    Arc<platform_sandbox::quota::InstanceManager>,
    Arc<RecordingProvider>,
) {
    use platform_contracts_sandbox::ProviderKind;
    use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
    use platform_sandbox::{OperationAttach, SqliteProviderInstanceLedger};

    let local = Arc::new(platform_sandbox::local::LocalProvider::new());
    let provider = Arc::new(RecordingProvider {
        local: Arc::clone(&local),
        creates: std::sync::Mutex::new(Vec::new()),
    });
    let attach: Arc<dyn OperationAttach> = local;
    let manager = InstanceManager::new(
        provider.clone(),
        attach,
        Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
        ProviderKind("local".into()),
        InstanceManagerConfig::new(10),
    );
    (Arc::new(manager), provider)
}

#[tokio::test]
async fn invalid_git_workspace_is_rejected_before_e2b_allocation_for_either_agent() {
    let providers = ["e2b".to_owned()];
    let environments: [Arc<dyn SessionEnvironmentNormalizer>; 2] = [
        Arc::new(session_core::SessionEnvironment::new(
            platform_agent_pi::PiEnvironment::new("/unused", providers.clone()),
        )),
        Arc::new(session_core::SessionEnvironment::new(
            platform_agent_xiaoo::XiaooEnvironment::new("/unused", providers),
        )),
    ];
    for environment in environments {
        let (manager, provider) = recording_manager();
        let app = SessionApplication::new(
            Arc::new(CompletingRuntime::default()),
            std::collections::HashMap::from([("e2b".into(), manager)]),
            Arc::new(NoRecordRepository),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            environment,
            Arc::new(FixedTurnId),
        );
        let context = SecurityContext::new("tester");
        for (url, subdirectory, diagnostic) in [
            (
                "https://git:credential-canary@example.invalid/repo",
                None,
                "credentials",
            ),
            ("https://example.invalid/repo", Some("src"), "subdirectory"),
        ] {
            let request = serde_json::from_value(serde_json::json!({
                "conversation_id": "conversation", "sender_id": "tester",
                "workspace": {"kind": "git", "url": url, "subdirectory": subdirectory},
                "ext": {"runtime_pi": {"backend_id": "e2b"}, "xiaoo": {"backend_id": "e2b"}}
            }))
            .unwrap();
            let error = app.open(&context, request).await.unwrap_err();
            assert!(matches!(
                error,
                SessionDomainError::InvalidRequest { message }
                    if message.contains(diagnostic) && !message.contains("credential-canary")
            ));
        }
        assert!(provider.creates.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn public_open_requires_a_known_docker_template_before_provider_create() {
    let (local, local_calls) = recording_manager();
    let (docker, docker_calls) = recording_manager();
    let router = session_router(Arc::new(SessionHttpState::for_test(
        SessionApplication::new(
            Arc::new(CompletingRuntime::default()),
            std::collections::HashMap::from([("local".into(), local), ("docker".into(), docker)]),
            Arc::new(NoRecordRepository),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(
                session_core::SessionEnvironment::new(platform_agent_pi::PiEnvironment::new(
                    "/unused",
                    vec!["docker".into()],
                ))
                .with_deployment_templates(),
            ),
            Arc::new(FixedTurnId),
        ),
    )));
    let app = super::super::auth::security_layer(router, service_token());
    let post = |body: &'static str| {
        Request::post("/api/v1/sessions/open")
            .header("authorization", "Bearer service-token")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap()
    };
    for body in [
        r#"{"conversation_id":"c1","sender_id":"s1","workspace":{"kind":"local_path","path":"/unused"}}"#,
        r#"{"conversation_id":"c1","sender_id":"s1","ext":{"runtime_pi":{"backend_id":"local"}}}"#,
        r#"{"conversation_id":"c1","sender_id":"s1","template":"unknown","ext":{"runtime_pi":{"backend_id":"docker"}}}"#,
        r#"{"conversation_id":"c1","sender_id":"s1","ext":{"runtime_pi":{"backend_id":"docker"}}}"#,
    ] {
        assert_eq!(
            app.clone().oneshot(post(body)).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert!(local_calls.creates.lock().unwrap().is_empty());
    assert!(docker_calls.creates.lock().unwrap().is_empty());

    let response = app.oneshot(post(
        r#"{"conversation_id":"c1","sender_id":"s1","template":"isolated","ext":{"runtime_pi":{"backend_id":"docker"}}}"#,
    )).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["workspace"]["root"], "/workspace/repo");
    assert_eq!(body["isolation"]["network"], "isolated");
    assert_eq!(
        *docker_calls.creates.lock().unwrap(),
        vec![serde_json::json!({
            "image":"example/tool:1", "network_mode":"none",
            "workspace_root":"/workspace/repo", "bootstrap":true
        })]
    );
}

#[tokio::test]
async fn slash_and_regular_turns_share_strict_json_and_public_field_admission() {
    let (app, state) = test_router_with_state();
    let post = |body: &'static str| {
        Request::post("/api/v1/sessions/turns")
            .header("authorization", "Bearer service-token")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap()
    };
    for body in [
        r#"{"runtime_id":"runtime-1","text":"/xg-go task","llm":{"profile":"example","api_key":null}}"#,
        r#"{"runtime_id":"runtime-1","text":"/xg-go task","llm":{"profile":"example","profile":"another"}}"#,
        r#"{"runtime_id":"runtime-1","text":"/xg-go task","ext":{"xiaoo":{"model_profiles":null}}}"#,
        r#"{"runtime_id":"runtime-1","text":"/xg-go task","ext":{"xg_go":{"unknown-untrusted-name":true}}}"#,
        r#"{"runtime_id":"runtime-1","text":"hello","llm":null}"#,
    ] {
        let response = app.clone().oneshot(post(body)).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let raw = response.into_body().collect().await.unwrap().to_bytes();
        let error: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(error["code"], "invalid_request");
        assert!(!String::from_utf8_lossy(&raw).contains("unknown-untrusted-name"));
    }
    assert!(state.streams.lock().await.is_empty());

    let response = app
        .clone()
        .oneshot(post(r#"{"runtime_id":"runtime-1","text":"/xg-go task"}"#))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let raw = response.into_body().collect().await.unwrap().to_bytes();
    let error: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(error["code"], "unavailable");

    let response = app
        .oneshot(post(r#"{"runtime_id":"runtime-1","text":"hello"}"#))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(!state.streams.lock().await.is_empty());
}

#[tokio::test]
async fn malformed_path_and_query_use_session_error_shape() {
    let app = test_router();
    for path in [
        "/api/v1/checkpoints?limit=untrusted-value",
        "/api/v1/sessions/%FF/turns/turn-1/events",
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::get(path)
                    .header("authorization", "Bearer service-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let raw = response.into_body().collect().await.unwrap().to_bytes();
        let error: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(error["code"], "invalid_request");
        assert!(!String::from_utf8_lossy(&raw).contains("untrusted-value"));
    }
}

/// Like [`test_router`], but also returns the [`Arc<SessionHttpState>`]
/// so a test can inspect `streams` directly (e.g.
/// [`SessionHttpState::pending_stream_count`]) instead of only observing
/// it indirectly through HTTP responses.
fn test_router_with_state() -> (Router, Arc<SessionHttpState>) {
    let state = Arc::new(SessionHttpState::for_test(SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        std::collections::HashMap::new(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )));
    let router = super::super::auth::security_layer(session_router(state.clone()), service_token());
    (router, state)
}

#[tokio::test]
async fn close_session_sweeps_any_unclaimed_stream_for_that_runtime_id() {
    let (app, state) = test_router_with_state();

    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sessions/turns")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1","text":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        state
            .streams
            .lock()
            .await
            .values()
            .map(|turns| turns.len())
            .sum::<usize>(),
        1,
        "submit_turn must register a stream that nobody has attached to yet"
    );

    let response = app
        .oneshot(
            Request::post("/api/v1/sessions/close")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        state
            .streams
            .lock()
            .await
            .values()
            .map(|turns| turns.len())
            .sum::<usize>(),
        0,
        "close_session must sweep unclaimed streams for the closed runtime_id, \
             not wait out Duration::from_secs(300)"
    );
}

#[tokio::test]
async fn sweep_expired_streams_removes_entries_past_the_ttl_and_keeps_fresh_ones() {
    let streams: Mutex<HashMap<String, HashMap<String, StreamEntry>>> = Mutex::new(HashMap::new());
    {
        let mut guard = streams.lock().await;
        let (_tx, rx_old) = mpsc::channel::<SessionEvent>(1);
        guard.entry("runtime-1".to_string()).or_default().insert(
            "turn-old".to_string(),
            StreamEntry {
                receiver: rx_old,
                // Comfortably past Duration::from_secs(300). Subtracting from
                // `Instant::now()` is safe here: on every platform this
                // test runs on, the monotonic clock's origin is long
                // before "now minus a few seconds" (e.g. process/boot
                // time), so this cannot underflow.
                registered_at: Instant::now() - Duration::from_secs(300) - Duration::from_secs(1),
            },
        );
        let (_tx, rx_fresh) = mpsc::channel::<SessionEvent>(1);
        guard.entry("runtime-1".to_string()).or_default().insert(
            "turn-fresh".to_string(),
            StreamEntry {
                receiver: rx_fresh,
                registered_at: Instant::now(),
            },
        );
    }

    sweep_expired_streams(&streams, Duration::from_secs(300)).await;

    let guard = streams.lock().await;
    let remaining: Vec<&str> = guard
        .get("runtime-1")
        .map(|turns| turns.keys().map(String::as_str).collect())
        .unwrap_or_default();
    assert_eq!(
        remaining,
        vec!["turn-fresh"],
        "only the TTL-expired entry should have been swept"
    );
}

#[tokio::test]
async fn sweep_expired_streams_prunes_the_runtime_id_entirely_once_it_has_no_turns_left() {
    let streams: Mutex<HashMap<String, HashMap<String, StreamEntry>>> = Mutex::new(HashMap::new());
    {
        let mut guard = streams.lock().await;
        let (_tx, rx) = mpsc::channel::<SessionEvent>(1);
        guard.entry("runtime-1".to_string()).or_default().insert(
            "turn-old".to_string(),
            StreamEntry {
                receiver: rx,
                registered_at: Instant::now() - Duration::from_secs(300) - Duration::from_secs(1),
            },
        );
    }

    sweep_expired_streams(&streams, Duration::from_secs(300)).await;

    assert!(
        streams.lock().await.is_empty(),
        "a runtime_id with no remaining turns must not linger as an empty inner map"
    );
}

#[tokio::test]
async fn successful_close_preserves_other_sessions_pending_streams() {
    let (app, state) = test_router_with_state();
    let (closed_sender, closed_receiver) = mpsc::channel(1);
    let (other_sender, other_receiver) = mpsc::channel(1);
    register_stream(&state.streams, "runtime-1", "turn-closed", closed_receiver).await;
    register_stream(&state.streams, "runtime-2", "turn-other", other_receiver).await;

    let response = app
        .oneshot(
            Request::post("/api/v1/sessions/close")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let streams = state.streams.lock().await;
    assert!(!streams.contains_key("runtime-1"));
    assert_eq!(streams["runtime-2"].len(), 1);
    assert!(streams["runtime-2"].contains_key("turn-other"));
    assert!(closed_sender.is_closed());
    assert!(!other_sender.is_closed());
}

#[tokio::test]
async fn successful_close_preserves_an_already_claimed_terminal_stream() {
    let (app, state) = test_router_with_state();
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sessions/turns")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1","text":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let receipt: SessionSubmitReceipt = serde_json::from_slice(&body).unwrap();
    let stream = app
        .clone()
        .oneshot(
            Request::get(format!(
                "/api/v1/sessions/{}/turns/{}/events",
                receipt.runtime_id, receipt.turn_id
            ))
            .header("authorization", "Bearer service-token")
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    assert!(state.streams.lock().await.is_empty());

    let response = app
        .oneshot(
            Request::post("/api/v1/sessions/close")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"runtime_id":"runtime-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(Duration::from_secs(2), stream.into_body().collect())
        .await
        .expect("claimed SSE must terminate after the completed turn")
        .unwrap()
        .to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(body.matches("event: turn_completed").count(), 1);
    assert!(body.contains(&receipt.runtime_id));
    assert!(body.contains(&receipt.turn_id));
}

struct CloseTestRuntime {
    fail_stop: bool,
    stops: std::sync::atomic::AtomicU32,
}

#[async_trait]
impl AgentRuntime for CloseTestRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        CompletingRuntime::default().capabilities()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        CompletingRuntime::default().start(request, context).await
    }

    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
        self.stops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fail_stop {
            Err(RuntimeError::WorkerUnavailable {
                message: "test stop failure".into(),
                retryable: true,
            })
        } else {
            CompletingRuntime::default().stop(runtime_id).await
        }
    }

    async fn attach(
        &self,
        runtime_id: &str,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        CompletingRuntime::default()
            .attach(runtime_id, context)
            .await
    }

    async fn check_alive(&self, runtime_id: &str) -> Result<bool, RuntimeError> {
        CompletingRuntime::default().check_alive(runtime_id).await
    }

    async fn submit_turn(
        &self,
        input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        CompletingRuntime::default().submit_turn(input).await
    }

    async fn answer_interaction(&self, input: RuntimeInteractionInput) -> Result<(), RuntimeError> {
        CompletingRuntime::default().answer_interaction(input).await
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        CompletingRuntime::default().cancel(request).await
    }
}

struct CloseTestRepository {
    fail_save: bool,
    saves: std::sync::atomic::AtomicU32,
}

#[async_trait]
impl SessionRepository for CloseTestRepository {
    async fn get(&self, runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        ExistingRepository.get(runtime_id).await
    }

    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        self.saves.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(record.status, session_core::SessionStatus::Closed);
        if self.fail_save {
            Err(SessionDomainError::Internal {
                message: "test persistence failure".into(),
                source: None,
            })
        } else {
            ExistingRepository.save(record).await
        }
    }

    async fn list_active(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        ExistingRepository.list_active(tenant_id, limit).await
    }
}

async fn failed_close_preserves_streams(
    _token: &str,
    writer: &str,
    fail_stop: bool,
    fail_save: bool,
    expected: StatusCode,
    expected_stops: u32,
    expected_saves: u32,
) {
    use super::super::auth::security_layer;
    use session_core::session_lease::SessionLeaseTable;
    use std::sync::atomic::{AtomicU32, Ordering};

    let runtime = Arc::new(CloseTestRuntime {
        fail_stop,
        stops: AtomicU32::new(0),
    });
    let repository = Arc::new(CloseTestRepository {
        fail_save,
        saves: AtomicU32::new(0),
    });
    let leases = Arc::new(SessionLeaseTable::new());
    leases.acquire("runtime-1", "writer-a", None, None).await;
    let state = Arc::new(SessionHttpState::for_test(
        SessionApplication::new(
            runtime.clone(),
            HashMap::new(),
            repository.clone(),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(UnusedEnvironment),
            Arc::new(FixedTurnId),
        )
        .with_lease_table(leases),
    ));
    let app = security_layer(session_router(state.clone()), service_token());
    let (sender, receiver) = mpsc::channel(1);
    let (expiring_sender, expiring_receiver) = mpsc::channel(1);
    let (other_sender, other_receiver) = mpsc::channel(1);
    register_stream(&state.streams, "runtime-1", "turn-owner", receiver).await;
    register_stream(
        &state.streams,
        "runtime-1",
        "turn-expiring",
        expiring_receiver,
    )
    .await;
    register_stream(&state.streams, "runtime-2", "turn-other", other_receiver).await;
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sessions/close")
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"runtime_id":"runtime-1", "lease":{"client_id":writer}})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), expected);
    assert_eq!(runtime.stops.load(Ordering::SeqCst), expected_stops);
    assert_eq!(repository.saves.load(Ordering::SeqCst), expected_saves);
    {
        let streams = state.streams.lock().await;
        assert_eq!(streams["runtime-1"].len(), 2);
        assert_eq!(streams["runtime-2"].len(), 1);
    }
    assert!(!sender.is_closed());
    assert!(!expiring_sender.is_closed());
    assert!(!other_sender.is_closed());

    sender
        .send(SessionEvent::TurnCompleted {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-owner".into(),
            outcome: session_contract::SessionTurnOutcome::Complete,
            usage: session_contract::SessionUsage::default().into(),
        })
        .await
        .unwrap();
    drop(sender);
    let stream = app
        .oneshot(
            Request::get("/api/v1/sessions/runtime-1/turns/turn-owner/events")
                .header("authorization", "Bearer service-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    let body = tokio::time::timeout(Duration::from_secs(2), stream.into_body().collect())
        .await
        .expect("owner must receive the preserved terminal event")
        .unwrap()
        .to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(body.matches("event: turn_completed").count(), 1);
    assert!(body.contains("runtime-1"));
    assert!(body.contains("turn-owner"));

    state
        .streams
        .lock()
        .await
        .get_mut("runtime-1")
        .unwrap()
        .get_mut("turn-expiring")
        .unwrap()
        .registered_at = Instant::now() - state.stream_entry_ttl - Duration::from_secs(1);
    sweep_expired_streams(&state.streams, state.stream_entry_ttl).await;
    let streams = state.streams.lock().await;
    assert!(!streams.contains_key("runtime-1"));
    assert_eq!(streams["runtime-2"].len(), 1);
    assert!(expiring_sender.is_closed());
    assert!(!other_sender.is_closed());
}

#[tokio::test]
async fn failed_close_from_wrong_writer_preserves_owner_streams() {
    failed_close_preserves_streams(
        "owner",
        "writer-b",
        false,
        false,
        StatusCode::CONFLICT,
        0,
        0,
    )
    .await;
}

#[tokio::test]
async fn failed_close_on_runtime_stop_preserves_owner_streams() {
    failed_close_preserves_streams(
        "owner",
        "writer-a",
        true,
        false,
        StatusCode::SERVICE_UNAVAILABLE,
        1,
        0,
    )
    .await;
}

#[tokio::test]
async fn failed_close_on_persistence_preserves_owner_streams_after_runtime_stop() {
    failed_close_preserves_streams(
        "owner",
        "writer-a",
        false,
        true,
        StatusCode::INTERNAL_SERVER_ERROR,
        1,
        1,
    )
    .await;
}

#[tokio::test]
async fn slash_and_bound_mcp_share_a_durable_budget_approved_preparation() {
    use crate::run_entry::SessionRunApplication;
    use serde_json::{json, Value};
    use session_core::{SessionLeaseTable, SqliteSessionRepository};
    use std::path::PathBuf;

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.sqlite");
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let mut source = test_record();
    source.capabilities.runtime.extend([
        session_core::RuntimeCapability::Checkpoint,
        session_core::RuntimeCapability::StateExport,
    ]);
    source
        .capabilities
        .sandbox
        .insert(session_core::SandboxCapability::Snapshot);
    source.isolation.metadata = json!({"backend_id":"local"});
    records.save(source).await.unwrap();
    let local = Arc::new(platform_sandbox::local::LocalProvider::new());
    let manager = platform_sandbox::quota::InstanceManager::new(
        local.clone(),
        local,
        Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
        platform_contracts_sandbox::ProviderKind("local".into()),
        platform_sandbox::quota::InstanceManagerConfig::new(1),
    );
    let checkpoint_exports = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let leases = Arc::new(SessionLeaseTable::new());
    leases.acquire("runtime-1", "owner", None, None).await;
    let sessions = SessionApplication::new(
        Arc::new(CompletingRuntime {
            checkpoint_exports: Some(checkpoint_exports.clone()),
        }),
        [("local".into(), Arc::new(manager))].into(),
        records,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(leases);
    let config = directory.path().join("config.json");
    std::fs::write(
        &config,
        r#"{"runs_dir":"runs","algorithms_dir":"algorithms","models":{},"backends":[{"kind":"e2b","driver":"own"}]}"#,
    )
    .unwrap();
    let router = || {
        let hosted = SessionRunApplication::open(
            sessions.clone(),
            &config,
            PathBuf::from("/bin/true"),
            &database,
            Vec::new(),
        )
        .unwrap();
        crate::create_router(
            SessionHttpState::for_test(sessions.clone()).with_hosted_runs(Arc::new(hosted), None),
            service_token(),
        )
    };

    async fn send(router: Router, path: &str, body: Value) -> (StatusCode, Value) {
        let response = router
            .oneshot(
                Request::post(path)
                    .header("authorization", "Bearer service-token")
                    .header("content-type", "application/json")
                    .header("accept", "application/json, text/event-stream")
                    .header("x-xgovernor-client-id", "owner")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    let repo_config = json!({
        "budget": {"max_tokens": 1000, "max_time_ms": 30000, "max_cost_microunits": null},
        "network_policy": "offline",
        "backend": {"selection":"explicit", "backend":"e2b"},
        "requirements": {"capabilities": [], "isolation": "sandbox",
                         "joint_snapshots": true, "independent_branches": true},
        "algorithm": {"namespace":"mcts", "version":"1", "schema":"1","parameters": {}}
    });
    let goal = r#"Don't change  "the API" or C:\api --x"#;
    let mut slash = json!({
        "runtime_id":"runtime-1", "text":format!("/xg-go {goal}"), "client_request_id":"one-start",
        "lease":{"client_id":"owner"}, "ext":{"xg_go":{"config":repo_config}}
    });
    let first = router();
    let turns = "/api/v1/sessions/turns";
    let (status, preview) = send(first.clone(), turns, slash.clone()).await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    assert_eq!(preview["status"], "confirmation_required");
    assert_eq!(preview["budget"], repo_config["budget"]);
    assert_eq!(preview["goal"], goal);
    assert!(preview["confirm_token"].is_string());
    let mut without_budget = slash.clone();
    without_budget["ext"]["xg_go"]["config"]
        .as_object_mut()
        .unwrap()
        .remove("budget");
    let (status, unlimited) = send(first.clone(), turns, without_budget).await;
    assert_eq!(status, StatusCode::OK, "{unlimited}");
    assert_eq!(unlimited["status"], "confirmation_required");
    assert_eq!(
        unlimited["budget"],
        json!({"max_tokens":null,"max_time_ms":null,"max_cost_microunits":null})
    );
    let count = || {
        rusqlite::Connection::open(&database)
            .unwrap()
            .query_row("SELECT count(*) FROM hosted_run_preparations", [], |row| {
                row.get::<_, u32>(0)
            })
            .unwrap()
    };
    assert_eq!(count(), 0);
    slash["ext"]["xg_go"]["approval"] = json!({"budget":repo_config["budget"]});
    let mut missing_key = slash.clone();
    missing_key
        .as_object_mut()
        .unwrap()
        .remove("client_request_id");
    let (status, rejected) = send(first.clone(), turns, missing_key).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["code"], "invalid_request");
    assert_eq!(count(), 0);
    let mut missing_config = slash.clone();
    missing_config["ext"]["xg_go"] = json!({"algorithm":"mcts"});
    let (_, rejected) = send(first.clone(), turns, missing_config).await;
    assert_eq!(rejected["code"], "invalid_request");
    let mut costly = slash.clone();
    costly["ext"]["xg_go"]["approval"]["budget"]["max_cost_microunits"] = json!(1);
    costly["ext"]["xg_go"]["config"]["budget"]["max_cost_microunits"] = json!(1);
    let (status, rejected) = send(first.clone(), turns, costly).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert!(
        rejected.to_string().contains("monetary budget"),
        "{rejected}"
    );
    // No durable preparation means there is nothing for the snapshot worker to claim.
    assert_eq!(count(), 0);
    assert_eq!(
        checkpoint_exports.load(std::sync::atomic::Ordering::SeqCst),
        0
    );

    let mut retired = slash.clone();
    retired["ext"] = json!({"mcts": slash["ext"]["xg_go"]});
    let command = format!("-- {goal}");
    retired["text"] = json!(format!("/xg-go {command}"));
    let (status, retired_preview) = send(first.clone(), turns, retired.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(retired_preview["status"], "confirmation_required");
    assert_eq!(retired_preview["goal"], goal);
    assert_eq!(retired_preview["budget"], unlimited["budget"]);
    let mut rpc = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"xg_go_command","arguments":{"command":command}}});
    let result = "/result/structuredContent/result";
    let (_, bound) = send(first.clone(), "/api/v1/sessions/runtime-1/mcp", rpc.clone()).await;
    assert_eq!(retired_preview["start_key"], "one-start");
    assert_ne!(bound.pointer(result).unwrap()["start_key"], "one-start");
    let task = format!("--task generic --ref fixture {command}");
    rpc["params"]["arguments"]["command"] = json!(task);
    let (_, mut http) = send(first.clone(), "/api/v1/mcp", rpc).await;
    assert!(http["result"]["content"][1]["text"]
        .as_str()
        .unwrap()
        .contains("不限"));
    let http = http.pointer_mut(result).unwrap();
    for field in ["start_key", "confirm_token"] {
        http[field] = retired_preview[field].clone();
    }
    assert_eq!(http, &retired_preview);
    assert_eq!(count(), 0);

    let (status, receipt) = send(first.clone(), turns, slash.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["status"], "preparing");
    assert!(receipt.get("run_id").is_none());
    drop(first);

    let restarted = router();
    let mut call = json!({"jsonrpc":"2.0","id":42,"method":"tools/call","params":{
        "name":"run_start", "arguments":{
            "start_key":"one-start", "goal":goal, "content":"",
            "code_source":{"kind":"snapshot","state_id":"session_workspace"},
            "config":repo_config, "approval":slash["ext"]["xg_go"]["approval"]
        }
    }});
    let bound = "/api/v1/sessions/runtime-1/mcp";
    let (status, initialized) = send(
        restarted.clone(),
        bound,
        json!({
            "jsonrpc":"2.0", "id":41, "method":"initialize",
            "params":{"protocolVersion":"2024-11-05"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(initialized["result"]["protocolVersion"], "2025-11-25");
    let (status, replay) = send(restarted.clone(), bound, call.clone()).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["result"]["structuredContent"]["result"], receipt);
    call["params"]["arguments"]["goal"] = json!("different goal");
    let (_, conflict) = send(restarted.clone(), bound, call).await;
    assert_eq!(conflict["result"]["isError"], true);
    assert_eq!(count(), 1);

    for flags in [
        "--x",
        "--param branching=1 --param branching=2",
        r#"--param task={"mode":"sweverified","arguments":{"instance_id":"fixture"}}"#,
    ] {
        retired["text"] = json!(format!("/xg-go {flags} {command}"));
        let (_, rejected) = send(restarted.clone(), turns, retired.clone()).await;
        assert_eq!(rejected["code"], "invalid_request");
    }
    retired.as_object_mut().unwrap().remove("client_request_id");
    for existing in 1..=2 {
        retired["text"] = json!(format!("/xg-go {command}"));
        let (_, preview) = send(restarted.clone(), turns, retired.clone()).await;
        let token = preview["confirm_token"].as_str().unwrap();
        retired["text"] = json!(format!("/xg-go {command} --confirm {token}"));
        let (status, accepted) = send(restarted.clone(), turns, retired.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
        assert_eq!(accepted["start_key"], preview["start_key"]);
        assert_eq!(
            send(restarted.clone(), turns, retired.clone()).await.1,
            accepted
        );
        assert_eq!(count(), existing + 1);
    }

    // Admit the first two preparations in reverse order and leave the third pending.
    let db = rusqlite::Connection::open(&database).unwrap();
    let preparations = db.prepare("SELECT id,json_extract(record,'$.request') FROM hosted_run_preparations ORDER BY rowid LIMIT 2")
        .unwrap().query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    use orchestration_contract::{execution::*, run::BackendKind};
    use orchestration_run_manager::{config::BackendRegistration, RunManager};
    use Capability::*;
    let backend = BackendRegistration {
        kind: BackendKind::E2b,
        capabilities: BackendCapabilities {
            network_policies: [NetworkPolicy::Offline].into(),
            isolation: Isolation::Sandbox,
            joint_snapshots: true,
            independent_branches: true,
            capabilities: [PrepareRoot, Snapshot, Fork, AgentTurn, Exec, Diff].into(),
            can_reset_history: true,
        },
    };
    let manager = RunManager::open(directory.path().join("runs"), vec![backend]).unwrap();
    let mut accepted = Vec::new();
    for (id, raw) in preparations.into_iter().rev() {
        let receipt = manager
            .start_run(serde_json::from_str(&raw).unwrap())
            .unwrap();
        db.execute("UPDATE hosted_run_preparations SET run_id=?2,record=json_set(record,'$.receipt',json(?3)) WHERE id=?1",
            (&id, &receipt.run_id, serde_json::to_string(&receipt).unwrap())).unwrap();
        accepted.push(receipt.run_id);
    }
    let response = restarted
        .clone()
        .oneshot(
            Request::post(turns)
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .header("accept", "text/event-stream")
                .body(Body::from(slash.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut body = response.into_body();
    let receipt = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(std::str::from_utf8(&receipt)
        .unwrap()
        .contains("event: receipt"));
    let progress = body.frame().await.unwrap().unwrap().into_data().unwrap();
    let progress = std::str::from_utf8(&progress).unwrap();
    assert!(progress.contains("event: progress") && progress.contains("当前 · 阶段 Accepted"));
    let streamed_id = serde_json::from_str::<serde_json::Value>(
        std::str::from_utf8(&receipt)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap(),
    )
    .unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    manager.claim(&streamed_id).unwrap();
    manager
        .finish(
            &streamed_id,
            orchestration_contract::run::RunStatus::Completed,
            orchestration_contract::run::CleanupStatus::Complete,
            None,
        )
        .unwrap();
    let rest = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    let rest = std::str::from_utf8(&rest).unwrap();
    assert!(rest.contains("结束 · Completed") && rest.contains("\"terminal\":true"));
    let turn = |verb: String| {
        json!({
            "runtime_id":"runtime-1","text":format!("/xg-go {verb}"),"lease":{"client_id":"owner"}
        })
    };
    let explicit = restarted
        .clone()
        .oneshot(
            Request::post(turns)
                .header("authorization", "Bearer service-token")
                .header("content-type", "application/json")
                .header("accept", "text/event-stream")
                .body(Body::from(
                    turn(format!("follow {streamed_id} --after 1")).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(explicit.headers()["content-type"], "text/event-stream");
    let bytes = axum::body::to_bytes(explicit.into_body(), usize::MAX)
        .await
        .unwrap();
    let stream = std::str::from_utf8(&bytes).unwrap();
    let events: Vec<serde_json::Value> = stream
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["run_id"], streamed_id);
    let page = &events[1];
    assert_eq!(page["after_sequence"], 1);
    assert_eq!(page["next_sequence"], 3);
    assert_eq!(page["terminal"], true);
    let rows = page["rows"].as_array().unwrap();
    assert!(rows
        .iter()
        .any(|line| line.as_str().unwrap().starts_with("#2 ")));
    assert!(rows
        .iter()
        .all(|line| !line.as_str().unwrap().starts_with("#1 ")));
    let text = page["text"].as_str().unwrap();
    assert!(!text.contains("#1 ") && text.contains("结束 · Completed"));
    let query = |verb| send(restarted.clone(), turns, turn(verb));
    assert_eq!(query("status".into()).await.1["run"]["run_id"], accepted[1]);
    assert_eq!(query("result".into()).await.1["run"]["run_id"], accepted[1]);
    let (_, cancelled) = query("cancel".into()).await;
    assert_eq!(cancelled["run_id"], accepted[1]);
    assert_eq!(
        cancelled["status"],
        if streamed_id == accepted[1] {
            "completed"
        } else {
            "cancelling"
        }
    );
    let (_, other) = query(format!("status {}", accepted[0])).await;
    assert_eq!(
        other["run"]["status"],
        if streamed_id == accepted[0] {
            "completed"
        } else {
            "accepted"
        }
    );

    let response = restarted
        .oneshot(Request::post(bound).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}
