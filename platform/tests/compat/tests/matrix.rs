#![cfg(target_os = "linux")]

use async_trait::async_trait;
use axum::{
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use platform_agent_opencode::{OpenCodeRuntime, MIN_OPENCODE_VERSION};
use platform_agent_pi::PiRuntime;
use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::*;
use platform_contracts_sandbox::*;
use platform_execution::{start_instance, start_runtime, StartInstanceError, StartupTarget};
use platform_sandbox::{
    local::LocalProvider,
    quota::{InstanceManager, InstanceManagerConfig},
    SqliteProviderInstanceLedger,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream},
    task::JoinHandle,
};

const KEY: &str = "73146380";
const ADAPTERS: [Adapter; 3] = [Adapter::OpenCode, Adapter::Xiaoo, Adapter::Pi];
const PROBED_ADAPTERS: [Adapter; 1] = [Adapter::Pi];
const NATIVE_PI: &str = "requires Node and the locked Pi CLI; see platform/tests/compat/README.md";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Adapter {
    OpenCode,
    Xiaoo,
    Pi,
}

impl Adapter {
    fn runtime(self, dir: &Path, incompatible: bool) -> Box<dyn AgentRuntime> {
        let (name, version) = match self {
            Self::OpenCode => ("opencode", Some(MIN_OPENCODE_VERSION)),
            Self::Xiaoo => ("xiaoo", Some("5.0.0-fixture")),
            Self::Pi => ("pi", None), // fake_pi shares the installation pin with the adapter.
        };
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let extension = std::env::var_os("COMPAT_PI_EXTENSION")
            .map(PathBuf::from)
            .unwrap_or_else(|| repository.join("platform/agents/pi/extension"));
        let native_pi = extension.join("node_modules/.bin/pi");
        fs::write(
            dir.join("settings.json"),
            json!({
                "adapter": name,
                "version": if incompatible { Some("0.0.0") } else { version },
                "incompatible": incompatible,
                "fake_pi": env!("CARGO_BIN_EXE_compat-fake-pi"),
                "native_pi": native_pi,
            })
            .to_string(),
        )
        .unwrap();
        let executable = dir.join("native");
        fs::write(&executable, include_bytes!("fixtures/native.py")).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        match self {
            Self::OpenCode => Box::new(OpenCodeRuntime::new(executable).with_run_directory(dir)),
            Self::Xiaoo => Box::new(XiaooRuntime::with_caller_deadline(executable)),
            Self::Pi => Box::new(
                PiRuntime::new_with_worker(
                    dir.join("pi-sessions"),
                    PathBuf::from(env!("CARGO_BIN_EXE_compat-pi-worker")),
                )
                .unwrap()
                .with_pi_installation(executable, extension),
            ),
        }
    }
}

fn check_native_pi() {
    let extension = std::env::var_os("COMPAT_PI_EXTENSION")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../agents/pi/extension"));
    assert!(
        extension.join("node_modules/.bin/pi").is_file(),
        "{NATIVE_PI}"
    );
}

#[derive(Clone, Deserialize)]
struct Reply {
    status: u16,
    content_type: String,
    body: String,
}

#[derive(Clone, Copy, Debug)]
enum ModelCase {
    Stop,
    Length,
    Auth,
    Forbidden,
    RateLimit,
    Echo,
    Timeout,
    Connection,
}

struct ModelServer {
    endpoint: String,
    received: Arc<AtomicUsize>,
    _socket: Option<TcpSocket>,
    task: Option<JoinHandle<()>>,
}

impl ModelServer {
    async fn new(case: ModelCase) -> Self {
        let received = Arc::new(AtomicUsize::new(0));
        if matches!(case, ModelCase::Connection) {
            // Reserve the port without listening, so every native connection is refused.
            let socket = TcpSocket::new_v4().unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            return Self {
                endpoint: format!("http://{}/v1", socket.local_addr().unwrap()),
                received,
                _socket: Some(socket),
                task: None,
            };
        }
        let cases: [Reply; 2] = serde_json::from_str(include_str!(
            "../../../agents/support/tests/fixtures/model_probe_cases.json"
        ))
        .unwrap();
        let [mut success, auth] = cases;
        let reply = match case {
            ModelCase::Stop => {
                success.body = success
                    .body
                    .replace(r#""finish_reason":"length""#, r#""finish_reason":"stop""#);
                success
            }
            ModelCase::Auth => auth,
            ModelCase::Forbidden => Reply {
                status: 403,
                ..auth
            },
            ModelCase::RateLimit => Reply {
                status: 429,
                content_type: "application/json".into(),
                body: json!({"error":{"message":"Too many requests", "type":"rate_limit_error"}})
                    .to_string(),
            },
            _ => success,
        };
        let router = Router::new().route(
            "/v1/chat/completions",
            axum::routing::post({
                let received = received.clone();
                move |headers: HeaderMap, _body: String| async move {
                    let index = received.fetch_add(1, SeqCst);
                    assert_eq!(headers[header::AUTHORIZATION], format!("Bearer {KEY}"));
                    if matches!(case, ModelCase::Timeout) {
                        return std::future::pending::<Response>().await;
                    }
                    if matches!(case, ModelCase::Echo) && index > 0 {
                        let (first, last) = KEY.split_at(KEY.len() / 2);
                        let body = [
                            json!({"choices":[{"delta":{"content":format!("echo: {first}")}}]}),
                            json!({"choices":[{"delta":{"content":last}}]}),
                            json!({"error":{"code":-32000,"message":format!("upstream: {KEY}")},
                                "usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}),
                        ].map(|frame| format!("data: {frame}\n\n")).concat();
                        return ([(header::CONTENT_TYPE, "text/event-stream")], body).into_response();
                    }
                    (
                        StatusCode::from_u16(reply.status).unwrap(),
                        [(header::CONTENT_TYPE, reply.content_type)],
                        reply.body,
                    )
                        .into_response()
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            endpoint,
            received,
            _socket: None,
            task: Some(task),
        }
    }

    fn count(&self) -> usize {
        self.received.load(SeqCst)
    }
}

impl Drop for ModelServer {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Calls {
    create: usize,
    load: usize,
    delete: usize,
}

struct Provider {
    local: Arc<LocalProvider>,
    calls: std::sync::Mutex<Calls>,
}

#[async_trait]
impl ProviderLifecycle for Provider {
    async fn create(
        &self,
        request: ProviderCreateRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.calls.lock().unwrap().create += 1;
        self.local.create(request).await
    }

    async fn load(
        &self,
        request: ProviderLoadRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.calls.lock().unwrap().load += 1;
        self.local.load(request).await
    }

    async fn pause(
        &self,
        request: ProviderPauseRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        self.local.pause(request).await
    }

    async fn checkpoint(
        &self,
        request: ProviderCheckpointRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        self.local.checkpoint(request).await
    }

    async fn delete(
        &self,
        request: ProviderDeleteRequest,
    ) -> Result<ProviderDeleteOutcome, ProviderControlError> {
        self.calls.lock().unwrap().delete += 1;
        self.local.delete(request).await
    }

    async fn inspect(
        &self,
        request: ProviderInspectRequest,
    ) -> Result<ProviderInstanceStatus, ProviderControlError> {
        self.local.inspect(request).await
    }

    async fn list_instances(&self) -> Result<Vec<ProviderInstance>, ProviderControlError> {
        self.local.list_instances().await
    }
}

struct Fixture {
    root: TempDir,
    provider: Arc<Provider>,
    manager: InstanceManager,
    runtime: Box<dyn AgentRuntime>,
}

impl Fixture {
    fn new(adapter: Adapter, incompatible: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("workspace")).unwrap();
        let runtime = adapter.runtime(root.path(), incompatible);
        let local = Arc::new(LocalProvider::new());
        let provider = Arc::new(Provider {
            local: local.clone(),
            calls: Default::default(),
        });
        let manager = InstanceManager::new(
            provider.clone(),
            local,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            ProviderKind("local".into()),
            InstanceManagerConfig::new(4),
        );
        Self {
            root,
            provider,
            manager,
            runtime,
        }
    }

    fn options(&self) -> Value {
        json!({"workspace_root": self.root.path().join("workspace")})
    }

    fn request(&self, id: &str, model: &ModelServer) -> RuntimeStartRequest {
        RuntimeStartRequest {
            runtime_id: id.into(),
            conversation_id: id.into(),
            sender_id: "fixture".into(),
            workspace: RuntimeWorkspace {
                workspace_id: "fixture-workspace".into(),
                root: self.root.path().join("workspace").display().to_string(),
                access: RuntimeWorkspaceAccess::ReadWrite,
                revision: None,
                metadata: Value::Null,
            },
            state: None,
            model: (self.runtime.runtime_kind() != "opencode").then(|| ResolvedModel {
                profile: "fixture".into(),
                revision: 1,
                provider: "openai-compatible".into(),
                model: "test-model".into(),
                api: LlmApi::OpenaiCompletions,
                api_base: model.endpoint.clone(),
                capabilities: Some(LlmCapabilities {
                    context_window: Some(8000),
                    ..Default::default()
                }),
                credential: ModelCredential::new(KEY.as_bytes().to_vec()),
            }),
            binding: DeploymentBinding {
                version: 1,
                model_profile: Some("fixture".into()),
                model_revision: Some(1),
                backend: "local".into(),
                template: None,
                deployment_digest: "a".repeat(64),
            },
            ext: [
                ("xiaoo".into(), json!({"tools_enabled": false})),
                (
                    platform_agent_pi::EXT_NAMESPACE.into(),
                    json!({"backend_id": "local"}),
                ),
            ]
            .into(),
        }
    }

    fn target(&self, purpose: AdmissionPurpose, budget: Duration) -> StartupTarget {
        let mut target = StartupTarget::new(
            BackendId("local".into()),
            self.options(),
            purpose,
            AgentNetworkPolicy::Offline,
            Instant::now() + budget,
        );
        if purpose == AdmissionPurpose::Restore {
            target.snapshot = true;
            target.source = Some(ProviderSnapshotId("not-dispatched".into()));
        }
        target
    }

    async fn rejects_before_provider(
        &self,
        request: RuntimeStartRequest,
        target: StartupTarget,
    ) -> RuntimeError {
        let outcome = start_instance(
            self.runtime.as_ref(),
            &self.manager,
            "fixture".into(),
            request,
            target,
            async || Err("provider dispatch reached"),
        )
        .await;
        assert_eq!(*self.provider.calls.lock().unwrap(), Calls::default());
        match outcome {
            Ok(Err(StartInstanceError::Preflight(error))) => error,
            Ok(Err(error)) => panic!("expected preflight rejection, got {error:?}"),
            Ok(Ok(_)) => panic!("started an incompatible instance"),
            Err(error) => panic!("{error}"),
        }
    }
}

#[tokio::test]
async fn probe_keys_are_stable_and_credential_sensitive() {
    let server = ModelServer::new(ModelCase::Stop).await;
    let original = "fixture-original-credential";
    let replacement = "fixture-replacement-credential";
    for adapter in PROBED_ADAPTERS {
        let fixture = Fixture::new(adapter, false);
        let driver = fixture.runtime.agent_driver().unwrap();
        let mut start = fixture.request("probe-key", &server);
        let credential = |value: &str| ModelCredential::new(value.as_bytes().to_vec());
        start.model.as_mut().unwrap().credential = credential(original);
        let prepare = async |start: &RuntimeStartRequest| {
            let request = AdmissionRequest {
                purpose: AdmissionPurpose::SessionOpen,
                restore_mode: None,
                start,
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            let prepared = driver
                .prepare_start(&request, None, deadline)
                .await
                .unwrap();
            prepared.probe_key.unwrap()
        };
        let first = prepare(&start).await;
        assert_eq!(first, prepare(&start).await, "{adapter:?}");
        start.model.as_mut().unwrap().credential = credential(replacement);
        let rotated = prepare(&start).await;
        assert_ne!(first, rotated, "{adapter:?}");
        assert!(!format!("{first:?}").contains(original), "{adapter:?}");
        assert!(!format!("{rotated:?}").contains(replacement), "{adapter:?}");
    }
}

#[tokio::test]
async fn opencode_admission_checks_the_version_floor() {
    for (version, accepted) in [
        ("2.2.6", true),
        ("2.4.0", true),
        ("2.4.0-rc.1", false),
        ("2.2.5", false),
        ("invalid", false),
    ] {
        let fixture = Fixture::new(Adapter::OpenCode, false);
        let path = fixture.root.path().join("settings.json");
        let mut settings: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        settings["version"] = json!(version);
        fs::write(path, settings.to_string()).unwrap();
        let model = ModelServer::new(ModelCase::Stop).await;
        let request = fixture.request("versions", &model);
        let target = fixture.target(AdmissionPurpose::NewRoot, Duration::from_secs(10));
        if accepted {
            let result = start_instance(
                fixture.runtime.as_ref(),
                &fixture.manager,
                "fixture".into(),
                request,
                target,
                async || Err(()),
            )
            .await;
            assert!(
                result.is_err(),
                "{version}: admission did not reach provider dispatch"
            );
            assert_eq!(model.count(), 0);
        } else {
            let error = fixture.rejects_before_provider(request, target).await;
            assert!(
                matches!(error, RuntimeError::InvalidRequest { message, .. } if message.contains(MIN_OPENCODE_VERSION))
            );
        }
    }
}

#[tokio::test]
async fn static_and_installation_rejection_precede_create_and_load() {
    for adapter in ADAPTERS {
        for purpose in [
            AdmissionPurpose::NewRoot,
            AdmissionPurpose::SessionOpen,
            AdmissionPurpose::Restore,
        ] {
            let model = ModelServer::new(ModelCase::Stop).await;
            for incompatible in [false, true] {
                let fixture = Fixture::new(adapter, incompatible);
                let mut request = fixture.request("rejected", &model);
                if !incompatible {
                    request.workspace.root = "relative-path".into();
                }
                let error = fixture
                    .rejects_before_provider(
                        request,
                        fixture.target(purpose, Duration::from_secs(10)),
                    )
                    .await;
                assert!(
                    if adapter == Adapter::Xiaoo && incompatible {
                        matches!(error, RuntimeError::WorkerUnavailable { .. })
                    } else {
                        matches!(error, RuntimeError::InvalidRequest { ref code, .. } if (code == "invalid_start") != incompatible)
                    },
                    "{adapter:?}, {purpose:?}, incompatible={incompatible}: {error:?}"
                );
                assert_eq!(model.count(), 0, "{adapter:?}, {purpose:?}");
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires Node and the locked Pi CLI"]
async fn native_models_accept_empty_text_on_stop_or_length() {
    check_native_pi();
    for case in [ModelCase::Stop, ModelCase::Length] {
        let mut observations = Vec::new();
        for adapter in PROBED_ADAPTERS {
            let fixture = Fixture::new(adapter, false);
            let model = ModelServer::new(case).await;
            let result = start_instance(
                fixture.runtime.as_ref(),
                &fixture.manager,
                "fixture".into(),
                fixture.request("verified", &model),
                fixture.target(AdmissionPurpose::SessionOpen, Duration::from_secs(12)),
                async || {
                    // Stop at the dispatch seam. This runs only after admission succeeds.
                    Err(())
                },
            )
            .await;
            observations.push((adapter, result.is_err(), model.count()));
            if let Ok(Err(error)) = result {
                eprintln!("{adapter:?} {case:?}: {error:?}");
            }
            assert_eq!(*fixture.provider.calls.lock().unwrap(), Calls::default());
        }
        assert!(
            observations
                .iter()
                .all(|(_, admitted, requests)| *admitted && *requests == 1),
            "{case:?}: {observations:?}"
        );
    }
}

#[tokio::test]
#[ignore = "requires Node and the locked Pi CLI"]
async fn native_failures_precede_create_and_load() {
    check_native_pi();
    for (case, calls, purpose) in [
        (ModelCase::Auth, [1], AdmissionPurpose::NewRoot),
        (ModelCase::Auth, [1], AdmissionPurpose::SessionOpen),
        (ModelCase::Auth, [1], AdmissionPurpose::Restore),
        (ModelCase::Forbidden, [1], AdmissionPurpose::SessionOpen),
        (ModelCase::Connection, [0], AdmissionPurpose::SessionOpen),
        (ModelCase::Timeout, [1], AdmissionPurpose::SessionOpen),
    ] {
        assert_model_rejection(case, purpose, calls).await;
    }
}

#[tokio::test]
#[ignore = "requires Node and the locked Pi CLI"]
async fn native_rate_limit_retries_are_bounded() {
    check_native_pi();
    assert_model_rejection(ModelCase::RateLimit, AdmissionPurpose::SessionOpen, [2]).await;
}

async fn assert_model_rejection(case: ModelCase, purpose: AdmissionPurpose, calls: [usize; 1]) {
    let mut observations = Vec::new();
    for adapter in PROBED_ADAPTERS {
        let fixture = Fixture::new(adapter, false);
        let model = ModelServer::new(case).await;
        let error = fixture
            .rejects_before_provider(
                fixture.request("model-rejected", &model),
                fixture.target(
                    purpose,
                    Duration::from_secs(if matches!(case, ModelCase::Timeout) {
                        4
                    } else {
                        12
                    }),
                ),
            )
            .await;
        if matches!(case, ModelCase::Timeout) {
            assert!(
                matches!(error, RuntimeError::DeadlineExceeded { .. }),
                "{adapter:?}: {error:?}"
            );
        }
        if matches!(case, ModelCase::RateLimit) && adapter != Adapter::Xiaoo {
            assert!(
                matches!(error, RuntimeError::WorkerUnavailable { .. }),
                "{adapter:?}: {error:?}"
            );
        }
        observations.push((adapter, model.count(), error));
    }
    assert_eq!(
        observations
            .iter()
            .map(|(_, requests, _)| *requests)
            .collect::<Vec<_>>(),
        calls,
        "{purpose:?} {case:?}: {observations:?}",
    );
}

#[derive(Deserialize)]
struct FailedChild {
    pid: u32,
    directory: PathBuf,
    transient_directory: bool,
    bridge: Option<String>,
    token: Option<String>,
}

impl FailedChild {
    async fn assert_reclaimed(&self, adapter: Adapter) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while Path::new("/proc").join(self.pid.to_string()).exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{adapter:?}: startup child still exists"));
        if self.transient_directory {
            assert!(
                !self.directory.exists(),
                "{adapter:?}: private launch copy still exists"
            );
        }
        if let Some(url) = &self.bridge {
            if let Some(token) = &self.token {
                // Pi shares a supervisor bridge. Only the failed startup token is revoked.
                let status = reqwest::Client::new()
                    .post(format!("{url}/v1/workspace-root"))
                    .bearer_auth(token)
                    .send()
                    .await
                    .unwrap()
                    .status();
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{adapter:?}");
            } else {
                // OpenCode owns a separate listener for this startup.
                let address = url.strip_prefix("http://").unwrap();
                assert!(
                    TcpStream::connect(address).await.is_err(),
                    "{adapter:?}: live bridge"
                );
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires Node and the locked Pi CLI"]
async fn startup_compensation_is_scoped_to_the_failed_acquisition() {
    check_native_pi();
    for adapter in ADAPTERS {
        let fixture = Fixture::new(adapter, false);
        let existing = fixture
            .manager
            .start_acquired_instance(
                "existing".into(),
                BackendId("local".into()),
                "fixture".into(),
                fixture.options(),
            )
            .await
            .unwrap()
            .backend();
        if adapter != Adapter::OpenCode {
            let auth = ModelServer::new(ModelCase::Auth).await;
            let cold = start_runtime(
                fixture.runtime.as_ref(),
                fixture.request("existing", &auth),
                RuntimeExecutionContext {
                    operation_backend: existing.clone(),
                    network_policy: AgentNetworkPolicy::Offline,
                },
                fixture.options(),
                Instant::now() + Duration::from_secs(12),
            )
            .await;
            assert!(
                cold.is_err(),
                "{adapter:?}: existing environment admitted with bad credentials"
            );
            assert_eq!(auth.count(), 1, "{adapter:?}");
        }
        assert_eq!(
            *fixture.provider.calls.lock().unwrap(),
            Calls {
                create: 1,
                load: 0,
                delete: 0
            }
        );

        let model = ModelServer::new(ModelCase::Stop).await;
        let failed = start_instance(
            fixture.runtime.as_ref(),
            &fixture.manager,
            "fixture".into(),
            fixture.request("dispatched", &model),
            fixture.target(AdmissionPurpose::SessionOpen, Duration::from_secs(12)),
            async || fs::write(fixture.root.path().join("fail-start"), b""),
        )
        .await
        .unwrap();
        match failed {
            Err(StartInstanceError::Runtime { released: true, .. }) => (),
            Err(error) => {
                panic!("{adapter:?}: expected compensated startup failure, got {error:?}")
            }
            Ok(_) => panic!("{adapter:?}: startup accepted the injected fault"),
        }
        assert_eq!(
            model.count(),
            usize::from(adapter != Adapter::OpenCode),
            "{adapter:?}"
        );
        assert_eq!(
            *fixture.provider.calls.lock().unwrap(),
            Calls {
                create: 2,
                load: 0,
                delete: 1
            }
        );
        assert!(
            fixture.manager.backend_for("dispatched").is_err(),
            "{adapter:?}"
        );
        assert!(
            Arc::ptr_eq(&existing, &fixture.manager.backend_for("existing").unwrap()),
            "{adapter:?}"
        );
        let child: FailedChild = serde_json::from_slice(
            &fs::read(fixture.root.path().join("failed-child.json")).unwrap(),
        )
        .unwrap();
        child.assert_reclaimed(adapter).await;
        fixture.manager.stop_instance("existing").await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires Node and the locked Pi CLI"]
async fn turn_events_redact_model_credentials_across_deltas_and_errors() {
    check_native_pi();
    for adapter in PROBED_ADAPTERS {
        let fixture = Fixture::new(adapter, false);
        fs::write(fixture.root.path().join("echo-turn"), b"").unwrap();
        let upstream = ModelServer::new(ModelCase::Echo).await;
        let start = fixture.request("echo", &upstream);
        let target = fixture.target(AdmissionPurpose::SessionOpen, Duration::from_secs(12));
        let started = start_instance(
            fixture.runtime.as_ref(),
            &fixture.manager,
            "fixture".into(),
            start.clone(),
            target,
            async || Ok::<_, ()>(()),
        )
        .await
        .unwrap();
        assert!(started.is_ok(), "{adapter:?}: startup rejected");
        let mut turn = RuntimeTurnRequest {
            runtime_id: start.runtime_id,
            turn_id: "echo-turn".into(),
            text: "Echo fixture".into(),
            entry: Default::default(),
            binding: start.binding,
            reasoning_effort: None,
            model: if adapter == Adapter::Pi {
                start.model
            } else {
                None
            },
            ext: Default::default(),
        };
        let mut events = fixture.runtime.submit_turn(turn.clone()).await.unwrap();
        let expected = "upstream: [redacted]";
        let (mut text, mut thought) = (String::new(), String::new());
        let (mut diagnostic, mut interaction, mut phases) = (false, false, Vec::new());
        let failure = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let event = events.recv().await.expect("turn ended without a failure");
                let outbound = serde_json::to_string(&event).unwrap();
                assert!(!outbound.contains(KEY), "{adapter:?}: leaked credential");
                match event {
                    RuntimeEvent::OutputDelta {
                        stream_id, delta, ..
                    } if stream_id == "thinking" => thought.push_str(&delta),
                    RuntimeEvent::OutputDelta { delta, .. } => text.push_str(&delta),
                    RuntimeEvent::ToolActivity {
                        activity_id,
                        name,
                        phase,
                        ..
                    } => {
                        assert_eq!(
                            (activity_id.as_str(), name.as_str()),
                            ("[redacted]", "[redacted]")
                        );
                        phases.push(phase);
                    }
                    RuntimeEvent::InteractionRequested {
                        interaction_id,
                        options,
                        ..
                    } => {
                        assert_eq!(interaction_id, "[redacted]");
                        assert_eq!(options[0].value, "[redacted]");
                        interaction = true;
                    }
                    RuntimeEvent::Failed { error, .. } => break error,
                    RuntimeEvent::Extension { namespace, payload } if namespace == "pi.ui" => {
                        diagnostic = payload["params"]["credentials"]
                            == json!([expected, "[redacted]", "[redacted]"])
                            && payload["params"]["numeric"] == json!({"[redacted]":"[redacted]"});
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(text, "echo: [redacted]", "{adapter:?}");
        let safe_error = if adapter == Adapter::Xiaoo {
            failure.code == "acp_prompt_failed"
        } else {
            failure.message.contains(expected)
        };
        assert!(safe_error, "{adapter:?}: missing safe model error");
        use RuntimeToolActivityPhase::{Begin, End};
        let expected_phases = if adapter == Adapter::Xiaoo {
            &[][..]
        } else {
            &[Begin, End]
        };
        assert_eq!(phases, expected_phases, "{adapter:?}");
        if adapter == Adapter::Pi {
            assert_eq!(failure.details, json!(expected));
            assert_eq!(thought, "echo: [redacted]");
            assert!(diagnostic && interaction);
            turn.turn_id = "invalid-role".into();
            turn.ext.insert(
                platform_agent_pi::EXT_NAMESPACE.into(),
                json!({"max_turns": 2}),
            );
            let mut events = fixture.runtime.submit_turn(turn).await.unwrap();
            let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap()
                .unwrap();
            let RuntimeEvent::Failed { error, .. } = event else {
                panic!("expected Pi worker request error")
            };
            assert_eq!(error.code, "worker_unavailable");
            assert!(error.message.contains("invalid Pi role state"));
            assert!(error.message.contains("[redacted]") && !error.message.contains(KEY));
        }
        fixture.runtime.stop("echo").await.unwrap();
        fixture.manager.stop_instance("echo").await.unwrap();
    }
}
