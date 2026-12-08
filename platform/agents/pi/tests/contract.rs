//! Contract tests for `xgovernor-runtime-pi`, driven against a deterministic
//! fake `pi --mode rpc` process (`src/bin/fake_pi.rs`, built as the sibling
//! `fake_pi` binary target) rather than the real Pi CLI, since the sandbox
//! this crate was developed in does not have Pi installed and the point of
//! these tests is to pin down this adapter's own contract (`submit_turn`
//! returns before the turn finishes, `cancel` has real interrupt semantics,
//! the event-mapping table, the interaction round trip), not to validate
//! Pi's actual RPC protocol implementation.
//!
//! Lives under `tests/` (an integration test, not a `#[cfg(test)]` module
//! inside `src/lib.rs`) specifically so `env!("CARGO_BIN_EXE_fake_pi")` is
//! available — Cargo only defines `CARGO_BIN_EXE_<name>` while building
//! integration tests/benchmarks, not while building a package's own library
//! unit tests.
//!
//! Shared fixtures (fake pi path, `InstanceManager` wiring, in-memory
//! repository, etc.) live in `tests/support/mod.rs` and are also used by
//! `tests/restore.rs` (Phase 2 lazy-restoration tests,
//! `platform/docs/pi_session_restore_plan.md`).

mod support;
#[path = "../src/version.rs"]
mod version;

use platform_agent_pi::EXT_NAMESPACE;
use platform_contracts_agent::{
    AgentNetworkPolicy, AgentRuntime, DeploymentBinding, LlmApi, ModelCredential, ResolvedModel,
    RuntimeCancelRequest, RuntimeError, RuntimeEvent, RuntimeInteractionAnswer,
    RuntimeInteractionRequest as RuntimeInteractionInput, RuntimeStartRequest, RuntimeTurnOutcome,
    RuntimeTurnRequest as RuntimeTurnInput,
};
use serde_json::{json, Value};
use session_contract::{
    SessionExtensions, SessionOpenRequest, SessionRuntimeCapability, SessionToolActivityPhase,
    SessionToolActivityStatus, SessionTurnOutcome, SessionTurnRequest,
};
use session_core::SecurityContext;
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::{
    application, application_with_runtime, build_managers, new_pi_runtime, pi_runtime_ext,
    start_runtime, started_runtime, workspace_facts, MemoryRepository, LOCAL_BACKEND_ID,
};
use tempfile::TempDir;

#[cfg(unix)]
#[tokio::test]
async fn executable_admission_requires_the_exact_pi_version_line() {
    use std::os::unix::fs::PermissionsExt;

    let expected = version::SUPPORTED_VERSION;
    let runtime = new_pi_runtime();
    let driver = runtime.agent_driver().unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let identity = driver.probe_executable(deadline()).await.unwrap();
    assert_eq!(identity.version, expected);

    let root = TempDir::new().unwrap();
    let executable = root.path().join("pi");
    let runtime = support::new_pi_runtime_with(&executable);
    let driver = runtime.agent_driver().unwrap();
    for output in [
        expected.to_owned(),
        format!("pi {expected}\n"),
        format!("{expected}\n\n"),
        "0.84.2\n".into(),
    ] {
        std::fs::write(&executable, format!("#!/bin/sh\nprintf '%s' '{output}'\n")).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(matches!(
            driver.probe_executable(deadline()).await,
            Err(RuntimeError::InvalidRequest { message, .. }) if message == "Unsupported Pi version"
        ));
    }
}

fn model(provider: &str, name: &str, key: &str) -> ResolvedModel {
    ResolvedModel {
        profile: name.into(),
        revision: 1,
        provider: provider.into(),
        model: name.into(),
        api: LlmApi::OpenaiCompletions,
        api_base: "https://llm.example.test/v1".into(),
        capabilities: None,
        credential: ModelCredential::new(key.as_bytes().to_vec()),
    }
}

#[tokio::test]
async fn deployment_model_switch_registers_only_after_verifying_binding() {
    let workspace = TempDir::new().unwrap();
    let root = workspace.path().to_str().unwrap();
    let runtime = new_pi_runtime();
    let model = |profile: &str| ResolvedModel {
        profile: profile.into(),
        revision: 1,
        provider: "gateway".into(),
        model: profile.into(),
        api: LlmApi::OpenaiCompletions,
        api_base: format!("https://{profile}.example.test/v1"),
        capabilities: None,
        credential: ModelCredential::new(format!("{profile}-key").into_bytes()),
    };
    let default = model("default");
    let binding =
        platform_deployment::model::deployment_binding(Some(&default), "local", None, &json!({}));
    runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "bound-pi".into(),
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: workspace_facts(root),
                state: None,
                model: Some(default),
                binding: binding.clone(),
                ext: pi_runtime_ext(),
            },
            support::runtime_context(root).await,
        )
        .await
        .unwrap();
    let state = runtime.export_state("bound-pi").await.unwrap();
    let session_dir = std::path::Path::new(state.state["pi_session_dir"].as_str().unwrap());
    let command_log = session_dir
        .parent()
        .unwrap()
        .join("fake_pi_commands.ndjson");
    let registrations = || {
        std::fs::read_to_string(&command_log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|entry| entry["type"] == "register_model")
            .collect::<Vec<_>>()
    };
    assert_eq!(state.state["binding"], json!(binding));
    assert!(!session_dir.join(".xgovernor-llm.json").exists());
    let request = RuntimeTurnInput {
        runtime_id: "bound-pi".into(),
        turn_id: "turn-bound".into(),
        text: "/xgovernor-model untrusted-conversation-text".into(),
        entry: Default::default(),
        model: Some(model("alternate")),
        binding: binding.clone(),
        reasoning_effort: None,
        ext: Default::default(),
    };
    let mut mismatched = request.clone();
    mismatched.binding.deployment_digest = "different".into();
    assert!(matches!(
        runtime.submit_turn(mismatched).await,
        Err(RuntimeError::Conflict { .. })
    ));
    assert_eq!(registrations().len(), 1);
    let mut events = runtime.submit_turn(request).await.unwrap();
    while let Some(event) = events.recv().await {
        assert!(!matches!(event, RuntimeEvent::Failed { .. }));
        if matches!(event, RuntimeEvent::Completed { .. }) {
            break;
        }
    }
    let observed = registrations();
    assert_eq!(observed.len(), 2);
    assert_ne!(observed[0]["pid"], observed[1]["pid"]);
    assert_eq!(observed[0]["baseUrl"], "https://default.example.test/v1");
    assert_eq!(observed[1]["baseUrl"], "https://alternate.example.test/v1");
    assert!(observed.iter().all(|entry| entry["hasKey"] == true));
    let args: Vec<String> = serde_json::from_slice(
        &std::fs::read(session_dir.join("fake_pi_launch_args.json")).unwrap(),
    )
    .unwrap();
    assert!(!args
        .iter()
        .any(|arg| matches!(arg.as_str(), "--api-key" | "alternate-key" | "default-key")));
    let commands = std::fs::read_to_string(command_log).unwrap();
    assert!(commands
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .any(|command| command["type"] == "prompt"
            && command["message"] == "/xgovernor-model untrusted-conversation-text"));
    runtime.stop("bound-pi").await.unwrap();
}

#[tokio::test]
async fn resolved_model_requires_explicit_provider_and_model() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = new_pi_runtime();
    let error = runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-invalid-llm".into(),
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: Some(model("", "some-model", "gateway-key")),
                binding: Default::default(),
                ext: pi_runtime_ext(),
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        )
        .await
        .expect_err("missing provider must fail closed");
    assert!(matches!(error, RuntimeError::InvalidRequest { .. }));
}

#[tokio::test]
async fn api_base_creates_a_session_isolated_openai_compatible_provider() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = new_pi_runtime();
    runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-custom-base".into(),
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: Some(model("my-gateway", "my-model", "gateway-key")),
                binding: Default::default(),
                ext: pi_runtime_ext(),
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        )
        .await
        .expect("custom OpenAI-compatible endpoint must start");

    let state = runtime.export_state("runtime-custom-base").await.unwrap();
    let session_dir = std::path::Path::new(state.state["pi_session_dir"].as_str().unwrap());
    let models: Value = serde_json::from_slice(
        &std::fs::read(session_dir.join(".pi-agent/models.json")).expect("models.json"),
    )
    .expect("models JSON");
    assert_eq!(
        models["providers"]["my-gateway"]["baseUrl"],
        "https://llm.example.test/v1"
    );
    assert_eq!(
        models["providers"]["my-gateway"]["api"],
        "openai-completions"
    );
    assert_eq!(
        models["providers"]["my-gateway"]["models"][0]["id"],
        "my-model"
    );
    runtime.stop("runtime-custom-base").await.ok();
}

#[tokio::test]
async fn open_and_submit_turn_streams_output_from_a_real_pi_process_and_completes() {
    let workspace = TempDir::new().expect("tempdir");
    let (app, repository) = application(workspace.path().to_str().unwrap().to_string());
    let ctx = SecurityContext::new("test");

    let response = app
        .open(
            &ctx,
            SessionOpenRequest {
                runtime_id: None,
                runtime_kind: None,
                conversation_id: "conversation-1".into(),
                sender_id: "sender-1".into(),
                workspace: Default::default(),
                deployment: Default::default(),
                requested_capabilities: session_contract::SessionCapabilityRequest {
                    runtime: [SessionRuntimeCapability::StateExport]
                        .into_iter()
                        .collect(),
                    ..Default::default()
                },
                llm: None,
                ext: pi_runtime_ext(),
                lease: Default::default(),
            },
        )
        .await
        .expect("open must succeed when Pi advertises state export");

    assert!(
        response
            .effective_capabilities
            .runtime
            .contains(&SessionRuntimeCapability::StateExport),
        "open response must advertise the requested state-export capability"
    );

    // Phase 1 (`platform/docs/pi_session_restore_plan.md` §2): `open_impl` must have
    // called `PiRuntime::export_state` and persisted a non-null blob
    // carrying enough to rebuild `start()` after a restart.
    let record = repository
        .0
        .lock()
        .unwrap()
        .clone()
        .expect("open() must have saved a SessionRecord");
    assert_eq!(record.runtime.runtime_kind, "pi");
    assert!(
        record
            .capabilities
            .runtime
            .contains(&session_core::RuntimeCapability::StateExport),
        "persisted session capabilities must include state export"
    );
    assert_ne!(
        record.runtime.state,
        Value::Null,
        "PiRuntime::export_state must produce a non-null state blob"
    );
    assert_eq!(
        record
            .runtime
            .state
            .get("backend_id")
            .and_then(Value::as_str),
        Some(LOCAL_BACKEND_ID),
        "persisted state must carry the backend_id start() provisioned against"
    );
    let persisted_session_dir = record
        .runtime
        .state
        .get("pi_session_dir")
        .and_then(Value::as_str)
        .expect("persisted state must carry pi_session_dir")
        .to_string();
    assert!(
        std::path::Path::new(&persisted_session_dir).is_dir(),
        "start() must have created the per-runtime_id --session-dir directory at {persisted_session_dir}"
    );

    let submission = app
        .submit_turn(
            &ctx,
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello-from-contract-test".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .expect("submit_turn must be accepted");

    let mut events = submission.events.expect("new turn carries an event stream");
    let mut saw_output = false;
    let mut saw_tool_activity = false;
    let mut saw_tool_input = false;
    let mut saw_completed = false;
    while let Some(event) = events.recv().await {
        match event {
            session_contract::SessionEvent::OutputDelta { delta, .. } => {
                if delta.contains("hello-from-contract-test") {
                    saw_output = true;
                }
            }
            session_contract::SessionEvent::ToolActivity {
                activity_id,
                phase,
                name,
                status,
                summary,
                ..
            } => {
                if phase == SessionToolActivityPhase::Begin {
                    assert_eq!(activity_id, "call-1");
                    assert_eq!(name, "noop");
                    assert_eq!(status, SessionToolActivityStatus::Running);
                    let summary = summary.expect("tool begin must preserve Pi args");
                    assert_eq!(
                        serde_json::from_str::<Value>(&summary).expect("args must be valid JSON"),
                        json!({
                            "message": "hello-from-contract-test",
                            "options": {"enabled": true, "limit": 3}
                        })
                    );
                    saw_tool_input = true;
                }
                if phase == SessionToolActivityPhase::End {
                    assert_eq!(status, SessionToolActivityStatus::Succeeded);
                    saw_tool_activity = true;
                }
            }
            session_contract::SessionEvent::TurnCompleted { outcome, .. } => {
                assert_eq!(outcome, SessionTurnOutcome::Complete);
                saw_completed = true;
                break;
            }
            session_contract::SessionEvent::TurnFailed { error, .. } => {
                panic!("turn unexpectedly failed: {error:?}");
            }
            _ => {}
        }
    }
    assert!(
        saw_output,
        "expected the echoed text to flow through OutputDelta"
    );
    assert!(
        saw_tool_activity,
        "expected a tool activity to flow through"
    );
    assert!(saw_tool_input, "expected tool input to flow through");
    assert!(saw_completed, "expected a terminal turn_completed event");

    // Confirm the spawned `fake_pi` process actually received
    // `--session-dir <persisted_session_dir>` on its own argv (not just that
    // our bookkeeping believes it did) — see `fake_pi.rs`'s
    // `record_launch_args_if_session_dir_present`. Checked here, after the
    // turn has fully round-tripped through the real subprocess, rather than
    // immediately after `open()`: `start()` only guarantees the child was
    // spawned, not that it has already run past its own first line of code,
    // so reading the file any earlier races the child's own scheduling. By
    // this point the child has emitted a `prompt` response, tool-activity
    // events, and a completion — proof it is alive and has long since run
    // past `record_launch_args_if_session_dir_present`.
    let launch_args_path =
        std::path::Path::new(&persisted_session_dir).join("fake_pi_launch_args.json");
    let launch_args_json = std::fs::read_to_string(&launch_args_path).unwrap_or_else(|error| {
        panic!("expected fake_pi to record its launch args at {launch_args_path:?}: {error}")
    });
    let launch_args: Vec<String> =
        serde_json::from_str(&launch_args_json).expect("launch args must be a JSON string array");
    let session_dir_flag_index = launch_args
        .iter()
        .position(|arg| arg == "--session-dir")
        .expect("fake_pi's argv must include --session-dir");
    assert_eq!(
        launch_args.get(session_dir_flag_index + 1),
        Some(&persisted_session_dir),
        "the --session-dir value fake_pi received must match the persisted pi_session_dir"
    );
}

/// Pins down the `AgentRuntime::submit_turn` contract: it must return
/// without waiting for the turn to actually finish. Unlike `runtime-local`'s
/// equivalent test (which gets a hard zero-race guarantee from controlling
/// both sides of an in-process future), this adapter drives a real OS
/// subprocess, so "returns immediately" is instead pinned down by timing:
/// `submit_turn` must come back long before the fake pi process's own
/// built-in minimum turn duration (`CANCEL_WINDOW_MS` = 600ms in
/// `src/bin/fake_pi.rs`).
#[tokio::test]
async fn submit_turn_returns_without_waiting_for_the_turn_to_finish() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;

    let started = Instant::now();
    let mut events = runtime
        .submit_turn(RuntimeTurnInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-1".into(),
            text: "hello".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .expect("submit_turn must be accepted");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(200),
        "submit_turn took {elapsed:?}, expected it to return long before the fake pi process's \
         own >=600ms natural-completion delay, proving it does not block on the turn actually \
         finishing"
    );

    let trace = loop {
        match events.recv().await.expect("terminal event") {
            RuntimeEvent::Completed { trace, .. } => break trace.expect("Pi trace"),
            RuntimeEvent::Failed { error, .. } => panic!("turn failed: {error:?}"),
            _ => {}
        }
    };
    let tool = trace
        .steps
        .iter()
        .find(|step| step.tool.as_deref() == Some("noop"))
        .unwrap();
    assert!(tool.at.is_some());
    assert!(tool.duration_ms.is_some());
    assert!(tool.args_excerpt.is_some());
    assert!(tool.output_excerpt.is_some());
    assert_eq!(
        trace.coverage,
        platform_contracts_agent::RuntimeTraceCoverage::Partial
    );
    runtime.stop("runtime-1").await.ok();
}

#[tokio::test]
async fn native_pi_crash_is_reported_as_worker_unavailable() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;

    let mut events = runtime
        .submit_turn(RuntimeTurnInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-1".into(),
            text: "trigger-worker-crash".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .expect("submit_turn must be accepted before the nested Pi process exits");

    let terminal = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(event) = events.recv().await {
            if event.is_terminal() {
                return Some(event);
            }
        }
        None
    })
    .await
    .expect("worker failure must not leave the event stream hanging")
    .expect("worker failure must emit a terminal event");

    match terminal {
        RuntimeEvent::Failed { error, .. } => {
            assert_eq!(error.code, "worker_unavailable");
            assert!(error.retryable);
            assert_eq!(error.details["usage_complete"], false);
        }
        other => panic!("Pi crash must fail the turn, got {other:?}"),
    }
    runtime.stop("runtime-1").await.ok();
}

#[tokio::test]
async fn native_extension_error_without_settled_fails_the_turn_and_retires_the_worker() {
    let workspace = TempDir::new().unwrap();
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;
    let request = |id: &str, text: &str| RuntimeTurnInput {
        runtime_id: "runtime-1".into(),
        turn_id: id.into(),
        text: text.into(),
        entry: Default::default(),
        model: None,
        binding: Default::default(),
        reasoning_effort: None,
        ext: Default::default(),
    };
    let mut events = runtime
        .submit_turn(request("failed", "trigger-extension-error"))
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(2), events.recv()).await;
    if received.is_err() {
        runtime.stop("runtime-1").await.ok();
    }
    match received
        .expect("extension errors must not wait for agent_settled or EOF")
        .unwrap()
    {
        RuntimeEvent::Failed { error, .. } => {
            assert_eq!(error.code, "worker_unavailable");
            assert!(error.message.contains("synthetic extension failure"));
        }
        other => panic!("extension error must fail the turn: {other:?}"),
    }
    assert!(events.recv().await.is_none(), "exactly one terminal event");
    let mut next = runtime
        .submit_turn(request("next", "hello after extension failure"))
        .await
        .unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(event) = next.recv().await {
            if event.is_terminal() {
                return event;
            }
        }
        panic!("replacement worker closed without a terminal event");
    })
    .await;
    runtime.stop("runtime-1").await.ok();
    assert!(matches!(completed.unwrap(), RuntimeEvent::Completed { .. }));
}

#[tokio::test]
async fn turn_context_write_failure_is_terminal_and_recoverable() {
    let workspace = TempDir::new().unwrap();
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;
    let state = runtime.export_state("runtime-1").await.unwrap();
    let session_dir = std::path::PathBuf::from(state.state["pi_session_dir"].as_str().unwrap());
    // A directory at the atomic-write target deterministically fails the
    // worker's filesystem write without filling the developer's real disk.
    let pending = session_dir.join("xgovernor-turn.pending");
    std::fs::create_dir(&pending).unwrap();
    let request = |id: &str| RuntimeTurnInput {
        runtime_id: "runtime-1".into(),
        turn_id: id.into(),
        text: "hello".into(),
        entry: Default::default(),
        model: None,
        binding: Default::default(),
        reasoning_effort: None,
        ext: Default::default(),
    };
    let mut events = runtime.submit_turn(request("write-failed")).await.unwrap();
    let received = tokio::time::timeout(Duration::from_secs(2), events.recv()).await;
    if received.is_err() {
        runtime.stop("runtime-1").await.ok();
    }
    assert!(
        matches!(received.unwrap(), Some(RuntimeEvent::Failed { error, .. }) if error.code == "worker_unavailable")
    );
    assert!(events.recv().await.is_none());
    std::fs::remove_dir(&pending).unwrap();
    let mut next = runtime.submit_turn(request("recovered")).await.unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(event) = next.recv().await {
            if event.is_terminal() {
                return event;
            }
        }
        panic!("replacement worker closed without a terminal event");
    })
    .await;
    runtime.stop("runtime-1").await.ok();
    assert!(matches!(completed.unwrap(), RuntimeEvent::Completed { .. }));
}

/// Pins down `AgentRuntime::cancel`'s "real interrupt semantics" contract
/// against a real subprocess: calling `cancel` must make the fake pi process
/// actually stop short, not just eventually report `Cancelled` after
/// quietly waiting out its own natural completion. The elapsed-time
/// assertion is what tells those two apart.
#[tokio::test]
async fn cancel_interrupts_a_real_pi_turn_before_its_natural_completion() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;

    let mut events = runtime
        .submit_turn(RuntimeTurnInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-1".into(),
            text: "hello".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .expect("submit_turn must be accepted");

    runtime
        .cancel(RuntimeCancelRequest {
            runtime_id: "runtime-1".into(),
            turn_id: Some("turn-1".into()),
        })
        .await
        .expect("cancel must be accepted");

    let started = Instant::now();
    let mut saw_cancelled_completion = false;
    while let Some(event) = events.recv().await {
        match event {
            RuntimeEvent::Completed { outcome, .. } => {
                assert_eq!(
                    outcome,
                    RuntimeTurnOutcome::Cancelled,
                    "a cancelled turn must complete with outcome Cancelled"
                );
                saw_cancelled_completion = true;
                break;
            }
            RuntimeEvent::Failed { error, .. } => {
                panic!("a cancelled turn must not surface as Failed: {error:?}");
            }
            _ => {}
        }
    }
    assert!(saw_cancelled_completion);
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "a real interrupt must resolve well before the fake pi process's own 600ms \
         natural-completion window — otherwise this test would also pass for an adapter that \
         just silently waits the turn out instead of actually cancelling it"
    );
    runtime.stop("runtime-1").await.ok();
}

#[tokio::test]
async fn cleanup_deadline_fences_the_workspace_without_blocking_cancel() {
    use platform_contracts_operation::capability::{
        OperationExec, OperationExport, OperationFileSystem, OperationPathResolver, OperationSearch,
    };
    use platform_contracts_operation::{
        OperationBackend, OperationBackendCapabilities, OperationError, OperationExecutionControl,
    };
    use tokio::sync::Notify;

    struct PendingCleanup {
        local: Arc<dyn OperationBackend>,
        entered: Notify,
        cancelled: Notify,
    }
    #[async_trait::async_trait]
    impl OperationExecutionControl for PendingCleanup {
        async fn begin_turn(&self, _: &str) -> Result<(), OperationError> {
            Ok(())
        }
        fn block_turn(&self, _: &str) -> Result<(), OperationError> {
            Ok(())
        }
        async fn cancel_turn(&self, _: &str) -> Result<(), OperationError> {
            self.cancelled.notify_one();
            Ok(())
        }
        async fn finish_turn(&self, _: &str) -> Result<(), OperationError> {
            self.entered.notify_one();
            std::future::pending().await
        }
    }
    #[async_trait::async_trait]
    impl OperationBackend for PendingCleanup {
        fn backend_id(&self) -> &str {
            self.local.backend_id()
        }
        fn capabilities(&self) -> OperationBackendCapabilities {
            self.local.capabilities()
        }
        fn paths(&self) -> &dyn OperationPathResolver {
            self.local.paths()
        }
        fn files(&self) -> &dyn OperationFileSystem {
            self.local.files()
        }
        fn search(&self) -> &dyn OperationSearch {
            self.local.search()
        }
        fn exec(&self) -> &dyn OperationExec {
            self.local.exec()
        }
        fn export(&self) -> &dyn OperationExport {
            self.local.export()
        }
        fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
            Some(self)
        }
        async fn shutdown(&self) -> Result<(), OperationError> {
            self.local.shutdown().await
        }
    }

    let workspace = TempDir::new().unwrap();
    let backend = Arc::new(PendingCleanup {
        local: platform_sandbox::local::local_backend(workspace.path().into(), None, None, None)
            .unwrap(),
        entered: Notify::new(),
        cancelled: Notify::new(),
    });
    let runtime = new_pi_runtime();
    runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-1".into(),
                conversation_id: "conversation-1".into(),
                sender_id: "sender-1".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext: pi_runtime_ext(),
            },
            platform_contracts_agent::RuntimeExecutionContext {
                operation_backend: backend.clone(),
                network_policy: AgentNetworkPolicy::Offline,
            },
        )
        .await
        .unwrap();
    let turn = RuntimeTurnInput {
        runtime_id: "runtime-1".into(),
        turn_id: "turn-1".into(),
        text: "trigger-multiple-responses".into(),
        entry: Default::default(),
        model: None,
        binding: Default::default(),
        reasoning_effort: None,
        ext: Default::default(),
    };
    let mut events = runtime.submit_turn(turn.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), backend.entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        runtime.cancel(RuntimeCancelRequest {
            runtime_id: "runtime-1".into(),
            turn_id: Some("turn-1".into()),
        }),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::timeout(Duration::from_secs(1), backend.cancelled.notified())
        .await
        .unwrap();
    let terminal = tokio::time::timeout(Duration::from_secs(23), events.recv())
        .await
        .unwrap();
    assert!(matches!(
        terminal,
        Some(RuntimeEvent::Failed { error, .. }) if error.code == "operation_result_unknown"
    ));
    assert!(matches!(
        runtime.submit_turn(turn).await,
        Err(RuntimeError::Conflict { .. })
    ));
    assert!(matches!(
        runtime.export_checkpoint_state("runtime-1").await,
        Err(RuntimeError::Conflict { .. })
    ));
    assert!(runtime
        .export_state("runtime-1")
        .await
        .unwrap()
        .state
        .is_null());
    runtime.stop("runtime-1").await.unwrap();
}

/// When the cooperative abort cannot interrupt a half-dead LLM read, `cancel`
/// must escalate: kill the worker tree, synthesize a `Cancelled` terminal
/// event (so the turn gate is released), and lazily start a replacement worker
/// on the next submission.
#[tokio::test]
async fn cancel_kills_a_hung_worker_and_the_next_turn_lazily_restarts_it() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = new_pi_runtime().with_cancel_grace(Duration::from_millis(200));
    start_runtime(
        &runtime,
        RuntimeStartRequest {
            runtime_id: "runtime-1".into(),
            conversation_id: "conversation-1".into(),
            sender_id: "sender-1".into(),
            workspace: workspace_facts(workspace.path().to_str().unwrap()),
            state: None,
            model: None,
            binding: Default::default(),
            ext: pi_runtime_ext(),
        },
    )
    .await
    .expect("start must succeed against the fake pi process");

    // Give the forced-kill path a session file whose tail is an interrupted
    // turn. The restart must trim it back to the completed assistant turn and
    // pass the repaired file to the replacement `pi --session`.
    let state = runtime
        .export_state("runtime-1")
        .await
        .expect("runtime state must be exportable");
    let session_dir = std::path::PathBuf::from(
        state
            .state
            .get("pi_session_dir")
            .and_then(Value::as_str)
            .expect("runtime state must carry its pi session directory"),
    );
    let session_file = session_dir.join("session.jsonl");
    std::fs::write(
        &session_file,
        [
            r#"{"type":"session","id":"session-1"}"#,
            r#"{"type":"message","id":"u1","message":{"role":"user","content":"before"}}"#,
            r#"{"type":"message","id":"a1","message":{"role":"assistant","stopReason":"stop","content":[]}}"#,
            r#"{"type":"message","id":"u2","message":{"role":"user","content":"interrupted"}}"#,
        ]
        .join("\n")
            + "\n",
    )
    .expect("write interrupted session file");

    let mut events = runtime
        .submit_turn(RuntimeTurnInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-hung".into(),
            text: "trigger-hung-turn".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .expect("hung turn must be accepted");

    runtime
        .cancel(RuntimeCancelRequest {
            runtime_id: "runtime-1".into(),
            turn_id: Some("turn-hung".into()),
        })
        .await
        .expect("cancel must be accepted");

    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            if matches!(
                event,
                RuntimeEvent::Completed { .. } | RuntimeEvent::Failed { .. }
            ) {
                return event;
            }
        }
        panic!("turn stream closed without a terminal event");
    })
    .await
    .expect("forced cancel must terminate within the grace period");
    match terminal {
        RuntimeEvent::Failed { error, .. } => {
            assert_eq!(error.code, "cancelled");
            assert_eq!(error.details["usage_complete"], false);
        }
        other => panic!("unexpected terminal event: {other:?}"),
    }

    // A force-killed worker is still a recoverable session: `check_alive`
    // must not let the reclaim sweeper close its provider before the next
    // turn can lazily restart it.
    assert!(
        runtime
            .check_alive("runtime-1")
            .await
            .expect("check_alive must succeed for a force-killed instance"),
        "a force-killed, lazily restartable session must not be reported as dead"
    );

    // The killed worker is gone; the next submit must lazily start a
    // replacement on the same backend/session directory.
    let mut events = runtime
        .submit_turn(RuntimeTurnInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-after-restart".into(),
            text: "hello after restart".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .expect("the next turn must lazily restart the worker");
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            if matches!(
                event,
                RuntimeEvent::Completed { .. } | RuntimeEvent::Failed { .. }
            ) {
                return event;
            }
        }
        panic!("restarted worker produced no terminal event");
    })
    .await
    .expect("restarted worker must finish the next turn");
    match terminal {
        RuntimeEvent::Completed { outcome, .. } => {
            assert_eq!(outcome, RuntimeTurnOutcome::Complete)
        }
        other => panic!("restarted worker failed the next turn: {other:?}"),
    }

    let launch_args: Vec<String> = serde_json::from_slice(
        &std::fs::read(session_dir.join("fake_pi_launch_args.json"))
            .expect("restarted worker must record its launch args"),
    )
    .expect("launch args JSON");
    assert!(
        launch_args.windows(2).any(|args| {
            args[0] == "--session" && args[1].as_str() == session_file.to_string_lossy().as_ref()
        }),
        "the replacement worker must resume the repaired session file: {launch_args:?}"
    );
    let repaired = std::fs::read_to_string(&session_file).expect("read repaired session file");
    assert!(
        !repaired.contains("interrupted"),
        "the interrupted turn's user message must be trimmed before resume: {repaired}"
    );
    runtime.stop("runtime-1").await.ok();
}

/// Exercises the `InteractionRequested` -> `answer_interaction` round trip
/// end to end against a real pi process: the fake process's
/// `"trigger-interaction"` scenario emits a `confirm`-method
/// `extension_ui_request` and then echoes whatever value it receives back
/// through a `message_update`, so a successful round trip is observable
/// from this side as that echoed text arriving.
#[tokio::test]
async fn answer_interaction_round_trips_through_a_real_pi_confirm_dialog() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;

    let mut events = runtime
        .submit_turn(RuntimeTurnInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-1".into(),
            text: "trigger-interaction".into(),
            entry: Default::default(),
            model: None,
            binding: Default::default(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .expect("submit_turn must be accepted");

    let mut interaction_id = None;
    while let Some(event) = events.recv().await {
        if let RuntimeEvent::InteractionRequested {
            interaction_id: id,
            interaction_kind,
            ..
        } = event
        {
            assert_eq!(interaction_kind, "confirm");
            interaction_id = Some(id);
            break;
        }
    }
    let interaction_id = interaction_id.expect("expected an InteractionRequested event");

    // A wrong-type answer is rejected and leaves the interaction answerable.
    runtime
        .answer_interaction(RuntimeInteractionInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-1".into(),
            interaction_id: interaction_id.clone(),
            answer: RuntimeInteractionAnswer::Selection(vec!["yes".into()]),
            ext: Default::default(),
        })
        .await
        .expect_err("a selection must not answer a confirm dialog");

    runtime
        .answer_interaction(RuntimeInteractionInput {
            runtime_id: "runtime-1".into(),
            turn_id: "turn-1".into(),
            interaction_id,
            answer: RuntimeInteractionAnswer::Confirm(true),
            ext: Default::default(),
        })
        .await
        .expect("answer_interaction must be accepted");

    let mut confirmation = String::new();
    let mut saw_completed = false;
    while let Some(event) = events.recv().await {
        match event {
            RuntimeEvent::OutputDelta {
                stream_id, delta, ..
            } => {
                assert_eq!(stream_id, "assistant");
                confirmation.push_str(&delta);
            }
            RuntimeEvent::Completed { outcome, .. } => {
                assert_eq!(outcome, RuntimeTurnOutcome::Complete);
                saw_completed = true;
                break;
            }
            RuntimeEvent::Failed { error, .. } => panic!("unexpected failure: {error:?}"),
            _ => {}
        }
    }
    assert_eq!(
        confirmation, "confirmed: true",
        "the OutputDelta stream must contain the complete confirmation"
    );
    assert!(saw_completed);
    runtime.stop("runtime-1").await.ok();
}

#[tokio::test]
async fn start_rejects_a_malformed_executable_ext_payload() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = new_pi_runtime();
    // `backend_id` is present and valid here so this failure is unambiguously
    // about the malformed `executable` field, not a side effect of the
    // (separately tested) missing-backend_id path below.
    let ext: SessionExtensions = [(
        EXT_NAMESPACE.to_string(),
        json!({ "executable": 123, "backend_id": LOCAL_BACKEND_ID }),
    )]
    .into_iter()
    .collect();

    let error = runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-x".into(),
                conversation_id: "conversation-x".into(),
                sender_id: "sender-x".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext,
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        )
        .await
        .expect_err("a non-string 'executable' field must be rejected");
    assert!(matches!(error, RuntimeError::InvalidRequest { .. }));
}

/// Mirrors `runtime-local`'s `start_without_ext_namespace_is_rejected`: Task
/// 1's mandatory-`backend_id` requirement means both a wholly missing
/// `runtime_pi` ext namespace and a namespace present but missing/empty
/// `backend_id` must fail closed as `InvalidRequest`.
#[tokio::test]
async fn start_rejects_a_missing_or_empty_backend_id() {
    let workspace = TempDir::new().expect("tempdir");

    let runtime = new_pi_runtime();
    let error = runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-x".into(),
                conversation_id: "conversation-x".into(),
                sender_id: "sender-x".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext: Default::default(),
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        )
        .await
        .expect_err("a wholly missing 'runtime_pi' ext namespace must be rejected");
    assert!(matches!(error, RuntimeError::InvalidRequest { .. }));

    let runtime = new_pi_runtime();
    let ext: SessionExtensions = [(EXT_NAMESPACE.to_string(), json!({ "backend_id": "" }))]
        .into_iter()
        .collect();
    let error = runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-y".into(),
                conversation_id: "conversation-y".into(),
                sender_id: "sender-y".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext,
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        )
        .await
        .expect_err("an empty 'backend_id' must be rejected");
    assert!(matches!(error, RuntimeError::InvalidRequest { .. }));
}

/// Provider registration is a host concern. Direct runtime startup consumes
/// the already-resolved operation backend and does not resolve a manager.
#[tokio::test]
async fn start_uses_the_injected_backend_without_resolving_a_provider_registry() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = new_pi_runtime();
    let ext: SessionExtensions = [(
        EXT_NAMESPACE.to_string(),
        json!({ "backend_id": "does-not-exist" }),
    )]
    .into_iter()
    .collect();

    runtime
        .start(
            RuntimeStartRequest {
                runtime_id: "runtime-z".into(),
                conversation_id: "conversation-z".into(),
                sender_id: "sender-z".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext,
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        )
        .await
        .expect("the host-injected backend is sufficient for runtime startup");
    runtime.stop("runtime-z").await.ok();
}

#[tokio::test]
async fn cancel_without_an_active_turn_is_a_silent_no_op() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = started_runtime(workspace.path().to_str().unwrap()).await;

    runtime
        .cancel(RuntimeCancelRequest {
            runtime_id: "runtime-1".into(),
            turn_id: None,
        })
        .await
        .expect("cancel with nothing active must be a no-op, not an error");
    runtime.stop("runtime-1").await.ok();
}

#[tokio::test]
async fn operations_against_an_unknown_runtime_id_return_not_found() {
    let runtime = new_pi_runtime();
    let error = runtime
        .attach("does-not-exist", support::runtime_context(".").await)
        .await
        .expect_err("must be not found");
    assert!(matches!(error, RuntimeError::NotFound { .. }));
}

#[cfg(unix)]
#[tokio::test]
async fn native_pi_exit_during_startup_does_not_publish_a_ready_runtime() {
    let workspace = TempDir::new().unwrap();
    let runtime = support::new_pi_runtime_with("/bin/false");
    let ext = pi_runtime_ext();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        runtime.start(
            RuntimeStartRequest {
                runtime_id: "failed-native-start".into(),
                conversation_id: "test".into(),
                sender_id: "test".into(),
                workspace: workspace_facts(workspace.path().to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext,
            },
            support::runtime_context(workspace.path().to_str().unwrap()).await,
        ),
    )
    .await
    .expect("native exit must fail promptly");
    assert!(
        matches!(result, Err(RuntimeError::WorkerUnavailable { .. })),
        "{result:?}"
    );
    assert!(!runtime
        .check_alive("failed-native-start")
        .await
        .unwrap_or(false));
}

#[tokio::test]
async fn session_descriptor_tracks_confirmed_model_protocol_and_capabilities() {
    use platform_contracts_agent::LlmCapabilities;
    use platform_sandbox::quota::ProviderDeployment;
    use session_core::{SessionDeploymentPolicy, SessionDomainError, SessionRepository};

    struct Models;

    impl SessionDeploymentPolicy for Models {
        fn resolve_model(&self, profile: &str) -> Result<ResolvedModel, SessionDomainError> {
            let (api, max_tokens) = match profile {
                "default" => (LlmApi::OpenaiResponses, 1024),
                "alternate" => (LlmApi::AnthropicMessages, 512),
                _ => {
                    return Err(SessionDomainError::InvalidRequest {
                        message: "Unknown test model".into(),
                    });
                }
            };
            Ok(ResolvedModel {
                profile: profile.into(),
                revision: 1,
                provider: "gateway".into(),
                model: format!("{profile}-model"),
                api,
                api_base: "https://unused.example.test/v1".into(),
                capabilities: Some(LlmCapabilities {
                    context_window: Some(8192),
                    max_tokens: Some(max_tokens),
                    ..Default::default()
                }),
                credential: ModelCredential::new(b"test-credential".to_vec()),
            })
        }

        fn binding(
            &self,
            backend: &str,
            template: Option<&str>,
            profile: Option<&str>,
        ) -> Result<DeploymentBinding, SessionDomainError> {
            let model = profile
                .map(|profile| self.resolve_model(profile))
                .transpose()?;
            Ok(platform_deployment::model::deployment_binding(
                model.as_ref(),
                backend,
                template,
                &json!({"kind":backend}),
            ))
        }
    }

    let workspace = TempDir::new().unwrap();
    let root = workspace.path().to_str().unwrap();
    let repository = Arc::new(MemoryRepository::default());
    let app = application_with_runtime(
        new_pi_runtime(),
        support::build_managers_with_deployment(Some(ProviderDeployment {
            binding: Models.binding(LOCAL_BACKEND_ID, None, None).unwrap(),
            options: json!({"workspace_root":root}),
        })),
        repository.clone(),
        root.into(),
    )
    .with_deployment_policy(Arc::new(Models));
    let ctx = SecurityContext::new("test");
    let request: SessionOpenRequest = serde_json::from_value(json!({
        "conversation_id":"test",
        "sender_id":"test",
        "llm":{"profile":"default"},
        "ext":pi_runtime_ext()
    }))
    .unwrap();
    app.open(&ctx, request).await.unwrap();
    let record = repository.get("runtime-1").await.unwrap().unwrap();
    assert_eq!(
        record.llm.as_ref().unwrap().api,
        Some(session_contract::LlmApi::OpenaiResponses)
    );
    let mut submission = app
        .submit_turn(
            &ctx,
            serde_json::from_value(json!({
                "runtime_id":"runtime-1", "text":"hello", "llm":{"profile":"alternate"}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let events = submission.events.as_mut().unwrap();
    while let Some(event) = events.recv().await {
        if matches!(
            event,
            session_contract::SessionEvent::TurnCompleted { .. }
                | session_contract::SessionEvent::TurnFailed { .. }
        ) {
            break;
        }
    }
    let record = repository.get("runtime-1").await.unwrap().unwrap();
    let llm = record.llm.unwrap();
    assert_eq!(llm.api, Some(session_contract::LlmApi::AnthropicMessages));
    assert_eq!(llm.capabilities.unwrap().max_tokens, Some(512));
}

/// End-to-end regression for the original symptom: after `cancel`, the
/// application must release its single-turn gate as soon as the forced
/// `Cancelled` terminal arrives, not after the LLM transport's 300s timeout.
#[tokio::test]
async fn application_accepts_the_next_turn_after_a_forced_cancel() {
    let workspace = TempDir::new().expect("tempdir");
    let runtime = new_pi_runtime().with_cancel_grace(Duration::from_millis(200));
    let repository = Arc::new(MemoryRepository::default());
    let app = application_with_runtime(
        runtime,
        build_managers(),
        repository,
        workspace.path().to_str().unwrap().to_string(),
    );
    let ctx = SecurityContext::new("test");

    app.open(
        &ctx,
        SessionOpenRequest {
            runtime_id: None,
            runtime_kind: None,
            conversation_id: "conversation-1".into(),
            sender_id: "sender-1".into(),
            workspace: Default::default(),
            deployment: Default::default(),
            requested_capabilities: Default::default(),
            llm: None,
            ext: pi_runtime_ext(),
            lease: Default::default(),
        },
    )
    .await
    .expect("open must succeed");

    let submission = app
        .submit_turn(
            &ctx,
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "trigger-hung-turn".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .expect("hung turn must be accepted");
    let mut events = submission.events.expect("turn carries an event stream");

    let first = tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        first,
        session_contract::SessionEvent::OutputDelta { ref delta, .. }
            if delta.contains("waiting for a dead upstream")
    ));
    app.cancel(&ctx, "runtime-1", Some("turn-1"))
        .await
        .expect("cancel must be accepted");

    let outcome = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            match event {
                session_contract::SessionEvent::TurnCompleted { outcome, usage, .. } => {
                    assert_eq!(usage, session_contract::SessionUsageReport::Unknown);
                    return outcome;
                }
                session_contract::SessionEvent::TurnFailed { error, .. } => {
                    panic!("forced cancel surfaced as Failed: {error:?}")
                }
                _ => {}
            }
        }
        panic!("turn stream closed without a terminal event");
    })
    .await
    .expect("cancel must terminate the turn within the grace period");
    assert_eq!(outcome, SessionTurnOutcome::Cancelled);

    // Before this fix the gate stayed claimed for the transport's 300s
    // timeout and this submission returned `Conflict` (HTTP 409).
    let submission = app
        .submit_turn(
            &ctx,
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello after cancel".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .expect("the next turn must be accepted after a forced cancel");
    let mut events = submission.events.expect("turn carries an event stream");
    let outcome = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = events.recv().await {
            match event {
                session_contract::SessionEvent::TurnCompleted { outcome, .. } => return outcome,
                session_contract::SessionEvent::TurnFailed { error, .. } => {
                    panic!("restarted turn failed: {error:?}")
                }
                _ => {}
            }
        }
        panic!("restarted turn closed without a terminal event");
    })
    .await
    .expect("the lazily restarted worker must finish the next turn");
    assert_eq!(outcome, SessionTurnOutcome::Complete);

    app.close(&ctx, "runtime-1", Default::default()).await.ok();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn killing_the_host_terminates_both_pi_processes() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::process::Command;

    const FIXTURE: &str = "XG_TEST_PI_HOST";
    const TEST: &str = "killing_the_host_terminates_both_pi_processes";
    if let Some(root) = std::env::var_os(FIXTURE) {
        let root = std::path::PathBuf::from(root);
        let runtime = platform_agent_pi::PiRuntime::new_with_worker(
            root.join("sessions"),
            support::pi_worker_path(),
        )
        .unwrap()
        .with_pi_installation(support::fake_pi_path(), support::extension_dir());
        start_runtime(
            &runtime,
            RuntimeStartRequest {
                runtime_id: "runtime-1".into(),
                conversation_id: "conversation".into(),
                sender_id: "user".into(),
                workspace: workspace_facts(root.to_str().unwrap()),
                state: None,
                model: None,
                binding: Default::default(),
                ext: pi_runtime_ext(),
            },
        )
        .await
        .unwrap();
        println!("PI_READY");
        std::future::pending::<()>().await;
        drop(runtime);
        return;
    }

    let root = TempDir::new().unwrap();
    let mut host = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(FIXTURE, root.path())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(host.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = lines.next_line().await.unwrap().expect("Pi host exited");
            if line.contains("PI_READY") {
                break;
            }
        }
    })
    .await
    .unwrap();
    let session = root.path().join("sessions/runtime-1");
    for path in [&session, &session.join(".pi-process")] {
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    let role = std::fs::metadata(session.join("xgovernor-role.json")).unwrap();
    assert_eq!(role.permissions().mode() & 0o777, 0o600);
    let worker = std::fs::read_to_string(session.join("worker.pgid")).unwrap();
    let worker = worker.trim();
    let native = std::fs::read_to_string(format!("/proc/{worker}/task/{worker}/children")).unwrap();
    let native = native.trim();
    let alive = |pid| {
        std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            stat.rsplit_once(')').unwrap().1.split_whitespace().next() != Some("Z")
        })
    };
    assert!(alive(worker) && alive(native));
    host.kill().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while alive(worker) || alive(native) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn bridge_requires_turn_and_operation_before_writing_workspace_files() {
    let workspace = TempDir::new().unwrap();
    let backend =
        platform_sandbox::local::local_backend(workspace.path().into(), None, None, None).unwrap();
    let bridge = platform_agent_pi::bridge::Bridge::spawn().unwrap();
    bridge.register(
        "fixture-token".into(),
        backend.clone(),
        backend.paths().workspace_root().clone(),
        Arc::new(tokio::sync::RwLock::new(())),
    );
    let client = reqwest::Client::new();
    let file = workspace.path().join("result");
    let write = || {
        client
            .post(format!("{}/v1/write", bridge.base_url()))
            .bearer_auth("fixture-token")
            .json(&json!({"path":file, "content_base64":"b2s=", "mode":"create"}))
    };
    let missing = write().send().await.unwrap();
    assert_eq!(missing.status(), reqwest::StatusCode::BAD_REQUEST);
    let empty = write()
        .header("x-xgovernor-turn", "turn")
        .header("x-xgovernor-operation", "")
        .send()
        .await
        .unwrap();
    assert_eq!(empty.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(!file.exists());
    let valid = write()
        .header("x-xgovernor-turn", "turn")
        .header("x-xgovernor-operation", "op")
        .send()
        .await
        .unwrap();
    assert!(valid.status().is_success());
    assert_eq!(std::fs::read(file).unwrap(), b"ok");
}

#[cfg(unix)]
#[tokio::test]
async fn abandoning_workspace_clone_closes_the_git_transport() {
    use tokio::io::AsyncReadExt;
    let workspace = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let backend = platform_sandbox::local::local_backend(
        workspace.path().into(),
        None,
        Some(scratch.path().into()),
        None,
    )
    .unwrap();
    // Keep the TLS handshake pending so the real git clone has no exit
    // path until the backend stops it or the server disconnects.
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/repository", server.local_addr().unwrap());
    let mut cloning = Box::pin(platform_agent_support::git::materialize_git_workspace(
        &*backend, &url, None, None,
    ));
    let mut transport = tokio::select! {
        result = &mut cloning => panic!("clone returned before disconnect: {result:?}"),
        accepted = tokio::time::timeout(Duration::from_secs(5), server.accept()) => accepted.unwrap().unwrap().0,
    };
    drop(cloning);
    let result = tokio::time::timeout(Duration::from_secs(5), transport.read_to_end(&mut vec![]))
        .await
        .unwrap();
    assert!(result.is_ok() || result.unwrap_err().kind() == std::io::ErrorKind::ConnectionReset);
    backend.shutdown().await.unwrap();
}
