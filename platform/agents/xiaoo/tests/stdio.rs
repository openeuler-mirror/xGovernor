use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::*;
use platform_contracts_operation::{
    capability::*, OperationBackend, OperationBackendCapabilities, OperationError,
    OperationExecutionControl,
};
use serde_json::{json, Value};
use std::{fs, os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};

const KEY: &str = "fixture-model-secret";

fn fixture(path: &Path, version: &str) {
    fs::write(path, SCRIPT.replace("@VERSION@", version)).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

const SCRIPT: &str = r#"#!/usr/bin/python3
import json, os, sys, tomllib
assert sys.argv[1:3] == ["acp", "--config"] and len(sys.argv) == 4
assert os.path.isabs(sys.argv[3])
session = f"session-{os.getpid()}"
config = tomllib.load(open(sys.argv[3], "rb"))
coding = config["delegation"]["exclusive_writer"]
interactive = False
model = "default"
assert "default_model" not in config and "models" not in config
assert "XGOVERNOR_ACP_MODEL_KEY" not in os.environ
profile = "org.openeuler.xiaoo/acp"
history = []
export_blocked = False

def send(**fields):
    print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)

def update(kind, text):
    send(method="session/update", params={"sessionId":session,"update":{
        "sessionUpdate":kind, "content":{"type":"text","text":text}}})

for line in sys.stdin:
    req = json.loads(line)
    p = req["params"]
    method = req["method"]
    if method == "initialize":
        result = {"protocolVersion": 1, "agentInfo": {"name": "xiaoo", "version": "@VERSION@"},
                  "agentCapabilities": {"sessionCapabilities": {"close": {}}, "_meta": {"org.openeuler.xiaoo/acp": {
                      "mode": "controlled-coding" if coding else "controlled-text", "version": 1,
                      "turnToolPolicy": True, "elicitationForm": "elicitation" in p["clientCapabilities"],
                      "state": {"format": "xiaoo-acp-conversation", "version": 1, "readVersions": [1], "writeVersions": [1]}}}}}
        if config["delegation"]["allow_interaction"]:
            assert p["clientCapabilities"]["elicitation"] == {"form":{}}
        else:
            assert "elicitation" not in p["clientCapabilities"]
    elif method in ["session/new", "_org.openeuler.xiaoo/session/import"]:
        assert (p["cwd"].startswith("/") if coding else p["cwd"] == "/workspace") and p["mcpServers"] == []
        if "session" in config["roles"]:
            assert config["roles"]["session"] == {"system_prompt":"Be brief.","max_turns":3,"tools":["bash","file_read"]}
            assert config["default_role"] == "session"
        assert "roleProfile" not in p and "roleProfile" not in p.get("_meta", {}).get(profile, {})
        if method.endswith("import"):
            history = p["state"]["messages"]
            assert "modelProfile" not in p
            interactive = False
        workspace = p["cwd"]
        result = {"sessionId": session}
        if config["delegation"]["allow_interaction"]:
            result["configOptions"] = [{"id":"interaction","type":"select","currentValue":"unattended",
                "options":[{"value":"unattended"},{"value":"interactive"}]}]
    else:
        assert p["sessionId"] == session
        if method == "session/close":
            result = {}
        elif method == "session/set_config_option":
            option, value = p["configId"], p["value"]
            if option == "interaction":
                assert config["delegation"]["allow_interaction"] and value == "interactive"
                interactive = True
            else:
                raise AssertionError(option)
            result = {"configOptions":[{"id":option,"currentValue":value}]}
        elif method.endswith("export"):
            if export_blocked:
                send(id=req["id"], error={"code":-32000,"message":"workspace changed during an incomplete prompt"})
                continue
            result = {"state": {"format":"xiaoo-acp-conversation", "version":1, "modelProfile":model,
                                "messages":history, "plan":[], "history":[]}}
        else:
            text = p["prompt"][0]["text"]
            previous = ",".join(item["blocks"][0]["text"] for item in history)
            stop, status, output = "end_turn", "complete", 3
            if text == "tools":
                update("agent_message_chunk", json.dumps(p.get("_meta", {}).get(profile, {}).get("allowedTools"), separators=(",", ":")))
            elif text == "form":
                if not interactive:
                    send(id=req["id"], error={"code":-32000,"message":"interaction_required"})
                    continue
                send(id="form-1", method="elicitation/create", params=dict(
                    sessionId=session, toolCallId="question-tool", mode="form", message="Answer the form.",
                    requestedSchema={"type":"object","properties":{"question_1":{"type":"boolean"}}}))
                answer = json.loads(sys.stdin.readline())
                assert answer == {"id":"form-1","jsonrpc":"2.0","result":{"action":"accept","content":{"question_1":True}}}
                update("agent_message_chunk", "Answer received.")
            elif text == "large callback":
                send(id="large", method="fs/read_text_file", params={
                    "sessionId":session, "path":os.path.join(workspace, "large.txt")})
                for _ in range(96):
                    update("agent_message_chunk", "x" * 8192)
                reply = json.loads(sys.stdin.readline())
                assert reply["id"] == "large" and reply["result"]["content"] == "z" * 1000000
                update("agent_message_chunk", "callback received")
                history.append({"role":"user","blocks":[{"type":"text","text":text}]})
            elif text == "identity":
                update("agent_message_chunk", session)
            elif text.startswith("foreign-session:"):
                send(id="foreign", method="fs/read_text_file", params={
                    "sessionId":text.split(":",1)[1],"path":"/workspace/marker"})
                # A client that ignored the session ID would respond to the
                # callback and receive a normal prompt completion.
                reply = json.loads(sys.stdin.readline())
                assert reply["id"] == "foreign"
            else:
                update("agent_message_chunk", previous or "ready")
                if text in ("wait", "cancel-with-effects"):
                    cancel = json.loads(sys.stdin.readline())
                    assert cancel["method"] == "session/cancel" and cancel["params"]["sessionId"] == session
                    stop, status, output = "cancelled", "partial", None
                    export_blocked = text == "cancel-with-effects"
                elif text == "unknown-usage":
                    status = "partial"
                else:
                    history.append({"role":"user","blocks":[{"type":"text","text":text}]})
            result = {"stopReason":stop}
            if text != "unknown-usage":
                result["_meta"] = {"org.openeuler.xiaoo/usage":{
                    "version":1, "inputTokens":7,"outputTokens":output,"status":status}}
    send(id=req["id"], result=result)
"#;

fn test_binding() -> DeploymentBinding {
    platform_deployment::model::deployment_binding(None, "local", None, &json!({"kind":"local"}))
}

fn start(id: &str, state: Option<RuntimeStateSnapshot>) -> RuntimeStartRequest {
    RuntimeStartRequest {
        runtime_id: id.into(),
        conversation_id: id.into(),
        sender_id: "stdio-fixture".into(),
        workspace: RuntimeWorkspace {
            workspace_id: id.into(),
            root: "/workspace".into(),
            access: RuntimeWorkspaceAccess::ReadWrite,
            revision: None,
            metadata: Value::Null,
        },
        state,
        model: None,
        binding: test_binding(),
        ext: [(
            "xiaoo".into(),
            json!({"tool_policy":{"read":"deny","write":"deny","exec":"deny"}}),
        )]
        .into(),
    }
}

async fn turn(runtime: &XiaooRuntime, id: &str, input: &str) -> (String, RuntimeEvent) {
    let mut response = runtime
        .submit_turn(RuntimeTurnRequest {
            runtime_id: id.into(),
            turn_id: input.into(),
            text: input.into(),
            entry: Default::default(),
            model: None,
            binding: test_binding(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .unwrap();
    let output = match tokio::time::timeout(Duration::from_secs(5), response.recv())
        .await
        .unwrap()
        .unwrap()
    {
        RuntimeEvent::OutputDelta { delta, .. } => delta,
        event => panic!("expected ACP output, got {event:?}"),
    };
    if input == "wait" {
        runtime
            .cancel(RuntimeCancelRequest {
                runtime_id: id.into(),
                turn_id: Some("wait".into()),
            })
            .await
            .unwrap();
    }
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = response.recv().await {
            if event.is_terminal() {
                return event;
            }
        }
        panic!("missing terminal event");
    })
    .await
    .unwrap();
    assert!(response.recv().await.is_none());
    (output, terminal)
}

#[tokio::test]
async fn stdio_turn_cancel_and_independent_restores() {
    let dir = tempfile::tempdir().unwrap();
    let context = || RuntimeExecutionContext {
        network_policy: AgentNetworkPolicy::Offline,
        operation_backend: platform_sandbox::local::local_backend(
            dir.path().into(),
            None,
            None,
            None,
        )
        .unwrap(),
    };
    let binary = dir.path().join("xiaoo");
    fixture(&binary, "4.0.0-fixture");
    let runtime = XiaooRuntime::with_executable(binary);
    runtime
        .start(start("original", None), context())
        .await
        .unwrap();
    let (_, terminal) = turn(&runtime, "original", "original history").await;
    assert!(matches!(
        terminal,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: RuntimeUsage {
                input_tokens: 7,
                output_tokens: 3,
                total_tokens: 10
            },
            trace: Some(trace)
        }
        if trace.steps.iter().any(|step| {
            step.kind == RuntimeStepKind::Reply && step.text_excerpt.as_deref() == Some("ready")
        })
    ));
    let (_, cancelled) = turn(&runtime, "original", "wait").await;
    assert!(matches!(cancelled, RuntimeEvent::Failed { error, .. } if error.code == "cancelled"));
    let (_, incomplete) = turn(&runtime, "original", "unknown-usage").await;
    assert!(matches!(
        incomplete,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage,
            ..
        } if usage == RuntimeUsage::default()
    ));
    let saved = runtime.export_state("original").await.unwrap();
    assert!(!saved.state.to_string().contains(KEY));
    runtime.stop("original").await.unwrap();

    for id in ["a", "b"] {
        runtime
            .start(start(id, Some(saved.clone())), context())
            .await
            .unwrap();
    }
    let (a, _) = turn(&runtime, "a", "identity").await;
    let (b, _) = turn(&runtime, "b", "identity").await;
    assert_ne!(a, b);
    for (id, text) in [("a", "a-only"), ("b", "b-only")] {
        let (previous, terminal) = turn(&runtime, id, text).await;
        assert_eq!(previous, "original history");
        assert!(matches!(
            terminal,
            RuntimeEvent::Completed {
                outcome: RuntimeTurnOutcome::Complete,
                ..
            }
        ));
        let updated = runtime.export_state(id).await.unwrap();
        assert_eq!(
            updated.state["conversation"]["messages"][1]["blocks"][0]["text"],
            text
        );
    }
    let mut foreign = runtime
        .submit_turn(RuntimeTurnRequest {
            runtime_id: "b".into(),
            turn_id: "foreign".into(),
            text: format!("foreign-session:{a}"),
            entry: Default::default(),
            model: None,
            binding: test_binding(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .unwrap();
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = foreign.recv().await {
            if event.is_terminal() {
                return event;
            }
        }
        panic!("missing terminal event");
    })
    .await
    .unwrap();
    assert!(matches!(terminal, RuntimeEvent::Failed { error, .. }
        if error.code == "acp_connection_lost"));
    assert!(!runtime.check_alive("b").await.unwrap());
    assert!(runtime.check_alive("a").await.unwrap());
    runtime.stop("a").await.unwrap();
    runtime.stop("b").await.unwrap();
}

#[tokio::test]
async fn caller_deadline_stops_the_native_turn() {
    use tokio::sync::mpsc::error::TryRecvError;
    use tokio::time::{advance, pause, resume, timeout};

    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, "4.0.0-fixture");
    let solver = XiaooRuntime::with_caller_deadline(&binary);
    let session = Arc::new(XiaooRuntime::with_executable(&binary));

    let mut pending = Vec::new();
    for (id, runtime) in [("solver", &solver), ("session", session.as_ref())] {
        let context = RuntimeExecutionContext {
            network_policy: AgentNetworkPolicy::Offline,
            operation_backend: platform_sandbox::local::local_backend(
                dir.path().into(),
                None,
                None,
                None,
            )
            .unwrap(),
        };
        runtime.start(start(id, None), context).await.unwrap();
        let mut events = runtime.submit_turn(request(id, "wait")).await.unwrap();
        let started = timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap();
        assert!(
            matches!(started, Some(RuntimeEvent::OutputDelta { delta, .. }) if delta == "ready")
        );
        pending.push(events);
    }
    let mut session_events = pending.pop().unwrap();
    let mut solver_events = pending.pop().unwrap();

    pause();
    advance(Duration::from_secs(601)).await;
    assert!(matches!(
        session_events.try_recv(),
        Err(TryRecvError::Empty)
    ));
    assert!(matches!(solver_events.try_recv(), Err(TryRecvError::Empty)));

    let gate = Arc::new(platform_execution::TurnGate::default());
    gate.claim("session", "wait").unwrap();
    gate.time_turn(
        "session",
        "wait",
        (
            Some(Duration::from_secs(299)),
            Some(Duration::from_secs(1800)),
        ),
    );
    let (sender, events) = tokio::sync::mpsc::channel(8);
    tokio::spawn(platform_execution::forward_turn(
        gate,
        session.clone(),
        "session".into(),
        "wait".into(),
        session_events,
        sender,
        |event| async { event },
        || panic!("missing terminal event"),
    ));
    advance(Duration::from_secs(299)).await;
    resume();

    let (_, terminal) = terminal_output(events).await;
    assert!(matches!(terminal, RuntimeEvent::Failed { error, .. }
        if error.code == "deadline_exceeded"
            && error.details["observed_usage"]["input_tokens"] == 7));
    assert!(session.check_alive("session").await.unwrap());

    solver
        .cancel(RuntimeCancelRequest {
            runtime_id: "solver".into(),
            turn_id: Some("wait".into()),
        })
        .await
        .unwrap();
    let (_, terminal) = terminal_output(solver_events).await;
    assert!(matches!(terminal, RuntimeEvent::Failed { error, .. } if error.code == "cancelled"));
    assert!(solver.check_alive("solver").await.unwrap());
    assert!(matches!(
        turn(&session, "session", "follow up").await.1,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            ..
        }
    ));
    solver.stop("solver").await.unwrap();
    session.stop("session").await.unwrap();
}

#[tokio::test]
async fn missing_required_capability_is_logged_without_exposing_details() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, "4.1.0-fixture");
    let script = fs::read_to_string(&binary)
        .unwrap()
        .replace("\"writeVersions\": [1]", "\"writeVersions\": []");
    fs::write(&binary, script).unwrap();
    let runtime = XiaooRuntime::with_executable(binary);
    let operation_backend =
        platform_sandbox::local::local_backend(dir.path().into(), None, None, None).unwrap();
    let result = runtime
        .start(
            start("missing-capability", None),
            RuntimeExecutionContext {
                operation_backend,
                network_policy: AgentNetworkPolicy::Offline,
            },
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::WorkerUnavailable { message, .. })
        if message == "The installed xiaoO version is not supported by xg-go.")
    );
    let log_dir = std::env::var_os("XGOVERNOR_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::PathBuf::from(std::env::var_os("HOME").unwrap()).join(".xgovernor")
        });
    let log = fs::read_to_string(log_dir.join("xiaoo-acp.log")).unwrap();
    assert!(log.contains("Missing required ACP capability: writeVersions"));
}

fn request(runtime: &str, text: &str) -> RuntimeTurnRequest {
    RuntimeTurnRequest {
        runtime_id: runtime.into(),
        turn_id: text.into(),
        text: text.into(),
        entry: Default::default(),
        model: None,
        binding: test_binding(),
        reasoning_effort: None,
        ext: Default::default(),
    }
}

async fn terminal_output(mut events: RuntimeEventReceiver) -> (String, RuntimeEvent) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut output = String::new();
        while let Some(event) = events.recv().await {
            match event {
                RuntimeEvent::OutputDelta { delta, .. } => output.push_str(&delta),
                event if event.is_terminal() => return (output, event),
                _ => (),
            }
        }
        panic!("missing terminal event")
    })
    .await
    .unwrap()
}

// Exercise ACP coding negotiation against a local test workspace.
struct CodingFixture(Arc<dyn OperationBackend>);

#[async_trait::async_trait]
impl OperationBackend for CodingFixture {
    fn backend_id(&self) -> &str {
        "docker"
    }
    fn capabilities(&self) -> OperationBackendCapabilities {
        self.0.capabilities()
    }
    fn paths(&self) -> &dyn OperationPathResolver {
        self.0.paths()
    }
    fn files(&self) -> &dyn OperationFileSystem {
        self.0.files()
    }
    fn search(&self) -> &dyn OperationSearch {
        panic!("scripted ACP did not request workspace search")
    }
    fn exec(&self) -> &dyn OperationExec {
        self.0.exec()
    }
    fn export(&self) -> &dyn OperationExport {
        self.0.export()
    }
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        self.0.execution_control()
    }
    async fn shutdown(&self) -> Result<(), OperationError> {
        self.0.shutdown().await
    }
}

fn coding_fixture(root: &Path) -> RuntimeExecutionContext {
    RuntimeExecutionContext {
        network_policy: AgentNetworkPolicy::Offline,
        operation_backend: Arc::new(CodingFixture(
            platform_sandbox::local::local_backend(root.into(), None, None, None).unwrap(),
        )),
    }
}

#[tokio::test]
async fn large_callback_survives_backpressure_and_subscription_closure() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, "4.0.0-fixture");
    fs::write(dir.path().join("large.txt"), "z".repeat(1_000_000)).unwrap();
    let runtime = XiaooRuntime::with_executable(binary);
    let mut spec = start("backpressure", None);
    spec.ext.insert("xiaoo".into(), json!({}));
    runtime
        .start(spec, coding_fixture(dir.path()))
        .await
        .unwrap();

    let events = runtime
        .submit_turn(request("backpressure", "large callback"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(6)).await;
    let (output, terminal) = terminal_output(events).await;
    assert!(output.ends_with("callback received"), "{terminal:?}");
    assert!(matches!(
        terminal,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            ..
        }
    ));

    let mut events = runtime
        .submit_turn(request("backpressure", "large callback"))
        .await
        .unwrap();
    assert!(matches!(
        events.recv().await,
        Some(RuntimeEvent::OutputDelta { .. })
    ));
    drop(events);
    let state = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(state) = runtime.export_state("backpressure").await {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let messages = state.state["conversation"]["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    runtime.stop("backpressure").await.unwrap();
}

#[tokio::test]
async fn form_waits_for_the_matching_answer_only_when_enabled() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, "4.0.0-fixture");
    let runtime = XiaooRuntime::with_executable(binary);
    for (id, enabled) in [("interactive", true), ("unattended", false)] {
        let mut spec = start(id, None);
        spec.ext = [("xiaoo".into(), json!({"allow_interaction":enabled}))].into();
        assert_eq!(
            runtime
                .capabilities_for_context(&RuntimeCapabilityContext {
                    ext: spec.ext.clone()
                })
                .contains(&RuntimeCapability::Interaction),
            enabled
        );
        runtime
            .start(spec, coding_fixture(dir.path()))
            .await
            .unwrap();
    }
    let mut events = runtime
        .submit_turn(request("interactive", "form"))
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    let RuntimeEvent::InteractionRequested {
        interaction_id,
        interaction_kind,
        ext,
        ..
    } = event
    else {
        panic!("expected a form request, got {event:?}");
    };
    assert_eq!(interaction_kind, "form");
    assert_eq!(
        ext["xiaoo"]["form"]["properties"]["question_1"]["type"],
        "boolean"
    );
    let mut answer = RuntimeInteractionRequest {
        runtime_id: "interactive".into(),
        turn_id: "other-turn".into(),
        interaction_id,
        answer: RuntimeInteractionAnswer::Data(json!({"question_1":true})),
        ext: Default::default(),
    };
    assert!(runtime.answer_interaction(answer.clone()).await.is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), events.recv())
            .await
            .is_err()
    );
    answer.turn_id = "form".into();
    runtime.answer_interaction(answer).await.unwrap();
    let (output, terminal) = terminal_output(events).await;
    assert_eq!(output, "Answer received.");
    assert!(matches!(terminal, RuntimeEvent::Completed { .. }));

    let mut unattended = runtime
        .submit_turn(request("unattended", "form"))
        .await
        .unwrap();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), unattended.recv())
        .await
        .unwrap()
    {
        assert!(!matches!(event, RuntimeEvent::InteractionRequested { .. }));
        if event.is_terminal() {
            assert!(
                matches!(event, RuntimeEvent::Failed { error, .. } if error.code == "interaction_required")
            );
            runtime.stop("interactive").await.unwrap();
            runtime.stop("unattended").await.unwrap();
            return;
        }
    }
    panic!("unattended turn did not terminate");
}

#[tokio::test]
async fn a_turn_can_disable_tools_without_mutating_the_role() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, "4.0.0-fixture");
    let runtime = XiaooRuntime::with_executable(binary);
    let mut spec = start("role", None);
    spec.ext = [(
        "xiaoo".into(),
        json!({
            "system_prompt":"Be brief.", "max_turns":3,
            "tool_policy":{"allow":["bash","file_read"]}
        }),
    )]
    .into();
    runtime
        .start(spec, coding_fixture(dir.path()))
        .await
        .unwrap();
    let mut turn = request("role", "tools");
    for (policy, expected) in [
        (
            json!({"tool_policy":{"read":"deny","write":"deny","exec":"deny"}}),
            "[]",
        ),
        (json!({}), "null"),
    ] {
        turn.ext.insert("xiaoo".into(), policy);
        let (output, terminal) =
            terminal_output(runtime.submit_turn(turn.clone()).await.unwrap()).await;
        assert_eq!(output, expected);
        assert!(matches!(terminal, RuntimeEvent::Completed { .. }));
    }
    runtime.stop("role").await.unwrap();
}

#[tokio::test]
async fn legacy_worker_snapshot_is_rejected_before_launch() {
    let runtime = XiaooRuntime::with_executable("/does-not-exist");
    let dir = tempfile::tempdir().unwrap();
    let old = RuntimeStateSnapshot::try_new("xiaoo", 1, &json!({"messages":[]})).unwrap();
    let result = runtime
        .start(start("legacy", Some(old)), coding_fixture(dir.path()))
        .await;
    assert!(
        matches!(result, Err(RuntimeError::StateCorrupt { message }) if message.contains("state schema version 1"))
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn killing_the_worker_terminates_the_private_acp_process() {
    use std::{path::PathBuf, process::Stdio};
    use tokio::process::Command;

    const FIXTURE: &str = "XG_TEST_XIAOO_WORKER";
    const TEST: &str = "killing_the_worker_terminates_the_private_acp_process";
    if let Some(dir) = std::env::var_os(FIXTURE) {
        let outcome = XiaooRuntime::with_executable(PathBuf::from(dir).join("xiaoo"))
            .probe_executable(std::time::Instant::now() + Duration::from_secs(10))
            .await;
        panic!("ACP fixture exited unexpectedly: {outcome:?}");
    }

    let root = tempfile::tempdir().unwrap();
    let executable = root.path().join("xiaoo");
    fs::write(
        &executable,
        "#!/usr/bin/python3\nimport os, pathlib, time\npathlib.Path('pid').write_text(str(os.getpid()))\ntime.sleep(60)\n",
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    let mut worker = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST])
        .env(FIXTURE, root.path())
        .env("TMPDIR", root.path())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let (private, pid) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            for entry in fs::read_dir(root.path()).unwrap().flatten() {
                if let Ok(pid) = fs::read_to_string(entry.path().join("pid")) {
                    if let Ok(pid) = pid.parse::<u32>() {
                        return (entry.path(), pid);
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&private), 0o700);
    assert_eq!(mode(&private.join("acp.toml")), 0o600);
    let alive = || {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            stat.rsplit_once(')').unwrap().1.split_whitespace().next() != Some("Z")
        })
    };
    assert!(alive());
    worker.kill().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while alive() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
