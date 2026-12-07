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
    fixture_build(path, version, platform_agent_xiaoo::SUPPORTED_BUILD_COMMIT);
}

fn fixture_build(path: &Path, version: &str, commit: &str) {
    fs::write(
        path,
        SCRIPT
            .replace("@VERSION@", version)
            .replace("@COMMIT@", commit),
    )
    .unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

const SCRIPT: &str = r#"#!/usr/bin/python3
import json, os, sys, tomllib, urllib.request
assert sys.argv[1:3] == ["acp", "--config"] and len(sys.argv) == 4
assert os.path.isabs(sys.argv[3])
session = f"session-{os.getpid()}"
config = tomllib.load(open(sys.argv[3], "rb"))
coding = config["delegation"]["exclusive_writer"]
interactive = False
model = config["default_model"]
assert set(config["models"]) == {model}
selected = config["models"][model]
expected_key = "fixture-model-secret"
if selected["provider"] == "openai":
    name = selected["model"]
    assert selected["api_base"] == f"https://{name}.models.invalid/v1"
    expected_key = f"{name}-{expected_key}"
keys = [key for key in os.environ if key.startswith("XGOVERNOR_ACP_MODEL_KEY")]
assert keys == ([] if model == "probe" else ["XGOVERNOR_ACP_MODEL_KEY"])
assert model == "probe" or os.environ["XGOVERNOR_ACP_MODEL_KEY"] == expected_key
reasoning = "default"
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
        result = {"protocolVersion": 1, "_meta":{"org.openeuler.xiaoo/build":{"commit":"@COMMIT@"}}, "agentInfo": {"name": "xiaoo", "version": "@VERSION@"},
                  "agentCapabilities": {"loadSession": True, "_meta": {"org.openeuler.xiaoo/acp": {
                      "mode": "controlled-coding" if coding else "controlled-text", "version": 1,
                      "turnToolPolicy": True, "elicitationForm": "elicitation" in p["clientCapabilities"],
                      "state": {"format": "xiaoo-acp-conversation", "version": 1, "readVersions": [1]}}}}}
        if config["delegation"]["allow_interaction"]:
            assert p["clientCapabilities"]["elicitation"] == {"form":{}}
        else:
            assert "elicitation" not in p["clientCapabilities"]
    elif method in ["session/new", "_org.openeuler.xiaoo/session/import"]:
        assert (p["cwd"].startswith("/") if coding else p["cwd"] == "/workspace") and p["mcpServers"] == []
        if "session" in config["roles"]:
            assert config["roles"]["session"] == {"system_prompt":"Be brief.","max_turns":3,"tools":["bash","file_read"]}
            assert (p.get("roleProfile") if method.endswith("import") else p["_meta"][profile]["roleProfile"]) == "session"
        if method.endswith("import"):
            history = p["state"]["messages"]
            model = p["modelProfile"]
            reasoning = config["models"][model].get("default_reasoning", "default")
            interactive = False
        workspace = p["cwd"]
        result = {"sessionId": session}
    else:
        assert p["sessionId"] == session
        if method == "session/close":
            result = {}
        elif method == "session/set_config_option":
            option, value = p["configId"], p["value"]
            if option == "interaction":
                assert config["delegation"]["allow_interaction"] and value == "interactive"
                interactive = True
            elif option == "model":
                model = value
                reasoning = config["models"][model].get("default_reasoning", "default")
            elif option == "reasoning":
                assert value in config["models"][model].get("reasoning_efforts", ["default"])
                reasoning = value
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
            if text == "Reply with OK.":
                config = tomllib.load(open(sys.argv[3], "rb"))
                url = config["models"]["active"]["api_base"]
                request = urllib.request.Request(url, data=b"{}", headers={
                    "Authorization": "Bearer " + os.environ["XGOVERNOR_ACP_MODEL_KEY"]})
                try:
                    with urllib.request.urlopen(request, timeout=3) as response:
                        for line in response:
                            if line.startswith(b"data: ") and line.strip() != b"data: [DONE]":
                                choice = json.loads(line[6:])["choices"][0]
                                if thought := choice["delta"].get("reasoning_content"):
                                    update("agent_thought_chunk", thought)
                                if choice["finish_reason"] == "length":
                                    stop = "max_tokens"
                except urllib.error.HTTPError:
                    send(id=req["id"], error={"code":-32000,"message":"prompt failed"})
                    continue
            elif text == "settings":
                update("agent_message_chunk", config["models"][model]["model"] + "/" + reasoning)
            elif text == "tools":
                update("agent_message_chunk", json.dumps(p["_meta"][profile]["allowedTools"], separators=(",", ":")))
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
            elif text == "fragmented reply":
                update("agent_message_chunk", "answer fixture-model-")
                update("agent_thought_chunk", "thought fixture-model-")
                update("agent_message_chunk", "secret answer-end")
                update("agent_thought_chunk", "secret thought-end")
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
            result = {"stopReason":stop, "_meta":{"org.openeuler.xiaoo/usage":{
                "version":1, "inputTokens":7,"outputTokens":output,"status":status}}}
    send(id=req["id"], result=result)
"#;

fn resolved_model(name: &str) -> ResolvedModel {
    ResolvedModel {
        profile: name.into(),
        revision: 1,
        provider: "openai-compatible".into(),
        model: name.into(),
        api: LlmApi::OpenaiCompletions,
        api_base: "http://127.0.0.1:1/v1/chat/completions".into(),
        capabilities: None,
        credential: ModelCredential::new(KEY.as_bytes().to_vec()),
    }
}

fn test_binding() -> DeploymentBinding {
    platform_deployment::model::deployment_binding(
        Some(&resolved_model("scripted")),
        "local",
        None,
        &json!({"kind":"local"}),
    )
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
        model: Some(resolved_model("scripted")),
        binding: test_binding(),
        ext: [("xiaoo".into(), json!({"tools_enabled":false}))].into(),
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
    let old = dir.path().join("old-acp");
    fixture(&old, "0.0.1");
    let rejected = XiaooRuntime::with_executable(&old)
        .start(start("old", None), context())
        .await;
    assert!(matches!(rejected, Err(RuntimeError::InvalidRequest { .. })));

    let binary = dir.path().join("xiaoo");
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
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
            ..
        }
    ));
    let (_, cancelled) = turn(&runtime, "original", "wait").await;
    assert!(matches!(
        cancelled,
        RuntimeEvent::Failed { error, .. } if error.code == "cancelled"
            && error.details["observed_usage"]["input_tokens"] == 7
            && error.details["observed_usage"]["output_tokens"].is_null()
    ));
    let (_, incomplete) = turn(&runtime, "original", "unknown-usage").await;
    assert!(matches!(incomplete, RuntimeEvent::Failed { error, .. }
        if error.code == "provider_usage_incomplete"));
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
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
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
async fn rejects_old_build_even_with_the_current_preview_version() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture_build(
        &binary,
        platform_agent_xiaoo::SUPPORTED_VERSION,
        "2eb9bf13d892a22c2fb71a55360b1d758ece0499",
    );
    let runtime = XiaooRuntime::with_executable(binary);
    let operation_backend =
        platform_sandbox::local::local_backend(dir.path().into(), None, None, None).unwrap();
    let result = runtime
        .start(
            start("old-build", None),
            RuntimeExecutionContext {
                operation_backend,
                network_policy: AgentNetworkPolicy::Offline,
            },
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::InvalidRequest { message, .. })
        if message == "unsupported xiaoO ACP preview build")
    );
}

#[tokio::test]
async fn split_credentials_are_redacted_in_answer_and_reasoning_consumers() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
    let runtime = XiaooRuntime::with_executable(binary);
    let backend =
        platform_sandbox::local::local_backend(dir.path().into(), None, None, None).unwrap();
    runtime
        .start(
            start("split", None),
            RuntimeExecutionContext {
                network_policy: AgentNetworkPolicy::Offline,
                operation_backend: backend,
            },
        )
        .await
        .unwrap();
    let mut events = runtime
        .submit_turn(RuntimeTurnRequest {
            runtime_id: "split".into(),
            turn_id: "split".into(),
            text: "fragmented reply".into(),
            entry: Default::default(),
            model: None,
            binding: test_binding(),
            reasoning_effort: None,
            ext: Default::default(),
        })
        .await
        .unwrap();
    let mut answer = String::new();
    let mut thought = String::new();
    while let Some(event) = events.recv().await {
        match event {
            RuntimeEvent::OutputDelta { delta, .. } => answer.push_str(&delta),
            RuntimeEvent::Extension { payload, .. } if payload["kind"] == "reasoning_delta" => {
                thought.push_str(payload["delta"].as_str().unwrap());
            }
            RuntimeEvent::Completed { trace, .. } => {
                let trace = trace.expect("ACP trace");
                assert_eq!(trace.coverage, RuntimeTraceCoverage::Partial);
                let excerpts: Vec<_> = trace
                    .steps
                    .iter()
                    .filter_map(|step| step.text_excerpt.as_deref())
                    .collect();
                assert_eq!(
                    excerpts,
                    [
                        "answer ",
                        "thought ",
                        "[redacted] answer-end",
                        "[redacted] thought-end"
                    ]
                );
                break;
            }
            event => panic!("unexpected event {event:?}"),
        }
    }
    assert_eq!(answer, "answer [redacted] answer-end");
    assert_eq!(thought, "thought [redacted] thought-end");
    runtime.stop("split").await.unwrap();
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
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
    fs::write(dir.path().join("large.txt"), "z".repeat(1_000_000)).unwrap();
    let runtime = XiaooRuntime::with_executable(binary);
    let mut spec = start("backpressure", None);
    spec.ext
        .insert("xiaoo".into(), json!({"tools_enabled":true}));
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
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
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
async fn message_tools_narrow_the_role_without_mutating_it() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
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
    turn.ext = [(
        "xiaoo".into(),
        json!({"tool_policy":{"allow":["file_write"]}}),
    )]
    .into();
    assert!(matches!(runtime.submit_turn(turn.clone()).await,
        Err(RuntimeError::UnsupportedCapability { capability }) if capability == "xiaoo_message_tool_outside_role"));
    for (policy, expected) in [
        (json!({"tool_policy":{"deny":["bash"]}}), r#"["file_read"]"#),
        (json!({"tools_enabled":false}), "[]"),
        (
            json!({"tool_policy":{"allow":["bash","file_read"]}}),
            r#"["bash","file_read"]"#,
        ),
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
async fn selected_model_and_turn_reasoning_follow_the_approved_profile_across_restore() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
    let runtime = XiaooRuntime::with_executable(binary);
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
    let mut spec = start("model", None);
    spec.ext.insert(
        "xiaoo".into(),
        json!({
            "tools_enabled":false,
            "reasoning":{"reasoning_efforts":["default","high"]}
        }),
    );
    runtime.start(spec, context()).await.unwrap();
    let mut change = request("model", "settings");
    change.model = Some(resolved_model("other"));
    let mut unbound = change.clone();
    unbound.binding.deployment_digest.clear();
    assert!(matches!(
        runtime.submit_turn(unbound).await,
        Err(RuntimeError::Conflict { .. })
    ));
    change.reasoning_effort = Some("high".into());
    let (output, terminal) = terminal_output(runtime.submit_turn(change).await.unwrap()).await;
    assert_eq!(output, "other/high");
    assert!(matches!(terminal, RuntimeEvent::Completed { .. }));
    let state = runtime.export_state("model").await.unwrap();
    assert_eq!(state.state["conversation"]["modelProfile"], "active");
    let (output, _) = turn(&runtime, "model", "settings").await;
    assert_eq!(output, "other/default");
    let restore = start("restored", Some(state));
    runtime.start(restore, context()).await.unwrap();
    assert_eq!(
        runtime
            .describe_llm("restored")
            .await
            .unwrap()
            .unwrap()
            .model,
        "scripted"
    );
    let (output, _) = turn(&runtime, "restored", "settings").await;
    assert_eq!(output, "scripted/default");
    runtime.stop("restored").await.unwrap();
    runtime.stop("model").await.unwrap();
}

#[tokio::test]
async fn deployment_model_switch_imports_history_with_one_credential() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
    let runtime = XiaooRuntime::with_executable(binary);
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
    let model = |name: &str| ResolvedModel {
        profile: name.into(),
        revision: 1,
        provider: "openai".into(),
        model: name.into(),
        api: LlmApi::OpenaiCompletions,
        api_base: format!("https://{name}.models.invalid/v1"),
        capabilities: None,
        credential: ModelCredential::new(format!("{name}-{KEY}").into_bytes()),
    };
    let original = model("solver");
    let binding = platform_deployment::model::deployment_binding(
        Some(&original),
        "docker",
        Some("isolated"),
        &json!({"kind":"docker"}),
    );
    let mut request_start = start("managed", None);
    request_start
        .ext
        .insert("xiaoo".into(), json!({"tools_enabled":false}));
    request_start.model = Some(original.clone());
    request_start.binding = binding.clone();
    runtime
        .start(request_start.clone(), context())
        .await
        .unwrap();
    let mut first = request("managed", "model history");
    first.binding = binding.clone();
    let (_, terminal) = terminal_output(runtime.submit_turn(first).await.unwrap()).await;
    assert!(matches!(terminal, RuntimeEvent::Completed { .. }));
    let mut selected = request("managed", "settings");
    selected.model = Some(model("other"));
    selected.binding = binding.clone();
    let (output, terminal) = terminal_output(runtime.submit_turn(selected).await.unwrap()).await;
    assert_eq!(output, "other/default");
    assert!(matches!(terminal, RuntimeEvent::Completed { .. }));
    let snapshot = runtime.export_state("managed").await.unwrap();
    assert_eq!(snapshot.state["binding"], json!(binding));
    assert_eq!(
        snapshot.state["conversation"]["messages"][0]["blocks"][0]["text"],
        "model history"
    );
    assert!(snapshot.state.get("model").is_none());
    assert!(!snapshot.state.to_string().contains(KEY));
    runtime.stop("managed").await.unwrap();
    request_start.state = Some(snapshot);
    runtime.start(request_start, context()).await.unwrap();
    assert_eq!(
        runtime
            .describe_llm("managed")
            .await
            .unwrap()
            .unwrap()
            .model,
        "solver"
    );
    runtime.stop("managed").await.unwrap();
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

#[tokio::test]
async fn model_probe_sends_one_prompt_and_leaves_native_failures_unclassified() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../support/tests/fixtures/model_probe_cases.json"
    ))
    .unwrap();
    cases.push(json!({"name":"rate limit","status":429,"body":""}));
    for case in cases {
        let status = case["status"].as_u64().unwrap();
        let body = case["body"].as_str().unwrap().to_owned();
        let content_type = case["content_type"]
            .as_str()
            .unwrap_or("text/plain")
            .to_owned();
        let root = tempfile::tempdir().unwrap();
        let executable = root.path().join("xiaoo");
        let script = SCRIPT
            .replace("@VERSION@", platform_agent_xiaoo::SUPPORTED_VERSION)
            .replace("@COMMIT@", platform_agent_xiaoo::SUPPORTED_BUILD_COMMIT)
            .replace(
                "if text == \"Reply with OK.\":",
                "if text == \"Reply with OK.\":\n                with open(sys.argv[0] + '.prompts', 'a') as count:\n                    count.write('prompt\\n')",
            );
        fs::write(&executable, script).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/probe", listener.local_addr().unwrap());
        let model = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 {status} Fixture\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        });
        let runtime = XiaooRuntime::with_executable(&executable);
        let mut request = start("probe", None);
        request.model.as_mut().unwrap().api_base = url;
        let driver = runtime.agent_driver().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let material = driver
            .prepare_start(
                &AdmissionRequest {
                    purpose: AdmissionPurpose::SessionOpen,
                    restore_mode: None,
                    start: &request,
                },
                None,
                deadline,
            )
            .await
            .unwrap()
            .material;
        let result = driver.probe_model(material.as_ref(), deadline).await;
        if status == 200 {
            assert!(matches!(result, ModelProbeResult::Verified), "{result:?}");
        } else {
            assert!(
                matches!(
                    result,
                    ModelProbeResult::Rejected {
                        kind: ProbeRejection::Unclassified,
                        ..
                    }
                ),
                "{result:?}"
            );
        }
        model.await.unwrap();
        assert_eq!(
            fs::read_to_string(executable.with_extension("prompts")).unwrap(),
            "prompt\n"
        );
    }
}
