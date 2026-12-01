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
assert os.environ["XGOVERNOR_ACP_MODEL_KEY"] == "fixture-model-secret"
assert "XGOVERNOR_XIAOO_FIXTURE_KEY" not in os.environ
session = f"session-{os.getpid()}"
config = tomllib.load(open(sys.argv[3], "rb"))
coding = config["delegation"]["exclusive_writer"]
interactive = False
model = config["default_model"]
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
                    with urllib.request.urlopen(request, timeout=3):
                        pass
                except urllib.error.HTTPError:
                    send(id=req["id"], error={"code":-32000,"message":"prompt failed"})
                    continue
                update("agent_message_chunk", "OK")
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
        llm: Some(LlmOverrideRequest {
            provider: Some("openai-compatible".into()),
            model: Some("scripted".into()),
            api_base: Some("http://127.0.0.1:1/v1/chat/completions".into()),
            api_key_env: Some("XGOVERNOR_XIAOO_FIXTURE_KEY".into()),
            ..Default::default()
        }),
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
            llm: None,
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
    std::env::set_var("XGOVERNOR_XIAOO_FIXTURE_KEY", KEY);
    let dir = tempfile::tempdir().unwrap();
    let context = || RuntimeExecutionContext {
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
    assert_eq!(
        terminal,
        RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: RuntimeUsage {
                input_tokens: 7,
                output_tokens: 3,
                total_tokens: 10
            }
        }
    );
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
            llm: None,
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
async fn rejects_old_build_even_with_the_current_preview_version() {
    std::env::set_var("XGOVERNOR_XIAOO_FIXTURE_KEY", KEY);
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
            RuntimeExecutionContext { operation_backend },
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::InvalidRequest { message, .. })
        if message == "unsupported xiaoO ACP preview build")
    );
}

#[tokio::test]
async fn split_credentials_are_redacted_in_answer_and_reasoning_consumers() {
    std::env::set_var("XGOVERNOR_XIAOO_FIXTURE_KEY", KEY);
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
            llm: None,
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
            RuntimeEvent::Completed { .. } => break,
            event => panic!("unexpected event {event:?}"),
        }
    }
    assert_eq!(answer, "answer [redacted] answer-end");
    assert_eq!(thought, "thought [redacted] thought-end");
    runtime.stop("split").await.unwrap();
}

fn request(runtime: &str, text: &str) -> RuntimeTurnRequest {
    serde_json::from_value(json!({"runtime_id":runtime,"turn_id":text,"text":text})).unwrap()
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

// Exercise ACP coding negotiation without running tools on the test host.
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
        panic!("scripted ACP did not request filesystem access")
    }
    fn search(&self) -> &dyn OperationSearch {
        panic!("scripted ACP did not request workspace search")
    }
    fn exec(&self) -> &dyn OperationExec {
        panic!("scripted ACP did not request execution")
    }
    fn export(&self) -> &dyn OperationExport {
        self.0.export()
    }
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }
    async fn shutdown(&self) -> Result<(), OperationError> {
        self.0.shutdown().await
    }
}

#[async_trait::async_trait]
impl OperationExecutionControl for CodingFixture {
    async fn begin_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    fn block_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    async fn cancel_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
    async fn finish_turn(&self, _: &str) -> Result<(), OperationError> {
        Ok(())
    }
}

fn coding_fixture(root: &Path) -> RuntimeExecutionContext {
    RuntimeExecutionContext {
        operation_backend: Arc::new(CodingFixture(
            platform_sandbox::local::local_backend(root.into(), None, None, None).unwrap(),
        )),
    }
}

#[tokio::test]
async fn form_waits_for_the_matching_answer_only_when_enabled() {
    std::env::set_var("XGOVERNOR_XIAOO_FIXTURE_KEY", KEY);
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
    std::env::set_var("XGOVERNOR_XIAOO_FIXTURE_KEY", KEY);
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
    std::env::set_var("XGOVERNOR_XIAOO_FIXTURE_KEY", KEY);
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("xiaoo");
    fixture(&binary, platform_agent_xiaoo::SUPPORTED_VERSION);
    let runtime = XiaooRuntime::with_executable(binary);
    let context = || RuntimeExecutionContext {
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
            "model_profiles":{"alternate":{"llm":{"model":"other"},
              "reasoning":{"reasoning_efforts":["default","high"]}}}
        }),
    );
    runtime.start(spec, context()).await.unwrap();
    let mut change = request("model", "settings");
    change.llm = Some(LlmOverrideRequest {
        model: Some("unapproved".into()),
        ..Default::default()
    });
    assert!(matches!(runtime.submit_turn(change.clone()).await,
        Err(RuntimeError::UnsupportedCapability { capability }) if capability == "model_override"));
    change.llm.as_mut().unwrap().model = Some("other".into());
    change.reasoning_effort = Some("high".into());
    let (output, terminal) = terminal_output(runtime.submit_turn(change).await.unwrap()).await;
    assert_eq!(output, "other/high");
    assert!(matches!(terminal, RuntimeEvent::Completed { .. }));
    let state = runtime.export_state("model").await.unwrap();
    assert_eq!(state.state["conversation"]["modelProfile"], "alternate");
    let (output, _) = turn(&runtime, "model", "settings").await;
    assert_eq!(output, "other/default");
    let mut restore = start("restored", Some(state));
    restore.llm = None;
    runtime.start(restore, context()).await.unwrap();
    assert_eq!(
        runtime
            .describe_llm("restored")
            .await
            .unwrap()
            .unwrap()
            .model,
        "other"
    );
    let (output, _) = turn(&runtime, "restored", "settings").await;
    assert_eq!(output, "other/default");
    runtime.stop("restored").await.unwrap();
    runtime.stop("model").await.unwrap();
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
