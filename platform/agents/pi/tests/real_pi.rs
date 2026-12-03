//! Opt-in real Pi tests, using only a local mock provider. Run with --ignored.
#[allow(dead_code)]
mod support;
#[path = "../src/version.rs"]
mod version;
use axum::{routing::post, Router};
use platform_contracts_agent::{
    AgentRuntime, LlmApi, ModelCredential, ResolvedModel, RuntimeError, RuntimeEvent,
    RuntimeStartRequest, RuntimeTurnRequest,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

async fn probe(
    runtime: &impl AgentRuntime,
    request: &RuntimeStartRequest,
) -> platform_contracts_agent::ModelProbeResult {
    use platform_contracts_agent::{AdmissionPurpose, AdmissionRequest};
    let driver = runtime.agent_driver().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let prepared = driver
        .prepare_start(
            &AdmissionRequest {
                purpose: AdmissionPurpose::SessionOpen,
                restore_mode: None,
                start: request,
            },
            None,
            deadline,
        )
        .await
        .unwrap();
    driver.probe_model(&*prepared.material, deadline).await
}

fn model(base: &str) -> ResolvedModel {
    ResolvedModel {
        profile: "test".into(),
        revision: 1,
        provider: "test-provider".into(),
        model: "test-model".into(),
        api: LlmApi::OpenaiCompletions,
        api_base: base.into(),
        credential: ModelCredential::new(b"test-secret".to_vec()),
        capabilities: Some(
            serde_json::from_value(json!({
                "reasoning": false, "input": ["text"], "context_window": 8192, "max_tokens": 1024
            }))
            .unwrap(),
        ),
    }
}
fn ext() -> session_contract::SessionExtensions {
    support::pi_runtime_ext()
}

fn real_pi_runtime() -> platform_agent_pi::PiRuntime {
    let executable = std::env::var_os("PI_TEST_EXECUTABLE").unwrap_or_else(|| "pi".into());
    let extension_dir = std::env::var_os("PI_TEST_EXTENSION_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(support::extension_dir);
    support::new_pi_runtime_with(&executable).with_pi_installation(executable, extension_dir)
}

#[tokio::test]
#[ignore = "requires Pi CLI"]
async fn real_installed_pi_passes_executable_admission() {
    let runtime = real_pi_runtime();
    let driver = runtime.agent_driver().unwrap();
    let identity = driver
        .probe_executable(std::time::Instant::now() + Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(identity.version, version::SUPPORTED_VERSION);
}

#[tokio::test]
#[ignore = "requires Pi CLI"]
async fn real_model_probe_start_switch_checkpoint_and_failed_switch() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let router = Router::new().route("/v1/chat/completions",post(move |axum::Json(body): axum::Json<serde_json::Value>| { let count=count.clone(); async move {
        assert!(!body.to_string().contains("UNWANTED_CONTEXT_MARKER"));
        assert!(!body.to_string().contains("UNWANTED_SKILL_MARKER"));
        count.fetch_add(1,Ordering::SeqCst);
        if body["messages"].as_array().unwrap().iter().any(|message| {
            message["role"] == "user" && message["content"].to_string().contains("list the test directory")
        }) {
            let delta = json!({"role": "assistant", "tool_calls": [{"index": 0, "id": "first",
                "type": "function", "function": {"name": "ls", "arguments": "{}"}}]});
            let chunk = json!({"id": "t", "object": "chat.completion.chunk", "created": 1,
                "model": "test-model", "choices": [{"index": 0, "delta": delta, "finish_reason": "tool_calls"}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}});
            return ([("content-type", "text/event-stream")], format!("data: {chunk}\n\ndata: [DONE]\n\n"));
        }
        ([ ("content-type","text/event-stream") ], concat!(
            "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"test-model\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"OK\"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"test-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n",
            "data: [DONE]\n\n").to_owned())
    }}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let workspace = tempfile::TempDir::new().unwrap();
    let root = workspace.path().to_str().unwrap();
    std::fs::write(
        workspace.path().join("AGENTS.md"),
        "UNWANTED_CONTEXT_MARKER",
    )
    .unwrap();
    let skill = workspace.path().join(".pi/skills/unwanted");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: unwanted\ndescription: UNWANTED_SKILL_MARKER\n---\nUNWANTED_SKILL_MARKER",
    )
    .unwrap();
    let runtime = real_pi_runtime();
    let binding = platform_deployment::model::deployment_binding(
        Some(&model(&base)),
        "local",
        None,
        &json!({}),
    );
    let mut settings = ext();
    settings.get_mut(platform_agent_pi::EXT_NAMESPACE).unwrap()["max_turns"] = json!(1);
    let start = RuntimeStartRequest {
        runtime_id: "real-model".into(),
        conversation_id: "real".into(),
        sender_id: "test".into(),
        workspace: support::workspace_facts(root),
        state: None,
        model: Some(model(&base)),
        binding: binding.clone(),
        ext: settings,
    };
    assert!(matches!(
        probe(&runtime, &start).await,
        platform_contracts_agent::ModelProbeResult::Verified
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    runtime
        .start(start, support::runtime_context(root).await)
        .await
        .unwrap();
    let state = runtime.export_state("real-model").await.unwrap();
    let dir = std::path::Path::new(state.state["pi_session_dir"].as_str().unwrap());
    let models: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join(".pi-agent/models.json")).unwrap()).unwrap();
    assert_eq!(
        models["providers"]["test-provider"]["models"][0]["id"],
        "test-model"
    );
    assert!(!models.to_string().contains("test-secret"));
    let active = runtime.describe_llm("real-model").await.unwrap().unwrap();
    assert_eq!(active.capabilities.unwrap().context_window, Some(8192));
    let turn = |model| RuntimeTurnRequest {
        runtime_id: "real-model".into(),
        turn_id: uuid::Uuid::new_v4().to_string(),
        text: "Reply OK".into(),
        entry: Default::default(),
        model,
        binding: binding.clone(),
        reasoning_effort: None,
        ext: Default::default(),
    };
    let mut changed = model(&base);
    changed.capabilities.as_mut().unwrap().max_tokens = Some(512);
    let mut events = runtime.submit_turn(turn(Some(changed))).await.unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(event) = events.recv().await {
            match event {
                RuntimeEvent::Completed { .. } => return true,
                RuntimeEvent::Failed { .. } => return false,
                _ => {}
            }
        }
        false
    })
    .await
    .unwrap();
    assert!(completed);
    let active = runtime.describe_llm("real-model").await.unwrap().unwrap();
    assert_eq!(active.capabilities.unwrap().max_tokens, Some(512));
    let before = calls.load(Ordering::SeqCst);
    let mut limited = turn(Some(model(&base)));
    limited.text = "Please list the test directory".into();
    let mut events = runtime.submit_turn(limited).await.unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(event) = events.recv().await {
            match event {
                RuntimeEvent::Completed { outcome, .. } => return outcome,
                RuntimeEvent::Failed { error, .. } => panic!("limited turn failed: {error:?}"),
                _ => {}
            }
        }
        panic!("limited turn ended without completion");
    })
    .await
    .unwrap();
    assert_eq!(
        outcome,
        platform_contracts_agent::RuntimeTurnOutcome::MaxTurns
    );
    assert_eq!(calls.load(Ordering::SeqCst) - before, 1);
    let checkpoint = runtime.export_checkpoint_state("real-model").await.unwrap();
    let before = calls.load(Ordering::SeqCst);
    let mut bad = turn(Some(model(&base)));
    bad.binding.deployment_digest.clear();
    assert!(matches!(
        runtime.submit_turn(bad).await,
        Err(RuntimeError::Conflict { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), before);
    runtime.stop("real-model").await.unwrap();
    for id in ["real-fork", "real-restore"] {
        runtime
            .start(
                RuntimeStartRequest {
                    runtime_id: id.into(),
                    conversation_id: id.into(),
                    sender_id: "test".into(),
                    workspace: support::workspace_facts(root),
                    state: Some(checkpoint.clone()),
                    model: Some(model(&base)),
                    binding: binding.clone(),
                    ext: ext(),
                },
                support::runtime_context(root).await,
            )
            .await
            .unwrap();
        let state = runtime.export_state(id).await.unwrap();
        let dir = std::path::Path::new(state.state["pi_session_dir"].as_str().unwrap());
        assert!(!dir.join(".xgovernor-llm.json").exists());
        let restored = runtime.describe_llm(id).await.unwrap().unwrap();
        assert_eq!(restored.api, Some(LlmApi::OpenaiCompletions));
        assert_eq!(restored.capabilities.unwrap().max_tokens, Some(1024));
        runtime.stop(id).await.unwrap();
    }
    server.abort();
}

#[tokio::test]
#[ignore = "requires Pi CLI"]
async fn rejected_probe_allocates_no_sandbox_and_redacts_provider_errors() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().fallback(|| async {
                (axum::http::StatusCode::UNAUTHORIZED, "test-secret expired")
            }),
        )
        .await
        .unwrap()
    });
    let workspace = tempfile::TempDir::new().unwrap();
    let managers = support::build_managers();
    let manager = managers["local"].clone();
    let request = RuntimeStartRequest {
        runtime_id: "probe".into(),
        conversation_id: "test".into(),
        sender_id: "test".into(),
        workspace: support::workspace_facts(workspace.path().to_str().unwrap()),
        state: None,
        model: Some(model(&base)),
        binding: Default::default(),
        ext: ext(),
    };
    let error = probe(&real_pi_runtime(), &request).await;
    let message = format!("{error:?}");
    assert!(message.contains("authentication"), "{message}");
    assert!(!message.contains("test-secret"));
    assert_eq!(manager.global_active_count(), 0);
    server.abort();
}
