use platform_agent_xiaoo::XiaooRuntime;
use platform_contracts_agent::*;
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    BackendPath, OperationBackend,
};
use platform_contracts_sandbox::{BackendId, ProviderKind};
use platform_execution::{capture_quiescent_checkpoint, restore_instance, start_runtime};
use platform_sandbox::{
    docker::{DockerConfig, DockerProvider},
    quota::{InstanceManager, InstanceManagerConfig},
    SqliteProviderInstanceLedger,
};
use serde_json::{json, Value};
use std::{collections::BTreeSet, sync::Arc, time::Duration};

fn start(
    id: &str,
    model: ResolvedModel,
    state: Option<RuntimeStateSnapshot>,
) -> RuntimeStartRequest {
    RuntimeStartRequest {
        runtime_id: id.into(),
        conversation_id: id.into(),
        sender_id: "compat".into(),
        workspace: RuntimeWorkspace {
            workspace_id: id.into(),
            root: "/workspace".into(),
            access: RuntimeWorkspaceAccess::ReadWrite,
            revision: None,
            metadata: Value::Null,
        },
        state,
        binding: platform_deployment::model::deployment_binding(
            Some(&model),
            "docker",
            None,
            &json!({"kind":"docker"}),
        ),
        model: Some(model),
        ext: Default::default(),
    }
}

async fn exec(backend: &dyn OperationBackend, command: &str) -> (i32, Vec<u8>) {
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: command.into(),
            shell: Some("/bin/bash".into()),
            cwd: Some(BackendPath("/workspace".into())),
            timeout_ms: Some(15_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!result.timed_out);
    (result.exit_code.unwrap(), result.stdout)
}

async fn write(backend: &dyn OperationBackend, file: &str, bytes: &[u8]) {
    backend
        .files()
        .write_bytes(WriteBytesRequest {
            path: BackendPath(format!("/workspace/{file}")),
            content: bytes.into(),
            mode: WriteMode::Overwrite,
        })
        .await
        .unwrap();
}

async fn read(backend: &dyn OperationBackend, file: &str) -> Vec<u8> {
    backend
        .files()
        .read_bytes(ReadBytesRequest {
            path: BackendPath(format!("/workspace/{file}")),
        })
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires an isolated Docker provider, xiaoo acp and a configured model"]
async fn docker_swe_and_independent_checkpoint_restore() {
    let state_dir = tempfile::tempdir().unwrap();
    let mut config = DockerConfig::from_env().unwrap();
    config.state_dir = state_dir.path().join("provider");
    let check_file_limit = std::env::var_os("XGOVERNOR_ACP_TEST_FILE_LIMIT").is_some();
    let file_limit = check_file_limit.then(|| {
        config
            .limits
            .file_bytes
            .expect("XGOVERNOR_DOCKER_TOOL_FILE_BYTES must be configured for this test")
    });
    let limit = config.limits.max_containers;
    let provider = Arc::new(DockerProvider::new(config).unwrap());
    let manager = InstanceManager::new(
        provider.clone(),
        provider,
        Arc::new(
            SqliteProviderInstanceLedger::open(&state_dir.path().join("private.sqlite")).unwrap(),
        ),
        ProviderKind("docker".into()),
        InstanceManagerConfig::new(limit),
    );
    let kind = BackendId("docker".into());
    let owner = "xiaoo-compat";
    let options = json!({"network_mode":"none","bootstrap":true});
    let runtime = XiaooRuntime::new();
    let model = std::env::var("DEEPSEEK_LLM_MODEL").unwrap();
    let secret = std::env::var("MODEL_API_KEY").unwrap();
    let model_config = ResolvedModel {
        profile: "test".into(),
        revision: 1,
        model: model.clone(),
        provider: "openai-compatible".into(),
        api: LlmApi::OpenaiCompletions,
        api_base: std::env::var("XGOVERNOR_LLM_API_BASE").unwrap(),
        capabilities: None,
        credential: ModelCredential::new(secret.as_bytes().to_vec()),
    };
    let original = manager
        .start_instance(
            "original".into(),
            kind.clone(),
            owner.into(),
            options.clone(),
        )
        .await
        .unwrap();
    write(
        original.as_ref(),
        "normalize.py",
        b"def normalize_name(value):\n    return value.strip().lower()\n",
    )
    .await;
    if let Some(file_limit) = file_limit {
        let create = format!(
            r#"/opt/miniconda3/bin/python -c 'open("large.txt", "wb").write(b"x" * {})'"#,
            file_limit + 1
        );
        assert_eq!(exec(original.as_ref(), &create).await.0, 0);
    }
    let check = b"from normalize import normalize_name\nassert normalize_name('  Mixed   Case  ') == 'mixed case'\n";
    write(original.as_ref(), "check.py", check).await;
    assert_ne!(
        exec(original.as_ref(), "/opt/miniconda3/bin/python check.py")
            .await
            .0,
        0
    );
    start_runtime(
        &runtime,
        start("original", model_config.clone(), None),
        RuntimeExecutionContext {
            operation_backend: original.clone(),
            network_policy: AgentNetworkPolicy::Offline,
        },
        serde_json::Value::Null,
        std::time::Instant::now() + Duration::from_secs(120),
    )
    .await
    .unwrap();
    let mut updates = runtime.submit_turn(RuntimeTurnRequest{
        runtime_id:"original".into(), turn_id:"fix-normalize".into(), entry:Default::default(),
        text:"Fix normalize.py so normalize_name strips surrounding whitespace, lowercases and collapses any internal whitespace to a single space. First use file_read on normalize.py, then edit it with file_edit or file_write, and run bash with /opt/miniconda3/bin/python check.py to verify. Keep check.py unchanged.".into(),
        model: None,
        binding: start("original", model_config.clone(), None).binding,
        reasoning_effort:None, ext:[("xiaoo".into(), json!({
            "tool_policy":{"allow":["file_read","file_edit","file_write","bash"]}
        }))].into(),
    }).await.unwrap();
    let mut tools = BTreeSet::new();
    let mut rejected_tools = BTreeSet::new();
    let mut combined = String::new();
    let usage = tokio::time::timeout(Duration::from_secs(180), async {
        loop {
            let event = updates.recv().await.unwrap();
            match event {
                RuntimeEvent::ToolActivity {
                    name,
                    status: RuntimeToolActivityStatus::Succeeded,
                    ..
                } => {
                    tools.insert(name);
                }
                RuntimeEvent::ToolActivity {
                    name,
                    status: RuntimeToolActivityStatus::Failed,
                    ..
                } => {
                    rejected_tools.insert(name);
                }
                RuntimeEvent::OutputDelta { delta, .. } => combined.push_str(&delta),
                RuntimeEvent::Completed {
                    outcome: RuntimeTurnOutcome::Complete,
                    usage,
                    ..
                } => break usage,
                event if event.is_terminal() => {
                    panic!("unexpected runtime terminal event: {event:?}")
                }
                _ => (),
            }
        }
    })
    .await
    .unwrap();
    if let Some(file_limit) = file_limit {
        assert!(rejected_tools.contains("file_read") && rejected_tools.contains("file_write"));
        let check = format!(
            r#"test ! -e rejected.txt && test "$(wc -c < large.txt)" = {}"#,
            file_limit + 1
        );
        assert_eq!(exec(original.as_ref(), &check).await.0, 0);
        eprintln!("Docker ACP file limit enforced on read and write ({file_limit} bytes)");
    }
    assert!(!combined.contains(&secret));
    assert!(tools.contains("file_read") && tools.contains("bash"));
    assert!(tools.contains("file_write") || tools.contains("file_edit"));
    assert!(usage.total_tokens > 0);
    assert_eq!(
        exec(original.as_ref(), "/opt/miniconda3/bin/python check.py")
            .await
            .0,
        0
    );
    assert_eq!(read(original.as_ref(), "check.py").await, check);
    let (_, environment) = exec(original.as_ref(), "env").await;
    assert!(!String::from_utf8_lossy(&environment).contains(&secret));
    assert!(!String::from_utf8_lossy(&environment).contains("XGOVERNOR_ACP_MODEL_KEY"));
    let launchers = std::fs::read_dir(std::env::temp_dir())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("xiaoo-acp-")
        })
        .collect::<Vec<_>>();
    assert_eq!(launchers.len(), 1);
    let host = launchers[0].path();
    let files = std::fs::read_dir(host)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(files, [std::ffi::OsString::from("acp.toml")]);
    let expected = read(original.as_ref(), "normalize.py").await;

    let (saved, snapshot) = capture_quiescent_checkpoint(
        &runtime,
        &manager,
        &kind,
        "original",
        "verified-fix",
        false,
        |state| async { Ok::<_, std::convert::Infallible>(state) },
    )
    .await
    .unwrap_or_else(|_| panic!("could not capture joint checkpoint"));
    assert!(!saved.state.to_string().contains(&secret));
    runtime.stop("original").await.unwrap();
    manager.stop_instance("original").await.unwrap();
    for id in ["a", "b"] {
        restore_instance(
            &runtime,
            &manager,
            kind.clone(),
            owner.into(),
            snapshot.snapshot_id.clone(),
            options.clone(),
            AgentNetworkPolicy::Offline,
            start(id, model_config.clone(), Some(saved.clone())),
        )
        .await
        .unwrap();
    }
    for id in ["a", "b"] {
        let backend = manager.backend_for(id).unwrap();
        assert_eq!(read(backend.as_ref(), "normalize.py").await, expected);
        assert_eq!(runtime.export_state(id).await.unwrap(), saved);
        if id == "a" {
            write(backend.as_ref(), "normalize.py", b"branch-only\n").await;
        }
    }
    for id in ["a", "b"] {
        runtime.stop(id).await.unwrap();
        manager.stop_instance(id).await.unwrap();
    }
    manager
        .delete_snapshot(kind, snapshot.snapshot_id)
        .await
        .unwrap();
    assert_eq!(manager.global_active_count(), 0);
    eprintln!(
        "model={model} tools={tools:?} usage={usage:?} fixed_test=passed isolated_restores=2"
    );
}
