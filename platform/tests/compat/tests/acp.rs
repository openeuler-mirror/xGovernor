#![cfg(target_os = "linux")]

use platform_agent_acp::{AcpAgent, AcpRuntime, AcpStateTransfer};
use platform_contracts_agent::*;
use platform_contracts_sandbox::{BackendId, ProviderKind};
use platform_execution::{
    capture_quiescent_checkpoint, restore_instance, start_instance, submit_turn, PermissionBroker,
    PermissionQuery, SnapshotManifest, StartupTarget, TurnGate, PERMISSION_BROKER,
};
use platform_sandbox::{
    local::local_backend,
    quota::{AcquiredInstance, InstanceManager, InstanceManagerConfig},
    worktree::{WorktreeConfig, WorktreeIsolation, WorktreeProvider},
    SqliteProviderInstanceLedger,
};
use serde_json::json;
use std::{fs, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    sync::mpsc,
};

struct NativeAgent<'a> {
    executable: &'a str,
    home: &'a Path,
    endpoint: String,
    xiaoo: bool,
}

#[async_trait::async_trait]
impl AcpAgent for NativeAgent<'_> {
    fn kind(&self) -> &str {
        if self.xiaoo {
            "xiaoo"
        } else {
            "opencode"
        }
    }

    fn state_transfer(&self) -> Option<AcpStateTransfer> {
        Some(if self.xiaoo {
            AcpStateTransfer::Extension {
                export: "_org.openeuler.xiaoo/session/export",
                import: "_org.openeuler.xiaoo/session/import",
            }
        } else {
            AcpStateTransfer::Standalone
        })
    }

    async fn prepare(
        &self,
        cwd: &Path,
        instance: &str,
        _: &str,
    ) -> Result<platform_agent_acp::AcpCommand, RuntimeError> {
        let mut command = Command::new(self.executable);
        command.current_dir(cwd).env("HOME", self.home);
        if self.xiaoo {
            let config = self.home.join("acp.toml");
            fs::write(
                &config,
                format!(
                    r#"default_model = "fixture"
[models.fixture]
provider = "openai"
model = "fixture-model"
api_base = "{0}/chat/completions"
api_key_env = "FIXTURE_KEY"
[delegation]
permission = "ask"
exclusive_writer = true
"#,
                    self.endpoint
                ),
            )
            .unwrap();
            command
                .env("FIXTURE_KEY", "fixture-key")
                .arg("acp")
                .arg("--config")
                .arg(config);
        } else {
            let config = self.home.join("opencode.json");
            fs::write(&config, json!({"update":"disable","model":"fixture/fixture-model",
                "providers":{"fixture":{"name":"Fixture","package":"aisdk:@ai-sdk/openai-compatible",
                    "settings":{"apiKey":"fixture-key","baseURL":self.endpoint},
                    "models":{"fixture-model":{"name":"Fixture","capabilities":{"tools":true,
                        "input":["text"],"output":["text"]},"limit":{"context":100000,"output":10000}}}}}
            }).to_string()).unwrap();
            command
                .env("OPENCODE_CONFIG", config)
                .env("OPENCODE_FLAGS", "-all")
                .env("XDG_DATA_HOME", self.home.join(instance));
        }
        let template = command.into_std();
        Ok(Box::new(move || {
            let mut command = Command::new(template.get_program());
            command
                .current_dir(template.get_current_dir().unwrap())
                .args(template.get_args());
            command.envs(
                template
                    .get_envs()
                    .map(|(key, value)| (key, value.unwrap())),
            );
            command
        }))
    }
}

async fn fixture_model() -> (Child, String) {
    let mut model = Command::new("python3")
        .args(["-c", include_str!("fixtures/acp_model.py")])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let port = BufReader::new(model.stdout.take().unwrap())
        .lines()
        .next_line()
        .await
        .unwrap()
        .unwrap();
    (model, format!("http://127.0.0.1:{port}/v1"))
}

#[tokio::test]
#[ignore = "requires OpenCode ACP shell, xiaoO and Python 3"]
async fn native_agents_delegate_workspace_tools() {
    let (_model, endpoint) = fixture_model().await;
    for (variable, xiaoo) in [("COMPAT_OPENCODE_ACP", false), ("COMPAT_XIAOO_ACP", true)] {
        let executable = std::env::var(variable).unwrap();
        let home = tempfile::tempdir().unwrap();
        let workspace = home.path().join("workspace");
        fs::create_dir(&workspace).unwrap();
        fs::write(workspace.join("alpha.txt"), "source marker").unwrap();
        let runtime = AcpRuntime::new(NativeAgent {
            executable: &executable,
            home: home.path(),
            endpoint: endpoint.clone(),
            xiaoo,
        });
        let start = runtime_start("branch", &workspace);
        let backend = local_backend(workspace.clone(), None, None, None).unwrap();
        runtime
            .start(
                start,
                RuntimeExecutionContext {
                    operation_backend: backend,
                    network_policy: AgentNetworkPolicy::Offline,
                },
            )
            .await
            .unwrap();
        let gate = TurnGate::default();
        let mut events = submit_turn(
            &gate,
            &runtime,
            serde_json::from_value(json!({
                "runtime_id":"branch","turn_id":"turn","text":"Exercise workspace tools",
                "ext":{"tool_policy":{"run_id":"fixture","policy":{"read":"allow","write":"allow","exec":"allow"}}}
            }))
            .unwrap(),
        )
        .await
        .ok()
        .unwrap();
        let outcome = loop {
            match events.recv().await.unwrap() {
                RuntimeEvent::Completed { outcome, .. } => break outcome,
                terminal if terminal.is_terminal() => panic!("{variable}: {terminal:?}"),
                _ => {}
            }
        };
        runtime.stop("branch").await.unwrap();
        assert_eq!(outcome, RuntimeTurnOutcome::Complete);
        assert_eq!(fs::read(workspace.join("alpha.txt")).unwrap(), b"written");
        assert_eq!(fs::read(workspace.join("shell.txt")).unwrap(), b"written");
    }
}

async fn with_source(
    check: impl AsyncFn(
        &dyn AgentRuntime,
        &InstanceManager,
        &AcquiredInstance,
        BackendId,
        RuntimeWorkspace,
    ),
) {
    let (_model, endpoint) = fixture_model().await;
    for (variable, xiaoo) in [("COMPAT_OPENCODE_ACP", false), ("COMPAT_XIAOO_ACP", true)] {
        let executable = std::env::var(variable).unwrap();
        let home = tempfile::tempdir().unwrap();
        let source = home.path().join("source");
        let state = home.path().join("state");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&state).unwrap();
        git(&source, &["init", "-q"]);
        fs::write(source.join("alpha.txt"), "source marker").unwrap();
        git(&source, &["add", "alpha.txt"]);
        git(&source, &["commit", "-qm", "fixture"]);
        let commit = git(&source, &["rev-parse", "HEAD"]);
        let config = WorktreeConfig {
            state_dir: state,
            source_repository: source,
        };
        let provider =
            Arc::new(WorktreeProvider::open(config, WorktreeIsolation::None, &[]).unwrap());
        let repository = BackendId("worktree".into());
        let manager = InstanceManager::new(
            provider.clone(),
            provider,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            ProviderKind("worktree".into()),
            InstanceManagerConfig::new(4),
        );
        let runtime = AcpRuntime::new(NativeAgent {
            executable: &executable,
            home: home.path(),
            endpoint: endpoint.clone(),
            xiaoo,
        });
        let root = runtime_start("source", Path::new("/workspace"));
        let target = StartupTarget::new(
            repository.clone(),
            json!({"commit":commit}),
            AdmissionPurpose::NewRoot,
            AgentNetworkPolicy::AllowInternet,
            None,
        );
        let (acquired, _) = start_instance(
            &runtime,
            &manager,
            "fixture".into(),
            root.clone(),
            target,
            async || Ok::<_, ()>(()),
        )
        .await
        .unwrap()
        .ok()
        .unwrap();
        check(&runtime, &manager, &acquired, repository, root.workspace).await;
    }
}

#[test]
#[ignore = "requires xg-go, both agents and the installed MCTS Python environment"]
fn role_model_is_selected_before_prompt() {
    let test = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/role_model.py");
    let status = std::process::Command::new("python3")
        .arg(test)
        .status()
        .unwrap();
    assert!(status.success());
}

#[tokio::test]
#[ignore = "requires OpenCode ACP shell, xiaoO and Python 3"]
async fn tool_activity_is_recorded_in_the_turn_trace() {
    with_source(async |runtime, manager, acquired, _, _| {
        let (active, trace) = policy_turn(
            runtime,
            &TurnGate::default(),
            "source",
            "read",
            json!({"read":"allow"}),
            RuntimeTurnOutcome::Complete,
        )
        .await;
        assert!(trace
            .expect("completed tool turn should include a trace")
            .steps
            .iter()
            .any(|step| step.kind == RuntimeStepKind::Tool
                && step.tool.as_ref().is_some_and(|tool| active.contains(tool))
                && step.status == Some(RuntimeToolActivityStatus::Succeeded)));
        runtime.stop("source").await.unwrap();
        manager.stop_acquired(acquired).await.unwrap();
    })
    .await;
}

#[tokio::test]
#[ignore = "requires OpenCode ACP shell, xiaoO and Python 3"]
async fn native_agents_deny_workspace_tools_by_category() {
    with_source(async |runtime, manager, acquired, _, _| {
        let gate = TurnGate::default();
        let backend = acquired.backend();
        let workspace = Path::new(&backend.paths().workspace_root().0);
        let alpha = workspace.join("alpha.txt");
        for category in ["read", "write", "exec"] {
            let policy = json!({(category):"deny"});
            policy_turn(
                runtime,
                &gate,
                "source",
                category,
                policy,
                RuntimeTurnOutcome::PolicyRejected,
            )
            .await;
        }
        assert_eq!(fs::read(&alpha).unwrap(), b"source marker");
        assert!(!workspace.join("shell.txt").exists());
        runtime.stop("source").await.unwrap();
        manager.stop_acquired(acquired).await.unwrap();
    })
    .await;
}

#[tokio::test]
#[ignore = "requires OpenCode ACP shell, xiaoO and Python 3"]
async fn native_agents_fork_after_rejected_write() {
    with_source(async |runtime, manager, acquired, repository, workspace| {
        let gate = TurnGate::default();
        let backend = acquired.backend();
        let alpha = Path::new(&backend.paths().workspace_root().0).join("alpha.txt");
        let (sender, mut requests) = mpsc::channel::<PermissionQuery>(1);
        let answer = tokio::spawn(async move {
            let request = requests.recv().await.unwrap();
            assert_eq!(request.run_id, "fixture");
            assert_eq!(request.branch_id, "source");
            assert_eq!(request.job_id, "probe");
            assert_eq!(request.permission.category, ToolCategory::Write);
            request.reply.send(PermissionDecision::Reject).unwrap();
        });
        let broker = PermissionBroker {
            sender,
            timeout: Some(Duration::from_secs(10)),
        };
        let ask = policy_turn(
            runtime,
            &gate,
            "source",
            "probe",
            json!({"write":"ask"}),
            RuntimeTurnOutcome::PolicyRejected,
        );
        PERMISSION_BROKER.scope(Some(broker), ask).await;
        answer.await.unwrap();
        assert_eq!(fs::read(&alpha).unwrap(), b"source marker");

        let (agent, snapshot) = capture_quiescent_checkpoint(
            runtime,
            manager,
            &repository,
            "source",
            "probe",
            false,
            |state| async { Ok::<_, ()>(state) },
        )
        .await
        .ok()
        .unwrap();
        let manifest =
            SnapshotManifest::new(repository.clone(), snapshot.snapshot_id, workspace, agent)
                .unwrap();
        runtime.stop("source").await.unwrap();
        manager.stop_acquired(acquired).await.unwrap();
        for child in ["A", "B"] {
            let mut branch = runtime_start(child, Path::new("/workspace"));
            branch.state = manifest.restore_state(runtime, true).unwrap();
            let instance = restore_instance(
                runtime,
                manager,
                repository.clone(),
                "fixture".into(),
                manifest.snapshot_id.clone(),
                json!({}),
                AgentNetworkPolicy::AllowInternet,
                branch,
            )
            .await
            .ok()
            .unwrap();
            let text = format!("branch {child}");
            policy_turn(
                runtime,
                &gate,
                child,
                &text,
                json!({"write":"allow"}),
                RuntimeTurnOutcome::Complete,
            )
            .await;
            let ops = instance.backend();
            let worktree = Path::new(&ops.paths().workspace_root().0);
            assert_eq!(
                fs::read(worktree.join("alpha.txt")).unwrap(),
                child.as_bytes()
            );
            runtime.stop(child).await.unwrap();
            manager.stop_acquired(&instance).await.unwrap();
        }
    })
    .await;
}

fn runtime_start(id: &str, workspace: &Path) -> RuntimeStartRequest {
    serde_json::from_value(json!({
        "runtime_id":id,"conversation_id":id,"sender_id":"fixture",
        "workspace":{"workspace_id":id,"root":workspace,"access":"read_write"}
    }))
    .unwrap()
}

async fn policy_turn(
    runtime: &dyn AgentRuntime,
    gate: &TurnGate,
    branch: &str,
    text: &str,
    policy: serde_json::Value,
    expected: RuntimeTurnOutcome,
) -> (Vec<String>, Option<RuntimeTurnTrace>) {
    let task = serde_json::from_value(json!({
        "runtime_id":branch, "turn_id":text, "text":text,
        "ext":{"tool_policy":{"run_id":"fixture","policy":policy}}
    }))
    .unwrap();
    let mut events = submit_turn(gate, runtime, task).await.ok().unwrap();
    let mut active = Vec::new();
    let (outcome, trace) = loop {
        match events.recv().await.unwrap() {
            RuntimeEvent::ToolActivity {
                phase: RuntimeToolActivityPhase::Begin,
                name,
                ..
            } => active.push(name),
            RuntimeEvent::Completed { outcome, trace, .. } => break (outcome, trace),
            terminal if terminal.is_terminal() => panic!("{branch} {text}: {terminal:?}"),
            _ => {}
        }
    };
    gate.release(branch, text);
    assert_eq!(outcome, expected, "{branch} {text}");
    (active, trace)
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .current_dir(cwd)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    String::from_utf8(output.stdout).unwrap().trim().into()
}
