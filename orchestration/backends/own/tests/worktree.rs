//! Execution contract coverage with real Git worktrees and a deterministic Agent.
#![cfg(target_os = "linux")]

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use orchestration_backend_own::OwnBackend;
use orchestration_compat as compat;
use orchestration_contract::execution::*;
use platform_contracts_agent::*;
use platform_contracts_sandbox::{ProviderKind, ProviderLifecycle};
use platform_sandbox::{
    quota::{InstanceManager, InstanceManagerConfig},
    worktree::{WorktreeConfig, WorktreeDeployment, WorktreeProvider},
    SqliteProviderInstanceLedger,
};

#[derive(Default)]
struct TestAgent {
    delay_start: AtomicBool,
    start_gate: Option<Arc<StartGate>>,
}

#[derive(Default)]
struct StartGate {
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait]
impl AgentRuntime for TestAgent {
    fn runtime_kind(&self) -> &str {
        "fixture"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        _: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        if self.delay_start.swap(false, Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        if let Some(gate) = &self.start_gate {
            gate.started.notify_one();
            gate.resume.notified().await;
        }
        if let Some(state) = request.state {
            state.validate(self.runtime_kind(), 1)?;
        }
        Ok(())
    }

    async fn attach(&self, _: &str, _: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn check_alive(&self, _: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _: RuntimeTurnRequest,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tx.try_send(RuntimeEvent::OutputDelta {
            stream_id: "fixture".into(),
            sequence: 0,
            delta: "ready".into(),
        })
        .unwrap();
        tx.try_send(RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: Default::default(),
        })
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(&self, _: RuntimeInteractionRequest) -> Result<(), RuntimeError> {
        unreachable!("fixture never requests an interaction")
    }

    async fn cancel(&self, _: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn export_state(&self, _: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        RuntimeStateSnapshot::try_new(self.runtime_kind(), 1, &())
    }
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("worktree-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn git(at: &Path, args: &[&str]) -> String {
    let result = Command::new("git")
        .current_dir(at)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap().trim().into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execution_interface_on_worktree() {
    check_worktree_interface(WorktreeDeployment::default(), None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an offline container that supports unprivileged bind mounts"]
async fn export_workspace_inside_container() {
    let deployment = WorktreeDeployment {
        container_isolated: true,
        network_isolated: true,
    };
    check_worktree_interface(deployment, Some("export_workspace")).await;
}

async fn check_worktree_interface(deployment: WorktreeDeployment, selected: Option<&str>) {
    let network_policy = if deployment.network_isolated {
        NetworkPolicy::Offline
    } else {
        NetworkPolicy::AllowInternet
    };
    let isolation = if deployment.container_isolated {
        Isolation::Container
    } else {
        Isolation::Workspace
    };
    let root = TestDirectory::new();
    let source = root.0.join("source");
    fs::create_dir(&source).unwrap();
    git(&source, &["init", "-q"]);
    git(&source, &["commit", "--allow-empty", "-qm", "baseline"]);
    let baseline = git(&source, &["rev-parse", "HEAD"]);
    let repository = "https://example.invalid/fixture.git";
    for case in [
        "prepare_root",
        "renew_run_lease",
        "reclaim_run",
        "export_workspace",
        "snapshot",
        "fork",
        "agent_turn",
        "cancel_job",
        "inspect",
        "exec",
        "file_read",
        "file_write",
        "diff",
        "release",
        "outcome_unknown",
        "empty_patch",
    ] {
        if selected.is_some_and(|selected| selected != case) {
            continue;
        }
        println!("worktree compatibility: {case}");
        let state_dir = root.0.join(case);
        fs::create_dir(&state_dir).unwrap();
        let context = CallContext {
            plugin_id: "compat".into(),
            run_id: case.into(),
            timeout_ms: 20_000,
        };
        let agent = Arc::new(TestAgent::default());
        let (backend, provider) = assemble(
            &state_dir,
            source.clone(),
            repository,
            deployment,
            network_policy,
            context.clone(),
            agent.clone(),
            None,
        );
        assert_eq!(backend.capabilities().isolation, isolation);
        let mutation = |key: &str| MutationContext {
            call: context.clone(),
            idempotency_key: key.into(),
        };
        // The lease test starts with a single short lease; the other cases
        // have enough time to finish even on a shared test server.
        let ttl = if case == "renew_run_lease" {
            4_000
        } else {
            60_000
        };
        backend
            .renew_run_lease(RenewRunLeaseRequest {
                context: mutation(if case == "renew_run_lease" {
                    "lease"
                } else {
                    "initial"
                }),
                ttl_ms: ttl,
            })
            .await
            .unwrap();
        let state = backend
            .prepare_root(PrepareRootRequest {
                context: mutation("git-root"),
                root: RootDescription {
                    environment: EnvironmentRef::Image("fixture".into()),
                    workspace: WorkspaceSource::Git {
                        repository: repository.into(),
                        commit: baseline.clone(),
                    },
                    working_directory: "/testbed".into(),
                    network_policy,
                },
            })
            .await
            .unwrap();
        let fixture = compat::Fixture {
            backend: &backend,
            context: context.clone(),
            root_state_id: state.state_id.clone(),
            network_policy,
            test_path: "compat.txt".into(),
            exec_argv: vec![
                "sh".into(),
                "-c".into(),
                "printf compat-exec; exit 7".into(),
            ],
            cancellable_argv: vec!["sh".into(), "-c".into(), "sleep 120 & wait".into()],
            cwd: "/testbed".into(),
            turn_input: "ready".into(),
            lease_ttl_ms: ttl,
            reclaim_wait_ms: 4_500,
        };
        match case {
            "prepare_root" => compat::prepare_root(&fixture).await,
            "renew_run_lease" => compat::renew_run_lease(&fixture).await,
            "reclaim_run" => compat::reclaim_run(&fixture).await,
            "export_workspace" => {
                compat::export_workspace(&fixture, state_dir.to_str().unwrap()).await;
            }
            "snapshot" => compat::snapshot(&fixture).await,
            "fork" => compat::fork(&fixture).await,
            "agent_turn" => compat::agent_turn(&fixture).await,
            "cancel_job" => compat::cancel_job(&fixture).await,
            "inspect" => compat::inspect(&fixture).await,
            "exec" => compat::exec(&fixture).await,
            "file_read" => compat::file_read(&fixture).await,
            "file_write" => compat::file_write(&fixture).await,
            "diff" => compat::diff(&fixture).await,
            "release" => compat::release(&fixture).await,
            "outcome_unknown" => {
                agent.delay_start.store(true, Ordering::SeqCst);
                let fixture = compat::Fixture {
                    context: CallContext {
                        timeout_ms: 1000,
                        ..context.clone()
                    },
                    ..fixture
                };
                compat::outcome_unknown(&fixture).await;
            }
            "empty_patch" => {
                let first = backend
                    .fork(fixture.fork_request("first", &state.state_id))
                    .await
                    .unwrap();
                let path = "new empty.txt";
                backend
                    .file_write(FileWriteRequest {
                        context: fixture.mutation("empty-file"),
                        branch_id: first.branch_id.clone(),
                        path: format!("/testbed/{path}"),
                        content_base64: String::new(),
                    })
                    .await
                    .unwrap();
                let snapshot = backend
                    .snapshot(SnapshotRequest {
                        context: fixture.mutation("capture"),
                        branch_id: first.branch_id,
                    })
                    .await
                    .unwrap();
                let second = backend
                    .fork(fixture.fork_request("restored", &snapshot.state_id))
                    .await
                    .unwrap();
                let patch = backend
                    .diff(DiffRequest {
                        context: context.clone(),
                        branch_id: second.branch_id,
                        base_state_id: state.state_id,
                    })
                    .await
                    .unwrap();
                let check = state_dir.join("check");
                fs::create_dir(&check).unwrap();
                git(&check, &["init", "-q"]);
                let patch_path = state_dir.join("apply.patch");
                fs::write(&patch_path, patch.content).unwrap();
                git(&check, &["apply", patch_path.to_str().unwrap()]);
                assert_eq!(fs::read(check.join(path)).unwrap(), b"");
            }
            _ => unreachable!(),
        }
        backend.cleanup().await.unwrap();
        assert!(provider.list_instances().await.unwrap().is_empty());
    }
}

fn grants() -> BTreeSet<Capability> {
    [
        Capability::PrepareRoot,
        Capability::RenewRunLease,
        Capability::ReclaimRun,
        Capability::ExportWorkspace,
        Capability::Snapshot,
        Capability::Fork,
        Capability::AgentTurn,
        Capability::CancelJob,
        Capability::Inspect,
        Capability::Exec,
        Capability::FileRead,
        Capability::FileWrite,
        Capability::Diff,
        Capability::Release,
    ]
    .into()
}

fn assemble(
    state_dir: &Path,
    source: PathBuf,
    repository: &str,
    deployment: WorktreeDeployment,
    network: NetworkPolicy,
    context: CallContext,
    agent: Arc<dyn AgentRuntime>,
    llm: Option<LlmOverrideRequest>,
) -> (OwnBackend, Arc<WorktreeProvider>) {
    let provider = Arc::new(
        WorktreeProvider::open(WorktreeConfig {
            state_dir: state_dir.into(),
            source_repository: source,
            instance_ttl: Duration::from_secs(1800),
            snapshot_ttl: Duration::from_secs(1800),
            deployment,
            path_isolation: None,
        })
        .unwrap(),
    );
    let manager = Arc::new(InstanceManager::new(
        provider.clone(),
        provider.clone(),
        Arc::new(
            SqliteProviderInstanceLedger::open_with_deployment_quota(
                &state_dir.join("platform.sqlite"),
                &state_dir.join("quota.sqlite"),
                &context.run_id,
            )
            .unwrap(),
        ),
        ProviderKind("worktree".into()),
        InstanceManagerConfig::new(8),
    ));
    let backend = OwnBackend::open_worktree(
        &state_dir.join("backend.db"),
        agent,
        manager,
        "fixture".into(),
        context,
        grants(),
        network,
        llm,
        Default::default(),
        provider.clone(),
        repository.into(),
    )
    .unwrap();
    (backend, provider)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_rejects_open_host_for_container_task() {
    use orchestration_contract::run::{BackendKind, RunErrorCode, StartRequest};
    use orchestration_run_manager::{config::BackendRegistration, RunManager};
    use serde_json::json;

    let root = TestDirectory::new();
    let source = root.0.join("source");
    let state = root.0.join("state");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&state).unwrap();
    git(&source, &["init", "-q"]);
    let context = CallContext {
        plugin_id: "mcts".into(),
        run_id: "admission".into(),
        timeout_ms: 1000,
    };
    let (backend, provider) = assemble(
        &state,
        source,
        "https://example.invalid/fixture.git",
        Default::default(),
        NetworkPolicy::AllowInternet,
        context,
        Arc::new(TestAgent::default()),
        None,
    );
    let manager = RunManager::open(
        root.0.join("runs"),
        vec![BackendRegistration {
            kind: BackendKind::Worktree,
            capabilities: backend.capabilities(),
        }],
    )
    .unwrap();
    let budget = json!({"max_tokens":1000, "max_time_ms":10000});
    let request: StartRequest = serde_json::from_value(json!({
        "start_key":"admission", "goal":"work on task", "content":"",
        "code_source":{"kind":"task","task":"swe_bench","reference":"fixture"},
        "config":{
            "budget":budget, "network_policy":"allow_internet",
            "backend":{"selection":"explicit","backend":"worktree"},
            "requirements":{
                "capabilities":["prepare_root","fork"], "isolation":"container",
                "joint_snapshots":true,"independent_branches":true,"can_reset_history":true
            },
            "algorithm":{"namespace":"mcts","version":"1","schema":"urn:xgovernor:mcts:run-config:1","parameters":{}}
        },
        "approval":{"budget":budget}
    })).unwrap();
    assert_eq!(
        manager.start_run(request).unwrap_err().code,
        RunErrorCode::CapabilityMismatch
    );
    assert!(provider.list_instances().await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reap_preserves_expired_worktree_while_the_worker_owns_the_run() {
    use orchestration_contract::run::{BackendKind, ResultRequest, RunStatus, StartRequest};
    use orchestration_run_manager::{
        config::{BackendRegistration, Configuration},
        worker, RunManager,
    };
    use serde_json::json;

    let root = TestDirectory::new();
    let source = root.0.join("source");
    fs::create_dir(&source).unwrap();
    git(&source, &["init", "-q"]);
    git(&source, &["commit", "--allow-empty", "-qm", "baseline"]);
    let baseline = git(&source, &["rev-parse", "HEAD"]);
    let repository = "https://example.invalid/fixture.git";
    let config: Configuration = serde_json::from_value(json!({
        "runs_dir": root.0.join("runs"),
        "algorithms_dir": root.0,
        "python_executable": "/bin/false",
        "models": {},
        "lease_ttl_ms": 60_000,
        "tasks": {"swe_bench": {
            "image": "fixture",
            "working_directory": "/testbed",
            "default_network_policy": "allow_internet",
            "instances": {"fixture": {"repository": repository, "commit": baseline}}
        }}
    }))
    .unwrap();
    let manager = RunManager::open(
        &config.runs_dir,
        vec![BackendRegistration {
            kind: BackendKind::Worktree,
            capabilities: BackendCapabilities {
                capabilities: grants(),
                network_policies: [NetworkPolicy::AllowInternet].into(),
                isolation: Isolation::Workspace,
                joint_snapshots: true,
                independent_branches: true,
                can_reset_history: true,
            },
        }],
    )
    .unwrap();
    let budget = json!({"max_tokens": 1000, "max_time_ms": 15_000});
    let request: StartRequest = serde_json::from_value(json!({
        "start_key": "live-worktree",
        "goal": "exercise the worker",
        "content": "",
        "code_source": {"kind": "task", "task": "swe_bench", "reference": "fixture"},
        "config": {
            "budget": budget,
            "network_policy": "allow_internet",
            "backend": {"selection": "explicit", "backend": "worktree"},
            "requirements": {
                "capabilities": ["prepare_root"],
                "isolation": "workspace",
                "joint_snapshots": true,
                "independent_branches": true,
                "can_reset_history": true
            },
            "algorithm": {"namespace": "fixture", "version": "1", "schema": "urn:fixture", "parameters": {}}
        },
        "approval": {"budget": budget},
    })).unwrap();
    let run_id = manager.start_run(request).unwrap().run_id;
    let directory = manager.run_directory(&run_id).unwrap();
    let gate = Arc::new(StartGate::default());
    let agent = Arc::new(TestAgent {
        start_gate: Some(gate.clone()),
        ..Default::default()
    });
    let (backend, provider) = assemble(
        &directory,
        source,
        repository,
        Default::default(),
        NetworkPolicy::AllowInternet,
        CallContext {
            run_id: run_id.clone(),
            plugin_id: "fixture".into(),
            timeout_ms: 5000,
        },
        agent,
        None,
    );
    let worker = tokio::spawn({
        let run_id = run_id.clone();
        let manager = manager.clone();
        async move { worker::execute(&manager, &config, Arc::new(backend), &run_id).await }
    });
    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
        .await
        .unwrap();
    assert_eq!(
        manager
            .result_run(ResultRequest {
                run_id: run_id.clone()
            })
            .unwrap()
            .run
            .status,
        RunStatus::Running
    );
    let mut instances = provider.list_instances().await.unwrap();
    assert_eq!(instances.len(), 1);
    let instance = instances.pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());

    let provider_db = rusqlite::Connection::open(directory.join("worktree/ledger.sqlite")).unwrap();
    let instance_id = &instance.instance_id.0;
    assert_eq!(
        provider_db
            .execute(
                "UPDATE resources SET body = json_set(body, '$.expires_at_ms', 0) WHERE id = ?1",
                [instance_id],
            )
            .unwrap(),
        1
    );
    let lease_db = rusqlite::Connection::open(directory.join("backend.db")).unwrap();
    assert_eq!(lease_db.execute(
        "UPDATE own_objects SET body = json_set(body, '$.expires_at', '2000-01-01T00:00:00Z') WHERE kind = 'lease' AND id = 'run'",
        [],
    ).unwrap(), 1);

    let reaped = OwnBackend::reap_expired_worktree(&directory, &run_id).await;
    let preserved = workspace.is_dir();
    gate.resume.notify_one();

    assert_eq!(
        reaped.unwrap(),
        None,
        "external reap must skip a live worker"
    );
    assert!(preserved);
    tokio::time::timeout(Duration::from_secs(10), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated SWE task image, OpenCode and an authorized model proxy"]
async fn swe_search_on_worktree() {
    use orchestration_contract::run::{
        BackendKind, CleanupStatus, ResultRequest, RunStatus, StartRequest,
    };
    use orchestration_run_manager::{
        config::{BackendRegistration, Configuration},
        worker, RunManager,
    };
    use platform_agent_opencode::OpenCodeRuntime;

    let input = |name| PathBuf::from(std::env::var_os(name).unwrap());
    let config = Configuration::load(&input("WORKTREE_SWE_CONFIG")).unwrap();
    let request: StartRequest =
        serde_json::from_slice(&fs::read(input("WORKTREE_SWE_REQUEST")).unwrap()).unwrap();
    let repository = match config.root_description(&request).unwrap().workspace {
        WorkspaceSource::Git { repository, .. } => repository,
        _ => panic!("SWE requires a pinned Git source"),
    };
    let model = &config.models["solver"];
    let agent = Arc::new(OpenCodeRuntime::new(input("OPENCODE_EXECUTABLE")));
    let llm = LlmOverrideRequest {
        provider: Some(model.provider.clone()),
        model: Some(model.model.clone()),
        api_base: Some(model.api_base.clone()),
        api_key_env: Some(model.credential_ref.strip_prefix("env:").unwrap().into()),
        ..Default::default()
    };
    let deployment = WorktreeDeployment {
        container_isolated: true,
        network_isolated: true,
    };
    let context = |run_id: String| CallContext {
        plugin_id: request.config.algorithm.namespace.clone(),
        run_id,
        timeout_ms: 30_000,
    };
    let network = request.config.network_policy;
    let source = input("WORKTREE_SWE_SOURCE");
    let admission = TestDirectory::new();
    let (backend, _) = assemble(
        &admission.0,
        source.clone(),
        &repository,
        deployment,
        network,
        context("admission".into()),
        agent.clone(),
        Some(llm.clone()),
    );
    let manager = RunManager::open(
        &config.runs_dir,
        vec![BackendRegistration {
            kind: BackendKind::Worktree,
            capabilities: backend.capabilities(),
        }],
    )
    .unwrap();
    let started = manager.start_run(request.clone()).unwrap();
    let state = manager.run_directory(&started.run_id).unwrap();
    let (backend, provider) = assemble(
        &state,
        source,
        &repository,
        deployment,
        network,
        context(started.run_id.clone()),
        agent,
        Some(llm),
    );
    worker::execute(&manager, &config, Arc::new(backend), &started.run_id)
        .await
        .unwrap();
    let result = manager
        .result_run(ResultRequest {
            run_id: started.run_id,
        })
        .unwrap();
    println!("{}", serde_json::to_string_pretty(&result).unwrap());
    assert_eq!(result.run.cleanup, CleanupStatus::Complete);
    assert!(provider.list_instances().await.unwrap().is_empty());
    assert_eq!(result.run.status, RunStatus::Completed);
    assert!(result
        .result
        .as_ref()
        .is_some_and(|result| result.selected_candidate_id.is_some()
            && result
                .artifacts
                .iter()
                .any(|artifact| artifact.kind == "patch")));
    assert!(state.join("selected.patch").metadata().unwrap().len() > 0);
}
