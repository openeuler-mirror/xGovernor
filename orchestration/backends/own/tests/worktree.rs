//! Execution contract coverage with real Git worktrees and a deterministic Agent.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::{
    collections::BTreeSet,
    fs,
    future::Future,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    task::Poll,
    time::Duration,
};

use async_trait::async_trait;
use orchestration_backend_own::OwnBackend;
use orchestration_compat as compat;
use orchestration_contract::execution::*;
use platform_contracts_agent::*;
use platform_contracts_sandbox::{
    BackendId, ProviderDeleteRequest, ProviderKind, ProviderLifecycle, ProviderLifecycleReason,
    ProviderSnapshotId,
};
use platform_sandbox::{
    quota::{InstanceManager, InstanceManagerConfig},
    worktree::{WorktreeConfig, WorktreeProvider},
    SqliteProviderInstanceLedger,
};

#[derive(Default)]
struct TestAgent {
    start_gate: Mutex<Option<Arc<StartGate>>>,
    stop_gate: Option<Arc<StopGate>>,
    cleanup_pending: bool,
}

#[derive(Default)]
struct StopGate {
    active: AtomicBool,
    branch: Mutex<Option<String>>,
    attempts: AtomicUsize,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    release_delay: Duration,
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
        let gate = self.start_gate.lock().unwrap().take();
        if let Some(gate) = gate {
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

    async fn stop(&self, branch: &str) -> Result<(), RuntimeError> {
        if let Some(gate) = &self.stop_gate {
            let stop = gate.active.load(Ordering::SeqCst)
                && gate
                    .branch
                    .lock()
                    .unwrap()
                    .get_or_insert_with(|| branch.into())
                    == branch;
            if stop {
                gate.attempts.fetch_add(1, Ordering::SeqCst);
                gate.entered.notify_one();
                gate.resume.notified().await;
                if !gate.release_delay.is_zero() {
                    tokio::time::sleep(gate.release_delay).await;
                }
            }
        }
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
        let outcome = RuntimeTurnOutcome::Complete;
        let terminal = if self.cleanup_pending {
            RuntimeEvent::Failed {
                error: RuntimeFailure {
                    code: "operation_result_unknown".into(),
                    message: "cleanup is unconfirmed".into(),
                    retryable: false,
                    details: serde_json::json!({"observed_outcome": outcome}),
                },
                usage: RuntimeUsage {
                    input_tokens: 12,
                    output_tokens: 2,
                    total_tokens: 14,
                },
                trace: None,
            }
        } else {
            RuntimeEvent::Completed {
                outcome,
                usage: Default::default(),
                trace: None,
            }
        };
        tx.try_send(terminal).unwrap();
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
        Self(path.canonicalize().unwrap())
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
    let network_policy = NetworkPolicy::AllowInternet;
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
        "missing_fork_source",
        "empty_patch",
    ] {
        println!("worktree compatibility: {case}");
        let state_dir = root.0.join(case);
        fs::create_dir(&state_dir).unwrap();
        let context = CallContext {
            plugin_id: "compat".into(),
            run_id: case.into(),
            timeout_ms: Some(20_000),
        };
        let stop_gate = (case == "renew_run_lease").then(|| Arc::new(StopGate::default()));
        let agent = Arc::new(TestAgent {
            stop_gate: stop_gate.clone(),
            ..Default::default()
        });
        let (backend, provider) = assemble(
            &state_dir,
            source.clone(),
            repository,
            network_policy,
            context.clone(),
            agent.clone(),
            None,
        );
        assert_eq!(backend.capabilities().isolation, Isolation::Workspace);
        let mutation = |key: &str| MutationContext {
            call: context.clone(),
            idempotency_key: key.into(),
        };
        let ttl = 60_000;
        backend
            .renew_run_lease(RenewRunLeaseRequest {
                context: mutation("initial"),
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
        let mut fixture = compat::Fixture {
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
            cwd: ".".into(),
            turn_input: "ready".into(),
            lease_ttl_ms: ttl,
            reclaim_wait_ms: 0,
        };
        match case {
            "prepare_root" => {
                fixture.cwd = "/testbed".into();
                compat::prepare_root(&fixture).await;
            }
            "renew_run_lease" => {
                cleanup_joins_expired_lease_reclamation(
                    &fixture,
                    &backend,
                    &provider,
                    &state_dir,
                    stop_gate.as_deref().unwrap(),
                )
                .await;
            }
            "reclaim_run" => compat::reclaim_run(&fixture).await,
            "export_workspace" => {
                compat::export_workspace(&fixture, state_dir.to_str().unwrap()).await;
            }
            "snapshot" => compat::snapshot(&fixture).await,
            "fork" => compat::fork(&fixture).await,
            "agent_turn" => compat::agent_turn(&fixture).await,
            "cancel_job" => compat::cancel_job(&fixture).await,
            "inspect" => compat::inspect(&fixture).await,
            "exec" => {
                compat::exec(&fixture).await;
                let branch = backend
                    .fork(ForkRequest {
                        context: mutation("signal-branch"),
                        parent_state_id: state.state_id.clone(),
                        network_policy,
                        inherit_history: false,
                    })
                    .await
                    .unwrap();
                let command = backend
                    .exec(ExecRequest {
                        context: mutation("signal-exec"),
                        branch_id: branch.branch_id,
                        argv: vec![
                            "sh".into(),
                            "-c".into(),
                            "printf before-signal; kill -TERM $$".into(),
                        ],
                        cwd: fixture.cwd.clone(),
                    })
                    .await
                    .unwrap();
                match backend
                    .wait_job(context.clone(), &command.job_id)
                    .await
                    .unwrap()
                {
                    JobState::Completed(result) => {
                        assert_eq!(result.exit_code, Some(143));
                        assert_eq!(result.output, "before-signal");
                    }
                    JobState::Failed(result) => {
                        assert_eq!(result.failure.code, "execution_failed");
                        assert!(result.failure.message.contains("exit code"));
                        assert!(result.partial_output.unwrap().contains("before-signal"));
                    }
                    outcome => panic!("command did not settle: {outcome:?}"),
                }
            }
            "file_read" => compat::file_read(&fixture).await,
            "file_write" => compat::file_write(&fixture).await,
            "diff" => compat::diff(&fixture).await,
            "release" => compat::release(&fixture).await,
            "outcome_unknown" => {
                let gate = Arc::new(StartGate::default());
                *agent.start_gate.lock().unwrap() = Some(gate.clone());
                let fixture = compat::Fixture {
                    context: CallContext {
                        timeout_ms: Some(1000),
                        ..context.clone()
                    },
                    ..fixture
                };
                compat::outcome_unknown_resuming(&fixture, async {
                    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
                        .await
                        .expect("fork never reached the Agent start");
                    gate.resume.notify_one();
                })
                .await;
            }
            "missing_fork_source" => {
                let deleted = provider
                    .delete(ProviderDeleteRequest {
                        backend_id: BackendId("worktree".into()),
                        instance_id: None,
                        snapshot_id: Some(ProviderSnapshotId(format!(
                            "request:{}",
                            state.state_id
                        ))),
                        reason: ProviderLifecycleReason::UserRequested,
                        correlation: serde_json::Value::Null,
                    })
                    .await
                    .unwrap();
                assert!(!deleted.deleted_snapshots.is_empty());
                assert!(matches!(
                    backend
                        .fork(fixture.fork_request("missing-source", &state.state_id))
                        .await,
                    Err(BackendError::OutcomeUnknown { .. })
                ));
                let mut context = mutation("reclaim-missing-fork");
                context.call.timeout_ms = Some(1_000);
                let reclaimed = backend
                    .reclaim_run(ReclaimRunRequest { context })
                    .await
                    .unwrap();
                assert_eq!(reclaimed.status, ReclaimStatus::Complete, "{reclaimed:?}");
                assert!(reclaimed.remaining.is_empty());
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
                        path: path.into(),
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
        assert!(!state_dir.join("worktree/repository").exists());
    }
}

async fn cleanup_joins_expired_lease_reclamation(
    fixture: &compat::Fixture<'_>,
    backend: &OwnBackend,
    provider: &WorktreeProvider,
    state_dir: &Path,
    stop: &StopGate,
) {
    let request = RenewRunLeaseRequest {
        context: fixture.mutation("lease"),
        ttl_ms: fixture.lease_ttl_ms,
    };
    let lease = backend.renew_run_lease(request.clone()).await.unwrap();
    assert_eq!(backend.renew_run_lease(request).await.unwrap(), lease);

    let branch = backend
        .fork(fixture.fork_request("setup", &fixture.root_state_id))
        .await
        .unwrap()
        .branch_id;
    let inspect = InspectRequest {
        context: fixture.context.clone(),
        branch_id: branch.clone(),
        view: InspectView::Summary,
    };
    assert!(backend.inspect(inspect.clone()).await.is_ok());
    *stop.branch.lock().unwrap() = Some(branch);
    stop.active.store(true, Ordering::SeqCst);
    let db = rusqlite::Connection::open(state_dir.join("backend.sqlite")).unwrap();
    assert_eq!(db.execute(
        "UPDATE own_objects SET body = json_set(body, '$.expires_at', '2000-01-01T00:00:00Z') WHERE kind = 'lease' AND id = 'run'",
        [],
    ).unwrap(), 1);

    tokio::time::timeout(Duration::from_secs(10), stop.entered.notified())
        .await
        .expect("lease reaper did not reach branch stop");
    assert!(matches!(
        backend.inspect(inspect).await,
        Err(BackendError::Rejected {
            code: ErrorCode::BranchNotFound,
            ..
        })
    ));
    assert_eq!(provider.list_instances().await.unwrap().len(), 1);

    let mut cleanup = Box::pin(backend.cleanup());
    let waiting =
        std::future::poll_fn(|cx| Poll::Ready(cleanup.as_mut().poll(cx).is_pending())).await;
    stop.resume.notify_one();
    assert!(
        waiting,
        "explicit cleanup returned while the reaper still held the branch"
    );
    tokio::time::timeout(Duration::from_secs(15), cleanup)
        .await
        .expect("explicit cleanup did not join lease reclamation")
        .unwrap();
    assert!(provider.list_instances().await.unwrap().is_empty());
    assert_eq!(stop.attempts.load(Ordering::SeqCst), 1);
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
    network: NetworkPolicy,
    context: CallContext,
    agent: Arc<dyn AgentRuntime>,
    llm: Option<ResolvedModel>,
) -> (OwnBackend, Arc<WorktreeProvider>) {
    let provider = Arc::new(
        WorktreeProvider::open(WorktreeConfig {
            state_dir: state_dir.into(),
            source_repository: source,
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
        &state_dir.join("backend.sqlite"),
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

async fn diff_fixture(
    root: &Path,
    agent: Arc<TestAgent>,
    large_file: bool,
) -> (OwnBackend, Arc<WorktreeProvider>, DiffRequest) {
    let source = root.join("source");
    fs::create_dir(&source).unwrap();
    git(&source, &["init", "-q"]);
    fs::write(source.join("baseline.sh"), "#!/bin/sh\n").unwrap();
    git(&source, &["add", "baseline.sh"]);
    if large_file {
        let file = fs::File::create(source.join("unchanged.dat")).unwrap();
        file.set_len(17 * 1024 * 1024).unwrap();
        for index in 0..3 {
            fs::write(
                source.join(format!("unchanged-{index}.txt")),
                "unchanged\n".repeat(40_000),
            )
            .unwrap();
        }
        for module in ["tarfile.py", "hashlib.py"] {
            fs::write(
                source.join(module),
                "raise RuntimeError('workspace module loaded')\n",
            )
            .unwrap();
        }
        git(&source, &["add", "."]);
    }
    git(&source, &["commit", "--allow-empty", "-qm", "baseline"]);
    let commit = git(&source, &["rev-parse", "HEAD"]);
    let repository = "https://example.invalid/fixture.git";
    let state_dir = root.join("state");
    fs::create_dir(&state_dir).unwrap();
    let call = CallContext {
        plugin_id: "fixture".into(),
        run_id: "diff".into(),
        timeout_ms: Some(10_000),
    };
    let network_policy = NetworkPolicy::AllowInternet;
    let (backend, provider) = assemble(
        &state_dir,
        source,
        repository,
        network_policy,
        call.clone(),
        agent,
        None,
    );
    backend
        .renew_run_lease(RenewRunLeaseRequest {
            context: diff_mutation(&call, "lease"),
            ttl_ms: 60_000,
        })
        .await
        .unwrap();
    let root = backend
        .prepare_root(PrepareRootRequest {
            context: diff_mutation(&call, "root"),
            root: RootDescription {
                environment: EnvironmentRef::Template("fixture".into()),
                workspace: WorkspaceSource::Git {
                    repository: repository.into(),
                    commit,
                },
                working_directory: "/testbed".into(),
                network_policy,
            },
        })
        .await
        .unwrap();
    let branch = backend
        .fork(ForkRequest {
            context: diff_mutation(&call, "fork"),
            parent_state_id: root.state_id.clone(),
            network_policy,
            inherit_history: false,
        })
        .await
        .unwrap();
    (
        backend,
        provider,
        DiffRequest {
            context: call,
            branch_id: branch.branch_id,
            base_state_id: root.state_id,
        },
    )
}

fn diff_mutation(call: &CallContext, key: &str) -> MutationContext {
    MutationContext {
        call: call.clone(),
        idempotency_key: key.into(),
    }
}

#[tokio::test]
async fn reap_settles_branch_and_snapshot_after_worker_interruption() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let directory = provider.run_directory().to_path_buf();
    let quota = SqliteProviderInstanceLedger::open_with_deployment_quota(
        &directory.join("platform.sqlite"),
        &directory.join("quota.sqlite"),
        &request.context.run_id,
    )
    .unwrap();
    let reservations = || quota.run_capacity_reservations(ProviderKind("worktree".into()));
    let reserved = reservations().await.unwrap();
    assert_eq!(reserved.len(), 1);
    assert_eq!(reserved[0].runtime_id, request.branch_id);
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let lease = directory
        .join("worktree/scratch")
        .join(&instance.instance_id.0)
        .join("execution.lock");
    let lease = fs::File::open(lease).unwrap();
    use std::os::fd::AsRawFd;
    assert_eq!(
        unsafe { libc::flock(lease.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    drop(backend);

    let db = rusqlite::Connection::open(directory.join("backend.sqlite")).unwrap();
    expire_worktree_lease(&db);
    let reap = || {
        OwnBackend::reap_local_run(
            &directory,
            &request.context.run_id,
            "fixture",
            Arc::new(TestAgent::default()),
        )
    };
    let receipt = reap().await.unwrap().unwrap();
    assert_eq!(receipt.status, ReclaimStatus::Unknown);
    assert!(receipt
        .remaining
        .iter()
        .any(|item| item.kind == "branch" && item.id == request.branch_id));
    assert_eq!(reservations().await.unwrap().len(), 1);
    drop(lease);

    let receipt = reap().await.unwrap().unwrap();
    assert!(reservations().await.unwrap().is_empty());
    assert_eq!(receipt.status, ReclaimStatus::Complete, "{receipt:?}");
    assert!(receipt.remaining.is_empty());
    let snapshot_count: u32 = db
        .query_row(
            "SELECT count(*) FROM own_objects WHERE kind = 'state'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(snapshot_count, 0);
    assert!(provider.list_instances().await.unwrap().is_empty());
    assert!(!directory.join("worktree/repository").exists());
}

fn expire_worktree_lease(db: &rusqlite::Connection) {
    db.execute(
        "UPDATE own_objects SET body = json_set(body, '$.expires_at', '2000-01-01T00:00:00Z') WHERE kind = 'lease' AND id = 'run'",
        [],
    ).unwrap();
}

#[tokio::test]
async fn reap_preserves_checkout_without_private_git_registration() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let directory = provider.run_directory();
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    let repository = directory.join("worktree/repository");
    let registration = repository
        .join("worktrees")
        .join(&instance.instance_id.0)
        .join("gitdir");
    let branch_ref = format!("refs/xgovernor/instances/{}", instance.instance_id.0);
    let commit = git(&repository, &["rev-parse", "--verify", &branch_ref]);
    fs::remove_file(registration).unwrap();
    drop(backend);

    expire_worktree_lease(&rusqlite::Connection::open(directory.join("backend.sqlite")).unwrap());
    let receipt = OwnBackend::reap_local_run(
        directory,
        &request.context.run_id,
        "fixture",
        Arc::new(TestAgent::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(receipt.status, ReclaimStatus::Unknown);
    assert!(receipt
        .remaining
        .iter()
        .any(|item| item.kind == "branch" && item.id == request.branch_id));
    assert!(
        receipt
            .message
            .contains("no matching private Git registration"),
        "{receipt:?}"
    );
    assert!(workspace.join("baseline.sh").is_file());
    assert_eq!(
        git(&repository, &["rev-parse", "--verify", &branch_ref]),
        commit
    );
}

#[tokio::test]
async fn solver_result_can_be_snapshotted_while_cleanup_is_pending() {
    let root = TestDirectory::new();
    let agent = Arc::new(TestAgent {
        cleanup_pending: true,
        ..Default::default()
    });
    let (backend, _, request) = diff_fixture(&root.0, agent, false).await;
    let job = backend
        .agent_turn(AgentTurnRequest {
            context: diff_mutation(&request.context, "solve"),
            branch_id: request.branch_id.clone(),
            input: "Prepare the candidate".into(),
            profile: None,
        })
        .await
        .unwrap();
    let state = backend
        .wait_job(request.context.clone(), &job.job_id)
        .await
        .unwrap();
    assert!(matches!(&state, JobState::Completed(result)
        if result.output == "ready" && result.usage["total_tokens"] == 14));

    let capture = SnapshotRequest {
        context: diff_mutation(&request.context, "candidate"),
        branch_id: request.branch_id,
    };
    let checkpoint = backend.snapshot(capture.clone()).await.unwrap();
    assert_eq!(
        backend.snapshot(capture).await.unwrap().state_id,
        checkpoint.state_id
    );
    assert_eq!(
        backend
            .wait_job(request.context, &job.job_id)
            .await
            .unwrap(),
        state
    );
    backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_reuses_the_baseline_manifest_and_transfers_only_changes() {
    let root = TestDirectory::new();
    let (backend, _, request) = diff_fixture(&root.0, Arc::new(TestAgent::default()), true).await;
    backend
        .file_write(FileWriteRequest {
            context: diff_mutation(&request.context, "write"),
            branch_id: request.branch_id.clone(),
            path: "added.txt".into(),
            content_base64: "Y2hhbmdlCg==".into(),
        })
        .await
        .unwrap();
    let db = rusqlite::Connection::open(root.0.join("state/backend.sqlite")).unwrap();
    let branch_records = || {
        db.query_row(
            "SELECT count(*) FROM own_objects WHERE kind='branch'",
            [],
            |row| row.get::<_, u64>(0),
        )
        .unwrap()
    };
    let original_count = branch_records();
    let first = backend.diff(request.clone()).await.unwrap();
    assert!(first.content.contains("+change\n"));
    assert!(!first.content.contains("unchanged.dat"));
    assert_eq!(branch_records(), original_count + 1);
    assert_eq!(
        backend.diff(request.clone()).await.unwrap().content,
        first.content
    );
    assert_eq!(
        branch_records(),
        original_count + 1,
        "no second baseline restore for an addition"
    );
    let state_dir = root.0.join("state");
    backend
        .export_workspace(ExportWorkspaceRequest {
            context: diff_mutation(&request.context, "archive"),
            source: WorkspaceRef::Branch(request.branch_id),
            run_directory: state_dir.to_string_lossy().into(),
            path: "workspace.tar".into(),
            max_bytes: Some(32 * 1024 * 1024),
            include_vcs_metadata: false,
        })
        .await
        .unwrap();
    let archive = state_dir.join("workspace.tar");
    assert!(archive.metadata().unwrap().len() > 1024 * 1024);
    let contents = Command::new("tar")
        .arg("-xOf")
        .arg(&archive)
        .arg("added.txt")
        .output()
        .unwrap();
    assert!(contents.status.success(), "{:?}", contents.stderr);
    assert_eq!(contents.stdout, b"change\n");
    backend.cleanup().await.unwrap();
}

#[tokio::test]
async fn diff_rejects_a_cached_manifest_without_executable_modes() {
    use sha2::{Digest, Sha256};

    let root = TestDirectory::new();
    let (backend, _, request) = diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let state = request.base_state_id.clone();
    let db = rusqlite::Connection::open(root.0.join("state/backend.sqlite")).unwrap();
    let contents = b"#!/bin/sh\n";
    let legacy = serde_json::json!({
        "baseline.sh": {
            "sha256": format!("{:x}", Sha256::digest(contents)),
            "size": contents.len(),
        },
    });
    db.execute(
        "INSERT INTO own_objects VALUES ('diff_manifest', ?1, ?2)",
        rusqlite::params![state, legacy.to_string()],
    )
    .unwrap();

    let error = backend.diff(request).await.unwrap_err();
    assert!(error
        .to_string()
        .contains(&format!("Unsupported diff cache ({state})")));
    let body: String = db
        .query_row(
            "SELECT body FROM own_objects WHERE kind='diff_manifest' AND id=?1",
            [&state],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        legacy
    );
    backend.cleanup().await.unwrap();
}

#[test]
fn workspace_archive_omits_private_artifacts() {
    let fixture = TestDirectory::new();
    let workspace = fixture.0.join("repo");
    for (relative, content) in [
        ("verify.sh", "repository verifier\n"),
        (".xgovernor/verify.sh", "generated verifier\n"),
        (
            "__pycache__/greeting.cpython-311.pyc",
            "generated bytecode\n",
        ),
        (".pytest_cache/v/cache/nodeids", "test cache\n"),
        ("build/bin/output", "build output\n"),
        ("fixtures/__pycache__", "ordinary cache-named file\n"),
        ("scratch/mcts-solver.Ab12cd/debug.log", "solver scratch\n"),
        ("scratch/mcts-verify.Ef34gh/output", "author scratch\n"),
        ("scratch/mcts-solver.Ij56kl", "ordinary file\n"),
    ] {
        let file = workspace.join(relative);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, content).unwrap();
    }
    let local_archive = fixture.0.join("local.tar");
    fs::File::create(&local_archive).unwrap();
    for destination in [Some(&local_archive), None] {
        let output = Command::new("python3")
            .current_dir(&workspace)
            .env("TMPDIR", workspace.join("scratch"))
            .args([
                "-I",
                "-B",
                "-c",
                concat!(
                    include_str!("../../../tasks/common/workspace_paths.py"),
                    "\n",
                    include_str!("../src/workspace_tar.py"),
                ),
                "",
                "false",
            ])
            .args(destination)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", output.stderr);
        let manifest: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(manifest["files"], 3);
        let archive = manifest["path"].as_str().unwrap();
        let members = Command::new("tar").args(["-tf", archive]).output().unwrap();
        assert!(members.status.success(), "{:?}", members.stderr);
        let members = String::from_utf8(members.stdout).unwrap();
        assert_eq!(
            members
                .lines()
                .map(|name| name.trim_end_matches('/'))
                .collect::<Vec<_>>(),
            [
                "fixtures",
                "scratch",
                "verify.sh",
                "fixtures/__pycache__",
                "scratch/mcts-solver.Ij56kl",
            ]
        );
        let verifier = Command::new("tar")
            .args(["-xOf", archive, "verify.sh"])
            .output()
            .unwrap();
        assert!(verifier.status.success(), "{:?}", verifier.stderr);
        assert_eq!(verifier.stdout, b"repository verifier\n");
    }
}

#[tokio::test]
async fn workspace_patch_reproduces_chmod_and_new_executable() {
    use std::{io::Write, os::unix::fs::PermissionsExt, process::Stdio};

    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let branch_request = format!("load:{}", request.branch_id);
    let instances = provider.list_instances().await.unwrap();
    let instance = instances
        .iter()
        .find(|instance| instance.metadata["request_id"] == branch_request)
        .unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    fs::set_permissions(
        workspace.join("baseline.sh"),
        fs::Permissions::from_mode(0o655),
    )
    .unwrap();
    fs::write(workspace.join("new.sh"), "#!/bin/sh\necho ready\n").unwrap();
    fs::set_permissions(workspace.join("new.sh"), fs::Permissions::from_mode(0o755)).unwrap();

    let patch = backend.diff(request).await.unwrap();
    let source = root.0.join("source");
    let mut apply = Command::new("git")
        .args(["apply", "-"])
        .current_dir(&source)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    apply
        .stdin
        .take()
        .unwrap()
        .write_all(patch.content.as_bytes())
        .unwrap();
    assert!(apply.wait().unwrap().success(), "{}", patch.content);
    for name in ["baseline.sh", "new.sh"] {
        let installed = source.join(name);
        let selected = workspace.join(name);
        assert_eq!(fs::read(&installed).unwrap(), fs::read(&selected).unwrap());
        let is_executable = |path| fs::metadata(path).unwrap().permissions().mode() & 0o111 != 0;
        assert_eq!(
            is_executable(&installed),
            is_executable(&selected),
            "{name}"
        );
        assert!(is_executable(&installed), "{name} must remain executable");
    }
    backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_returns_its_patch_and_reclaim_joins_a_slow_baseline_release() {
    let root = TestDirectory::new();
    let gate = Arc::new(StopGate {
        // Preserve the slow release scenario after the explicit unblock.
        release_delay: Duration::from_millis(2300),
        ..Default::default()
    });
    let agent = Arc::new(TestAgent {
        stop_gate: Some(gate.clone()),
        ..Default::default()
    });
    let (backend, provider, mut request) = diff_fixture(&root.0, agent, false).await;
    backend
        .file_write(FileWriteRequest {
            context: diff_mutation(&request.context, "write"),
            branch_id: request.branch_id.clone(),
            path: "added.txt".into(),
            content_base64: "Y2hhbmdlCg==".into(),
        })
        .await
        .unwrap();
    // Starting the real process supervisor and restoring Git files can take
    // several seconds. Check release latency only after the stop gate is entered.
    request.context.timeout_ms = Some(15_000);
    gate.active.store(true, Ordering::SeqCst);
    let call = request.context.clone();
    let task = tokio::spawn({
        let backend = backend.clone();
        async move { backend.diff(request).await }
    });
    tokio::time::timeout(Duration::from_secs(12), gate.entered.notified())
        .await
        .unwrap();
    let patch = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("the calculated patch must return while baseline release is still blocked")
        .unwrap()
        .unwrap();
    assert!(patch.content.contains("+change\n"));
    assert_eq!(provider.list_instances().await.unwrap().len(), 2);
    let reclaimed = backend
        .reclaim_run(ReclaimRunRequest {
            context: diff_mutation(
                &CallContext {
                    timeout_ms: Some(800),
                    ..call.clone()
                },
                "partial",
            ),
        })
        .await
        .unwrap();
    assert_eq!(reclaimed.status, ReclaimStatus::Unknown);
    let db = rusqlite::Connection::open(root.0.join("state/backend.sqlite")).unwrap();
    let lease: String = db
        .query_row(
            "SELECT body FROM own_objects WHERE kind='lease' AND id='run'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&lease).unwrap()["reclaiming"],
        true,
        "reclamation must obtain the run gate while baseline release is pending"
    );
    gate.resume.notify_one();
    let completed = backend
        .reclaim_run(ReclaimRunRequest {
            context: diff_mutation(
                &CallContext {
                    timeout_ms: Some(6_000),
                    ..call
                },
                "resume",
            ),
        })
        .await
        .unwrap();
    assert_eq!(completed.status, ReclaimStatus::Complete);
    assert_eq!(gate.attempts.load(Ordering::SeqCst), 1);
    assert!(provider.list_instances().await.unwrap().is_empty());
}

#[tokio::test]
async fn diff_excludes_git_files_in_the_candidate() {
    let root = TestDirectory::new();
    let (backend, provider, request) =
        diff_fixture(&root.0, Arc::new(TestAgent::default()), false).await;
    let instance = provider.list_instances().await.unwrap().pop().unwrap();
    let workspace = Path::new(instance.metadata["workspace_root"].as_str().unwrap());
    fs::create_dir(workspace.join("nested")).unwrap();
    fs::write(workspace.join("nested/.git"), "gitdir: elsewhere\n").unwrap();
    fs::write(workspace.join("nested/source.txt"), "candidate\n").unwrap();
    let patch = backend.diff(request).await.unwrap();
    assert!(patch.content.contains("nested/source.txt"));
    assert!(!patch.content.contains("nested/.git"));
}

#[test]
fn workspace_diff_reader_rejects_invalid_paths_and_symlinks() {
    use std::os::unix::fs::symlink;

    let root = TestDirectory::new();
    let workspace = root.0.join("workspace");
    fs::create_dir_all(workspace.join("nested")).unwrap();
    fs::write(root.0.join("outside"), "outside").unwrap();
    fs::write(workspace.join("nested/file"), "inside").unwrap();
    symlink("nested/file", workspace.join("file-link")).unwrap();
    symlink("nested", workspace.join("directory-link")).unwrap();

    for (path, lexical_error) in [
        ("../outside", true),
        ("nested//file", true),
        ("file-link", false),
        ("directory-link/file", false),
    ] {
        let output = Command::new("python3")
            .current_dir(&workspace)
            .args([
                "-c",
                include_str!("../src/workspace_diff.py"),
                "read",
                "64",
                path,
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "read accepted {path:?}");
        assert!(output.stdout.is_empty());
        if lexical_error {
            assert!(String::from_utf8_lossy(&output.stderr)
                .contains("diff requires workspace-relative paths"));
        }
    }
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
        timeout_ms: Some(1000),
    };
    let (backend, provider) = assemble(
        &state,
        source,
        "https://example.invalid/fixture.git",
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
    let request: StartRequest = serde_json::from_value(json!({
        "start_key":"admission", "goal":"work on task", "content":"",
        "code_source":{"kind":"task","task":"generic","reference":"fixture"},
        "config":{
            "network_policy":"allow_internet",
            "backend":{"selection":"explicit","backend":"worktree"},
            "requirements":{
                "capabilities":["prepare_root","fork"], "isolation":"container",
                "joint_snapshots":true,"independent_branches":true,"can_reset_history":true
            },
            "algorithm":{"namespace":"mcts","version":"1","schema":"urn:xgovernor:mcts:run-config:1","parameters":{}}
        },
        "approval":{}
    })).unwrap();
    assert_eq!(
        manager.start_run(request).unwrap_err().code,
        RunErrorCode::CapabilityMismatch
    );
    assert!(provider.list_instances().await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reap_preserves_worktree_while_the_worker_owns_the_run() {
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

        "lease_ttl_ms": 60_000,
        "tasks": {"generic": {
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
    let request: StartRequest = serde_json::from_value(json!({
        "start_key": "live-worktree",
        "goal": "exercise the worker",
        "content": "",
        "code_source": {"kind": "task", "task": "generic", "reference": "fixture"},
        "config": {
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
        "approval":{},
    })).unwrap();
    let run_id = manager.start_run(request).unwrap().run_id;
    let directory = manager.run_directory(&run_id).unwrap();
    let gate = Arc::new(StartGate::default());
    let agent = Arc::new(TestAgent {
        start_gate: Mutex::new(Some(gate.clone())),
        ..Default::default()
    });
    let (backend, provider) = assemble(
        &directory,
        source,
        repository,
        NetworkPolicy::AllowInternet,
        CallContext {
            run_id: run_id.clone(),
            plugin_id: "fixture".into(),
            timeout_ms: Some(5000),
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

    let lease_db = rusqlite::Connection::open(directory.join("backend.sqlite")).unwrap();
    assert_eq!(lease_db.execute(
        "UPDATE own_objects SET body = json_set(body, '$.expires_at', '2000-01-01T00:00:00Z') WHERE kind = 'lease' AND id = 'run'",
        [],
    ).unwrap(), 1);

    let reaped = OwnBackend::reap_local_run(
        &directory,
        &run_id,
        "fixture",
        Arc::new(TestAgent::default()),
    )
    .await;
    let preserved = workspace.is_dir();
    gate.resume.notify_one();

    assert!(
        reaped.unwrap().is_none(),
        "external reap must skip a live worker"
    );
    assert!(preserved);
    tokio::time::timeout(Duration::from_secs(10), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[path = "workspace_package/transport.rs"]
mod workspace_package_transport;
