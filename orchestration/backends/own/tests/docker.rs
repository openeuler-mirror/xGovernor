//! Compatibility cases against a local Docker engine and the real OpenCode runtime.
use orchestration_backend_own::{runtime::DockerEnvironment, OwnBackend};
use orchestration_compat as compat;
use orchestration_contract::execution::*;
use platform_agent_opencode::OpenCodeRuntime;
use platform_contracts_sandbox::ProviderKind;
use platform_sandbox::{
    docker::{DockerConfig, DockerProvider},
    quota::{InstanceManager, InstanceManagerConfig},
    SqliteProviderInstanceLedger,
};
use serde_json::json;
use session_core::*;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

struct Ids;
impl TurnIdGenerator for Ids {
    fn next_turn_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
impl RuntimeIdGenerator for Ids {
    fn next_runtime_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
impl Clock for Ids {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires local Linux Docker, a SWE image, OpenCode and host model credentials"]
async fn execution_interface_on_docker() {
    let root = PathBuf::from(std::env::var("OWN_DOCKER_STATE_DIR").unwrap());
    let mut config = DockerConfig::from_env().unwrap();
    config.state_dir = root.join("provider");
    let image = config.image.clone();
    let max_containers = config.limits.max_containers;
    let provider = Arc::new(DockerProvider::new(config).unwrap());
    let repository = Arc::new(SqliteSessionRepository::open(&root.join("sessions.db")).unwrap());
    let manager = Arc::new(InstanceManager::new(
        provider.clone(),
        provider.clone(),
        Arc::new(SqliteProviderInstanceLedger::open(&root.join("sessions.db")).unwrap()),
        ProviderKind("docker".into()),
        InstanceManagerConfig::new(max_containers),
    ));
    let app = Arc::new(
        SessionApplication::new(
            Arc::new(OpenCodeRuntime::new(
                std::env::var_os("OPENCODE_EXECUTABLE").unwrap(),
            )),
            HashMap::from([("docker".into(), manager.clone())]),
            repository.clone(),
            Arc::new(Ids),
            Arc::new(Ids),
            Arc::new(DockerEnvironment),
            Arc::new(Ids),
        )
        .with_lease_table(Arc::new(SessionLeaseTable::default())),
    );
    let llm: session_contract::LlmOverrideRequest = serde_json::from_value(json!({
        "provider":"deepseek",
        "model":std::env::var("DEEPSEEK_LLM_MODEL").unwrap(),
        "api_base":std::env::var("XGOVERNOR_LLM_API_BASE").unwrap(),
        "api_key_env":"MODEL_API_KEY"
    }))
    .unwrap();
    let lease: session_contract::SessionLeaseClaim =
        serde_json::from_value(json!({"client_id":"docker-compat"})).unwrap();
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
        "swe_environment",
    ] {
        if std::env::var("OWN_COMPAT_CASES")
            .ok()
            .is_some_and(|selected| !selected.split(',').any(|name| name == case))
        {
            continue;
        }
        println!("running Docker compatibility case {case}");
        let cwd = if case == "swe_environment" {
            "/testbed"
        } else {
            "/workspace"
        };
        let owner = SecurityContext::new("docker-compat");
        let context = CallContext {
            plugin_id: "compat".into(),
            run_id: case.into(),
            timeout_ms: 180_000,
        };
        let backend = OwnBackend::open_docker(
            &root.join(format!("{case}.db")),
            app.clone(),
            manager.clone(),
            repository.clone(),
            owner.clone(),
            context.clone(),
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
            .into(),
            NetworkPolicy::Offline,
            Some(llm.clone()),
            Default::default(),
            lease.clone(),
            &provider,
        )
        .await
        .unwrap();
        assert_eq!(backend.capabilities().isolation, Isolation::Container);
        let mutation = |key: &str| MutationContext {
            call: context.clone(),
            idempotency_key: key.into(),
        };
        backend
            .renew_run_lease(RenewRunLeaseRequest {
                context: mutation("initial-lease"),
                ttl_ms: 600_000,
            })
            .await
            .unwrap();
        let state =
            if case == "swe_environment" {
                backend
                    .prepare_root(PrepareRootRequest {
                        context: mutation("git-root"),
                        root: RootDescription {
                            environment: EnvironmentRef::Image(image.clone()),
                            workspace: WorkspaceSource::Git {
                                repository: "https://github.com/sympy/sympy.git".into(),
                                commit: "a36caf5c74fe654cedc488e8a8a05fad388f8406".into(),
                            },
                            working_directory: cwd.into(),
                            network_policy: NetworkPolicy::Offline,
                        },
                    })
                    .await
                    .unwrap()
            } else {
                let source = uuid::Uuid::new_v4().to_string();
                app.open(&owner, serde_json::from_value(json!({
                "runtime_id":source, "conversation_id":source, "sender_id":"docker-compat",
                "deployment":{"options":{"provider_options":{
                    "image":image, "workspace_root":cwd, "network_mode":"none", "bootstrap":true
                }}},
                "llm":llm, "lease":lease
            })).unwrap()).await.unwrap();
                let snapshot = backend.register_root(&source).await.unwrap();
                backend
                    .release(ReleaseRequest {
                        context: mutation("release-root"),
                        branch_id: source,
                    })
                    .await
                    .unwrap();
                snapshot
            };
        let fixture = compat::Fixture {
            backend: &backend,
            context: context.clone(),
            root_state_id: state.state_id.clone(),
            network_policy: NetworkPolicy::Offline,
            test_path: "compat.txt".into(),
            exec_argv: vec![
                "sh".into(),
                "-c".into(),
                "printf compat-exec; exit 7".into(),
            ],
            cancellable_argv: vec!["sh".into(), "-c".into(), "sleep 120 & wait".into()],
            cwd: cwd.into(),
            turn_input: "Reply exactly: own-backend-ready".into(),
            lease_ttl_ms: 45_000,
            reclaim_wait_ms: 55_000,
        };
        match case {
            "prepare_root" => compat::prepare_root(&fixture).await,
            "renew_run_lease" => compat::renew_run_lease(&fixture).await,
            "reclaim_run" => compat::reclaim_run(&fixture).await,
            "export_workspace" => {
                let export = root.join("exports");
                std::fs::create_dir_all(&export).unwrap();
                compat::export_workspace(&fixture, export.to_str().unwrap()).await;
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
                let bounded = BoundedFork(&backend);
                let fixture = compat::Fixture {
                    backend: &bounded,
                    ..fixture
                };
                compat::outcome_unknown(&fixture).await;
            }
            "swe_environment" => {
                let fork = |key| {
                    backend.fork(ForkRequest {
                        context: mutation(key),
                        parent_state_id: state.state_id.clone(),
                        inherit_history: false,
                        network_policy: NetworkPolicy::Offline,
                    })
                };
                let (first, second) = tokio::join!(fork("first"), fork("second"));
                let first = first.unwrap().branch_id;
                let second = second.unwrap().branch_id;
                let job = backend.exec(ExecRequest {
                    context: mutation("swe-check"),
                    branch_id: first.clone(),
                    argv: vec!["sh".into(), "-ec".into(),
                        "test \"$(id -u):$(id -g)\" = 10001:10001 && grep -Eq \'^CapEff:[[:space:]]+0+$\' /proc/self/status && test ! -e .git && test ! -L .git && test ! -S /var/run/docker.sock && test \"$(ls /sys/class/net)\" = lo && /opt/miniconda3/envs/testbed/bin/python -c 'import socket,sympy; s=socket.socket(); s.settimeout(3); assert s.connect_ex((\"1.1.1.1\",443)) != 0; print(sympy.__version__)' && printf first > compat.txt".into()],
                    cwd: cwd.into(),
                }).await.unwrap();
                assert!(matches!(
                    backend
                        .wait_job(context.clone(), &job.job_id)
                        .await
                        .unwrap(),
                    JobState::Completed(JobCompleted {
                        exit_code: Some(0),
                        ..
                    })
                ));
                assert!(backend
                    .file_read(FileReadRequest {
                        context: context.clone(),
                        branch_id: second.clone(),
                        path: "compat.txt".into(),
                    })
                    .await
                    .is_err());
                for branch_id in [first, second] {
                    backend
                        .release(ReleaseRequest {
                            context: mutation(&format!("release-{branch_id}")),
                            branch_id,
                        })
                        .await
                        .unwrap();
                }
            }
            _ => unreachable!(),
        }
        backend.cleanup().await.unwrap();
        provider.maintenance().await.unwrap();
        println!("Docker compatibility case {case}: passed");
    }
}
struct BoundedFork<'a>(&'a OwnBackend);
#[async_trait::async_trait]
impl ExecutionBackend for BoundedFork<'_> {
    fn capabilities(&self) -> BackendCapabilities {
        self.0.capabilities()
    }
    async fn fork(&self, mut request: ForkRequest) -> BackendResult<Branch> {
        request.context.call.timeout_ms = 1;
        self.0.fork(request).await
    }
    async fn snapshot(&self, request: SnapshotRequest) -> BackendResult<Snapshot> {
        self.0.snapshot(request).await
    }
    async fn agent_turn(&self, request: AgentTurnRequest) -> BackendResult<JobReceipt> {
        self.0.agent_turn(request).await
    }
    async fn cancel_job(&self, request: CancelJobRequest) -> BackendResult<CancelJobResponse> {
        self.0.cancel_job(request).await
    }
    async fn inspect(&self, request: InspectRequest) -> BackendResult<Content> {
        self.0.inspect(request).await
    }
    async fn exec(&self, request: ExecRequest) -> BackendResult<JobReceipt> {
        self.0.exec(request).await
    }
    async fn file_read(&self, request: FileReadRequest) -> BackendResult<FileContent> {
        self.0.file_read(request).await
    }
    async fn file_write(&self, request: FileWriteRequest) -> BackendResult<FileWritten> {
        self.0.file_write(request).await
    }
    async fn diff(&self, request: DiffRequest) -> BackendResult<Content> {
        self.0.diff(request).await
    }
    async fn release(&self, request: ReleaseRequest) -> BackendResult<Released> {
        self.0.release(request).await
    }

    async fn wait_job(&self, c: CallContext, job: &str) -> BackendResult<JobState> {
        self.0.wait_job(c, job).await
    }
    async fn reconcile(
        &self,
        c: CallContext,
        op: OperationIdentity,
    ) -> BackendResult<OperationResolution> {
        self.0.reconcile(c, op).await
    }
}
