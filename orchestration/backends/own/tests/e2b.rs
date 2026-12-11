//! Requires a real E2B account, Pi worker and host-only model credentials.
use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_backend_own::{OwnBackend, WorkspaceUpload};
use orchestration_compat as compat;
use orchestration_contract::execution::*;
use orchestration_workspace_pack::{prepare, BackendTarget, Confirmation};
use platform_agent_pi::PiRuntime;
use platform_contracts_agent::{
    AgentRuntime, LlmApi, LlmCapabilities, LlmInput, ModelCredential, ResolvedModel,
    RuntimeExtensions,
};
use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
use platform_sandbox::{e2b::E2bProvider, SqliteProviderInstanceLedger};
use serde_json::json;
use std::{path::PathBuf, sync::Arc};

struct E2bRun {
    root: PathBuf,
    backend: OwnBackend,
    context: CallContext,
    options: serde_json::Value,
    model: Option<ResolvedModel>,
}

impl E2bRun {
    async fn provision(&self) -> compat::Fixture<'_> {
        let source = uuid::Uuid::new_v4().to_string();
        self.backend
            .provision_root_with_model(
                &source,
                "/home/user/workspace",
                json!({}),
                self.model.clone(),
            )
            .await
            .unwrap();
        let state = self.backend.register_root(&source).await.unwrap();
        compat::Fixture {
            backend: &self.backend,
            context: self.context.clone(),
            root_state_id: state.state_id,
            network_policy: NetworkPolicy::Offline,
            test_path: "compat.txt".into(),
            exec_argv: vec![
                "sh".into(),
                "-c".into(),
                "printf compat-exec; exit 7".into(),
            ],
            cancellable_argv: vec!["sh".into(), "-c".into(), "sleep 120 & wait".into()],
            cwd: "/home/user/workspace".into(),
            turn_input: "Reply exactly: own-backend-ready".into(),
            lease_ttl_ms: 30_000,
            reclaim_wait_ms: 60_000,
        }
    }
}

async fn e2b_fixture(case: &str) -> Option<E2bRun> {
    if std::env::var("OWN_COMPAT_CASES")
        .ok()
        .is_some_and(|selected| !selected.split(',').any(|name| name == case))
    {
        return None;
    }
    let parent =
        PathBuf::from(std::env::var("OWN_E2B_STATE_DIR").expect("run-private state directory"));
    std::fs::create_dir_all(&parent).unwrap();
    let root = parent.join(case);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("platform.sqlite");
    let owner = std::env::var("OWN_RESOURCE_OWNER").unwrap_or_else(|_| "own-compat".into());
    let provider = Arc::new(E2bProvider::new());
    let manager = Arc::new(InstanceManager::new(
        provider.clone(),
        provider,
        Arc::new(SqliteProviderInstanceLedger::open(&db).unwrap()),
        platform_contracts_sandbox::ProviderKind("e2b".into()),
        InstanceManagerConfig::new(6),
    ));
    let opencode = std::env::var("OWN_AGENT").as_deref() == Ok("opencode");
    let runtime: Arc<dyn AgentRuntime> = if opencode {
        Arc::new(platform_agent_opencode::OpenCodeRuntime::new(
            std::env::var("OPENCODE_EXECUTABLE")
                .unwrap_or_else(|_| "/root/.opencode/bin/opencode".into()),
        ))
    } else {
        Arc::new(
            PiRuntime::new_with_worker(
                root.join("pi"),
                PathBuf::from(std::env::var_os("OWN_PI_WORKER").unwrap()),
            )
            .unwrap(),
        )
    };
    let llm = ResolvedModel {
        profile: "solver".into(),
        revision: 1,
        provider: "deepseek".into(),
        model: std::env::var("DEEPSEEK_LLM_MODEL").unwrap(),
        api_base: std::env::var("XGOVERNOR_LLM_API_BASE").unwrap(),
        api: LlmApi::OpenaiCompletions,
        capabilities: Some(LlmCapabilities {
            reasoning: Some(false),
            input: Some(vec![LlmInput::Text]),
            context_window: Some(32000),
            max_tokens: Some(256),
        }),
        credential: ModelCredential::new(std::env::var("MODEL_API_KEY").unwrap().into_bytes()),
    };
    let bootstrap:RuntimeExtensions=serde_json::from_value(json!({"runtime_pi":{"backend_id":"e2b","executable":"/usr/local/bin/pi","extension_dir":std::env::var("OWN_PI_EXTENSION").ok(),"tools_enabled":false,"discovery":{"extensions":false,"skills":false,"context_files":false}}})).unwrap();

    let context = CallContext {
        plugin_id: "compat".into(),
        run_id: case.into(),
        timeout_ms: Some(90_000),
    };
    let mut llm = llm;
    if opencode {
        llm.capabilities = None;
    }
    let model = (case == "agent_turn" || opencode).then_some(llm);
    let options = if case == "workspace_package" {
        json!({
            "api_base": std::env::var("E2B_API_URL").unwrap_or_else(|_| "https://api.e2b.app".into()),
            "domain": std::env::var("E2B_DOMAIN").unwrap_or_else(|_| "e2b.app".into()),
            "envd_scheme": std::env::var("E2B_ENVD_SCHEME").unwrap_or_else(|_| "https".into()),
            "api_key": std::env::var("E2B_API_KEY").unwrap(),
        })
    } else {
        json!({})
    };
    let assemble = |llm| {
        OwnBackend::open(
            &root.join(format!("{case}.db")),
            runtime.clone(),
            manager.clone(),
            options.clone(),
            owner.clone(),
            context.clone(),
            [
                Capability::PrepareRoot,
                Capability::PrepareWorkspacePackage,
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
            llm,
            bootstrap.clone(),
        )
        .unwrap()
    };
    let backend = assemble(model.clone());
    backend
        .renew_run_lease(RenewRunLeaseRequest {
            context: MutationContext {
                call: context.clone(),
                idempotency_key: "initial-lease".into(),
            },
            ttl_ms: 600_000,
        })
        .await
        .unwrap();
    Some(E2bRun {
        root,
        backend,
        context,
        options,
        model,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_workspace_package() {
    let Some(E2bRun {
        root,
        backend,
        context,
        options,
        ..
    }) = e2b_fixture("workspace_package").await
    else {
        return;
    };
    let repository = root.join("package-repo");
    std::fs::create_dir_all(&repository).unwrap();
    assert!(std::process::Command::new("git")
        .arg("init")
        .arg(&repository)
        .status()
        .unwrap()
        .success());
    std::fs::write(repository.join("example.txt"), b"local worktree content\n").unwrap();
    let target = BackendTarget {
        provider: "e2b".into(),
        configuration_fingerprint: "base-template-fixture".into(),
    };
    let pack = prepare(&repository, target.clone()).unwrap();
    let confirmation = Confirmation {
        binding_sha256: pack.binding_sha256().unwrap(),
    };
    backend
        .accept_workspace_upload(WorkspaceUpload {
            api_base: options["api_base"].as_str().unwrap().into(),
            domain: options["domain"].as_str().unwrap().into(),
            envd_scheme: options["envd_scheme"].as_str().unwrap().into(),
            template: "base".into(),
            working_directory: "/home/user/workspace/repo".into(),
            policy: NetworkPolicy::Offline,
            target: target.clone(),
            archive_sha256: pack.manifest().archive_sha256.clone(),
            manifest_sha256: confirmation.binding_sha256.clone(),
        })
        .unwrap();
    let request = PrepareRootRequest {
        context: MutationContext {
            call: context.clone(),
            idempotency_key: "prepare-package".into(),
        },
        root: RootDescription {
            environment: EnvironmentRef::Template("base".into()),
            workspace: WorkspaceSource::Package {
                content_base64: STANDARD
                    .encode(pack.validated_bytes(&confirmation, &target).unwrap()),
                manifest: serde_json::to_value(pack.manifest()).unwrap(),
                confirmation: confirmation.binding_sha256,
            },
            working_directory: "/home/user/workspace/repo".into(),
            network_policy: NetworkPolicy::Offline,
        },
    };
    let owned = backend.clone();
    let result = tokio::spawn(async move {
        compat::workspace_package(
            &owned,
            request,
            "example.txt",
            "bG9jYWwgd29ya3RyZWUgY29udGVudAo=",
        )
        .await;
    })
    .await;
    backend.cleanup().await.unwrap();
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_agent_turn() {
    let Some(run) = e2b_fixture("agent_turn").await else {
        return;
    };
    let fixture = run.provision().await;
    compat::agent_turn(&fixture).await;
    run.backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_exec() {
    let Some(run) = e2b_fixture("exec").await else {
        return;
    };
    let fixture = run.provision().await;
    compat::exec(&fixture).await;
    run.backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_cancel_job() {
    let Some(run) = e2b_fixture("cancel_job").await else {
        return;
    };
    let fixture = run.provision().await;
    compat::cancel_job(&fixture).await;
    run.backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_fork() {
    let Some(run) = e2b_fixture("fork").await else {
        return;
    };
    let fixture = run.provision().await;
    compat::fork(&fixture).await;
    run.backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_outcome_unknown() {
    let Some(run) = e2b_fixture("outcome_unknown").await else {
        return;
    };
    let fixture = run.provision().await;
    let bounded = BoundedFork(&run.backend);
    let fixture = compat::Fixture {
        backend: &bounded,
        ..fixture
    };
    compat::outcome_unknown(&fixture).await;
    run.backend.cleanup().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b_reclaim_run() {
    let Some(run) = e2b_fixture("reclaim_run").await else {
        return;
    };
    let fixture = run.provision().await;
    compat::reclaim_run(&fixture).await;
    run.backend.cleanup().await.unwrap();
}

struct BoundedFork<'a>(&'a OwnBackend);
#[async_trait::async_trait]
impl ExecutionBackend for BoundedFork<'_> {
    fn capabilities(&self) -> BackendCapabilities {
        self.0.capabilities()
    }
    async fn fork(&self, mut request: ForkRequest) -> BackendResult<Branch> {
        request.context.call.timeout_ms = Some(1);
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
