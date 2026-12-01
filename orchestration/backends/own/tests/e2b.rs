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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real E2B, Pi and model credentials"]
async fn execution_interface_on_e2b() {
    let root =
        PathBuf::from(std::env::var("OWN_E2B_STATE_DIR").expect("run-private state directory"));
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
    for case in [
        "opencode_restore",
        "workspace_package",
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
    ] {
        if std::env::var("OWN_COMPAT_CASES")
            .ok()
            .is_some_and(|selected| !selected.split(',').any(|c| c == case))
        {
            continue;
        }
        if case == "opencode_restore" && (!opencode || std::env::var("OWN_COMPAT_CASES").is_err()) {
            continue;
        }
        let mut selected_llm = llm.clone();
        if opencode {
            selected_llm.capabilities = None;
        }
        let case_llm = (case == "agent_turn" || opencode).then_some(selected_llm.clone());
        let source = uuid::Uuid::new_v4().to_string();
        let context = CallContext {
            plugin_id: "compat".into(),
            run_id: case.into(),
            timeout_ms: Some(90_000),
        };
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
        let backend = assemble(case_llm.clone());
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
        if case == "workspace_package" {
            let repository = root.join("package-repo");
            std::fs::create_dir(&repository).unwrap();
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
            println!("compatibility case {case}: passed");
            continue;
        }
        if std::env::var("OWN_SWE_TEMPLATE").is_err() {
            backend
                .provision_root_with_model(&source, "/home/user/workspace", json!({}), case_llm)
                .await
                .unwrap();
        }
        if std::env::var("OWN_SWE_TEMPLATE").is_ok() {
            let image = std::env::var("OWN_SWE_IMAGE").unwrap();
            let template = std::env::var("OWN_SWE_TEMPLATE").unwrap();
            backend.register_image_template(&image, &template).unwrap();
            let base = "0192aac24123735b3eaf9b08df46429bb770c283";
            let mutation = |key: &str| MutationContext {
                call: context.clone(),
                idempotency_key: key.into(),
            };
            let path = "/testbed";
            let cwd = platform_contracts_operation::BackendPath(path.into());
            // Prove the template has a reachable commit after the baseline.
            backend
                .provision_root(&source, path, json!({"template_id":template}))
                .await
                .unwrap();
            let operation = manager.backend_for(&source).unwrap();
            let future = operation
                .exec()
                .exec(platform_contracts_operation::capability::exec::ExecRequest {
                    command: "sh".into(),
                    args: vec![
                        "-ec".into(),
                        r#"oid=$(git rev-list --all --ancestry-path ^"$1" | head -n 1); test -n "$oid"; git merge-base --is-ancestor "$1" "$oid"; test "$1" != "$oid"; git cat-file -e "$oid^{commit}"; printf '%s' "$oid""#.into(),
                        "prove-descendant".into(),
                        base.into(),
                    ],
                    cwd: Some(cwd.clone()),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(future.exit_code, Some(0), "{future:?}");
            let future = String::from_utf8(future.stdout).unwrap();
            backend
                .release(ReleaseRequest {
                    context: mutation("release-template-probe"),
                    branch_id: source.clone(),
                })
                .await
                .unwrap();

            let prepared = backend
                .prepare_root(PrepareRootRequest {
                    context: mutation("swe-root"),
                    root: RootDescription {
                        environment: EnvironmentRef::Image(image),
                        workspace: WorkspaceSource::Git {
                            repository: "https://github.com/psf/requests.git".into(),
                            commit: base.into(),
                        },
                        working_directory: path.into(),
                        network_policy: NetworkPolicy::Offline,
                    },
                })
                .await
                .unwrap();
            let branch = backend
                .fork(ForkRequest {
                    context: mutation("swe-fork"),
                    parent_state_id: prepared.state_id.clone(),
                    inherit_history: false,
                    network_policy: NetworkPolicy::Offline,
                })
                .await
                .unwrap();
            let job = backend.exec(ExecRequest {
                context: mutation("swe-check"),
                branch_id: branch.branch_id.clone(),
                argv: vec!["sh".into(), "-ec".into(),
                    r#"test ! -e .git && test ! -L .git && ! git cat-file -e "$1^{commit}" && test -f requests/__init__.py && /opt/miniconda3/envs/testbed/bin/python -B -c 'import requests'"#.into(),
                    "history-check".into(), future],
                cwd: path.into(),
            }).await.unwrap();
            let checked = backend
                .wait_job(context.clone(), &job.job_id)
                .await
                .unwrap();
            assert!(
                matches!(
                    checked,
                    JobState::Completed(JobCompleted {
                        exit_code: Some(0),
                        ..
                    })
                ),
                "{checked:?}"
            );
            let filename = "mcts_empty_init.py";
            let job = backend
                .exec(ExecRequest {
                    context: mutation("write-empty"),
                    branch_id: branch.branch_id.clone(),
                    argv: vec!["touch".into(), filename.into()],
                    cwd: path.into(),
                })
                .await
                .unwrap();
            let wrote = backend
                .wait_job(context.clone(), &job.job_id)
                .await
                .unwrap();
            assert!(
                matches!(
                    wrote,
                    JobState::Completed(JobCompleted {
                        exit_code: Some(0),
                        ..
                    })
                ),
                "{wrote:?}"
            );
            let diff = backend
                .diff(DiffRequest {
                    context: context.clone(),
                    branch_id: branch.branch_id,
                    base_state_id: prepared.state_id,
                })
                .await
                .unwrap();
            assert_eq!(
                diff.content,
                format!("diff --git a/{filename} b/{filename}\nnew file mode 100644\n")
            );
            backend.cleanup().await.unwrap();
            println!("requests SWE root is historyless after restore and its diff preserves the empty addition");
            return;
        }
        if case == "opencode_restore" {
            let mutation = |key: &str| MutationContext {
                call: context.clone(),
                idempotency_key: key.into(),
            };
            let initial = backend.register_root(&source).await.unwrap();
            let seed = backend
                .fork(ForkRequest {
                    context: mutation("seed"),
                    parent_state_id: initial.state_id,
                    inherit_history: false,
                    network_policy: NetworkPolicy::Offline,
                })
                .await
                .unwrap()
                .branch_id;
            backend
                .release(ReleaseRequest {
                    context: mutation("root-release"),
                    branch_id: source.clone(),
                })
                .await
                .unwrap();
            let job = backend.agent_turn(AgentTurnRequest {
                context: mutation("seed-turn"),
                branch_id: seed.clone(),
                input: "Remember the exact marker restored-cedar-741. Use the write tool to write it into /home/user/workspace/seed.txt, then reply OK.".into(),
                profile: None,
                token_budget: None,
            }).await.unwrap();
            assert!(matches!(
                backend
                    .wait_job(context.clone(), &job.job_id)
                    .await
                    .unwrap(),
                JobState::Completed(_)
            ));
            let background = backend
                .exec(ExecRequest {
                    context: mutation("background"),
                    branch_id: seed.clone(),
                    argv: vec![
                        "sh".into(),
                        "-c".into(),
                        "printf started > background-started.txt; (sleep 45; printf late > late.txt) & wait".into(),
                    ],
                    cwd: "/home/user/workspace".into(),
                })
                .await
                .unwrap();
            let operation = manager.backend_for(&seed).unwrap();
            let marker = platform_contracts_operation::BackendPath(
                "/home/user/workspace/background-started.txt".into(),
            );
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                while !operation.files().stat(&marker).await.unwrap().exists {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap();
            let save = backend.snapshot(SnapshotRequest {
                context: mutation("save"),
                branch_id: seed.clone(),
            });
            let cancel = async {
                tokio::time::sleep(std::time::Duration::from_millis(350)).await;
                backend
                    .cancel_job(CancelJobRequest {
                        context: mutation("cancel-background"),
                        job_id: background.job_id.clone(),
                        reason: "stop background write".into(),
                    })
                    .await
            };
            let (state, cancelled) = tokio::join!(save, cancel);
            cancelled.unwrap();
            let state = state.unwrap();
            assert!(matches!(
                backend
                    .wait_job(context.clone(), &background.job_id)
                    .await
                    .unwrap(),
                JobState::Failed(_)
            ));
            let seed_instance = manager
                .recorded_instance(&seed)
                .await
                .unwrap()
                .unwrap()
                .instance_id;
            backend
                .release(ReleaseRequest {
                    context: mutation("source-release"),
                    branch_id: seed,
                })
                .await
                .unwrap();
            // The restored runtime must resolve the current host credential reference.
            drop(backend);
            std::env::remove_var("MODEL_API_KEY");
            selected_llm.credential = ModelCredential::new(
                std::env::var("RESTORED_MODEL_API_KEY")
                    .unwrap()
                    .into_bytes(),
            );
            let backend = assemble(Some(selected_llm));
            let fork = |key: &str| {
                backend.fork(ForkRequest {
                    context: mutation(key),
                    parent_state_id: state.state_id.clone(),
                    inherit_history: true,
                    network_policy: NetworkPolicy::Offline,
                })
            };
            let (first, second) = tokio::join!(fork("restore-first"), fork("restore-second"));
            let first = first.unwrap();
            let second = second.unwrap();
            assert_ne!(first.branch_id, second.branch_id);
            let mut histories = Vec::new();
            for branch in [&first, &second] {
                let file = backend
                    .file_read(FileReadRequest {
                        context: context.clone(),
                        branch_id: branch.branch_id.clone(),
                        path: "seed.txt".into(),
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    String::from_utf8(STANDARD.decode(file.content_base64).unwrap())
                        .unwrap()
                        .trim(),
                    "restored-cedar-741"
                );
                backend
                    .file_read(FileReadRequest {
                        context: context.clone(),
                        branch_id: branch.branch_id.clone(),
                        path: "background-started.txt".into(),
                    })
                    .await
                    .unwrap();
                assert!(backend
                    .file_read(FileReadRequest {
                        context: context.clone(),
                        branch_id: branch.branch_id.clone(),
                        path: "late.txt".into(),
                    })
                    .await
                    .is_err());
                let history = runtime
                    .export_checkpoint_state(&branch.branch_id)
                    .await
                    .unwrap();
                assert!(history.state["export"]["messages"]
                    .to_string()
                    .contains("restored-cedar-741"));
                histories.push(
                    history.state["export"]["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|message| {
                            json!([
                                message["type"],
                                message["text"],
                                message["content"],
                                message["finish"],
                                message["outcome"],
                            ])
                        })
                        .collect::<Vec<_>>(),
                );
                let instance = manager
                    .recorded_instance(&branch.branch_id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_ne!(instance.instance_id, seed_instance);
            }
            assert_eq!(histories[0], histories[1]);
            let (first_instance, second_instance) = tokio::join!(
                manager.recorded_instance(&first.branch_id),
                manager.recorded_instance(&second.branch_id),
            );
            assert_ne!(
                first_instance.unwrap().unwrap().instance_id,
                second_instance.unwrap().unwrap().instance_id
            );
            let job = backend.agent_turn(AgentTurnRequest { context: mutation("restored-turn"), branch_id: first.branch_id.clone(), input: "Use the write tool with path /home/user/workspace/remembered.txt and content equal to the exact marker from our earlier conversation. This is an absolute sandbox path. Do not use shell.".into(), profile: None, token_budget: None }).await.unwrap();
            assert!(matches!(
                backend
                    .wait_job(context.clone(), &job.job_id)
                    .await
                    .unwrap(),
                JobState::Completed(_)
            ));
            use base64::Engine;
            let file = backend
                .file_read(FileReadRequest {
                    context: context.clone(),
                    branch_id: first.branch_id,
                    path: "remembered.txt".into(),
                })
                .await
                .unwrap();
            assert_eq!(
                String::from_utf8(
                    base64::engine::general_purpose::STANDARD
                        .decode(file.content_base64)
                        .unwrap()
                )
                .unwrap()
                .trim(),
                "restored-cedar-741"
            );
            assert!(backend
                .file_read(FileReadRequest {
                    context: context.clone(),
                    branch_id: second.branch_id,
                    path: "remembered.txt".into()
                })
                .await
                .is_err());
            backend.cleanup().await.unwrap();
            println!("OpenCode nonempty history, new host credential reference and sandbox tool restore passed");
            return;
        }
        let state = backend.register_root(&source).await.unwrap();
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
            cwd: "/home/user/workspace".into(),
            turn_input: "Reply exactly: own-backend-ready".into(),
            lease_ttl_ms: 30_000,
            reclaim_wait_ms: 60_000,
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
            _ => unreachable!(),
        }
        println!("compatibility case {case}: passed");
        if !matches!(case, "renew_run_lease" | "reclaim_run") {
            backend
                .release(ReleaseRequest {
                    context: MutationContext {
                        call: context.clone(),
                        idempotency_key: "source-release".into(),
                    },
                    branch_id: source.clone(),
                })
                .await
                .unwrap();
        }
        backend.cleanup().await.unwrap();
    }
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
