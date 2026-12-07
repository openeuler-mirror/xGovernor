//! Durable snapshot intent recovery using real SQLite reopen boundaries.
//! Snapshot and archive deletion are recorded fixtures, not full content recovery.
use super::*;
use platform_contracts_agent as agent;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::{path::Path, time::Instant};

struct RecoveryClock(AtomicU64);

impl Clock for RecoveryClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct RecoveryRuntime {
    inner: CompletingRuntime,
    stops: Mutex<Vec<String>>,
    archive_deletes: Mutex<Vec<platform_contracts_agent::RuntimeStateSnapshot>>,
    fail_archive_delete: AtomicBool,
    reject_restore: AtomicBool,
    probes: AtomicU64,
    admission: Option<(&'static str, u8)>,
}

#[async_trait]
impl AgentRuntime for RecoveryRuntime {
    fn runtime_kind(&self) -> &str {
        self.admission.map_or("test", |(kind, _)| kind)
    }

    fn agent_driver(&self) -> Result<Box<dyn agent::AgentDriver + '_>, RuntimeError> {
        self.admission
            .map(|(_, fault)| Box::new(AdmissionDriver(self, fault)) as Box<dyn agent::AgentDriver>)
            .ok_or_else(|| RuntimeError::UnsupportedCapability {
                capability: "instance_admission".into(),
            })
    }

    fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
        self.inner.capabilities()
    }

    async fn verify_restore_state(
        &self,
        _runtime_id: &str,
        _state: &platform_contracts_agent::RuntimeStateSnapshot,
        _binding: &platform_contracts_agent::DeploymentBinding,
    ) -> Result<(), RuntimeError> {
        if self.reject_restore.load(Ordering::SeqCst) {
            return Err(RuntimeError::StateCorrupt {
                message: "invalid checkpoint state".into(),
            });
        }
        Ok(())
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        self.inner.start(request, context).await
    }

    async fn attach(
        &self,
        runtime_id: &str,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        if self.admission.is_some() && self.reject_restore.load(Ordering::SeqCst) {
            return Err(RuntimeError::NotFound {
                runtime_id: runtime_id.into(),
            });
        }
        self.inner.attach(runtime_id, context).await
    }

    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
        self.stops.lock().await.push(runtime_id.into());
        self.inner.stop(runtime_id).await
    }

    async fn check_alive(&self, runtime_id: &str) -> Result<bool, RuntimeError> {
        if self.admission.is_some() && self.reject_restore.load(Ordering::SeqCst) {
            return Ok(false);
        }
        self.inner.check_alive(runtime_id).await
    }

    async fn submit_turn(
        &self,
        request: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        self.inner.submit_turn(request).await
    }

    async fn answer_interaction(
        &self,
        request: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        self.inner.answer_interaction(request).await
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        self.inner.cancel(request).await
    }

    async fn export_state(&self, _id: &str) -> Result<agent::RuntimeStateSnapshot, RuntimeError> {
        if !matches!(self.admission, Some((_, 5))) {
            return Err(RuntimeError::UnsupportedCapability {
                capability: "state_export".into(),
            });
        }
        Ok(agent::RuntimeStateSnapshot {
            runtime_kind: self.runtime_kind().into(),
            schema_version: 1,
            state: serde_json::json!({"fresh":true}),
        })
    }

    async fn export_checkpoint_state(
        &self,
        _id: &str,
    ) -> Result<platform_contracts_agent::RuntimeStateSnapshot, RuntimeError> {
        let mut state = checkpoint_manager_record().runtime_state;
        if self.admission.is_some() {
            state.state = serde_json::json!({"checkpoint":true});
        }
        Ok(state)
    }

    async fn delete_checkpoint_state(
        &self,
        state: &platform_contracts_agent::RuntimeStateSnapshot,
    ) -> Result<(), RuntimeError> {
        self.archive_deletes.lock().await.push(state.clone());
        if self.fail_archive_delete.load(Ordering::SeqCst) {
            return Err(RuntimeError::WorkerUnavailable {
                message: "archive delete failed".into(),
                retryable: true,
            });
        }
        Ok(())
    }
}

struct AdmissionDriver<'a>(&'a RecoveryRuntime, u8);
struct PreparedRequest;
impl agent::PreparedAgentStart for PreparedRequest {}

#[async_trait]
impl agent::ExecutableProbe for AdmissionDriver<'_> {
    fn executable_path(&self) -> &Path {
        Path::new("/proc/self/exe")
    }

    async fn probe_executable(
        &self,
        _: Instant,
    ) -> Result<agent::ExecutableIdentity, RuntimeError> {
        if self.1 == 2 {
            return Err(runtime_rejection("installation"));
        }
        Ok(agent::ExecutableIdentity {
            version: "fixture".into(),
            build_commit: None,
        })
    }
}

fn runtime_rejection(code: &str) -> RuntimeError {
    RuntimeError::InvalidRequest {
        code: code.into(),
        message: code.into(),
    }
}

#[async_trait]
impl agent::AgentDriver for AdmissionDriver<'_> {
    fn runtime_kind(&self) -> &str {
        self.0.runtime_kind()
    }
    fn capabilities(&self) -> agent::RuntimeCapabilities {
        agent::RuntimeCapabilities {
            features: BTreeSet::new(),
            cancel_reuse: agent::CancelReuse::Unspecified,
            checkpoint: agent::CheckpointCapability::Unsupported,
        }
    }

    async fn prepare_start(
        &self,
        request: &agent::AdmissionRequest<'_>,
        _: Option<Box<dyn agent::VerifiedAgentState>>,
        _: Instant,
    ) -> Result<agent::PreparedAdmission, RuntimeError> {
        if self.1 == 1 {
            return Err(runtime_rejection("static"));
        }
        let model_probe = if self.1 == 5 {
            assert_eq!(request.purpose, agent::AdmissionPurpose::Restore);
            assert_eq!(
                request.restore_mode,
                Some(agent::RestoreMode::FilesystemOnly)
            );
            assert!(request.start.model.is_none());
            assert!(request.start.state.is_none());
            if self.runtime_kind() != "pi" {
                return Err(runtime_rejection("model_required"));
            }
            agent::ModelProbeTarget::Unconfigured
        } else {
            agent::ModelProbeTarget::Configured
        };
        Ok(agent::PreparedAdmission {
            features: self.capabilities(),
            model_probe,
            probe_key: None,
            material: Box::new(PreparedRequest),
        })
    }

    async fn probe_model(
        &self,
        _: &dyn agent::PreparedAgentStart,
        _: Instant,
    ) -> agent::ModelProbeResult {
        use agent::{ModelProbeResult::*, ProbeRejection, ProbeTransient};
        let attempt = self.0.probes.fetch_add(1, Ordering::SeqCst);
        match (self.1, attempt, self.runtime_kind()) {
            (3, _, _) | (4, 0, "xiaoo") => Rejected {
                kind: ProbeRejection::Unclassified,
                error: runtime_rejection("model"),
            },
            (4, 0, _) => Transient {
                kind: ProbeTransient::RateLimited,
                retry_after: None,
                error: runtime_rejection("rate_limited"),
            },
            _ => Verified,
        }
    }

    async fn start(
        &self,
        _: Box<dyn agent::PreparedAgentStart>,
        _: agent::DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
}

#[tokio::test]
async fn open_checks_all_driver_dispositions_before_target_provider_dispatch() {
    // xiaoO-需求-ACP提示错误分类与单次模型请求.md
    for kind in ["opencode", "pi", "xiaoo"] {
        for fault in 0..=4 {
            let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
            let runtime = Arc::new(RecoveryRuntime {
                admission: Some((kind, fault)),
                ..Default::default()
            });
            let faults = Arc::new(IntentFaults::default());
            let app_providers = intent_fault_managers(faults.clone());
            let app = recovery_application(
                records.clone(),
                runtime.clone(),
                app_providers.clone(),
                Arc::new(RecoveryClock(AtomicU64::new(100))),
            );
            let result = app
                .open(&service_ctx(), sandbox_request("admission", "e2b"))
                .await;
            let accepted = fault == 0 || fault == 4 && kind != "xiaoo";
            assert_eq!(result.is_ok(), accepted, "{kind}/{fault}: {result:?}");
            assert_eq!(faults.created.lock().await.len(), usize::from(accepted));
            assert_eq!(
                runtime.probes.load(Ordering::SeqCst),
                if fault == 4 && kind != "xiaoo" {
                    2
                } else {
                    u64::from(fault != 1 && fault != 2)
                }
            );
            assert!(records.operation_intents().await.unwrap().is_empty());
            if accepted && fault == 0 {
                let manager = &app_providers["e2b"];
                let before = manager.backend_for("admission").unwrap();
                let mut record = records.get("admission").await.unwrap().unwrap();
                record.runtime.state = serde_json::json!({"history":[]});
                records.save(record).await.unwrap();
                runtime.reject_restore.store(true, Ordering::SeqCst);
                let mut turn = plain_turn_request(None);
                turn.runtime_id = "admission".into();
                let ctx = service_ctx();
                let turn = app.submit_turn(&ctx, turn);
                if kind == "pi" {
                    let result =
                        session_core::application::with_request_deadline(Instant::now(), turn)
                            .await;
                    assert!(matches!(
                        result,
                        Err(SessionDomainError::Unavailable { message })
                            if message == "Agent instance admission timed out"
                    ));
                } else {
                    assert!(matches!(
                        turn.await,
                        Err(SessionDomainError::UnsupportedCapability { capability, .. })
                            if capability == "unsupported_capability"
                    ));
                }
                assert!(Arc::ptr_eq(
                    &before,
                    &manager.backend_for("admission").unwrap()
                ));
                assert_eq!(faults.created.lock().await.len(), 1);
                assert!(runtime.stops.lock().await.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn fresh_load_without_model_admits_only_pi() {
    for kind in ["pi", "opencode", "xiaoo"] {
        let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
        let mut checkpoint = checkpoint_manager_record();
        checkpoint.workspace.root = std::env::current_dir().unwrap().display().to_string();
        checkpoint.runtime_state.runtime_kind = kind.into();
        checkpoint.runtime_state.state = serde_json::json!({"incompatible_history":true});
        records.save_checkpoint(checkpoint).await.unwrap();
        let runtime = Arc::new(RecoveryRuntime {
            reject_restore: AtomicBool::new(true),
            admission: Some((kind, 5)),
            ..Default::default()
        });
        let app = recovery_application(
            records.clone(),
            runtime.clone(),
            snapshot_provider_managers(false),
            Arc::new(RecoveryClock(AtomicU64::new(100))),
        );
        let load = serde_json::from_value(serde_json::json!({
            "checkpoint_id": "checkpoint-1", "runtime_id": "fresh",
        }))
        .unwrap();
        let result = app
            .load_checkpoint_with_fresh_runtime(&service_ctx(), load, Some(Default::default()))
            .await;
        if kind == "pi" {
            assert!(result.is_ok(), "{result:?}");
            let fresh = records.get("fresh").await.unwrap().unwrap();
            assert_eq!(fresh.runtime.state, serde_json::json!({"fresh":true}));
        } else {
            assert!(
                matches!(result, Err(SessionDomainError::InvalidRequest { message })
                if message == "model_required")
            );
            assert!(records.get("fresh").await.unwrap().is_none());
        }
        assert_eq!(runtime.probes.load(Ordering::SeqCst), 0);
        assert!(records.operation_intents().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn fork_preflight_rejection_retires_its_unpublished_snapshot_and_attachment() {
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    let mut parent = test_record();
    parent.workspace.root = std::env::current_dir().unwrap().display().to_string();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .extend([RuntimeCapability::StateExport, RuntimeCapability::Fork]);
    records.save(parent).await.unwrap();
    let runtime = Arc::new(RecoveryRuntime {
        admission: Some(("test", 1)),
        ..Default::default()
    });
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let providers = snapshot_provider_managers_with_deletes(false, Some(deletes.clone()));
    start_test_provider(&providers, "runtime-1").await;
    let before = providers["local"].backend_for("runtime-1").unwrap();
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        providers.clone(),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );

    let request = serde_json::from_value(serde_json::json!({
        "parent_runtime_id": "runtime-1", "runtime_id": "fork-target",
    }))
    .unwrap();
    let result = app.fork(&service_ctx(), request).await;
    assert!(matches!(
        result,
        Err(SessionDomainError::UnsupportedCapability { capability, .. })
            if capability == "unsupported_capability"
    ));
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert_eq!(deletes.lock().await.len(), 1);
    assert_eq!(runtime.archive_deletes.lock().await.len(), 1);
    assert!(providers["local"].backend_for("fork-target").is_err());
    assert!(Arc::ptr_eq(
        &before,
        &providers["local"].backend_for("runtime-1").unwrap()
    ));
    assert!(runtime.stops.lock().await.is_empty());
}

fn recovery_application(
    records: Arc<SqliteSessionRepository>,
    runtime: Arc<RecoveryRuntime>,
    providers: HashMap<String, Arc<InstanceManager>>,
    clock: Arc<RecoveryClock>,
) -> SessionApplication {
    SessionApplication::new(
        runtime,
        providers,
        records,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(SnapshotTestEnvironment),
        clock,
    )
}

#[tokio::test]
async fn rejected_restore_keeps_the_original_session_and_provider() {
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    let runtime = Arc::new(RecoveryRuntime::default());
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let providers = snapshot_provider_managers_with_deletes(true, Some(deletes.clone()));
    let app = recovery_application(
        records,
        runtime.clone(),
        providers.clone(),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    let original = app
        .open(&service_ctx(), sandbox_request("original", "local"))
        .await
        .unwrap();
    let manager = &providers["local"];
    let before = manager.backend_for("original").unwrap();
    let mut checkpoint = checkpoint_manager_record().runtime_state;
    checkpoint.state = serde_json::json!({"checkpoint": "corrupt"});
    runtime.reject_restore.store(true, Ordering::SeqCst);
    let outcome = platform_execution::restore_instance(
        runtime.as_ref(),
        manager,
        platform_contracts_sandbox::BackendId("local".into()),
        service_ctx().owner_ref(),
        platform_contracts_sandbox::ProviderSnapshotId("source".into()),
        serde_json::Value::Null,
        AgentNetworkPolicy::Offline,
        RuntimeStartRequest {
            runtime_id: original.runtime_id,
            conversation_id: "original".into(),
            sender_id: "test".into(),
            workspace: platform_contracts_agent::RuntimeWorkspace {
                workspace_id: "original".into(),
                root: "/workspace".into(),
                access: platform_contracts_agent::RuntimeWorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            state: Some(checkpoint),
            model: None,
            binding: Default::default(),
            ext: Default::default(),
        },
    )
    .await;
    assert!(matches!(
        outcome,
        Err(platform_execution::RestoreInstanceError::Preflight(_))
    ));
    assert!(Arc::ptr_eq(
        &before,
        &manager.backend_for("original").unwrap()
    ));
    assert!(runtime.check_alive("original").await.unwrap());
    assert!(runtime.stops.lock().await.is_empty());
    assert!(deletes.lock().await.is_empty());
}

struct RecoveryDeployment;

impl session_core::SessionDeploymentPolicy for RecoveryDeployment {
    fn resolve_model(
        &self,
        _profile: &str,
    ) -> Result<platform_contracts_agent::ResolvedModel, SessionDomainError> {
        unreachable!("the test has no selected model")
    }

    fn binding(
        &self,
        backend: &str,
        template: Option<&str>,
        _profile: Option<&str>,
    ) -> Result<platform_contracts_agent::DeploymentBinding, SessionDomainError> {
        Ok(platform_deployment::model::deployment_binding(
            None,
            backend,
            template,
            &serde_json::json!({"endpoint":"current"}),
        ))
    }
}

#[tokio::test]
async fn foreground_retry_preserves_an_isolated_intent_without_probing() {
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    let runtime = Arc::new(RecoveryRuntime::default());
    let faults = Arc::new(IntentFaults::default());
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        intent_fault_managers(faults.clone()),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    )
    .with_deployment_policy(Arc::new(RecoveryDeployment));
    let old_binding = platform_deployment::model::deployment_binding(
        None,
        "e2b",
        None,
        &serde_json::json!({"endpoint":"retired"}),
    );
    let id = "create:isolated";
    let (isolated, inserted) = records
        .register_operation_intent(
            id,
            serde_json::json!({
                "kind":"create","provider":"e2b","runtime_kind":"test","target":"isolated",
                "binding":old_binding,"retry_count":3,"last_error":"previous deployment",
            }),
        )
        .await
        .unwrap();
    assert!(inserted);
    app.reconcile_snapshot_intents().await.unwrap();
    assert!(matches!(
        app.open(&service_ctx(), sandbox_request("isolated", "e2b"))
            .await,
        Err(SessionDomainError::Conflict { .. })
    ));
    assert_eq!(records.operation_intent(id).await.unwrap(), Some(isolated));
    assert_eq!(runtime.probes.load(Ordering::SeqCst), 0);
    assert!(faults.created.lock().await.is_empty());
}

fn checkpoint_intent(checkpoint: &CheckpointRecord) -> serde_json::Value {
    serde_json::json!({
        "kind": "checkpoint", "runtime_kind": "test", "provider": "local",
        "source": checkpoint.source_runtime_id, "checkpoint": checkpoint.checkpoint_id,
        "snapshot": checkpoint.provider_snapshot_id, "history": checkpoint.runtime_state,
    })
}

#[tokio::test]
async fn failed_delete_stays_hidden_and_retry_deadline_survives_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let checkpoint = checkpoint_manager_record();
    records.save_checkpoint(checkpoint.clone()).await.unwrap();
    let clock = Arc::new(RecoveryClock(AtomicU64::new(100)));
    let runtime = Arc::new(RecoveryRuntime::default());
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        snapshot_provider_managers_with_deletes(true, Some(deletes.clone())),
        clock.clone(),
    );
    assert!(matches!(
        app.delete_checkpoint(
            &service_ctx(),
            SessionCheckpointDeleteRequest {
                checkpoint_id: checkpoint.checkpoint_id.clone(),
                lease: Default::default(),
            }
        )
        .await,
        Err(SessionDomainError::Unavailable { .. })
    ));
    assert!(app.reconcile_snapshot_intents().await.is_err());
    let pending = records.operation_intents().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, "delete:checkpoint-1");
    assert_eq!(pending[0].1["snapshot"], checkpoint.provider_snapshot_id);
    assert_eq!(
        pending[0].1["history"],
        serde_json::to_value(&checkpoint.runtime_state).unwrap()
    );
    assert_eq!(pending[0].1["retry_count"], 1);
    let retry_at = pending[0].1["retry_at_ms"].as_u64().unwrap();
    assert!(retry_at > clock.now_ms());
    assert!(pending[0].1["last_error"].as_str().is_some());
    assert!(runtime.archive_deletes.lock().await.is_empty());
    drop(app);
    drop(records);

    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    assert_eq!(records.operation_intents().await.unwrap(), pending);
    assert!(records
        .get_checkpoint("checkpoint-1")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        records.list_checkpoints(None, 10, 0).await.unwrap().total,
        0
    );
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        snapshot_provider_managers_with_deletes(false, Some(deletes.clone())),
        clock.clone(),
    );
    assert!(matches!(
        app.load_checkpoint(
            &service_ctx(),
            SessionLoadRequest {
                checkpoint_id: checkpoint.checkpoint_id.clone(),
                runtime_id: Some("rejected-load".into()),
                conversation_id: None,
                sender_id: None,
                requested_capabilities: Default::default(),
                deployment: Default::default(),
                lease: Default::default(),
                llm: None,
            }
        )
        .await,
        Err(SessionDomainError::NotFound { .. })
    ));
    assert!(runtime.inner.started.lock().await.is_none());
    let attempts = deletes.lock().await.len();
    clock.0.store(retry_at - 1, Ordering::SeqCst);
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(
        deletes.lock().await.len(),
        attempts,
        "reopen must not bypass backoff"
    );
    assert_eq!(records.operation_intents().await.unwrap(), pending);
    clock.0.store(retry_at, Ordering::SeqCst);
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(deletes.lock().await.len(), attempts + 1);
    assert_eq!(
        *runtime.archive_deletes.lock().await,
        vec![checkpoint.runtime_state.clone()]
    );
    assert!(records.operation_intents().await.unwrap().is_empty());
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(deletes.lock().await.len(), attempts + 1);
    drop(app);
    drop(records);
    let records = SqliteSessionRepository::open(&database).unwrap();
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert!(records
        .get_checkpoint("checkpoint-1")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn published_checkpoint_is_preserved_when_recovering_a_stale_publication_intent() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let checkpoint = checkpoint_manager_record();
    {
        let records = SqliteSessionRepository::open(&database).unwrap();
        records.save_checkpoint(checkpoint.clone()).await.unwrap();
        // Simulate interruption after publication but before intent retirement.
        records
            .register_operation_intent(&checkpoint.checkpoint_id, checkpoint_intent(&checkpoint))
            .await
            .unwrap();
    }
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let runtime = Arc::new(RecoveryRuntime::default());
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        snapshot_provider_managers_with_deletes(true, Some(deletes.clone())),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(
        records.get_checkpoint("checkpoint-1").await.unwrap(),
        Some(checkpoint.clone())
    );
    assert_eq!(
        records.list_checkpoints(None, 10, 0).await.unwrap().total,
        1
    );
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert!(deletes.lock().await.is_empty());
    assert!(runtime.archive_deletes.lock().await.is_empty());
    assert!(runtime.stops.lock().await.is_empty());
    drop(app);
    drop(records);
    assert_eq!(
        SqliteSessionRepository::open(&database)
            .unwrap()
            .get_checkpoint("checkpoint-1")
            .await
            .unwrap(),
        Some(checkpoint)
    );
}

#[tokio::test]
async fn abandoned_checkpoint_cleanup_preserves_published_sibling_and_source() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let source = test_record();
    let sibling = checkpoint_manager_record();
    let mut abandoned = sibling.clone();
    abandoned.checkpoint_id = "checkpoint-abandoned".into();
    abandoned.provider_snapshot_id = "snapshot-abandoned".into();
    abandoned.runtime_state.state = serde_json::json!({"archive": "abandoned"});
    {
        let records = SqliteSessionRepository::open(&database).unwrap();
        records.save(source.clone()).await.unwrap();
        records.save_checkpoint(sibling.clone()).await.unwrap();
        // Simulate interruption after external capture but before publication.
        records
            .register_operation_intent(&abandoned.checkpoint_id, checkpoint_intent(&abandoned))
            .await
            .unwrap();
    }
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let runtime = Arc::new(RecoveryRuntime::default());
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let providers = snapshot_provider_managers_with_deletes(false, Some(deletes.clone()));
    start_test_provider(&providers, "runtime-1").await;
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        providers.clone(),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(*deletes.lock().await, vec!["snapshot-abandoned"]);
    assert_eq!(
        *runtime.archive_deletes.lock().await,
        vec![abandoned.runtime_state]
    );
    assert!(runtime.stops.lock().await.is_empty());
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert_eq!(records.get("runtime-1").await.unwrap(), Some(source));
    assert_eq!(
        records.get_checkpoint("checkpoint-1").await.unwrap(),
        Some(sibling)
    );
    assert_eq!(
        providers["local"]
            .inspect_instance("runtime-1")
            .await
            .unwrap()
            .state,
        platform_contracts_sandbox::ProviderLifecycleState::Active
    );
}

#[tokio::test]
async fn load_recovery_reclaims_only_the_unpublished_target() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let checkpoint = checkpoint_manager_record();
    let source = test_record();
    let mut sibling = source.clone();
    sibling.runtime_id = "sibling".into();
    {
        let records = SqliteSessionRepository::open(&database).unwrap();
        records.save(source.clone()).await.unwrap();
        records.save(sibling.clone()).await.unwrap();
        records.save_checkpoint(checkpoint.clone()).await.unwrap();
        for target in ["abandoned", "sibling"] {
            records
                .register_operation_intent(
                    &format!("load:{target}"),
                    serde_json::json!({
                        "kind": "load", "provider": "local", "runtime_kind": "test",
                        "target": target, "provider_dispatched": true, "checkpoint": checkpoint.checkpoint_id,
                        "snapshot": checkpoint.provider_snapshot_id,
                    }),
                )
                .await
                .unwrap();
        }
    }
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let runtime = Arc::new(RecoveryRuntime::default());
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let providers = snapshot_provider_managers_with_deletes(true, Some(deletes.clone()));
    start_test_provider(&providers, "runtime-1").await;
    for target in ["sibling", "abandoned"] {
        let key = format!("load:{target}");
        let intent = records.operation_intent(&key).await.unwrap().unwrap();
        let request = format!("{key}:{}", intent["generation"].as_str().unwrap());
        providers["local"]
            .start_instance(
                target.into(),
                platform_contracts_sandbox::BackendId("local".into()),
                "test".into(),
                serde_json::json!({
                    "workspace_root": std::env::current_dir().unwrap(),
                    "xgovernor_operation_request": request,
                }),
            )
            .await
            .unwrap();
    }
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        providers.clone(),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(*runtime.stops.lock().await, vec!["abandoned"]);
    assert!(providers["local"]
        .inspect_instance("abandoned")
        .await
        .is_err());
    for id in ["runtime-1", "sibling"] {
        assert_eq!(
            providers["local"].inspect_instance(id).await.unwrap().state,
            platform_contracts_sandbox::ProviderLifecycleState::Active
        );
    }
    assert_eq!(records.get("runtime-1").await.unwrap(), Some(source));
    assert_eq!(records.get("sibling").await.unwrap(), Some(sibling));
    assert_eq!(
        records.get_checkpoint("checkpoint-1").await.unwrap(),
        Some(checkpoint)
    );
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert!(deletes.lock().await.is_empty());
    assert!(runtime.archive_deletes.lock().await.is_empty());
    app.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(*runtime.stops.lock().await, vec!["abandoned"]);
}

#[tokio::test]
async fn archive_cleanup_failure_remains_durable_after_provider_delete_succeeds() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let checkpoint = checkpoint_manager_record();
    records.save_checkpoint(checkpoint.clone()).await.unwrap();
    let runtime = Arc::new(RecoveryRuntime::default());
    runtime.fail_archive_delete.store(true, Ordering::SeqCst);
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let clock = Arc::new(RecoveryClock(AtomicU64::new(100)));
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        snapshot_provider_managers_with_deletes(false, Some(deletes.clone())),
        clock.clone(),
    );
    assert!(app
        .delete_checkpoint(
            &service_ctx(),
            SessionCheckpointDeleteRequest {
                checkpoint_id: checkpoint.checkpoint_id.clone(),
                lease: Default::default(),
            }
        )
        .await
        .is_err());
    let pending = records.operation_intents().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(*deletes.lock().await, vec!["snapshot-1"]);
    assert_eq!(
        *runtime.archive_deletes.lock().await,
        vec![checkpoint.runtime_state.clone()]
    );
    drop(app);
    drop(records);
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    assert_eq!(records.operation_intents().await.unwrap(), pending);
    assert!(records
        .get_checkpoint("checkpoint-1")
        .await
        .unwrap()
        .is_none());
    runtime.fail_archive_delete.store(false, Ordering::SeqCst);
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        snapshot_provider_managers_with_deletes(false, Some(deletes.clone())),
        clock,
    );
    app.reconcile_snapshot_intents().await.unwrap();
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert!(records
        .get_checkpoint("checkpoint-1")
        .await
        .unwrap()
        .is_none());
    assert_eq!(*deletes.lock().await, vec!["snapshot-1", "snapshot-1"]);
    assert_eq!(
        *runtime.archive_deletes.lock().await,
        vec![checkpoint.runtime_state.clone(), checkpoint.runtime_state]
    );
}

#[tokio::test]
async fn failed_recovery_retains_its_intent_without_blocking_an_independent_publication() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let published = checkpoint_manager_record();
    let mut abandoned = published.clone();
    abandoned.checkpoint_id = "checkpoint-0-abandoned".into();
    abandoned.provider_snapshot_id = "snapshot-abandoned".into();
    {
        let records = SqliteSessionRepository::open(&database).unwrap();
        records.save_checkpoint(published.clone()).await.unwrap();
        for checkpoint in [&abandoned, &published] {
            records
                .register_operation_intent(&checkpoint.checkpoint_id, checkpoint_intent(checkpoint))
                .await
                .unwrap();
        }
    }
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let runtime = Arc::new(RecoveryRuntime::default());
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        snapshot_provider_managers_with_deletes(true, Some(deletes.clone())),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    assert!(app.reconcile_snapshot_intents().await.is_err());
    assert_eq!(*deletes.lock().await, vec!["snapshot-abandoned"]);
    let pending = records.operation_intents().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, abandoned.checkpoint_id);
    assert_eq!(pending[0].1["retry_count"], 1);
    assert_eq!(
        records.get_checkpoint("checkpoint-1").await.unwrap(),
        Some(published.clone())
    );
    assert!(runtime.archive_deletes.lock().await.is_empty());
    drop(app);
    drop(records);
    let records = SqliteSessionRepository::open(&database).unwrap();
    assert_eq!(records.operation_intents().await.unwrap(), pending);
    assert_eq!(
        records.get_checkpoint("checkpoint-1").await.unwrap(),
        Some(published)
    );
}

struct FencedAttach(
    Arc<platform_sandbox::local::LocalProvider>,
    Arc<IntentFaults>,
);

#[async_trait]
impl platform_sandbox::OperationAttach for FencedAttach {
    async fn attach(
        &self,
        instance: &platform_contracts_sandbox::ProviderInstance,
    ) -> Result<
        Arc<dyn platform_contracts_operation::OperationBackend>,
        platform_contracts_sandbox::ProviderControlError,
    > {
        let inner = self.0.attach(instance).await?;
        Ok(Arc::new(FencedBackend(inner, self.1.clone())))
    }
}

struct FencedBackend(
    Arc<dyn platform_contracts_operation::OperationBackend>,
    Arc<IntentFaults>,
);

#[async_trait]
impl platform_contracts_operation::OperationBackend for FencedBackend {
    fn backend_id(&self) -> &str {
        "e2b"
    }
    fn capabilities(&self) -> platform_contracts_operation::OperationBackendCapabilities {
        self.0.capabilities()
    }
    fn paths(&self) -> &dyn platform_contracts_operation::capability::OperationPathResolver {
        self.0.paths()
    }
    fn files(&self) -> &dyn platform_contracts_operation::capability::OperationFileSystem {
        self.0.files()
    }
    fn search(&self) -> &dyn platform_contracts_operation::capability::OperationSearch {
        self.0.search()
    }
    fn exec(&self) -> &dyn platform_contracts_operation::capability::OperationExec {
        if self.1.held_exec.is_some() {
            self
        } else {
            self.0.exec()
        }
    }
    fn export(&self) -> &dyn platform_contracts_operation::capability::OperationExport {
        self.0.export()
    }
    fn execution_control(
        &self,
    ) -> Option<&dyn platform_contracts_operation::OperationExecutionControl> {
        Some(self)
    }
    async fn shutdown(&self) -> Result<(), platform_contracts_operation::OperationError> {
        self.0.shutdown().await
    }
}

#[async_trait]
impl platform_contracts_operation::capability::OperationExec for FencedBackend {
    async fn exec(
        &self,
        _: platform_contracts_operation::capability::exec::ExecRequest,
    ) -> Result<
        platform_contracts_operation::capability::exec::ExecResult,
        platform_contracts_operation::OperationError,
    > {
        let (started, receipt) = self.1.held_exec.as_ref().unwrap();
        started.notify_one();
        receipt.notified().await;
        Ok(platform_contracts_operation::capability::exec::ExecResult {
            exit_code: Some(0),
            stdout: Vec::new(),
            stderr: Vec::new(),
            timed_out: false,
        })
    }
}

#[async_trait]
impl platform_contracts_operation::OperationExecutionControl for FencedBackend {
    async fn begin_turn(
        &self,
        _id: &str,
    ) -> Result<(), platform_contracts_operation::OperationError> {
        Ok(())
    }
    fn block_turn(&self, _id: &str) -> Result<(), platform_contracts_operation::OperationError> {
        assert!(!self.1.checkpoint_fenced.swap(true, Ordering::SeqCst));
        Ok(())
    }
    async fn finish_turn(
        &self,
        _id: &str,
    ) -> Result<(), platform_contracts_operation::OperationError> {
        assert!(self.1.checkpoint_fenced.swap(false, Ordering::SeqCst));
        Ok(())
    }
    async fn cancel_turn(
        &self,
        _id: &str,
    ) -> Result<(), platform_contracts_operation::OperationError> {
        unreachable!("snapshot fences finish without cancellation")
    }
}

fn intent_fault_managers(faults: Arc<IntentFaults>) -> HashMap<String, Arc<InstanceManager>> {
    let local = Arc::new(platform_sandbox::local::LocalProvider::new());
    let lifecycle = Arc::new(SnapshotLifecycle {
        local: local.clone(),
        faults: Some(faults.clone()),
        fail_snapshot_delete: false,
        snapshot_deletes: None,
    });
    HashMap::from([(
        "e2b".into(),
        Arc::new(InstanceManager::new(
            lifecycle,
            Arc::new(FencedAttach(local, faults)),
            Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            platform_contracts_sandbox::ProviderKind("e2b".into()),
            platform_sandbox::quota::InstanceManagerConfig::new(10),
        )),
    )])
}

#[tokio::test]
async fn e2b_start_uses_inline_options_without_storing_or_returning_secrets() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let faults = Arc::new(IntentFaults::default());
    let app = recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        intent_fault_managers(faults.clone()),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    let mut request = sandbox_request("e2b-private", "e2b");
    let options = serde_json::json!({
        "api_key": "synthetic-inline-key",
        "api_key_env": "TEST_E2B_KEY_REFERENCE",
        "envVars": {"TOKEN": "synthetic-env-secret"},
        "mcp": {"nested": {"api_key": "synthetic-nested-secret"}},
        "network": {"allowPublicTraffic": false},
        "apiBase": "https://synthetic-url-secret@e2b.invalid",
        "templateID": "test-template",
        "timeout_secs": 90
    });
    request.deployment.options = serde_json::json!({"provider_options": options});
    let response = app.open(&service_ctx(), request.clone()).await.unwrap();

    let create_options = faults.create_options.lock().await.clone().unwrap();
    for key in [
        "api_key",
        "api_key_env",
        "envVars",
        "mcp",
        "network",
        "apiBase",
        "templateID",
        "timeout_secs",
    ] {
        assert_eq!(create_options[key], options[key]);
    }
    let expected_public = serde_json::json!({"templateID":"test-template","timeout_secs":90});
    assert_eq!(
        response.isolation.metadata["provider_options"],
        expected_public
    );

    let db = rusqlite::Connection::open(&database).unwrap();
    let isolation_json = || {
        db.query_row("SELECT isolation_json FROM sessions", [], |row| {
            row.get::<_, String>(0)
        })
        .unwrap()
    };
    let durable = isolation_json();
    for secret in [
        "synthetic-inline-key",
        "synthetic-env-secret",
        "synthetic-nested-secret",
        "synthetic-url-secret",
    ] {
        assert!(!durable.contains(secret));
        assert!(!serde_json::to_string(&response).unwrap().contains(secret));
    }
    let mut legacy: serde_json::Value = serde_json::from_str(&durable).unwrap();
    assert_eq!(
        legacy["metadata"]["provider_options"]["api_key_env"],
        "TEST_E2B_KEY_REFERENCE"
    );

    let record = records.get("e2b-private").await.unwrap().unwrap();
    let mut checkpoint = checkpoint_manager_record();
    checkpoint.isolation = record.isolation;
    let checkpoint_id = checkpoint.checkpoint_id.clone();
    records.save_checkpoint(checkpoint).await.unwrap();
    let load: SessionLoadRequest = serde_json::from_value(serde_json::json!({
        "checkpoint_id": checkpoint_id,
        "deployment": {"options": {"provider_options": {"api_key_env": "TEST_E2B_KEY_REFERENCE"}}}
    }))
    .unwrap();
    let error = app.load_checkpoint(&service_ctx(), load).await.unwrap_err();
    assert!(
        matches!(error, SessionDomainError::InvalidRequest { message } if message.contains("network"))
    );

    // Simulate a database created by a release that stored the entire request.
    legacy["metadata"]["provider_options"] = options;
    db.execute(
        "UPDATE sessions SET isolation_json = ?1",
        [legacy.to_string()],
    )
    .unwrap();
    let reopened = app.open(&service_ctx(), request).await.unwrap();
    assert_eq!(
        reopened.isolation.metadata["provider_options"],
        expected_public
    );
    records
        .save(records.get("e2b-private").await.unwrap().unwrap())
        .await
        .unwrap();
    assert_eq!(isolation_json(), durable);
}

#[tokio::test]
async fn lost_create_response_retains_intent_until_correlated_cleanup_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let faults = Arc::new(IntentFaults::default());
    faults.lose_create.store(true, Ordering::SeqCst);
    let providers = intent_fault_managers(faults.clone());
    let clock = Arc::new(RecoveryClock(AtomicU64::new(100)));
    let app = recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        providers.clone(),
        clock.clone(),
    );
    let request = sandbox_request("lost-create", "e2b");
    assert!(app.open(&service_ctx(), request).await.is_err());
    assert!(records.get("lost-create").await.unwrap().is_none());
    let pending = records.operation_intents().await.unwrap();
    assert_eq!(pending[0].0, "create:lost-create");
    let created = faults.created.lock().await[0].clone();
    assert_eq!(
        created.metadata["platform_metadata"]["xgovernor_create_request"],
        format!(
            "create:lost-create:{}",
            pending[0].1["generation"].as_str().unwrap()
        )
    );
    drop(app);
    drop(records);
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let app = recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        providers,
        clock.clone(),
    );
    faults.fail_query.store(true, Ordering::SeqCst);
    assert!(app.reconcile_snapshot_intents().await.is_err());
    assert_eq!(records.operation_intents().await.unwrap().len(), 1);
    faults.fail_query.store(false, Ordering::SeqCst);
    clock.0.store(10_000, Ordering::SeqCst);
    app.reconcile_snapshot_intents().await.unwrap();
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert!(
        faults.created.lock().await.is_empty(),
        "the correlated instance must be deleted"
    );
}

#[tokio::test]
async fn foreground_query_failure_resets_e2b_absence_observations_and_backs_off() {
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    let faults = Arc::new(IntentFaults::default());
    faults.lose_create.store(true, Ordering::SeqCst);
    let clock = Arc::new(RecoveryClock(AtomicU64::new(100)));
    let app = recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        intent_fault_managers(faults.clone()),
        clock.clone(),
    );
    let target = "unknown-create";
    let key = format!("create:{target}");
    let request = sandbox_request(target, "e2b");
    assert!(app.open(&service_ctx(), request.clone()).await.is_err());
    assert_eq!(faults.created.lock().await.len(), 1);
    faults.created.lock().await.clear();

    for now in [100, 3_600_100, 3_630_100] {
        clock.0.store(now, Ordering::SeqCst);
        assert!(app.reconcile_snapshot_intents().await.is_err());
    }
    let observed = records.operation_intent(&key).await.unwrap().unwrap();
    assert_eq!(observed["instance_absence"]["absent_observations"], 2);
    faults.fail_query.store(true, Ordering::SeqCst);
    clock.0.store(3_660_100, Ordering::SeqCst);
    let error = app.open(&service_ctx(), request.clone()).await.unwrap_err();
    assert!(error.to_string().contains("query failed"), "{error}");
    let failed = records.operation_intent(&key).await.unwrap().unwrap();
    assert_eq!(failed["generation"], observed["generation"]);
    assert!(failed["instance_absence"].is_null());
    assert_eq!(
        failed["retry_count"].as_u64(),
        observed["retry_count"].as_u64().map(|count| count + 1),
    );
    assert!(failed["retry_at_ms"].as_u64().unwrap() > 3_660_100);
    assert!(failed["last_error"]
        .as_str()
        .unwrap()
        .contains("query failed"));

    faults.fail_query.store(false, Ordering::SeqCst);
    assert!(app.open(&service_ctx(), request).await.is_err());
    assert_eq!(records.operation_intent(&key).await.unwrap(), Some(failed));
    clock.0.store(3_690_100, Ordering::SeqCst);
    assert!(app.reconcile_snapshot_intents().await.is_err());
    let pending = records.operation_intent(&key).await.unwrap().unwrap();
    assert_eq!(pending["generation"], observed["generation"]);
    assert!(pending["instance_absence"]["absent_observations"].is_null());
    assert!(records.get(target).await.unwrap().is_none());
}

#[tokio::test]
async fn rejected_checkpoint_retires_intent_and_unknown_queries_do_not_block_foreground() {
    let directory = tempfile::tempdir().unwrap();
    let records =
        Arc::new(SqliteSessionRepository::open(&directory.path().join("sessions.db")).unwrap());
    let faults = Arc::new(IntentFaults::default());
    let providers = intent_fault_managers(faults.clone());
    let clock = Arc::new(RecoveryClock(AtomicU64::new(100)));
    let app = Arc::new(recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        providers.clone(),
        clock.clone(),
    ));
    let mut record = test_record();
    record.isolation.metadata = serde_json::json!({"backend_id":"e2b"});
    record.capabilities.runtime.extend([
        RuntimeCapability::StateExport,
        RuntimeCapability::Checkpoint,
    ]);
    record
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    providers["e2b"]
        .start_instance(
            record.runtime_id.clone(),
            platform_contracts_sandbox::BackendId("e2b".into()),
            "test".into(),
            serde_json::json!({"workspace_root":directory.path()}),
        )
        .await
        .unwrap();
    records.save(record.clone()).await.unwrap();
    faults.reject_checkpoint.store(true, Ordering::SeqCst);
    assert!(app
        .checkpoint(
            &service_ctx(),
            SessionCheckpointRequest {
                runtime_id: record.runtime_id.clone(),
                name: None,
                requested_scope: None,
                lease: Default::default()
            }
        )
        .await
        .is_err());
    assert!(records.operation_intents().await.unwrap().is_empty());
    records.register_operation_intent("unknown", serde_json::json!({"kind":"checkpoint","provider":"e2b","runtime_kind":"test","snapshot_request_id":"unknown","created_at_ms":100})).await.unwrap();
    faults.block_query.store(true, Ordering::SeqCst);
    let task = tokio::spawn({
        let app = app.clone();
        async move { app.reconcile_snapshot_intents().await }
    });
    faults.query_started.notified().await;
    faults.reject_checkpoint.store(false, Ordering::SeqCst);
    let foreground = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        app.checkpoint(
            &service_ctx(),
            SessionCheckpointRequest {
                runtime_id: record.runtime_id,
                name: None,
                requested_scope: None,
                lease: Default::default(),
            },
        ),
    )
    .await;
    assert!(
        foreground.unwrap().is_ok(),
        "platform reconciliation must not hold the snapshot lock"
    );
    faults.query_release.notify_one();
    assert!(task.await.unwrap().is_err());
    assert_eq!(records.operation_intents().await.unwrap().len(), 1);
    faults.block_query.store(false, Ordering::SeqCst);
    for now in [3_600_100, 3_630_100, 3_660_100] {
        clock.0.store(now, Ordering::SeqCst);
        let _ = app.reconcile_snapshot_intents().await;
    }
    assert!(records.operation_intents().await.unwrap().is_empty());
}

#[tokio::test]
async fn restore_cleanup_recovers_deleted_ledger_identity_without_guessing_absence() {
    verify_e2b_cleanup(false, false).await;
}

#[tokio::test]
async fn displaced_e2b_restore_reclaims_only_the_correlated_paused_instance() {
    verify_e2b_cleanup(true, false).await;
}

#[tokio::test]
async fn uncommitted_e2b_observation_invalidates_old_absence_after_reopen() {
    verify_e2b_cleanup(true, true).await;
}

async fn verify_e2b_cleanup(displaced: bool, lost_delete: bool) {
    use platform_sandbox::ProviderInstanceLedger;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let faults = Arc::new(IntentFaults::default());
    let local = Arc::new(platform_sandbox::local::LocalProvider::new());
    let mut instance = platform_contracts_sandbox::ProviderLifecycle::create(
        local.as_ref(),
        platform_contracts_sandbox::ProviderCreateRequest {
            backend_id: platform_contracts_sandbox::BackendId("e2b".into()),
            owner_ref: "test".into(),
            reason: platform_contracts_sandbox::ProviderLifecycleReason::Acquire,
            resource_limits: Default::default(),
            provider_options: serde_json::json!({"workspace_root":directory.path()}),
            correlation: serde_json::Value::Null,
        },
    )
    .await
    .unwrap();
    instance.provider = platform_contracts_sandbox::ProviderKind("e2b".into());
    let replacement;
    {
        let records = SqliteSessionRepository::open(&database).unwrap();
        let (body, _) = records
            .register_operation_intent(
                "load:lost-restore",
                serde_json::json!({
                    "kind":"load","runtime_kind":"test","provider":"e2b","target":"lost-restore",
                    "provider_dispatched":true,"created_at_ms":100
                }),
            )
            .await
            .unwrap();
        let request = format!("load:lost-restore:{}", body["generation"].as_str().unwrap());
        instance.metadata[platform_sandbox::ledger::INSTANCE_GENERATION] =
            serde_json::json!(request);
        instance.metadata["platform_metadata"]["xgovernor_load_request"] =
            serde_json::json!(request);
        let ledger = platform_sandbox::SqliteProviderInstanceLedger::open(&database).unwrap();
        ledger
            .record_created("lost-restore", "test", &instance)
            .await
            .unwrap();
        ledger
            .record_deleted("lost-restore", &instance)
            .await
            .unwrap();
        if displaced {
            instance.state = platform_contracts_sandbox::ProviderLifecycleState::Paused;
            let mut current = instance.clone();
            current.instance_id.0 = "current-e2b".into();
            current.state = platform_contracts_sandbox::ProviderLifecycleState::Active;
            current.metadata = serde_json::json!({"xgovernor_instance_generation":"current"});
            ledger
                .reserve_capacity(
                    &current.provider,
                    "lost-restore",
                    "test",
                    10,
                    Some("current"),
                )
                .await
                .unwrap();
            ledger
                .record_created("lost-restore", "test", &current)
                .await
                .unwrap();
            faults.created.lock().await.push(current.clone());
            replacement = Some(current);
        } else {
            replacement = None;
        }
        faults.created.lock().await.push(instance.clone());
    }
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let manager = Arc::new(InstanceManager::new(
        Arc::new(SnapshotLifecycle {
            local: local.clone(),
            faults: Some(faults.clone()),
            fail_snapshot_delete: false,
            snapshot_deletes: None,
        }),
        local,
        Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open(&database).unwrap()),
        platform_contracts_sandbox::ProviderKind("e2b".into()),
        platform_sandbox::quota::InstanceManagerConfig::new(10),
    ));
    let clock = Arc::new(RecoveryClock(AtomicU64::new(100)));
    let providers = HashMap::from([("e2b".into(), manager)]);
    let app = Arc::new(recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        providers.clone(),
        clock.clone(),
    ));
    faults.fail_query.store(!displaced, Ordering::SeqCst);
    if lost_delete {
        faults
            .created
            .lock()
            .await
            .retain(|candidate| candidate.instance_id != instance.instance_id);
        for now in [100, 3_600_100, 3_630_100] {
            clock.0.store(now, Ordering::SeqCst);
            assert!(app.reconcile_snapshot_intents().await.is_err());
        }
        let before = records
            .operation_intent("load:lost-restore")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before["instance_absence"]["absent_observations"], 2);

        faults.created.lock().await.push(instance.clone());
        faults.pause_inventory_result.store(true, Ordering::SeqCst);
        clock.0.store(3_660_100, Ordering::SeqCst);
        let reconciling = tokio::spawn(async move { app.reconcile_snapshot_intents().await });
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            faults.inventory_result.notified(),
        )
        .await
        .unwrap();
        reconciling.abort();
        assert!(reconciling.await.unwrap_err().is_cancelled());
        drop(records);

        faults
            .created
            .lock()
            .await
            .retain(|candidate| candidate.instance_id != instance.instance_id);
        faults.pause_inventory_result.store(false, Ordering::SeqCst);
        let reopened = Arc::new(SqliteSessionRepository::open(&database).unwrap());
        let app = recovery_application(
            reopened.clone(),
            Arc::new(RecoveryRuntime::default()),
            providers,
            clock.clone(),
        );
        let pending = reopened
            .operation_intent("load:lost-restore")
            .await
            .unwrap()
            .unwrap();
        assert!(pending["resolved_load_instance"].is_null());
        assert_eq!(pending["instance_absence"]["absent_observations"], 2);
        assert_eq!(pending["provider_step"]["kind"], "observe-instance");
        assert_eq!(
            pending["provider_step"]["sequence"],
            pending["provider_step_sequence"]
        );
        for now in [3_690_100, 7_290_100, 7_320_100] {
            clock.0.store(now, Ordering::SeqCst);
            assert!(app.reconcile_snapshot_intents().await.is_err());
            let pending = reopened
                .operation_intent("load:lost-restore")
                .await
                .unwrap()
                .unwrap();
            assert!(pending["provider_step"].is_null());
            if now == 3_690_100 {
                assert!(pending["instance_absence"]["absent_observations"].is_null());
            }
        }
        clock.0.store(7_350_100, Ordering::SeqCst);
        app.reconcile_snapshot_intents().await.unwrap();
        assert!(reopened.operation_intents().await.unwrap().is_empty());
        assert_eq!(
            *faults.created.lock().await,
            replacement.into_iter().collect::<Vec<_>>()
        );
        return;
    }
    faults.fail_instance_delete.store(true, Ordering::SeqCst);
    assert!(app.reconcile_snapshot_intents().await.is_err());
    let pending = records.operation_intents().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].1["resolved_load_instance"]["instance_id"],
        instance.instance_id.0
    );
    faults.fail_instance_delete.store(false, Ordering::SeqCst);
    clock.0.store(10_000, Ordering::SeqCst);
    app.reconcile_snapshot_intents().await.unwrap();
    assert!(records.operation_intents().await.unwrap().is_empty());
    assert_eq!(
        *faults.created.lock().await,
        replacement.into_iter().collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn legacy_intent_is_quarantined_before_using_a_replacement_reservation() {
    use platform_contracts_sandbox::{ProviderInstance, ProviderKind};
    use platform_sandbox::{ProviderInstanceLedger, SqliteProviderInstanceLedger};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sessions.db");
    let ledger = Arc::new(SqliteProviderInstanceLedger::open(&path).unwrap());
    let records = Arc::new(SqliteSessionRepository::open(&path).unwrap());
    let kind = ProviderKind("e2b".into());
    let old: ProviderInstance = serde_json::from_value(serde_json::json!({
        "backend_id":"e2b","provider":"e2b","instance_id":"old","state":"active",
        "created_at_ms":1,"updated_at_ms":1,"metadata":{"xgovernor_instance_generation":"old"}
    }))
    .unwrap();
    ledger.record_created("reused", "test", &old).await.unwrap();
    ledger.record_deleted("reused", &old).await.unwrap();
    ledger
        .reserve_capacity(&kind, "reused", "test", 1, Some("current"))
        .await
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO snapshot_operations VALUES('load:reused',?1)",
            [serde_json::json!({
                "kind":"load","runtime_kind":"test","provider":"e2b","target":"reused",
                "resolved_load_instance":old
            })
            .to_string()],
        )
        .unwrap();
    let local = Arc::new(platform_sandbox::local::LocalProvider::new());
    let manager = Arc::new(InstanceManager::new(
        local.clone(),
        local,
        ledger.clone(),
        kind,
        platform_sandbox::quota::InstanceManagerConfig::new(1),
    ));
    let runtime = Arc::new(RecoveryRuntime::default());
    let app = recovery_application(
        records.clone(),
        runtime.clone(),
        HashMap::from([("e2b".into(), manager)]),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    app.quarantine_legacy_snapshot_intents().await.unwrap();
    app.reconcile_snapshot_intents().await.unwrap();
    let body = records
        .operation_intent("load:reused")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body["quarantined"], "missing_generation");
    assert_eq!(
        ledger
            .capacity_reservation("reused")
            .await
            .unwrap()
            .unwrap()
            .generation
            .as_deref(),
        Some("current")
    );
    assert!(runtime.stops.lock().await.is_empty());
}

#[tokio::test]
async fn corrupt_intents_leave_their_reservation_and_allow_independent_reconciliation() {
    use platform_contracts_sandbox::ProviderKind;
    use platform_sandbox::{ProviderInstanceLedger, SqliteProviderInstanceLedger};

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("sessions.db");
    let records = Arc::new(SqliteSessionRepository::open(&database).unwrap());
    let ledger = SqliteProviderInstanceLedger::open(&database).unwrap();
    ledger
        .reserve_capacity(
            &ProviderKind("local".into()),
            "bad",
            "owner",
            2,
            Some("reserved"),
        )
        .await
        .unwrap();
    let raw = rusqlite::Connection::open(&database).unwrap();
    raw.execute("INSERT INTO snapshot_operations VALUES ('create:bad',?1),('create:broken','{')",
        [r#"{"kind":"create","target":"bad","provider":"local","runtime_kind":"test","generation":123}"#],
    ).unwrap();
    records
        .register_operation_intent(
            "create:healthy",
            serde_json::json!({
                "kind":"create", "target":"healthy","provider":"local","runtime_kind":"test",
            }),
        )
        .await
        .unwrap();

    let app = recovery_application(
        records.clone(),
        Arc::new(RecoveryRuntime::default()),
        snapshot_provider_managers_with_deletes(false, None),
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    app.quarantine_legacy_snapshot_intents().await.unwrap();
    app.reconcile_snapshot_intents().await.unwrap();
    assert!(records
        .operation_intent("create:healthy")
        .await
        .unwrap()
        .is_none());
    let isolated = records
        .operation_intent("create:bad")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(isolated["generation"], 123);
    assert_eq!(isolated["quarantined"], "invalid_intent");
    assert!(records.operation_intent("create:broken").await.is_err());
    assert!(records
        .register_operation_intent("load:broken", serde_json::json!({"target":"broken"}))
        .await
        .is_err());
    assert_eq!(
        ledger
            .capacity_reservation("bad")
            .await
            .unwrap()
            .unwrap()
            .generation
            .as_deref(),
        Some("reserved")
    );
}

#[tokio::test(start_paused = true)]
async fn disconnected_exec_owns_session_until_late_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let records = Arc::new(SqliteSessionRepository::open_in_memory().unwrap());
    let faults = Arc::new(IntentFaults {
        held_exec: Some(Default::default()),
        ..Default::default()
    });
    let providers = intent_fault_managers(faults.clone());
    let mut record = test_record();
    record.isolation.metadata = serde_json::json!({"backend_id":"e2b"});
    record
        .capabilities
        .sandbox
        .extend([SandboxCapability::Exec, SandboxCapability::FileWrite]);
    providers["e2b"]
        .start_instance(
            record.runtime_id.clone(),
            platform_contracts_sandbox::BackendId("e2b".into()),
            "test".into(),
            serde_json::json!({"workspace_root":directory.path()}),
        )
        .await
        .unwrap();
    records.save(record.clone()).await.unwrap();
    let app = recovery_application(
        records,
        Arc::new(RecoveryRuntime::default()),
        providers,
        Arc::new(RecoveryClock(AtomicU64::new(100))),
    );
    let ctx = service_ctx();
    let mut running = Box::pin(app.exec(
        &ctx,
        SessionExecRequest {
            runtime_id: record.runtime_id.clone(),
            command: vec!["tool".into()],
            cwd: Some(".".into()),
            env: Default::default(),
            timeout_ms: None,
            lease: Default::default(),
        },
    ));
    let (started, receipt) = faults.held_exec.as_ref().unwrap();
    tokio::select! {
        _ = started.notified() => {},
        result = &mut running => panic!("exec returned before receipt: {result:?}"),
    }
    drop(running);
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    assert!(faults.checkpoint_fenced.load(Ordering::SeqCst));
    let write = SessionFileWriteRequest {
        runtime_id: record.runtime_id,
        path: "after".into(),
        content_base64: "eA==".into(),
        create_parents: false,
        lease: Default::default(),
    };
    assert!(matches!(
        app.write_file(&ctx, write.clone()).await,
        Err(SessionDomainError::Conflict { .. })
    ));
    assert!(!directory.path().join("after").exists());
    receipt.notify_one();
    tokio::task::yield_now().await;
    app.write_file(&ctx, write).await.unwrap();
    assert_eq!(std::fs::read(directory.path().join("after")).unwrap(), b"x");
}
