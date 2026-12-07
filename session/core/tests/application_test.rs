use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use ::session_contract::*;
use async_trait::async_trait;
use platform_contracts_agent::{
    AgentNetworkPolicy, AgentRuntime, RuntimeCancelRequest, RuntimeError, RuntimeEvent,
    RuntimeEventReceiver, RuntimeExecutionContext,
    RuntimeInteractionRequest as RuntimeInteractionInput, RuntimeStartRequest, RuntimeTurnOutcome,
    RuntimeTurnRequest as RuntimeTurnInput, RuntimeUsage,
};
use platform_sandbox::quota::InstanceManager;
use session_core::*;
use tokio::sync::{mpsc, Mutex};

use platform_sandbox;

#[derive(Default)]
struct IntentFaults {
    lose_create: std::sync::atomic::AtomicBool,
    fail_instance_delete: std::sync::atomic::AtomicBool,
    block_instance_delete: std::sync::atomic::AtomicBool,
    delete_started: tokio::sync::Notify,
    reject_checkpoint: std::sync::atomic::AtomicBool,
    checkpoint_fenced: std::sync::atomic::AtomicBool,
    held_exec: Option<(tokio::sync::Notify, tokio::sync::Notify)>,
    fail_query: std::sync::atomic::AtomicBool,
    query_started: tokio::sync::Notify,
    query_release: tokio::sync::Notify,
    block_query: std::sync::atomic::AtomicBool,
    pause_inventory_result: std::sync::atomic::AtomicBool,
    inventory_result: tokio::sync::Notify,
    created: Mutex<Vec<platform_contracts_sandbox::ProviderInstance>>,
    create_options: Mutex<Option<serde_json::Value>>,
}

struct SnapshotLifecycle {
    faults: Option<Arc<IntentFaults>>,
    local: Arc<platform_sandbox::local::LocalProvider>,
    fail_snapshot_delete: bool,
    snapshot_deletes: Option<Arc<Mutex<Vec<String>>>>,
}

#[async_trait]
impl platform_contracts_sandbox::ProviderLifecycle for SnapshotLifecycle {
    async fn create(
        &self,
        mut request: platform_contracts_sandbox::ProviderCreateRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderInstance,
        platform_contracts_sandbox::ProviderControlError,
    > {
        if let Some(faults) = &self.faults {
            if request.backend_id.0 == "e2b" {
                *faults.create_options.lock().await = Some(request.provider_options.clone());
                request.provider_options = serde_json::json!({
                    "workspace_root": request.provider_options["workspace_root"]
                });
            }
        }
        // Use local test resources even when exercising E2B backend routing.
        request
            .provider_options
            .as_object_mut()
            .unwrap()
            .remove("allow_internet_access");
        let request_id = request.correlation["request_id"].clone();
        request
            .provider_options
            .as_object_mut()
            .unwrap()
            .remove("metadata");
        let mut instance = self.local.create(request).await?;
        instance
            .capabilities
            .lifecycle
            .insert(platform_contracts_sandbox::ProviderCapability::Snapshot);
        if let Some(f) = &self.faults {
            if instance.backend_id.0 == "e2b" {
                instance.provider = platform_contracts_sandbox::ProviderKind("e2b".into());
            }
            instance.metadata =
                serde_json::json!({"platform_metadata":{"xgovernor_create_request":request_id}});
            f.created.lock().await.push(instance.clone());
            if f.lose_create.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(
                    platform_contracts_sandbox::ProviderControlError::Transport {
                        message: "response lost".into(),
                    },
                );
            }
        }
        Ok(instance)
    }

    async fn load(
        &self,
        request: platform_contracts_sandbox::ProviderLoadRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderInstance,
        platform_contracts_sandbox::ProviderControlError,
    > {
        self.create(platform_contracts_sandbox::ProviderCreateRequest {
            backend_id: request.backend_id,
            owner_ref: request.owner_ref,
            reason: request.reason,
            resource_limits: request.resource_limits,
            provider_options: serde_json::json!({
                "workspace_root": std::env::current_dir().unwrap().to_string_lossy()
            }),
            correlation: request.correlation,
        })
        .await
    }

    async fn pause(
        &self,
        request: platform_contracts_sandbox::ProviderPauseRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderSnapshot,
        platform_contracts_sandbox::ProviderControlError,
    > {
        self.local.pause(request).await
    }

    async fn checkpoint(
        &self,
        request: platform_contracts_sandbox::ProviderCheckpointRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderSnapshot,
        platform_contracts_sandbox::ProviderControlError,
    > {
        if let Some(faults) = &self.faults {
            assert!(faults
                .checkpoint_fenced
                .load(std::sync::atomic::Ordering::SeqCst));
        }
        if self.faults.as_ref().is_some_and(|f| {
            f.reject_checkpoint
                .load(std::sync::atomic::Ordering::SeqCst)
        }) {
            return Err(
                platform_contracts_sandbox::ProviderControlError::ProviderFailure {
                    provider: platform_contracts_sandbox::ProviderKind("e2b".into()),
                    message: "rejected".into(),
                    details: serde_json::json!({"creation_rejected":true}),
                },
            );
        }
        Ok(platform_contracts_sandbox::ProviderSnapshot {
            snapshot_id: platform_contracts_sandbox::ProviderSnapshotId(format!(
                "{}-snapshot",
                request.instance_id
            )),
            provider: platform_contracts_sandbox::ProviderKind("local".into()),
            source_instance_id: Some(request.instance_id),
            serialized_handle: None,
            metadata: serde_json::Value::Null,
            created_at_ms: 1,
        })
    }

    async fn delete(
        &self,
        request: platform_contracts_sandbox::ProviderDeleteRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderDeleteOutcome,
        platform_contracts_sandbox::ProviderControlError,
    > {
        if let Some(id) = request.correlation["abort_load_instance"]
            .as_str()
            .map(str::to_owned)
        {
            if let Some(f) = &self.faults {
                if f.block_instance_delete
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    f.delete_started.notify_one();
                    std::future::pending::<()>().await;
                }
                if f.fail_instance_delete
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(
                        platform_contracts_sandbox::ProviderControlError::Transport {
                            message: "delete unconfirmed".into(),
                        },
                    );
                }
                let instance = f
                    .created
                    .lock()
                    .await
                    .iter()
                    .find(|v| v.instance_id.0 == id)
                    .cloned()
                    .unwrap();
                let outcome = self
                    .local
                    .delete(platform_contracts_sandbox::ProviderDeleteRequest {
                        instance_id: Some(instance.instance_id),
                        ..request
                    })
                    .await?;
                f.created.lock().await.retain(|v| v.instance_id.0 != id);
                return Ok(outcome);
            }
        }
        if request.correlation["resolve_checkpoint_request"].is_string() {
            if let Some(f) = &self.faults {
                if f.block_query.load(std::sync::atomic::Ordering::SeqCst) {
                    f.query_started.notify_one();
                    f.query_release.notified().await;
                }
                return Ok(platform_contracts_sandbox::ProviderDeleteOutcome {
                    backend_id: request.backend_id,
                    provider: platform_contracts_sandbox::ProviderKind("e2b".into()),
                    instance_id: None,
                    deleted: false,
                    retained_snapshots: vec![],
                    deleted_snapshots: vec![],
                    correlation: request.correlation,
                });
            }
        }
        if let Some(snapshot_id) = request.snapshot_id {
            if let Some(deletes) = &self.snapshot_deletes {
                deletes.lock().await.push(snapshot_id.0.clone());
            }
            if self.fail_snapshot_delete {
                return Err(
                    platform_contracts_sandbox::ProviderControlError::Transport {
                        message: "snapshot delete failed".into(),
                    },
                );
            }
            return Ok(platform_contracts_sandbox::ProviderDeleteOutcome {
                backend_id: request.backend_id,
                provider: platform_contracts_sandbox::ProviderKind("local".into()),
                instance_id: None,
                deleted: true,
                retained_snapshots: Vec::new(),
                deleted_snapshots: vec![snapshot_id],
                correlation: request.correlation,
            });
        }
        self.local.delete(request).await
    }

    async fn inspect(
        &self,
        request: platform_contracts_sandbox::ProviderInspectRequest,
    ) -> Result<
        platform_contracts_sandbox::ProviderInstanceStatus,
        platform_contracts_sandbox::ProviderControlError,
    > {
        self.local.inspect(request).await
    }

    async fn list_instances(
        &self,
    ) -> Result<
        Vec<platform_contracts_sandbox::ProviderInstance>,
        platform_contracts_sandbox::ProviderControlError,
    > {
        if let Some(f) = &self.faults {
            if f.fail_query.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(
                    platform_contracts_sandbox::ProviderControlError::Transport {
                        message: "query failed".into(),
                    },
                );
            }
            let observed = f.created.lock().await.clone();
            if f.pause_inventory_result
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                f.inventory_result.notify_one();
                std::future::pending::<()>().await;
            }
            return Ok(observed);
        }
        self.local.list_instances().await
    }
}

fn snapshot_provider_managers(fail_snapshot_delete: bool) -> HashMap<String, Arc<InstanceManager>> {
    snapshot_provider_managers_with_deletes(fail_snapshot_delete, None)
}

fn snapshot_provider_managers_with_deletes(
    fail_snapshot_delete: bool,
    snapshot_deletes: Option<Arc<Mutex<Vec<String>>>>,
) -> HashMap<String, Arc<InstanceManager>> {
    use platform_contracts_sandbox::{ProviderKind, ProviderLifecycle};
    use platform_sandbox::quota::InstanceManagerConfig;
    use platform_sandbox::{OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger};

    let local = Arc::new(platform_sandbox::local::LocalProvider::new());
    let lifecycle: Arc<dyn ProviderLifecycle> = Arc::new(SnapshotLifecycle {
        local: Arc::clone(&local),
        faults: None,
        fail_snapshot_delete,
        snapshot_deletes,
    });
    let attach: Arc<dyn OperationAttach> = local;
    let ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
        SqliteProviderInstanceLedger::open_in_memory().expect("open test provider ledger"),
    );
    [(
        "local".to_string(),
        Arc::new(InstanceManager::new(
            lifecycle,
            attach,
            ledger,
            ProviderKind("local".into()),
            InstanceManagerConfig::new(100),
        )),
    )]
    .into_iter()
    .collect()
}

async fn start_test_provider(providers: &HashMap<String, Arc<InstanceManager>>, runtime_id: &str) {
    providers["local"]
        .start_instance(
            runtime_id.into(),
            platform_contracts_sandbox::BackendId("local".into()),
            "test".into(),
            serde_json::json!({
                "workspace_root": std::env::current_dir().unwrap().to_string_lossy()
            }),
        )
        .await
        .expect("start test provider instance");
}

fn test_provider_managers() -> HashMap<String, Arc<InstanceManager>> {
    use platform_contracts_sandbox::{ProviderKind, ProviderLifecycle};
    use platform_sandbox::local::LocalProvider;
    use platform_sandbox::quota::InstanceManagerConfig;
    use platform_sandbox::{OperationAttach, ProviderInstanceLedger, SqliteProviderInstanceLedger};

    let provider = Arc::new(LocalProvider::new());
    let lifecycle: Arc<dyn ProviderLifecycle> = provider.clone();
    let attach: Arc<dyn OperationAttach> = provider;
    let ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
        SqliteProviderInstanceLedger::open_in_memory().expect("open test provider ledger"),
    );
    [(
        "local".to_string(),
        Arc::new(InstanceManager::new(
            lifecycle,
            attach,
            ledger,
            ProviderKind("local".into()),
            InstanceManagerConfig::new(100),
        )),
    )]
    .into_iter()
    .collect()
}

struct SnapshotTestEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for SnapshotTestEnvironment {
    async fn normalize(
        &self,
        ctx: &SecurityContext,
        request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        let mut normalized = TestEnvironment.normalize(ctx, request).await?;
        normalized.isolation.metadata = request
            .ext
            .get("test")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({"backend_id": "local"}));
        normalized
            .sandbox_capabilities
            .insert(SandboxCapability::Snapshot);
        Ok(normalized)
    }
}

fn service_ctx() -> SecurityContext {
    SecurityContext::new("test")
}

/// Shared `list_active` logic for the in-memory test doubles below
/// so each repository only has to
/// supply its records; the filter/sort/cap semantics stay in one place
/// rather than being duplicated per double.
fn select_active(
    records: impl Iterator<Item = SessionRecord>,
    tenant_id: Option<&str>,
    limit: usize,
) -> SessionListPage {
    let mut matching: Vec<SessionRecord> = records
        .filter(|record| {
            matches!(
                record.status,
                SessionStatus::Opening
                    | SessionStatus::Idle
                    | SessionStatus::Running
                    | SessionStatus::Paused
            )
        })
        .filter(|record| match tenant_id {
            None => true,
            Some(id) => record.tenant_id.as_deref() == Some(id),
        })
        .collect();
    matching.sort_by(|a, b| b.updated_at_ms.cmp(&a.updated_at_ms));
    let total_active = matching.len() as u32;
    matching.truncate(limit);
    SessionListPage {
        sessions: matching,
        total_active,
    }
}

struct EmptyRepository;

#[async_trait]
impl SessionRepository for EmptyRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(Some(test_record()))
    }

    async fn save(&self, _record: SessionRecord) -> Result<(), SessionDomainError> {
        Ok(())
    }

    async fn list_active(
        &self,
        _tenant_id: Option<&str>,
        _limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(SessionListPage {
            sessions: Vec::new(),
            total_active: 0,
        })
    }
}

fn test_record() -> SessionRecord {
    SessionRecord {
        runtime_id: "runtime-1".into(),
        conversation_id: "conversation-1".into(),
        sender_id: "sender-1".into(),
        status: session_core::SessionStatus::Idle,
        created_at_ms: 1,
        updated_at_ms: 1,
        workspace: session_core::WorkspaceFacts {
            workspace_id: "workspace-1".into(),
            root: ".".into(),
            access: session_core::WorkspaceAccess::ReadWrite,
            revision: None,
            metadata: serde_json::Value::Null,
        },
        isolation: session_core::IsolationFacts {
            boundary: session_core::IsolationBoundary::Host,
            workspace_access: session_core::WorkspaceAccess::ReadWrite,
            network: session_core::NetworkIsolation::None,
            metadata: serde_json::json!({"backend_id": "local"}),
        },
        capabilities: session_core::EffectiveCapabilities {
            sandbox: Default::default(),
            runtime: [
                session_core::RuntimeCapability::ModelOverride,
                session_core::RuntimeCapability::ReasoningControl,
                session_core::RuntimeCapability::Interaction,
            ]
            .into_iter()
            .collect(),
        },
        runtime: session_core::OpaqueRuntimeState {
            runtime_kind: "test".into(),
            schema_version: 1,
            state: serde_json::Value::Null,
        },
        llm: None,
        lease: None,
        lineage: None,
        last_error: None,
        tenant_id: None,
        created_by: "test".to_string(),
    }
}

struct FixedTurnId;

impl TurnIdGenerator for FixedTurnId {
    fn next_turn_id(&self) -> String {
        "turn-fixed".into()
    }
}

impl RuntimeIdGenerator for FixedTurnId {
    fn next_runtime_id(&self) -> String {
        "runtime-fixed".into()
    }
}

impl Clock for FixedTurnId {
    fn now_ms(&self) -> u64 {
        42
    }
}

struct UnusedEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for UnusedEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        unreachable!("turn submission does not normalize an open request")
    }
}

struct TestEnvironment;

#[async_trait]
impl SessionEnvironmentNormalizer for TestEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        _request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        Ok(NormalizedSessionEnvironment {
            workspace: session_core::WorkspaceFacts {
                workspace_id: "workspace-normalized".into(),
                root: std::env::current_dir()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                access: session_core::WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            isolation: session_core::IsolationFacts {
                boundary: session_core::IsolationBoundary::Container,
                workspace_access: session_core::WorkspaceAccess::ReadWrite,
                network: session_core::NetworkIsolation::Restricted,
                metadata: serde_json::Value::Null,
            },
            sandbox_capabilities: [session_core::SandboxCapability::Exec]
                .into_iter()
                .collect(),
            llm: None,
            lease: None,
        })
    }
}

#[derive(Default)]
struct MemoryRepository(Mutex<Option<SessionRecord>>);

#[async_trait]
impl SessionRepository for MemoryRepository {
    async fn get(&self, runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(self
            .0
            .lock()
            .await
            .clone()
            .filter(|record| record.runtime_id == runtime_id))
    }

    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        *self.0.lock().await = Some(record);
        Ok(())
    }

    async fn list_active(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(select_active(
            self.0.lock().await.clone().into_iter(),
            tenant_id,
            limit,
        ))
    }
}

#[derive(Default)]
struct CompletingRuntime {
    usage: RuntimeUsage,
    started: Mutex<Option<RuntimeStartRequest>>,
    submitted: Mutex<Option<RuntimeTurnInput>>,
    stopped: Mutex<bool>,
}

#[async_trait]
impl AgentRuntime for CompletingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        *self.started.lock().await = Some(request);
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        *self.stopped.lock().await = true;
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        *self.submitted.lock().await = Some(input);
        let (tx, rx) = mpsc::channel(2);
        tx.send(RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: self.usage,
            trace: None,
        })
        .await
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

#[tokio::test]
async fn receipt_and_stream_share_the_server_assigned_turn_id() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let submission = application
        .submit_turn(
            &service_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(submission.receipt.turn_id, "turn-fixed");
    assert_eq!(
        submission.receipt.accepted_kind,
        SessionAcceptedInputKind::Turn
    );
    let mut events = submission.events.expect("new turn carries an event stream");
    let event = events.recv().await.unwrap();
    let event = serde_json::to_value(event).unwrap();
    assert_eq!(event["runtime_id"], submission.receipt.runtime_id);
    assert_eq!(event["turn_id"], submission.receipt.turn_id);
    assert_eq!(event["kind"], "turn_completed");
}

#[tokio::test]
async fn open_normalizes_intent_and_persists_opaque_runtime_state() {
    let repository = Arc::new(MemoryRepository::default());
    let runtime = Arc::new(CompletingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let response = application
        .open(
            &service_ctx(),
            SessionOpenRequest {
                runtime_id: None,
                runtime_kind: None,
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: Default::default(),
                deployment: Default::default(),
                requested_capabilities: Default::default(),
                llm: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();

    assert_eq!(response.runtime_id, "runtime-fixed");
    assert_eq!(response.runtime_kind, "test");
    assert_eq!(response.workspace.workspace_id, "workspace-normalized");
    let stored = repository.0.lock().await.clone().unwrap();
    assert_eq!(stored.runtime.runtime_kind, "test");
    assert_eq!(stored.runtime.schema_version, 1);
    assert_eq!(stored.runtime.state, serde_json::Value::Null);
    let started = runtime.started.lock().await.clone().unwrap();
    assert_eq!(started.conversation_id, "conversation");
    assert_eq!(started.sender_id, "sender");
}

#[tokio::test]
async fn runtime_registry_uses_default_and_explicit_kinds() {
    #[derive(Default)]
    struct XiaooTestRuntime(CompletingRuntime);

    #[async_trait]
    impl AgentRuntime for XiaooTestRuntime {
        fn runtime_kind(&self) -> &str {
            "xiaoo"
        }
        fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
            BTreeSet::new()
        }
        async fn start(
            &self,
            request: RuntimeStartRequest,
            context: RuntimeExecutionContext,
        ) -> Result<(), RuntimeError> {
            self.0.start(request, context).await
        }
        async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
            self.0.stop(runtime_id).await
        }
        async fn attach(
            &self,
            runtime_id: &str,
            context: RuntimeExecutionContext,
        ) -> Result<(), RuntimeError> {
            self.0.attach(runtime_id, context).await
        }
        async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
            Ok(true)
        }
        async fn submit_turn(
            &self,
            input: RuntimeTurnInput,
        ) -> Result<RuntimeEventReceiver, RuntimeError> {
            self.0.submit_turn(input).await
        }
        async fn answer_interaction(
            &self,
            input: RuntimeInteractionInput,
        ) -> Result<(), RuntimeError> {
            self.0.answer_interaction(input).await
        }
        async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
            self.0.cancel(request).await
        }
    }

    let pi = Arc::new(CompletingRuntime::default());
    let xiaoo = Arc::new(XiaooTestRuntime::default());
    let application = SessionApplication::with_runtime_registry(
        "test",
        [
            RuntimeRegistration::new(
                pi.clone(),
                test_provider_managers(),
                Arc::new(TestEnvironment),
            ),
            RuntimeRegistration::new(
                xiaoo.clone(),
                test_provider_managers(),
                Arc::new(TestEnvironment),
            ),
        ],
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
    )
    .unwrap();

    application
        .open(&service_ctx(), open_request(Default::default()))
        .await
        .unwrap();
    assert!(pi.started.lock().await.is_some());

    let unknown = application
        .open(
            &service_ctx(),
            SessionOpenRequest {
                runtime_id: Some("other".into()),
                runtime_kind: Some("unknown".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(unknown, SessionDomainError::InvalidRequest { .. }));

    // Use a separate repository so the fixed id from the default-open
    // branch cannot trigger re-attach instead of a fresh explicit open.
    let explicit = SessionApplication::with_runtime_registry(
        "test",
        [
            RuntimeRegistration::new(pi, test_provider_managers(), Arc::new(TestEnvironment)),
            RuntimeRegistration::new(
                xiaoo.clone(),
                test_provider_managers(),
                Arc::new(TestEnvironment),
            ),
        ],
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
    )
    .unwrap();
    explicit
        .open(
            &service_ctx(),
            SessionOpenRequest {
                runtime_kind: Some("xiaoo".into()),
                ..open_request(Default::default())
            },
        )
        .await
        .unwrap();
    assert!(xiaoo.0.started.lock().await.is_some());
}

fn open_request(workspace: ::session_contract::WorkspaceSpec) -> SessionOpenRequest {
    SessionOpenRequest {
        runtime_id: None,
        runtime_kind: None,
        conversation_id: "conversation".into(),
        sender_id: "sender".into(),
        workspace,
        deployment: Default::default(),
        requested_capabilities: Default::default(),
        llm: None,
        ext: [(
            "test".to_string(),
            serde_json::json!({"backend_id": "local"}),
        )]
        .into_iter()
        .collect(),
        lease: Default::default(),
    }
}

#[tokio::test]
async fn capability_gate_rejects_before_runtime_submission() {
    let mut record = test_record();
    record.capabilities.runtime.clear();
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(record))));
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let error = application
        .submit_turn(
            &service_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: Default::default(),
                llm: Some(::session_contract::SessionModelSelection {
                    profile: "solver".into(),
                }),
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .err()
        .expect("missing model override capability must fail");
    assert!(matches!(
        error,
        SessionDomainError::UnsupportedCapability { capability, .. }
            if capability == "model_override"
    ));
}

#[tokio::test]
async fn turn_entry_is_projected_to_the_runtime_adapter() {
    let runtime = Arc::new(CompletingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    application
        .submit_turn(
            &service_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: ::session_contract::SessionEntryContext {
                    entry_kind: Some("channel".into()),
                    instance_id: Some("feishu-tenant-1".into()),
                    message_id: Some("message-1".into()),
                    reply_to_message_id: Some("message-0".into()),
                },
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();

    let input = runtime.submitted.lock().await.clone().unwrap();
    assert_eq!(input.entry.kind.as_deref(), Some("channel"));
    assert_eq!(input.entry.instance_id.as_deref(), Some("feishu-tenant-1"));
    assert_eq!(input.entry.message_id.as_deref(), Some("message-1"));
    assert_eq!(
        input.entry.reply_to_message_id.as_deref(),
        Some("message-0")
    );
}

// -- Phase 2: lease-gated close/detach/heartbeat/cancel, and fork --------

/// An `AgentRuntime` that overrides `export_state` (unlike
/// `CompletingRuntime`), so `fork`'s happy path can be exercised without
/// stubbing out the entire adapter surface.
#[derive(Default)]
struct ForkableRuntime {
    started: Mutex<Option<(RuntimeStartRequest, AgentNetworkPolicy)>>,
    close_parent_on_start: Option<Arc<MemoryRepository>>,
    stopped: Mutex<Option<String>>,
}

#[async_trait]
impl AgentRuntime for ForkableRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
        [platform_contracts_agent::RuntimeCapability::StateExport]
            .into_iter()
            .collect()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        *self.started.lock().await = Some((request, context.network_policy));
        if let Some(repository) = &self.close_parent_on_start {
            repository.0.lock().await.as_mut().unwrap().status = SessionStatus::Closed;
        }
        Ok(())
    }

    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
        *self.stopped.lock().await = Some(runtime_id.into());
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        unreachable!("the fork tests never submit a turn")
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn export_state(&self, _runtime_id: &str) -> Result<OpaqueRuntimeState, RuntimeError> {
        Ok(OpaqueRuntimeState {
            runtime_kind: self.runtime_kind().into(),
            schema_version: 1,
            state: serde_json::json!({"turns": 3}),
        })
    }
}

#[tokio::test]
async fn submit_turn_rejects_when_another_client_holds_the_lease() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    let error = application
        .submit_turn(
            &service_ctx(),
            SessionTurnRequest {
                runtime_id: "runtime-1".into(),
                text: "hello".into(),
                entry: Default::default(),
                llm: None,
                reasoning_effort: None,
                client_request_id: None,
                ext: Default::default(),
                lease: SessionLeaseClaim {
                    client_id: Some("client-b".into()),
                    ..Default::default()
                },
            },
        )
        .await
        .err()
        .expect("a different client's turn submission must be rejected");
    assert!(matches!(
        error,
        SessionDomainError::LeaseConflict { holder_client_id, .. }
            if holder_client_id.as_deref() == Some("client-a")
    ));
}

#[tokio::test]
async fn interaction_answer_requires_the_active_lease_holder() {
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);
    let mut request = SessionInteractionRequest {
        runtime_id: "runtime-1".into(),
        turn_id: "turn-fixed".into(),
        interaction_id: "form".into(),
        answer: SessionInteractionAnswer::Data(serde_json::json!({"question_1": true})),
        ext: Default::default(),
        lease: SessionLeaseClaim {
            client_id: Some("client-b".into()),
            ..Default::default()
        },
    };
    let result = application
        .answer_interaction(&service_ctx(), request.clone())
        .await;
    assert!(matches!(
        result,
        Err(SessionDomainError::LeaseConflict { holder_client_id, .. })
            if holder_client_id.as_deref() == Some("client-a")
    ));

    request.lease.client_id = Some("client-a".into());
    let result = application
        .answer_interaction(&service_ctx(), request)
        .await;
    assert!(matches!(result, Err(SessionDomainError::Conflict { .. })));
}

#[tokio::test]
async fn close_rejects_when_another_client_holds_the_lease() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    let error = application
        .close(
            &service_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-b".into()),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("a different client's close must be rejected");
    assert!(matches!(error, SessionDomainError::LeaseConflict { .. }));
}

#[tokio::test]
async fn close_by_the_lease_holder_stops_the_runtime_and_tombstones_the_record() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let runtime = Arc::new(CompletingRuntime::default());
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    let response = application
        .close(
            &service_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-a".into()),
                ..Default::default()
            },
        )
        .await
        .expect("the lease holder's close must succeed");
    assert_eq!(response.status, SessionLifecycleStatus::Closed);
    assert!(*runtime.stopped.lock().await, "close must stop the runtime");

    let stored = repository.0.lock().await.clone().unwrap();
    assert_eq!(
        stored.status,
        session_core::SessionStatus::Closed,
        "close tombstones the record instead of deleting it"
    );
    assert!(
        lease_table.check_holder("runtime-1", None).await.is_ok(),
        "close must remove the lease so a later open starts clean"
    );
}

#[tokio::test]
async fn close_by_a_new_client_succeeds_once_the_prior_holders_lease_goes_stale() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::with_stale_threshold_ms(0));
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    // `close` uses `check_holder` (read-only): a stale prior holder must
    // not block a new client, mirroring
    // `session_lease::check_holder_does_not_take_over_stale_lease`.
    let response = application
        .close(
            &service_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-b".into()),
                ..Default::default()
            },
        )
        .await
        .expect("a stale prior holder must not block a new client's close");
    assert_eq!(response.status, SessionLifecycleStatus::Closed);
}

#[tokio::test]
async fn detach_releases_only_the_callers_own_lease_and_leaves_the_runtime_running() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let runtime = Arc::new(CompletingRuntime::default());
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    // A different client's detach is a no-op (matches
    // `SessionLeaseTable::detach`'s "only releases self lease" contract).
    application
        .detach(
            &service_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-b".into()),
                ..Default::default()
            },
        )
        .await
        .expect("detach must succeed even when the caller does not hold the lease");
    assert!(
        lease_table
            .check_holder("runtime-1", Some("client-b"))
            .await
            .is_err(),
        "client-a must still hold the lease"
    );

    let response = application
        .detach(
            &service_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-a".into()),
                ..Default::default()
            },
        )
        .await
        .expect("the holder's detach must succeed");
    assert_eq!(response.status, SessionLifecycleStatus::Idle);
    assert!(
        lease_table.check_holder("runtime-1", None).await.is_ok(),
        "lease must be released after detach"
    );
    assert!(
        !*runtime.stopped.lock().await,
        "detach must not stop the runtime"
    );
}

#[tokio::test]
async fn open_rejects_invalid_runtime_ids_and_reattaches_a_valid_id() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );

    let request = |id: &str| SessionOpenRequest {
        runtime_id: Some(id.into()),
        runtime_kind: None,
        conversation_id: "conversation".into(),
        sender_id: "sender".into(),
        workspace: Default::default(),
        deployment: Default::default(),
        requested_capabilities: Default::default(),
        llm: None,
        ext: Default::default(),
        lease: Default::default(),
    };
    let ctx = service_ctx();
    for id in [
        "",
        "/absolute",
        "../other",
        "a/b",
        "a\\b",
        ".",
        "..",
        "a\n",
        "a\0",
        "中文",
        &"a".repeat(129),
    ] {
        let error = application.open(&ctx, request(id)).await.unwrap_err();
        assert!(
            matches!(error, SessionDomainError::InvalidRequest { .. }),
            "{id:?}: {error:?}"
        );
    }

    for operation in [
        serde_json::json!({"runtime_id":"../other", "checkpoint_id":"missing"}),
        serde_json::json!({"runtime_id":"../other", "parent_runtime_id":"missing"}),
    ] {
        let error = if operation.get("checkpoint_id").is_some() {
            application
                .load_checkpoint(&ctx, serde_json::from_value(operation).unwrap())
                .await
        } else {
            application
                .fork(&ctx, serde_json::from_value(operation).unwrap())
                .await
        }
        .unwrap_err();
        assert!(
            matches!(error, SessionDomainError::InvalidRequest { .. }),
            "{error:?}"
        );
    }

    let id = "A_valid.runtime-42";
    let opened = application.open(&ctx, request(id)).await.unwrap();
    let reopened = application.open(&ctx, request(id)).await.unwrap();
    assert_eq!(opened.runtime_id, id);
    assert_eq!(opened, reopened);
}

#[tokio::test]
async fn heartbeat_without_lease_enforcement_is_a_no_op_accept() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let response = application
        .heartbeat(&service_ctx(), "runtime-1", SessionLeaseClaim::default())
        .await
        .expect("heartbeat must be accepted when lease enforcement is off");
    assert!(response.accepted);
    assert_eq!(response.lease_expires_at_ms, None);
}

#[tokio::test]
async fn heartbeat_requires_a_client_id_when_lease_enforcement_is_on() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(Arc::new(SessionLeaseTable::new()));

    let error = application
        .heartbeat(&service_ctx(), "runtime-1", SessionLeaseClaim::default())
        .await
        .err()
        .expect("an anonymous heartbeat must be rejected once lease enforcement is on");
    assert!(matches!(error, SessionDomainError::LeaseRequired { .. }));
}

#[tokio::test]
async fn heartbeat_auto_reacquires_when_no_lease_is_currently_held() {
    // Mirrors `SessionLeaseTable::heartbeat`'s `None` arm: an empty table
    // (e.g. after a `detach`, or a daemon restart) lets the next
    // heartbeat re-acquire without a round trip through `open`.
    let lease_table = Arc::new(SessionLeaseTable::new());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    let response = application
        .heartbeat(
            &service_ctx(),
            "runtime-1",
            SessionLeaseClaim {
                client_id: Some("client-a".into()),
                ..Default::default()
            },
        )
        .await
        .expect("heartbeat on an unheld session must auto-acquire");
    assert!(response.accepted);
    assert!(response.lease_expires_at_ms.is_some());

    // client-a is now the recorded holder; a different client's
    // heartbeat must fail against it.
    let error = lease_table
        .heartbeat("runtime-1", "client-b", None, None)
        .await
        .err()
        .expect("a different client must not be able to heartbeat client-a's lease");
    assert!(matches!(
        error,
        LeaseCheckFailure::Busy { holder_client_id, .. } if holder_client_id == "client-a"
    ));
}

#[tokio::test]
async fn cancel_delegates_to_the_runtime_without_a_lease_check() {
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let lease_table = Arc::new(SessionLeaseTable::new());
    lease_table
        .acquire("runtime-1", "client-a", None, None)
        .await;
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table);

    // client-b does not hold the lease, but cancel is not lease-gated.
    application
        .cancel(&service_ctx(), "runtime-1", None)
        .await
        .expect("cancel must not require holding the write lease");
}

#[tokio::test]
async fn fork_fails_with_unsupported_capability_when_the_adapter_has_not_implemented_export_state()
{
    let mut parent = test_record();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .insert(RuntimeCapability::StateExport);
    parent.capabilities.runtime.insert(RuntimeCapability::Fork);
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository(Mutex::new(Some(parent)))),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let error = application
        .fork(
            &service_ctx(),
            SessionForkRequest {
                parent_runtime_id: "runtime-1".into(),
                runtime_id: None,
                conversation_id: None,
                sender_id: None,
                workspace: None,
                deployment: None,
                requested_capabilities: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .err()
        .expect("fork must fail when the adapter has not implemented export_state");
    assert!(matches!(
        error,
        SessionDomainError::UnsupportedCapability { capability, .. }
            if capability == "state_export"
    ));
}

#[tokio::test]
async fn fork_starts_a_new_runtime_from_the_parents_exported_state() {
    let mut parent = test_record();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .insert(RuntimeCapability::StateExport);
    parent.capabilities.runtime.insert(RuntimeCapability::Fork);
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(parent))));
    let runtime = Arc::new(ForkableRuntime::default());
    let providers = snapshot_provider_managers(false);
    start_test_provider(&providers, "runtime-1").await;
    let application = SessionApplication::new(
        runtime.clone(),
        providers,
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let response = application
        .fork(
            &service_ctx(),
            SessionForkRequest {
                parent_runtime_id: "runtime-1".into(),
                runtime_id: None,
                conversation_id: None,
                sender_id: None,
                workspace: None,
                deployment: None,
                requested_capabilities: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .expect("fork must succeed against an adapter that implements export_state");

    assert_eq!(response.runtime_id, "runtime-fixed");
    assert_eq!(response.conversation_id, "conversation-1");

    let stored = repository.0.lock().await.clone().unwrap();
    assert_eq!(
        stored
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.parent_runtime_id.as_deref()),
        Some("runtime-1"),
        "the forked record must carry lineage back to its parent"
    );
    assert_eq!(stored.runtime.state, serde_json::json!({"turns": 3}));

    let (started, network_policy) = runtime.started.lock().await.clone().unwrap();
    assert_eq!(started.runtime_id, "runtime-fixed");
    assert_eq!(network_policy, AgentNetworkPolicy::AllowInternet);
    assert_eq!(
        started.state.unwrap().state,
        serde_json::json!({"turns": 3})
    );
}

#[tokio::test]
async fn fork_releases_the_child_when_the_parent_closes_before_publication() {
    let mut parent = test_record();
    parent
        .capabilities
        .sandbox
        .insert(SandboxCapability::Snapshot);
    parent
        .capabilities
        .runtime
        .extend([RuntimeCapability::StateExport, RuntimeCapability::Fork]);
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(parent))));
    let runtime = Arc::new(ForkableRuntime {
        close_parent_on_start: Some(repository.clone()),
        ..Default::default()
    });
    let providers = snapshot_provider_managers(false);
    start_test_provider(&providers, "runtime-1").await;
    let manager = providers["local"].clone();
    let application = SessionApplication::new(
        runtime.clone(),
        providers,
        repository,
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let result = application
        .fork(
            &service_ctx(),
            SessionForkRequest {
                parent_runtime_id: "runtime-1".into(),
                runtime_id: Some("child".into()),
                conversation_id: None,
                sender_id: None,
                workspace: None,
                deployment: None,
                requested_capabilities: Default::default(),
                lease: Default::default(),
            },
        )
        .await;

    assert!(matches!(
        result,
        Err(SessionDomainError::Conflict { message }) if message == "parent closed during fork"
    ));
    assert_eq!(manager.global_active_count(), 1);
    assert_eq!(runtime.stopped.lock().await.as_deref(), Some("child"));
}

fn plain_turn_request(client_request_id: Option<&str>) -> SessionTurnRequest {
    SessionTurnRequest {
        runtime_id: "runtime-1".into(),
        text: "hello".into(),
        entry: Default::default(),
        llm: None,
        reasoning_effort: None,
        client_request_id: client_request_id.map(str::to_string),
        ext: Default::default(),
        lease: Default::default(),
    }
}

/// Retry a submission until the turn gate frees up (the forwarding task
/// releases it asynchronously after the terminal event), failing the test
/// if it stays occupied well past any plausible forwarding delay.
async fn submit_when_gate_frees(
    application: &SessionApplication,
    request: SessionTurnRequest,
) -> SessionSubmission {
    for _ in 0..200 {
        match application
            .submit_turn(&service_ctx(), request.clone())
            .await
        {
            Ok(submission) => return submission,
            Err(SessionDomainError::Conflict { .. }) => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(other) => panic!("unexpected submit error while waiting for gate: {other:?}"),
        }
    }
    panic!("turn gate was never released");
}

/// Runtime whose turns stay open until the test completes them through
/// the stashed sender.
#[derive(Default)]
struct HoldingRuntime {
    kind: Option<&'static str>,
    turn_sender: Mutex<Option<mpsc::Sender<RuntimeEvent>>>,
    cancellations: Mutex<Vec<RuntimeCancelRequest>>,
    cancelled: tokio::sync::Notify,
    answers: Mutex<Vec<String>>,
}

#[async_trait]
impl AgentRuntime for HoldingRuntime {
    fn runtime_kind(&self) -> &str {
        self.kind.unwrap_or("test")
    }

    fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = mpsc::channel(4);
        *self.turn_sender.lock().await = Some(tx);
        Ok(rx)
    }

    async fn answer_interaction(&self, input: RuntimeInteractionInput) -> Result<(), RuntimeError> {
        self.answers.lock().await.push(input.interaction_id);
        Ok(())
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        self.cancellations.lock().await.push(request);
        self.cancelled.notify_one();
        Ok(())
    }
}

async fn form(
    sender: &mpsc::Sender<RuntimeEvent>,
    events: &mut mpsc::Receiver<SessionEvent>,
    id: &str,
) {
    sender
        .send(RuntimeEvent::InteractionRequested {
            interaction_id: id.into(),
            interaction_kind: "form".into(),
            prompt: "Continue?".into(),
            options: Vec::new(),
            ext: Default::default(),
        })
        .await
        .unwrap();
    assert!(matches!(
        events.recv().await,
        Some(SessionEvent::InteractionRequested { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn session_turn_and_interaction_deadlines_are_shared_by_pi_and_xiaoo() {
    use std::time::Duration;
    use tokio::time::{advance, timeout};

    for kind in ["pi", "xiaoo"] {
        let runtime = Arc::new(HoldingRuntime {
            kind: Some(kind),
            ..Default::default()
        });
        let mut record = test_record();
        record.runtime.runtime_kind = kind.into();
        let application = SessionApplication::new(
            runtime.clone(),
            test_provider_managers(),
            Arc::new(MemoryRepository(Mutex::new(Some(record)))),
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(UnusedEnvironment),
            Arc::new(FixedTurnId),
        )
        .with_turn_timeouts(Duration::from_secs(10), Duration::from_secs(20));
        let ctx = service_ctx();
        let answer = |id: &str| {
            application.answer_interaction(
                &ctx,
                SessionInteractionRequest {
                    runtime_id: "runtime-1".into(),
                    turn_id: "turn-fixed".into(),
                    interaction_id: id.into(),
                    answer: SessionInteractionAnswer::Data(serde_json::json!({})),
                    ext: Default::default(),
                    lease: Default::default(),
                },
            )
        };
        let conflict = |result| matches!(result, Err(SessionDomainError::Conflict { .. }));
        for scenario in ["complete", "work", "resume", "wait"] {
            let submission = application
                .submit_turn(&service_ctx(), plain_turn_request(None))
                .await
                .unwrap();
            let mut events = submission.events.unwrap();
            let sender = runtime.turn_sender.lock().await.clone().unwrap();
            if scenario == "resume" || scenario == "wait" {
                advance(Duration::from_secs(6)).await;
                form(&sender, &mut events, "first").await;
                advance(Duration::from_secs(12)).await;
                form(&sender, &mut events, "second").await;
                answer("first").await.unwrap();
                assert!(conflict(answer("first").await));
                if scenario == "resume" {
                    advance(Duration::from_secs(6)).await;
                    answer("second").await.unwrap();
                    advance(Duration::from_secs(3)).await;
                    assert!(runtime.cancellations.lock().await.is_empty());
                    advance(Duration::from_secs(1)).await;
                } else {
                    advance(Duration::from_secs(8)).await;
                }
            } else if scenario == "work" {
                advance(Duration::from_secs(10)).await;
            }
            if scenario != "complete" {
                timeout(Duration::from_millis(2), runtime.cancelled.notified())
                    .await
                    .unwrap();
                let cancel = runtime.cancellations.lock().await.pop().unwrap();
                assert_eq!(cancel.turn_id.as_deref(), Some("turn-fixed"));
            }
            sender
                .send(RuntimeEvent::Completed {
                    outcome: RuntimeTurnOutcome::Complete,
                    usage: RuntimeUsage::default(),
                    trace: None,
                })
                .await
                .unwrap();
            match events.recv().await.unwrap() {
                SessionEvent::TurnCompleted { .. } if scenario == "complete" => {}
                SessionEvent::TurnFailed { error, .. } if scenario != "complete" => {
                    assert_eq!(error.code, "deadline_exceeded")
                }
                other => panic!("{kind} {scenario}: {other:?}"),
            }
            assert!(events.recv().await.is_none());
            assert!(conflict(answer("second").await));
        }
        assert_eq!(*runtime.answers.lock().await, ["first", "second", "first"]);
    }
}

#[tokio::test(start_paused = true)]
async fn slow_and_disconnected_subscribers_do_not_cancel_the_turn() {
    let runtime = Arc::new(HoldingRuntime::default());
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(test_record()))));
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_turn_timeouts(std::time::Duration::from_secs(8), None);
    for disconnect in [false, true] {
        let mut record = repository.get("runtime-1").await.unwrap().unwrap();
        record.status = session_core::SessionStatus::Running;
        repository.save(record).await.unwrap();
        let mut events = application
            .submit_turn(&service_ctx(), plain_turn_request(None))
            .await
            .unwrap()
            .events
            .unwrap();
        let sender = runtime.turn_sender.lock().await.take().unwrap();
        let finished = sender.clone();
        let emit = tokio::spawn(async move {
            for sequence in 0..80 {
                sender
                    .send(RuntimeEvent::OutputDelta {
                        stream_id: "stream".into(),
                        sequence,
                        delta: "output".into(),
                    })
                    .await
                    .unwrap();
            }
            sender
                .send(RuntimeEvent::Completed {
                    outcome: RuntimeTurnOutcome::ModelOutputLimit,
                    usage: RuntimeUsage::default(),
                    trace: None,
                })
                .await
                .unwrap();
        });
        emit.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while repository.get("runtime-1").await.unwrap().unwrap().status
                != session_core::SessionStatus::Idle
            {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("terminal must persist before the subscriber reads");
        // Admission must resume even though the first subscription still has a backlog.
        let next = submit_when_gate_frees(&application, plain_turn_request(None)).await;
        drop(runtime.turn_sender.lock().await.take());
        assert!(matches!(
            next.events.unwrap().recv().await,
            Some(SessionEvent::TurnFailed { .. })
        ));
        tokio::time::advance(std::time::Duration::from_secs(9)).await;
        if disconnect {
            drop(events);
        } else {
            for expected in 0..80 {
                assert!(
                    matches!(events.recv().await, Some(SessionEvent::OutputDelta { sequence, .. }) if sequence == expected)
                );
            }
            assert!(matches!(
                events.recv().await,
                Some(SessionEvent::TurnCompleted {
                    outcome: SessionTurnOutcome::ModelOutputLimit,
                    ..
                })
            ));
        }
        finished.closed().await;
        assert!(runtime.cancellations.lock().await.is_empty());
    }
}

#[tokio::test]
async fn disconnected_session_can_recover_and_answer_the_pending_interaction() {
    let runtime = Arc::new(HoldingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let ctx = service_ctx();
    let submission = application
        .submit_turn(&ctx, plain_turn_request(None))
        .await
        .unwrap();
    let receipt = submission.receipt;
    drop(submission.events);
    let sender = runtime.turn_sender.lock().await.take().unwrap();
    sender
        .send(RuntimeEvent::InteractionRequested {
            interaction_id: "approval".into(),
            interaction_kind: "form".into(),
            prompt: "Apply changes?".into(),
            options: vec![platform_contracts_agent::RuntimeInteractionOption {
                id: "apply".into(),
                label: "Apply".into(),
                description: None,
                value: serde_json::json!(true),
            }],
            ext: Default::default(),
        })
        .await
        .unwrap();
    let pending = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            let events = application
                .pending_interactions(&ctx, &receipt.runtime_id, &receipt.turn_id)
                .await
                .unwrap();
            if !events.is_empty() {
                break events;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(&pending[..], [SessionEvent::InteractionRequested {
        interaction_id, prompt, options, ..
    }] if interaction_id == "approval" && prompt == "Apply changes?"
        && options[0].id == "apply" && options[0].value == true));
    application
        .answer_interaction(
            &ctx,
            SessionInteractionRequest {
                runtime_id: receipt.runtime_id.clone(),
                turn_id: receipt.turn_id.clone(),
                interaction_id: "approval".into(),
                answer: SessionInteractionAnswer::Data(serde_json::json!({"apply": true})),
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(*runtime.answers.lock().await, ["approval"]);
    assert!(application
        .pending_interactions(&ctx, &receipt.runtime_id, &receipt.turn_id)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn second_submit_while_a_turn_is_active_is_rejected_with_conflict() {
    let runtime = Arc::new(HoldingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let mut first = application
        .submit_turn(&service_ctx(), plain_turn_request(None))
        .await
        .expect("first submission must be accepted");

    let error = application
        .submit_turn(&service_ctx(), plain_turn_request(None))
        .await
        .err()
        .expect("second submission must be rejected while the first turn is active");
    assert!(
        matches!(error, SessionDomainError::Conflict { ref message }
                if message.contains(&first.receipt.turn_id)),
        "conflict must name the active turn: {error:?}"
    );

    // Complete the first turn and drain it to its terminal event.
    let sender = runtime.turn_sender.lock().await.take().unwrap();
    sender
        .send(RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: RuntimeUsage::default(),
            trace: None,
        })
        .await
        .unwrap();
    drop(sender);
    let mut events = first.events.take().expect("new turn has an event stream");
    while let Some(event) = events.recv().await {
        if matches!(
            event,
            ::session_contract::SessionEvent::TurnCompleted { .. }
        ) {
            break;
        }
    }

    // The gate frees once the forwarding task finishes.
    submit_when_gate_frees(&application, plain_turn_request(None)).await;
}

/// Immediately-completing runtime that counts how many turns the adapter
/// actually received — the observable difference between a replayed
/// receipt and an accidentally restarted turn.
#[derive(Default)]
struct CountingRuntime {
    submissions: std::sync::atomic::AtomicU32,
    state_export: bool,
}

#[async_trait]
impl AgentRuntime for CountingRuntime {
    fn runtime_kind(&self) -> &str {
        "test"
    }

    fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
        if self.state_export {
            BTreeSet::from([platform_contracts_agent::RuntimeCapability::StateExport])
        } else {
            BTreeSet::new()
        }
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        self.submissions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(2);
        tx.send(RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            usage: RuntimeUsage::default(),
            trace: None,
        })
        .await
        .unwrap();
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

struct SequencedIds(std::sync::atomic::AtomicU32);

impl TurnIdGenerator for SequencedIds {
    fn next_turn_id(&self) -> String {
        let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        format!("turn-{n}")
    }
}

#[tokio::test]
async fn duplicate_client_request_id_replays_the_receipt_without_a_new_turn() {
    let runtime = Arc::new(CountingRuntime::default());
    let application = SessionApplication::new(
        runtime.clone(),
        test_provider_managers(),
        Arc::new(EmptyRepository),
        Arc::new(SequencedIds(std::sync::atomic::AtomicU32::new(1))),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let mut first = application
        .submit_turn(&service_ctx(), plain_turn_request(Some("req-1")))
        .await
        .expect("first submission must be accepted");
    assert_eq!(first.receipt.turn_id, "turn-1");
    let mut events = first.events.take().expect("new turn has an event stream");
    while events.recv().await.is_some() {}

    // Retry with the same key: same turn_id, no new stream, and — the
    // load-bearing assertion — the adapter never saw a second turn.
    let replay = submit_when_gate_frees(&application, plain_turn_request(Some("req-1"))).await;
    assert_eq!(replay.receipt.turn_id, "turn-1");
    assert!(
        replay.events.is_none(),
        "a replay must not open a new stream"
    );
    assert_eq!(
        runtime
            .submissions
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );

    // A different key is a genuinely new turn.
    let second = submit_when_gate_frees(&application, plain_turn_request(Some("req-2"))).await;
    assert_eq!(second.receipt.turn_id, "turn-2");
    assert!(second.events.is_some());
    assert_eq!(
        runtime
            .submissions
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

/// Runtime whose event stream closes without ever producing a terminal
/// event (a crashed runtime process, from the governor's point of view).
struct VanishingRuntime(&'static str);

#[async_trait]
impl AgentRuntime for VanishingRuntime {
    fn runtime_kind(&self) -> &str {
        self.0
    }

    fn capabilities(&self) -> BTreeSet<platform_contracts_agent::RuntimeCapability> {
        BTreeSet::new()
    }

    async fn start(
        &self,
        _request: RuntimeStartRequest,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }
    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Ok(true)
    }

    async fn submit_turn(
        &self,
        _input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        Ok(rx)
    }

    async fn answer_interaction(
        &self,
        _input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn cancel(&self, _request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        Ok(())
    }
}

#[tokio::test]
async fn gate_is_released_after_a_stream_closes_without_a_terminal_event() {
    for runtime_kind in ["test", "xiaoo"] {
        let controlled = runtime_kind == "xiaoo";
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sessions.sqlite");
        let repository = Arc::new(session_core::SqliteSessionRepository::open(&path).unwrap());
        let mut record = test_record();
        record.runtime.runtime_kind = runtime_kind.into();
        record.runtime.state = serde_json::json!({"prior": "workspace boundary"});
        repository.save(record).await.unwrap();
        let application = SessionApplication::new(
            Arc::new(VanishingRuntime(runtime_kind)),
            test_provider_managers(),
            repository,
            Arc::new(FixedTurnId),
            Arc::new(FixedTurnId),
            Arc::new(UnusedEnvironment),
            Arc::new(FixedTurnId),
        );

        let mut submission = application
            .submit_turn(&service_ctx(), plain_turn_request(None))
            .await
            .expect("submission must be accepted");
        let mut events = submission
            .events
            .take()
            .expect("new turn has an event stream");
        let event = events.recv().await.expect("synthesized terminal event");
        let event = serde_json::to_value(event).unwrap();
        assert_eq!(event["kind"], "turn_failed");
        assert_eq!(event["error"]["code"], "event_stream_closed");
        assert_eq!(event["error"]["retryable"], !controlled);
        assert_eq!(
            event["error"]["details"]["previous_state_invalidated"],
            controlled
        );

        let reopened = session_core::SqliteSessionRepository::open(&path).unwrap();
        let saved = reopened.get("runtime-1").await.unwrap().unwrap();
        assert_eq!(saved.status, session_core::SessionStatus::Failed);
        assert_eq!(
            saved.last_error.as_deref(),
            Some("runtime event stream closed before a terminal event")
        );

        assert_eq!(saved.runtime.state.is_null(), controlled);

        // The synthesized failure must also release the single-turn slot.
        submit_when_gate_frees(&application, plain_turn_request(None)).await;
    }
}

struct FullDiskRepository;

#[async_trait]
impl SessionRepository for FullDiskRepository {
    async fn get(&self, _runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        Ok(Some(test_record()))
    }
    async fn save(&self, _record: SessionRecord) -> Result<(), SessionDomainError> {
        Err(SessionDomainError::Internal {
            message: "sqlite save failed: database or disk is full".into(),
            source: None,
        })
    }
    async fn list_active(
        &self,
        _tenant_id: Option<&str>,
        _limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        Ok(SessionListPage {
            sessions: Vec::new(),
            total_active: 0,
        })
    }
}

#[tokio::test]
async fn accepted_turn_reports_failed_terminal_when_disk_full_prevents_state_persistence() {
    let usage = SessionUsage {
        input_tokens: 71,
        output_tokens: 9,
        total_tokens: 80,
    };
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime {
            usage: RuntimeUsage {
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                total_tokens: usage.total_tokens,
            },
            ..Default::default()
        }),
        test_provider_managers(),
        Arc::new(FullDiskRepository),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    // Disk failure must neither swallow the terminal nor strand the turn gate.
    for _ in 0..2 {
        let submission = application
            .submit_turn(&service_ctx(), plain_turn_request(None))
            .await
            .unwrap();
        let mut events = submission.events.unwrap();
        let terminal = tokio::time::timeout(std::time::Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap();
        match terminal {
            SessionEvent::TurnFailed {
                error,
                usage: reported,
                ..
            } => {
                assert_eq!(reported, usage.into());
                assert_eq!(error.code, "runtime_state_persist_failed");
                assert!(error.message.contains("database or disk is full"));
            }
            other => panic!("unpersisted completion must fail: {other:?}"),
        }
        assert!(events.recv().await.is_none());
    }
}

fn test_checkpoint_record() -> session_core::CheckpointRecord {
    let record = test_record();
    session_core::CheckpointRecord {
        checkpoint_id: "checkpoint-1".into(),
        source_runtime_id: record.runtime_id,
        provider_snapshot_id: "snapshot-1".into(),
        runtime_state: record.runtime,
        workspace: record.workspace,
        isolation: record.isolation,
        capabilities: record.capabilities,
        owner_ref: "tenant/tenant-a".into(),
        tenant_id: Some("tenant-a".into()),
        created_by: Some("test".into()),
        created_at_ms: 1,
    }
}

fn checkpoint_manager_record() -> session_core::CheckpointRecord {
    let mut record = test_checkpoint_record();
    record.isolation.metadata = serde_json::json!({"backend_id": "local"});
    record
}

#[tokio::test]
async fn service_can_delete_checkpoint_and_metadata() {
    let repository = Arc::new(session_core::SqliteSessionRepository::open_in_memory().unwrap());
    repository
        .save_checkpoint(checkpoint_manager_record())
        .await
        .unwrap();
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        snapshot_provider_managers(false),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );

    let result = application
        .delete_checkpoint(
            &service_ctx(),
            SessionCheckpointDeleteRequest {
                checkpoint_id: "checkpoint-1".into(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();
    assert!(result.deleted);
    assert_eq!(
        repository.get_checkpoint("checkpoint-1").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn checkpoint_delete_failure_retains_intent_and_hides_checkpoint() {
    let repository = Arc::new(session_core::SqliteSessionRepository::open_in_memory().unwrap());
    repository
        .save_checkpoint(checkpoint_manager_record())
        .await
        .unwrap();
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime {
            ..Default::default()
        }),
        snapshot_provider_managers(true),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    let request = || SessionCheckpointDeleteRequest {
        checkpoint_id: "checkpoint-1".into(),
        lease: Default::default(),
    };
    assert!(matches!(
        application
            .delete_checkpoint(&service_ctx(), request())
            .await,
        Err(SessionDomainError::Unavailable { .. })
    ));
    assert!(repository
        .get_checkpoint("checkpoint-1")
        .await
        .unwrap()
        .is_none());
    let intents = repository.operation_intents().await.unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].0, "delete:checkpoint-1");
    assert_eq!(intents[0].1["checkpoint"], "checkpoint-1");
    assert!(matches!(
        application
            .delete_checkpoint(&service_ctx(), request())
            .await,
        Err(SessionDomainError::NotFound { .. })
    ));
    assert!(application.reconcile_snapshot_intents().await.is_err());
    let retry = repository.operation_intents().await.unwrap();
    assert_eq!(retry[0].1["retry_count"], 1);
    assert!(retry[0].1["last_error"].as_str().is_some());
    application.reconcile_snapshot_intents().await.unwrap();
    assert_eq!(
        repository.operation_intents().await.unwrap()[0].1["retry_count"],
        1
    );
}

// ---- Phase 3b: audit logging (§6) -------------------------------
//
// No `tracing-subscriber` dependency exists in this workspace (only
// `tracing` itself), so this hand-rolls a capture harness — but a naive
// per-test `tracing::subscriber::set_default(...)` (thread-local guard)
// is genuinely racy here and was tried first: `tracing-core`'s callsite
// `Interest` cache and its companion global max-level hint are
// process-wide state, recomputed by *whichever* thread happens to
// construct a `Dispatch` at that moment (`Dispatch::new` registers +
// triggers a rebuild internally). While only one dispatcher has *ever*
// been registered process-wide, that rebuild resolves "the current
// subscriber" via `dispatcher::get_default()` on the *registering*
// thread — which, depending on scheduling, is not necessarily seeing
// the dispatch being constructed yet. Two of these tests each doing
// their own `set_default`/guard-drop dance were observed to
// intermittently clobber the global max-level hint back down while
// another, unrelated, concurrently-running test's events were in
// flight — reproduced empirically (a loop of 5 runs of `cargo test -p
// xgovernor-core application::` failed 3/5 times, a different test each
// time, even after adding an explicit `rebuild_interest_cache()` call).
//
// The fix: install exactly one subscriber, exactly once, as the true
// process-wide default (`set_global_default`, not the thread-local
// `set_default`) behind a `OnceLock` — so there is only ever one
// `Dispatch::new()` call in the whole test binary, and every thread's
// `dispatcher::get_default()` resolves to it directly with no per-test
// registration churn left to race on. Events are bucketed by the
// capturing thread's `ThreadId` so concurrently-running tests (each on
// its own OS thread — `cargo test` schedules one thread per test, and
// `#[tokio::test]` defaults to a current-thread runtime that never
// migrates a task mid-`.await`) don't see each other's events. Each
// test *drains* (not just reads) its own bucket, so a setup call earlier
// in the same test doesn't pollute the assertion.

#[derive(Default)]
struct FieldRecorder(HashMap<String, String>);

impl tracing::field::Visit for FieldRecorder {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

#[derive(Clone, Default)]
struct AuditCapture(Arc<std::sync::Mutex<HashMap<std::thread::ThreadId, Vec<String>>>>);

impl AuditCapture {
    /// Remove and return every "audit"-target event captured so far on
    /// the calling thread, each rendered as a space-joined, key-sorted
    /// `"field=value"` line so assertions can use plain `contains(...)`
    /// checks instead of parsing. Draining (not cloning) means a call
    /// made earlier in the same test (e.g. a setup `open()` before the
    /// `close()` under test) doesn't leak into a later assertion.
    fn drain_events_for_current_thread(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .remove(&std::thread::current().id())
            .unwrap_or_default()
    }
}

impl tracing::Subscriber for AuditCapture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "audit"
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() != "audit" {
            return;
        }
        let mut recorder = FieldRecorder::default();
        event.record(&mut recorder);
        let mut fields: Vec<_> = recorder.0.into_iter().collect();
        fields.sort();
        let line = fields
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(" ");
        self.0
            .lock()
            .unwrap()
            .entry(std::thread::current().id())
            .or_default()
            .push(line);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

/// The one-and-only `AuditCapture`, installed as the process's real
/// global default tracing subscriber on first call. Safe to call from
/// every test — `OnceLock` serializes the install to a single
/// execution; later calls just hand back the same handle.
fn audit_capture() -> AuditCapture {
    static CAPTURE: std::sync::OnceLock<AuditCapture> = std::sync::OnceLock::new();
    CAPTURE
        .get_or_init(|| {
            let capture = AuditCapture::default();
            // `set_global_default` succeeds at most once per process;
            // ignore `Err` from a second racing call (`OnceLock` already
            // guarantees only one of them constructs `capture`, but the
            // registration call itself races against no one once this
            // closure runs, so this is defensive, not load-bearing).
            let _ = tracing::subscriber::set_global_default(capture.clone());
            // Force one recompute against the dispatch we just made the
            // true global default, closing the narrow first-registration
            // race described above for this one-time install too.
            tracing::callsite::rebuild_interest_cache();
            capture
        })
        .clone()
}

#[tokio::test]
async fn open_emits_an_audit_event_with_principal_and_runtime_id_on_success() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let capture = audit_capture();
    capture.drain_events_for_current_thread();

    application
        .open(&service_ctx(), open_request(Default::default()))
        .await
        .expect("open must succeed");

    let events = capture.drain_events_for_current_thread();
    assert_eq!(
        events.len(),
        1,
        "exactly one audit event per call: {events:?}"
    );
    let event = &events[0];
    assert!(event.contains("operation=open"), "{event}");
    assert!(event.contains("principal=test"), "{event}");
    assert!(event.contains("result=ok"), "{event}");
    assert!(
        event.contains("runtime_id=runtime-fixed"),
        "server-assigned runtime_id must be captured, not just the (absent) requested one: {event}"
    );
}

#[tokio::test]
async fn open_emits_an_audit_event_with_the_error_on_a_rejected_request() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let capture = audit_capture();
    capture.drain_events_for_current_thread();
    let ctx = service_ctx();
    let mut request = open_request(Default::default());
    request.runtime_id = Some(String::new());

    application
        .open(&ctx, request)
        .await
        .expect_err("empty runtime id must reject the open");

    let events = capture.drain_events_for_current_thread();
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert!(event.contains("operation=open"), "{event}");
    assert!(event.contains("result=error"), "{event}");
    assert!(event.contains("error="), "{event}");
    assert!(
        event.contains("runtime_id="),
        "a rejected open records its requested runtime id: {event}"
    );
}

#[tokio::test]
async fn close_emits_an_audit_event_using_the_caller_supplied_runtime_id() {
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        Arc::new(MemoryRepository::default()),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    );
    let capture = audit_capture();

    application
        .open(&service_ctx(), open_request(Default::default()))
        .await
        .expect("open must succeed");
    // Discard the `open`'s own audit event — only `close`'s is under test.
    capture.drain_events_for_current_thread();

    application
        .close(
            &service_ctx(),
            "runtime-fixed",
            SessionLeaseClaim::default(),
        )
        .await
        .expect("close must succeed");

    let events = capture.drain_events_for_current_thread();
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert!(event.contains("operation=close"), "{event}");
    assert!(event.contains("runtime_id=runtime-fixed"), "{event}");
    assert!(event.contains("result=ok"), "{event}");
}

#[tokio::test]
async fn external_operations_roundtrip_bytes_and_enforce_identity_lease_and_capabilities() {
    use base64::Engine;
    let dir = tempfile::tempdir().unwrap();
    let providers = test_provider_managers();
    providers["local"]
        .start_instance(
            "runtime-1".into(),
            platform_contracts_sandbox::BackendId("local".into()),
            "test".into(),
            serde_json::json!({"workspace_root":dir.path()}),
        )
        .await
        .unwrap();
    let mut record = test_record();
    record.tenant_id = Some("tenant-a".into());
    record.capabilities.sandbox = [
        SandboxCapability::Exec,
        SandboxCapability::FileRead,
        SandboxCapability::FileWrite,
    ]
    .into_iter()
    .collect();
    let repository = Arc::new(MemoryRepository(Mutex::new(Some(record))));
    let leases = Arc::new(SessionLeaseTable::new());
    leases.acquire("runtime-1", "owner", None, None).await;
    let app = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        providers,
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(leases);
    let lease = SessionLeaseClaim {
        client_id: Some("owner".into()),
        ..Default::default()
    };
    let write = SessionFileWriteRequest {
        runtime_id: "runtime-1".into(),
        path: "nested/data.bin".into(),
        content_base64: base64::engine::general_purpose::STANDARD.encode([0, 1, 255, 128]),
        create_parents: true,
        lease: lease.clone(),
    };
    let mut wrong = write.clone();
    wrong.lease.client_id = Some("intruder".into());
    assert!(matches!(
        app.write_file(&service_ctx(), wrong).await,
        Err(SessionDomainError::LeaseConflict { .. })
    ));
    let result = app.write_file(&service_ctx(), write.clone()).await.unwrap();
    assert_eq!(result.bytes_written, 4);
    let read = app
        .read_file(
            &service_ctx(),
            SessionFileReadRequest {
                runtime_id: "runtime-1".into(),
                path: write.path.clone(),
                lease: lease.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(read.content_base64, write.content_base64);
    let output = app
        .exec(
            &service_ctx(),
            SessionExecRequest {
                runtime_id: "runtime-1".into(),
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "printf hello; printf error >&2; exit 7".into(),
                ],
                cwd: None,
                env: Default::default(),
                timeout_ms: Some(1000),
                lease: lease.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(output.stdout, "hello");
    assert_eq!(output.stderr, "error");
    assert_eq!(output.exit_code, Some(7));
    #[cfg(target_os = "linux")]
    {
        let ctx = service_ctx();
        let marker = dir.path().join("session-command.pid");
        let mut running = Box::pin(app.exec(
            &ctx,
            SessionExecRequest {
                runtime_id: "runtime-1".into(),
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "echo $$ > session-command.pid; exec sleep 30".into(),
                ],
                cwd: Some(dir.path().to_string_lossy().into_owned()),
                env: Default::default(),
                timeout_ms: None,
                lease: lease.clone(),
            },
        ));
        let wait_for_start = async {
            loop {
                if let Some(pid) = std::fs::read_to_string(&marker)
                    .ok()
                    .and_then(|text| text.trim().parse::<u32>().ok())
                {
                    break pid;
                }
                tokio::task::yield_now().await;
            }
        };
        let pid = tokio::select! {
            result = &mut running => panic!("command returned before disconnect: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(5), wait_for_start) => result.unwrap(),
        };
        drop(running);
        assert!(app.write_file(&ctx, write.clone()).await.is_err());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while app.write_file(&ctx, write.clone()).await.is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }
    let mut invalid = write.clone();
    invalid.content_base64 = "!!!".into();
    assert!(matches!(
        app.write_file(&service_ctx(), invalid).await,
        Err(SessionDomainError::InvalidRequest { .. })
    ));
    app.write_file(&service_ctx(), write.clone()).await.unwrap(); // error released the operation claim
    repository
        .0
        .lock()
        .await
        .as_mut()
        .unwrap()
        .capabilities
        .sandbox
        .remove(&SandboxCapability::FileWrite);
    assert!(matches!(
        app.write_file(&service_ctx(), write).await,
        Err(SessionDomainError::UnsupportedCapability { .. })
    ));
}

#[tokio::test]
async fn active_turn_blocks_external_operations_and_checkpoint() {
    let mut record = test_record();
    record.capabilities.sandbox = [SandboxCapability::FileWrite, SandboxCapability::Snapshot]
        .into_iter()
        .collect();
    record
        .capabilities
        .runtime
        .insert(RuntimeCapability::Checkpoint);
    let runtime = Arc::new(HoldingRuntime {
        turn_sender: Mutex::new(None),
        ..Default::default()
    });
    let app = SessionApplication::new(
        runtime,
        test_provider_managers(),
        Arc::new(MemoryRepository(Mutex::new(Some(record)))),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    app.submit_turn(
        &service_ctx(),
        SessionTurnRequest {
            runtime_id: "runtime-1".into(),
            text: "hold".into(),
            entry: Default::default(),
            llm: None,
            reasoning_effort: None,
            client_request_id: None,
            ext: Default::default(),
            lease: Default::default(),
        },
    )
    .await
    .unwrap();
    let write = SessionFileWriteRequest {
        runtime_id: "runtime-1".into(),
        path: "file".into(),
        content_base64: "".into(),
        create_parents: false,
        lease: Default::default(),
    };
    assert!(matches!(
        app.write_file(&service_ctx(), write).await,
        Err(SessionDomainError::Conflict { .. })
    ));
    assert!(matches!(
        app.checkpoint(
            &service_ctx(),
            SessionCheckpointRequest {
                runtime_id: "runtime-1".into(),
                name: None,
                requested_scope: None,
                lease: Default::default()
            }
        )
        .await,
        Err(SessionDomainError::Conflict { .. })
    ));
}

#[path = "application_test/session_contract.rs"]
mod session_contract;

#[path = "application_test/cancel_checkpoint.rs"]
mod cancel_contract;

#[path = "application_test/snapshot_recovery.rs"]
mod snapshot_recovery;

#[tokio::test]
async fn open_registers_the_session_in_the_lease_table_for_the_orphan_reaper() {
    // The orphan reaper only walks `SessionLeaseTable::snapshot()`. A session
    // that is absent from that table is invisible to it, so a client that dies
    // between `open` and its first heartbeat would leak the session and its
    // backend forever.
    let lease_table = Arc::new(SessionLeaseTable::new());
    let repository = Arc::new(MemoryRepository::default());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    let response = application
        .open(
            &service_ctx(),
            SessionOpenRequest {
                runtime_id: None,
                runtime_kind: None,
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: Default::default(),
                deployment: Default::default(),
                requested_capabilities: Default::default(),
                llm: None,
                ext: Default::default(),
                lease: Default::default(),
            },
        )
        .await
        .unwrap();

    let snapshot = lease_table.snapshot().await;
    let entry = snapshot
        .iter()
        .find(|(session_id, _, _)| session_id == &response.runtime_id);
    assert!(
        entry.is_some(),
        "open must register the session in the lease table, otherwise the orphan \
         reaper can never see it and its backend leaks (runtime_id={:?}, table={:?})",
        response.runtime_id,
        snapshot.iter().map(|(id, _, _)| id).collect::<Vec<_>>()
    );
    // The placeholder records "exists, nobody holds it yet": an empty holder so
    // a real client is never displaced, and a fresh timestamp so the entry goes
    // stale on its own if no heartbeat follows.
    assert!(
        entry.unwrap().1.is_empty(),
        "the entry an open registers must not claim a holder"
    );
}

#[tokio::test]
async fn open_claims_the_lease_when_the_open_request_carries_a_client_id() {
    let lease_table = Arc::new(SessionLeaseTable::new());
    let repository = Arc::new(MemoryRepository::default());
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        test_provider_managers(),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(TestEnvironment),
        Arc::new(FixedTurnId),
    )
    .with_lease_table(lease_table.clone());

    let response = application
        .open(
            &service_ctx(),
            SessionOpenRequest {
                runtime_id: None,
                runtime_kind: None,
                conversation_id: "conversation".into(),
                sender_id: "sender".into(),
                workspace: Default::default(),
                deployment: Default::default(),
                requested_capabilities: Default::default(),
                llm: None,
                ext: Default::default(),
                lease: SessionLeaseClaim {
                    client_id: Some("client-a".into()),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();

    let snapshot = lease_table.snapshot().await;
    let holder = snapshot
        .iter()
        .find(|(session_id, _, _)| session_id == &response.runtime_id)
        .map(|(_, holder, _)| holder.as_str());
    assert_eq!(holder, Some("client-a"));
}

#[tokio::test]
async fn unknown_checkpoint_intent_survives_failed_cleanup_and_retries() {
    let repository = Arc::new(session_core::SqliteSessionRepository::open_in_memory().unwrap());
    repository.register_operation_intent("lost-checkpoint", serde_json::json!({
        "kind":"checkpoint", "provider":"local", "runtime_kind":"test", "snapshot_request_id":"lost-checkpoint"
    })).await.unwrap();
    let application = SessionApplication::new(
        Arc::new(CompletingRuntime::default()),
        snapshot_provider_managers(true),
        repository.clone(),
        Arc::new(FixedTurnId),
        Arc::new(FixedTurnId),
        Arc::new(UnusedEnvironment),
        Arc::new(FixedTurnId),
    );
    assert!(application.reconcile_snapshot_intents().await.is_err());
    let intents = repository.operation_intents().await.unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(
        intents[0].1["resolved_snapshots"][0],
        "request:lost-checkpoint"
    );
    assert_eq!(intents[0].1["retry_count"], 1);
}

fn sandbox_request(id: &str, backend: &str) -> SessionOpenRequest {
    let mut request = open_request(Default::default());
    request.runtime_id = Some(id.into());
    request
        .ext
        .insert("test".into(), serde_json::json!({"backend_id": backend}));
    request
}
