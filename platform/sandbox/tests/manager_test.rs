use async_trait::async_trait;
use platform_contracts_operation::capability::exec::ExecRequest;
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::*;
use platform_sandbox::local::LocalProvider;
use platform_sandbox::quota::{InstanceManager, InstanceManagerConfig};
use platform_sandbox::{ActiveLedgerEntry, OperationAttach, ProviderInstanceLedger};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Gate {
    entered: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
}

/// Fake `ProviderLifecycle` with independently controllable create/
/// delete failure injection, used to exercise quota, retry, and
/// pending-release logic without a real provider.
struct FakeLifecycle {
    provider: ProviderKind,
    next_id: AtomicU64,
    fail_create_remaining: AtomicU32,
    fail_create_permanently: AtomicBool,
    lose_create_response: AtomicBool,
    hide_instances: AtomicBool,
    snapshot_absence: Mutex<Option<String>>,
    fail_inspect: AtomicBool,
    fail_delete_remaining: AtomicU32,
    live_instances: Mutex<Vec<ProviderInstance>>,
    create_calls: AtomicU32,
    list_calls: AtomicU32,
    create_ids: Mutex<Vec<Value>>,
    delete_calls: AtomicU32,
    gate: Mutex<Option<Arc<Gate>>>,
    inspect_gate: Mutex<Option<Arc<Gate>>>,
}

impl FakeLifecycle {
    fn new() -> Self {
        Self {
            provider: ProviderKind("fake".into()),
            next_id: AtomicU64::new(0),
            fail_create_remaining: AtomicU32::new(0),
            fail_create_permanently: AtomicBool::new(false),
            lose_create_response: AtomicBool::new(false),
            hide_instances: AtomicBool::new(false),
            snapshot_absence: Mutex::new(None),
            fail_inspect: AtomicBool::new(false),
            fail_delete_remaining: AtomicU32::new(0),
            live_instances: Mutex::new(Vec::new()),
            create_calls: AtomicU32::new(0),
            list_calls: AtomicU32::new(0),
            create_ids: Mutex::new(Vec::new()),
            delete_calls: AtomicU32::new(0),
            gate: Mutex::new(None),
            inspect_gate: Mutex::new(None),
        }
    }

    fn set_gate(&self, gate: Arc<Gate>) {
        *self.gate.lock().unwrap() = Some(gate);
    }

    fn instance(&self, instance_id: String) -> ProviderInstance {
        ProviderInstance {
            backend_id: BackendId("fake".to_string()),
            provider: self.provider.clone(),
            instance_id: ProviderInstanceId(instance_id),
            state: ProviderLifecycleState::Active,
            endpoint: None,
            snapshot: None,
            capabilities: Default::default(),
            resources: Default::default(),
            metadata: Value::Null,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }

    fn next_instance_id(&self) -> String {
        format!("fake-{}", self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    async fn provision(
        &self,
        owner_ref: String,
        correlation: Value,
        metadata_key: &str,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.create_ids
            .lock()
            .unwrap()
            .push(correlation["request_id"].clone());
        self.create_calls.fetch_add(1, Ordering::SeqCst);

        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.proceed.notified().await;
        }

        if self.fail_create_permanently.load(Ordering::SeqCst) {
            return Err(ProviderControlError::InvalidRequest {
                message: "permanent fake create failure".to_string(),
            });
        }
        if should_fail_and_decrement(&self.fail_create_remaining) {
            return Err(ProviderControlError::Transport {
                message: "transient fake create failure".to_string(),
            });
        }
        let mut instance = self.instance(self.next_instance_id());
        if self.provider.0 == "e2b" {
            instance.metadata["platform_metadata"] = serde_json::json!({
                "xgovernor_owner_ref": owner_ref,
            });
            instance.metadata["platform_metadata"][metadata_key] =
                correlation["request_id"].clone();
        }
        self.live_instances.lock().unwrap().push(instance.clone());
        if self.lose_create_response.swap(false, Ordering::SeqCst) {
            return Err(ProviderControlError::Transport {
                message: "lost create response".into(),
            });
        }
        Ok(instance)
    }
}

fn should_fail_and_decrement(counter: &AtomicU32) -> bool {
    loop {
        let current = counter.load(Ordering::SeqCst);
        if current == 0 {
            return false;
        }
        if counter
            .compare_exchange(current, current - 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return true;
        }
    }
}

#[async_trait]
impl ProviderLifecycle for FakeLifecycle {
    async fn create(
        &self,
        _request: ProviderCreateRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.provision(
            _request.owner_ref,
            _request.correlation,
            "xgovernor_create_request",
        )
        .await
    }

    async fn load(
        &self,
        _request: ProviderLoadRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.provision(
            _request.owner_ref,
            _request.correlation,
            "xgovernor_load_request",
        )
        .await
    }

    async fn pause(
        &self,
        _request: ProviderPauseRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        unimplemented!("not exercised: InstanceManager never calls pause()")
    }

    async fn checkpoint(
        &self,
        _request: platform_contracts_sandbox::ProviderCheckpointRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        unimplemented!("not exercised: checkpoint tests")
    }

    async fn delete(
        &self,
        request: ProviderDeleteRequest,
    ) -> Result<ProviderDeleteOutcome, ProviderControlError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        if should_fail_and_decrement(&self.fail_delete_remaining) {
            return Err(ProviderControlError::Transport {
                message: "transient fake delete failure".to_string(),
            });
        }
        if request.snapshot_id.is_some() {
            if let Some(resource_ref) = self.snapshot_absence.lock().unwrap().clone() {
                return Err(ProviderControlError::NotFound { resource_ref });
            }
        }
        if let Some(id) = &request.instance_id {
            self.live_instances
                .lock()
                .unwrap()
                .retain(|instance| instance.instance_id != *id);
        }
        Ok(ProviderDeleteOutcome {
            backend_id: request.backend_id,
            provider: self.provider.clone(),
            instance_id: request.instance_id,
            deleted: true,
            retained_snapshots: Vec::new(),
            deleted_snapshots: Vec::new(),
            correlation: request.correlation,
        })
    }

    async fn inspect(
        &self,
        _request: ProviderInspectRequest,
    ) -> Result<ProviderInstanceStatus, ProviderControlError> {
        if self.fail_inspect.load(Ordering::SeqCst) {
            return Err(ProviderControlError::Transport {
                message: "offline".into(),
            });
        }
        let id = _request.instance_id.unwrap();
        let i = self
            .live_instances
            .lock()
            .unwrap()
            .iter()
            .find(|i| i.instance_id == id)
            .cloned();
        let gate = self.inspect_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.proceed.notified().await;
        }
        let i = i.ok_or_else(|| ProviderControlError::NotFound {
            resource_ref: id.0.clone(),
        })?;
        Ok(ProviderInstanceStatus {
            backend_id: i.backend_id,
            provider: i.provider,
            instance_id: Some(id),
            state: i.state,
            endpoint: i.endpoint,
            snapshot: i.snapshot,
            capabilities: i.capabilities,
            resources: i.resources,
            last_error: None,
            metadata: i.metadata,
            updated_at_ms: 0,
        })
    }

    async fn list_instances(&self) -> Result<Vec<ProviderInstance>, ProviderControlError> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        if self.hide_instances.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        Ok(self.live_instances.lock().unwrap().clone())
    }
}

struct FakeBackend {
    id: String,
}

#[async_trait]
impl OperationBackend for FakeBackend {
    fn backend_id(&self) -> &str {
        &self.id
    }
    fn capabilities(&self) -> platform_contracts_operation::OperationBackendCapabilities {
        unimplemented!("not exercised by these tests")
    }
    fn paths(&self) -> &dyn platform_contracts_operation::capability::OperationPathResolver {
        unimplemented!("not exercised by these tests")
    }
    fn files(&self) -> &dyn platform_contracts_operation::capability::OperationFileSystem {
        unimplemented!("not exercised by these tests")
    }
    fn search(&self) -> &dyn platform_contracts_operation::capability::OperationSearch {
        unimplemented!("not exercised by these tests")
    }
    fn exec(&self) -> &dyn platform_contracts_operation::capability::OperationExec {
        unimplemented!("not exercised by these tests")
    }
    fn export(&self) -> &dyn platform_contracts_operation::capability::OperationExport {
        unimplemented!("not exercised by these tests")
    }
    async fn shutdown(&self) -> Result<(), platform_contracts_operation::OperationError> {
        Ok(())
    }
}

struct FakeAttach {
    calls: AtomicU32,
    fail: AtomicBool,
    missing: AtomicBool,
    gate: Mutex<Option<Arc<Gate>>>,
}

impl FakeAttach {
    fn new() -> Self {
        Self {
            calls: AtomicU32::new(0),
            fail: AtomicBool::new(false),
            missing: AtomicBool::new(false),
            gate: Mutex::new(None),
        }
    }
}

#[async_trait]
impl OperationAttach for FakeAttach {
    async fn attach(
        &self,
        instance: &ProviderInstance,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.proceed.notified().await;
        }
        if self.missing.load(Ordering::SeqCst) {
            return Err(ProviderControlError::NotFound {
                resource_ref: instance.instance_id.0.clone(),
            });
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(ProviderControlError::Transport {
                message: "fake attach failure".to_string(),
            });
        }
        Ok(Arc::new(FakeBackend {
            id: instance.instance_id.0.clone(),
        }))
    }
}

#[derive(Default)]
struct FakeLedger {
    rows: Mutex<HashMap<String, ActiveLedgerEntry>>,
    fail_record_created: AtomicBool,
    cleanup_calls: AtomicU32,
    scan_gate: Mutex<Option<Arc<Gate>>>,
}

#[async_trait]
impl ProviderInstanceLedger for FakeLedger {
    async fn record_created(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        if self.fail_record_created.load(Ordering::SeqCst) {
            return Err(ProviderControlError::Transport {
                message: "fake ledger write failure".to_string(),
            });
        }
        self.rows.lock().unwrap().insert(
            runtime_id.to_string(),
            ActiveLedgerEntry {
                runtime_id: runtime_id.to_string(),
                owner_ref: owner_ref.to_string(),
                instance: instance.clone(),
            },
        );
        Ok(())
    }

    async fn mark_pending_cleanup(
        &self,
        runtime_id: &str,
        _instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        self.cleanup_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(entry) = self.rows.lock().unwrap().get_mut(runtime_id) {
            entry.instance.state = ProviderLifecycleState::Deleting;
        }
        Ok(())
    }

    async fn record_deleted(
        &self,
        runtime_id: &str,
        _instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        self.rows.lock().unwrap().remove(runtime_id);
        Ok(())
    }

    async fn list_active(
        &self,
        provider: &ProviderKind,
    ) -> Result<Vec<ActiveLedgerEntry>, ProviderControlError> {
        let entries = self
            .rows
            .lock()
            .unwrap()
            .values()
            .filter(|entry| entry.instance.provider == *provider)
            .cloned()
            .collect();
        let gate = self.scan_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.proceed.notified().await;
        }
        Ok(entries)
    }
}

fn manager_with(max_global: usize) -> (Arc<InstanceManager>, Arc<FakeLifecycle>, Arc<FakeLedger>) {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());
    let manager = Arc::new(InstanceManager::new(
        lifecycle.clone() as Arc<dyn ProviderLifecycle>,
        attach as Arc<dyn OperationAttach>,
        ledger.clone() as Arc<dyn ProviderInstanceLedger>,
        ProviderKind("fake".to_string()),
        InstanceManagerConfig::new(max_global),
    ));
    (manager, lifecycle, ledger)
}

async fn start(
    manager: &InstanceManager,
    runtime_id: &str,
    owner_ref: &str,
) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
    manager
        .start_instance(
            runtime_id.to_string(),
            BackendId("fake".into()),
            owner_ref.to_string(),
            Value::Null,
        )
        .await
}

async fn destroy(manager: &InstanceManager, runtime_id: &str) -> Result<(), ProviderControlError> {
    let target = manager.cleanup_target(runtime_id).await?;
    if let Some(cleanup) = manager.lock_cleanup_target(&target).await? {
        cleanup.destroy().await?;
    }
    Ok(())
}

fn expect_err<T>(result: Result<T, ProviderControlError>) -> ProviderControlError {
    match result {
        Ok(_) => panic!("expected Err, got Ok"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn global_cap_applies_to_session_and_run_owners_and_releases_capacity() {
    let (manager, lifecycle, _) = manager_with(2);
    start(&manager, "session-1", "service").await.unwrap();
    start(&manager, "run-1", "admin").await.unwrap();
    let error = expect_err(start(&manager, "run-2", "admin").await);
    assert!(matches!(
        error,
        ProviderControlError::ResourceLimitExceeded {
            current: 2,
            max: 2,
            ..
        }
    ));
    assert_eq!(lifecycle.create_calls.load(Ordering::SeqCst), 2);
    manager.stop_instance("session-1").await.unwrap();
    start(&manager, "run-2", "admin").await.unwrap();
    assert_eq!(manager.global_active_count(), 2);
}

#[tokio::test]
async fn session_and_run_processes_share_durable_capacity() {
    use platform_sandbox::SqliteProviderInstanceLedger;
    use std::path::PathBuf;

    const CHILD_DIR: &str = "XGOVERNOR_CAPACITY_TEST_DEPLOYMENT";
    let instance_manager = |lifecycle: Arc<FakeLifecycle>, ledger| {
        Arc::new(InstanceManager::new(
            lifecycle,
            Arc::new(FakeAttach::new()),
            Arc::new(ledger),
            ProviderKind("fake".into()),
            InstanceManagerConfig::new(1),
        ))
    };

    if let Some(root) = std::env::var_os(CHILD_DIR) {
        let root = PathBuf::from(root);
        let lifecycle = Arc::new(FakeLifecycle::new());
        let run = instance_manager(
            lifecycle.clone(),
            SqliteProviderInstanceLedger::open_with_deployment_quota(
                &root.join("run.sqlite"),
                &root.join("xgovernor.db"),
                "test-run",
            )
            .unwrap(),
        );
        let started = start(&run, "run-instance", "run-owner").await;
        if std::env::var_os("XGOVERNOR_CAPACITY_TEST_RELEASED").is_some() {
            started.unwrap();
            run.stop_instance("run-instance").await.unwrap();
        } else {
            assert!(matches!(
                expect_err(started),
                ProviderControlError::ResourceLimitExceeded {
                    current: 1,
                    max: 1,
                    ..
                }
            ));
            assert_eq!(lifecycle.create_calls.load(Ordering::SeqCst), 0);
        }
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let lifecycle = Arc::new(FakeLifecycle::new());
    let session = instance_manager(
        lifecycle.clone(),
        SqliteProviderInstanceLedger::open(&root.path().join("xgovernor.db")).unwrap(),
    );
    let gate = Arc::new(Gate {
        entered: tokio::sync::Notify::new(),
        proceed: tokio::sync::Notify::new(),
    });
    lifecycle.set_gate(gate.clone());
    let pending = {
        let session = session.clone();
        tokio::spawn(async move { start(&session, "session-instance", "service").await })
    };
    gate.entered.notified().await;

    let run_process = |released| {
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "session_and_run_processes_share_durable_capacity",
            ])
            .env(CHILD_DIR, root.path());
        if released {
            command.env("XGOVERNOR_CAPACITY_TEST_RELEASED", "1");
        }
        command
    };
    let rejected = run_process(false).output().await.unwrap();
    gate.proceed.notify_one();
    pending.await.unwrap().unwrap();
    assert!(
        rejected.status.success(),
        "{} {}",
        String::from_utf8_lossy(&rejected.stdout),
        String::from_utf8_lossy(&rejected.stderr)
    );
    session.stop_instance("session-instance").await.unwrap();
    let admitted = run_process(true).output().await.unwrap();
    assert!(
        admitted.status.success(),
        "{} {}",
        String::from_utf8_lossy(&admitted.stdout),
        String::from_utf8_lossy(&admitted.stderr)
    );
}

#[tokio::test]
async fn stop_instance_releases_the_slot_and_removes_the_registry_entry() {
    let (manager, lifecycle, _ledger) = manager_with(10);
    let first = manager
        .start_acquired_instance(
            "r1".into(),
            BackendId("fake".into()),
            "owner-a".into(),
            serde_json::json!({}),
        )
        .await
        .unwrap();
    assert_eq!(manager.active_count("owner-a"), 1);

    manager.stop_instance("r1").await.unwrap();
    assert_eq!(manager.active_count("owner-a"), 0);
    assert!(matches!(
        expect_err(manager.backend_for("r1")),
        ProviderControlError::NotFound { .. }
    ));

    // Stale compensation must preserve a new acquisition under the same runtime ID.
    start(&manager, "r1", "owner-a").await.unwrap();
    assert!(matches!(
        manager.stop_acquired(&first).await,
        Err(ProviderControlError::NotFound { .. })
    ));
    assert_eq!(lifecycle.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(manager.active_count("owner-a"), 1);
}

#[tokio::test]
async fn duplicate_start_instance_on_an_already_registered_runtime_id_is_conflict() {
    let (manager, _lifecycle, _ledger) = manager_with(10);
    start(&manager, "r1", "owner-a").await.unwrap();
    let error = expect_err(start(&manager, "r1", "owner-a").await);
    assert!(matches!(error, ProviderControlError::Conflict { .. }));
    // The original registration must be untouched.
    assert_eq!(manager.active_count("owner-a"), 1);
}

/// The regression test for the bug `ProviderBoundRuntime`'s own module
/// doc flagged as deliberately unfixed: two genuinely concurrent
/// `start_instance` calls for the same `runtime_id` must not both
/// proceed to create a provider instance. Uses a `Gate` to force
/// call A to sit *inside* `create()` (holding the runtime_id lock) while
/// call B is spawned and attempts to acquire that same lock — proving B
/// blocks on the lock (not on a data race that happens to usually work)
/// before A is allowed to finish.
#[tokio::test]
async fn concurrent_start_instance_for_the_same_runtime_id_is_serialized() {
    let (manager, lifecycle, _ledger) = manager_with(10);
    let gate = Arc::new(Gate {
        entered: tokio::sync::Notify::new(),
        proceed: tokio::sync::Notify::new(),
    });
    lifecycle.set_gate(gate.clone());

    let task_a = {
        let manager = Arc::clone(&manager);
        tokio::spawn(async move { start(&manager, "r1", "owner-a").await })
    };

    // Wait until call A is inside create(), blocked on gate.proceed —
    // it is holding the runtime_id lock the whole time.
    gate.entered.notified().await;

    let task_b = {
        let manager = Arc::clone(&manager);
        tokio::spawn(async move { start(&manager, "r1", "owner-a").await })
    };

    // Give B a chance to actually reach and start waiting on the lock
    // (cooperative yields are sufficient/deterministic on a
    // current-thread runtime; no real preemption needed).
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // create_calls must still be 1: B cannot have reached create() yet,
    // since it is blocked on the same runtime_id lock A is holding.
    assert_eq!(lifecycle.create_calls.load(Ordering::SeqCst), 1);

    gate.proceed.notify_one();

    let result_a = task_a.await.unwrap();
    let result_b = task_b.await.unwrap();

    let outcomes = [result_a.is_ok(), result_b.is_ok()];
    assert_eq!(
        outcomes.iter().filter(|ok| **ok).count(),
        1,
        "exactly one of the two concurrent start_instance calls must succeed"
    );
    let error = if result_a.is_err() {
        expect_err(result_a)
    } else {
        expect_err(result_b)
    };
    assert!(matches!(error, ProviderControlError::Conflict { .. }));
    assert_eq!(manager.active_count("owner-a"), 1);
}

#[tokio::test]
async fn attach_failure_triggers_compensating_delete_and_quota_rollback() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    attach.fail.store(true, Ordering::SeqCst);
    let ledger = Arc::new(FakeLedger::default());
    let manager = InstanceManager::new(
        lifecycle.clone() as Arc<dyn ProviderLifecycle>,
        attach as Arc<dyn OperationAttach>,
        ledger as Arc<dyn ProviderInstanceLedger>,
        ProviderKind("fake".to_string()),
        InstanceManagerConfig::new(10),
    );

    let error = expect_err(start(&manager, "r1", "owner-a").await);
    assert!(matches!(error, ProviderControlError::Transport { .. }));
    assert_eq!(
        manager.active_count("owner-a"),
        0,
        "quota reservation must be rolled back"
    );
    assert_eq!(
        lifecycle.delete_calls.load(Ordering::SeqCst),
        1,
        "the instance create() succeeded on must be compensating-deleted"
    );
    assert!(manager.backend_for("r1").is_err());
}

#[tokio::test]
async fn ledger_write_failure_triggers_compensating_delete_and_quota_rollback() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());
    ledger.fail_record_created.store(true, Ordering::SeqCst);
    let manager = InstanceManager::new(
        lifecycle.clone() as Arc<dyn ProviderLifecycle>,
        attach as Arc<dyn OperationAttach>,
        ledger as Arc<dyn ProviderInstanceLedger>,
        ProviderKind("fake".to_string()),
        InstanceManagerConfig::new(10),
    );

    let error = expect_err(start(&manager, "r1", "owner-a").await);
    assert!(matches!(error, ProviderControlError::Transport { .. }));
    assert_eq!(manager.active_count("owner-a"), 0);
    assert_eq!(lifecycle.delete_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn create_retries_a_transient_error_then_succeeds() {
    let (manager, lifecycle, _ledger) = manager_with(10);
    lifecycle.fail_create_remaining.store(2, Ordering::SeqCst);

    let backend = start(&manager, "r1", "owner-a").await.unwrap();
    assert_eq!(backend.backend_id(), "fake-0");
    assert_eq!(lifecycle.create_calls.load(Ordering::SeqCst), 3);
    let ids = lifecycle.create_ids.lock().unwrap();
    assert!(ids[0].as_str().is_some());
    assert!(ids.iter().all(|id| id == &ids[0]));

    assert_eq!(manager.active_count("owner-a"), 1);
}

#[tokio::test]
async fn create_exhausts_retries_and_rolls_back_quota() {
    let (manager, lifecycle, _ledger) = manager_with(10);
    lifecycle.fail_create_remaining.store(100, Ordering::SeqCst);

    let error = expect_err(start(&manager, "r1", "owner-a").await);
    assert!(matches!(error, ProviderControlError::Transport { .. }));
    // Default RetryPolicy::max_attempts is 3.
    assert_eq!(lifecycle.create_calls.load(Ordering::SeqCst), 3);
    assert_eq!(manager.active_count("owner-a"), 0);
}

#[tokio::test]
async fn create_does_not_retry_non_retryable_errors() {
    let (manager, lifecycle, _ledger) = manager_with(10);
    lifecycle
        .fail_create_permanently
        .store(true, Ordering::SeqCst);

    let error = expect_err(start(&manager, "r1", "owner-a").await);
    assert!(matches!(error, ProviderControlError::InvalidRequest { .. }));
    assert_eq!(
        lifecycle.create_calls.load(Ordering::SeqCst),
        1,
        "a non-retryable error must not be retried even though max_attempts > 1"
    );
}

// `start_paused = true` + explicit `time::advance` makes the backoff
// wait deterministic instead of racing a real 200ms sleep against
// however long test setup happens to take.
#[tokio::test(start_paused = true)]
async fn delete_failure_is_queued_and_a_manual_retry_sweep_eventually_cleans_up() {
    let (manager, lifecycle, ledger) = manager_with(10);
    start(&manager, "r1", "owner-a").await.unwrap();

    lifecycle.fail_delete_remaining.store(1, Ordering::SeqCst);
    let error = expect_err(manager.stop_instance("r1").await);
    assert!(matches!(error, ProviderControlError::Transport { .. }));
    assert_eq!(manager.pending_release_count(), 1);
    // Registry entry and quota reservation both survive a failed delete.
    assert_eq!(manager.active_count("owner-a"), 1);
    assert!(manager.backend_for("r1").is_ok());
    assert_eq!(ledger.rows.lock().unwrap().len(), 1);

    // fail_delete_remaining is now 0 — the next attempt (once its
    // backoff has actually elapsed) succeeds.
    tokio::time::advance(Duration::from_millis(250)).await;
    manager.retry_pending_releases_once().await;

    assert_eq!(manager.pending_release_count(), 0);
    assert_eq!(manager.active_count("owner-a"), 0);
    assert!(manager.backend_for("r1").is_err());
    assert_eq!(ledger.rows.lock().unwrap().len(), 0);
}

#[tokio::test]
async fn retry_sweep_before_backoff_elapses_is_a_noop() {
    let (manager, lifecycle, _ledger) = manager_with(10);
    start(&manager, "r1", "owner-a").await.unwrap();

    lifecycle.fail_delete_remaining.store(100, Ordering::SeqCst);
    manager.stop_instance("r1").await.unwrap_err();
    assert_eq!(manager.pending_release_count(), 1);

    // Backoff has not elapsed yet (base_delay defaults to 200ms) — an
    // immediate sweep must leave the entry queued, not spin it away.
    manager.retry_pending_releases_once().await;
    assert_eq!(
        manager.pending_release_count(),
        1,
        "an immediate re-sweep before backoff elapses must not drop the entry"
    );
}

#[tokio::test]
async fn reconcile_rehydrates_registry_and_quota_from_the_ledger() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());

    // Simulate state that survived a restart: the provider still
    // reports the instance live, and the ledger still has the row, but
    // this fresh InstanceManager's in-memory registry/quota knows
    // nothing about it yet.
    let instance = lifecycle.instance("fake-restart-survivor".to_string());
    lifecycle
        .live_instances
        .lock()
        .unwrap()
        .push(instance.clone());
    ledger.rows.lock().unwrap().insert(
        "runtime-restart-1".to_string(),
        ActiveLedgerEntry {
            runtime_id: "runtime-restart-1".to_string(),
            owner_ref: "owner-a".to_string(),
            instance,
        },
    );

    let manager = InstanceManager::new(
        lifecycle as Arc<dyn ProviderLifecycle>,
        attach as Arc<dyn OperationAttach>,
        ledger as Arc<dyn ProviderInstanceLedger>,
        ProviderKind("fake".to_string()),
        InstanceManagerConfig::new(10),
    );

    assert_eq!(manager.active_count("owner-a"), 0);
    let outcome = manager.reconcile().await.unwrap();
    assert_eq!(outcome.confirmed.len(), 1);
    assert!(outcome.orphaned.is_empty());
    assert_eq!(manager.active_count("owner-a"), 1);
    assert_eq!(manager.global_active_count(), 1);
    assert!(manager.backend_for("runtime-restart-1").is_ok());
    manager.reconcile().await.unwrap();
    assert_eq!(manager.active_count("owner-a"), 1);
    assert_eq!(manager.global_active_count(), 1);
}

/// Regression test for the real E2E finding (`docs/pi_session_restore_
/// plan.md` §1.4, F11 leak): a `runtime_id` whose in-memory registry
/// entry is gone (simulating a fresh post-restart manager that has not
/// run `reconcile`/`attach`) but whose ledger row is still `Active`
/// must still get its provider instance destroyed — `destroy_by_
/// runtime_id` must fall back to a direct ledger-driven delete rather
/// than reporting `NotFound` and leaving the sandbox running.
#[tokio::test]
async fn destroy_by_runtime_id_falls_back_to_a_ledger_driven_delete_when_the_registry_is_empty() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());

    let instance = lifecycle.instance("fake-post-restart".to_string());
    lifecycle
        .live_instances
        .lock()
        .unwrap()
        .push(instance.clone());
    ledger.rows.lock().unwrap().insert(
        "runtime-post-restart-1".to_string(),
        ActiveLedgerEntry {
            runtime_id: "runtime-post-restart-1".to_string(),
            owner_ref: "owner-a".to_string(),
            instance,
        },
    );

    let manager = InstanceManager::new(
        lifecycle.clone() as Arc<dyn ProviderLifecycle>,
        attach as Arc<dyn OperationAttach>,
        ledger.clone() as Arc<dyn ProviderInstanceLedger>,
        ProviderKind("fake".to_string()),
        InstanceManagerConfig::new(10),
    );

    // Deliberately no `reconcile()` call here: the in-memory registry
    // knows nothing about "runtime-post-restart-1", exactly like a
    // freshly-started daemon that closes a session before anything else
    // has touched it.
    assert!(manager.backend_for("runtime-post-restart-1").is_err());

    destroy(&manager, "runtime-post-restart-1")
        .await
        .expect("ledger-driven fallback delete must succeed");

    assert_eq!(
        lifecycle.delete_calls.load(Ordering::SeqCst),
        1,
        "the provider instance must actually be deleted, not silently skipped"
    );
    assert!(
        ledger
            .rows
            .lock()
            .unwrap()
            .get("runtime-post-restart-1")
            .is_none()
            || !lifecycle
                .live_instances
                .lock()
                .unwrap()
                .iter()
                .any(|i| i.instance_id.0 == "fake-post-restart"),
        "the underlying provider instance must no longer be live"
    );

    // A second call (nothing left, ledger row now soft-deleted) is still
    // a clean no-op success, not an error.
    destroy(&manager, "runtime-post-restart-1")
        .await
        .expect("destroying an already-gone runtime_id must be a no-op success");
}

#[tokio::test]
async fn reconcile_orphans_a_ledger_row_the_provider_no_longer_reports() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());

    // Ledger believes it's active, but re-attaching disagrees — e.g. it
    // was deleted out-of-band. `attach()` is now the sole liveness
    // oracle reconcile relies on (see reconcile's doc comment), so this
    // is modeled by making `FakeAttach` fail, not by leaving
    // `lifecycle`'s `list_instances()` empty (which no longer has any
    // bearing on reconcile's outcome).
    attach.missing.store(true, Ordering::SeqCst);
    ledger.rows.lock().unwrap().insert(
        "runtime-orphan-1".to_string(),
        ActiveLedgerEntry {
            runtime_id: "runtime-orphan-1".to_string(),
            owner_ref: "owner-a".to_string(),
            instance: lifecycle.instance("fake-gone".to_string()),
        },
    );

    let manager = InstanceManager::new(
        lifecycle as Arc<dyn ProviderLifecycle>,
        attach as Arc<dyn OperationAttach>,
        ledger.clone() as Arc<dyn ProviderInstanceLedger>,
        ProviderKind("fake".to_string()),
        InstanceManagerConfig::new(10),
    );

    let outcome = manager.reconcile().await.unwrap();
    assert!(outcome.confirmed.is_empty());
    assert_eq!(outcome.orphaned.len(), 1);
    assert_eq!(manager.active_count("owner-a"), 0);
    assert!(
        ledger.rows.lock().unwrap().is_empty(),
        "orphan must be soft-deleted from the ledger"
    );
}

/// End-to-end confidence check against a real provider (not a fake),
/// mirroring `platform_sandbox::binding::ProviderBoundRuntime`'s original test of
/// the same name/shape — proves the new crate's wiring still drives a
/// real local sandbox exec, not just the fakes above.
#[tokio::test]
async fn start_instance_then_backend_for_returns_a_working_backend_against_a_real_provider() {
    let workspace = std::env::temp_dir().join(format!(
        "xgovernor-manager-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&workspace).unwrap();

    let local = Arc::new(LocalProvider::new());
    let lifecycle: Arc<dyn ProviderLifecycle> = local.clone();
    let attach: Arc<dyn OperationAttach> = local;
    let ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
        platform_sandbox::SqliteProviderInstanceLedger::open_in_memory()
            .expect("open in-memory ledger"),
    );
    let manager = InstanceManager::new(
        lifecycle,
        attach,
        ledger,
        ProviderKind("local".to_string()),
        InstanceManagerConfig::new(100),
    );

    let backend = manager
        .start_instance(
            "runtime-1".to_string(),
            BackendId("local".to_string()),
            "test-owner".to_string(),
            serde_json::json!({ "workspace_root": workspace.to_string_lossy() }),
        )
        .await
        .expect("start_instance should succeed");

    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "echo".to_string(),
            args: vec!["hello".to_string()],
            shell: None,
            cwd: None,
            timeout_ms: Some(5_000),
            env: None,
            extra: None,
        })
        .await
        .expect("exec should succeed through the attached backend");
    assert_eq!(result.exit_code, Some(0));

    manager
        .stop_instance("runtime-1")
        .await
        .expect("stop_instance should succeed");

    let _ = std::fs::remove_dir_all(&workspace);
}

/// Real E2E regression test for Fix B's local half (Finding 1, root
/// cause B): a `LocalProvider` started, persisted to a real (file-
/// backed, not in-memory) SQLite ledger, then "restarted" by
/// constructing a brand-new `LocalProvider` (empty in-memory registry,
/// exactly what happens on every daemon restart) plus a brand-new
/// `InstanceManager` pointed at the same ledger file. Before Fix B,
/// `reconcile()` on the restarted manager would have orphaned this row
/// unconditionally — first because `list_instances()` on a fresh
/// `LocalProvider` is always empty (the old gate this test would have
/// tripped), and second because `LocalProvider::attach()` was a
/// registry-only lookup that could never succeed cold. This proves both
/// halves of the fix together: `reconcile()` no longer gates on
/// `list_instances()`, and `attach()` can rebuild a working backend from
/// `provider_options` persisted on `ProviderInstance.metadata` alone.
#[tokio::test]
async fn reconcile_after_restart_rebuilds_a_local_instance_from_the_ledger_alone() {
    let workspace = std::env::temp_dir().join(format!(
        "xgovernor-manager-restart-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&workspace).unwrap();
    let ledger_path = std::env::temp_dir().join(format!(
        "xgovernor-manager-restart-test-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    {
        // "Before restart": start an instance and let it persist to the
        // real ledger file, then drop everything (provider included) —
        // nothing here survives into the next block except the ledger
        // file on disk and the workspace directory.
        let local = Arc::new(LocalProvider::new());
        let lifecycle: Arc<dyn ProviderLifecycle> = local.clone();
        let attach: Arc<dyn OperationAttach> = local;
        let ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
            platform_sandbox::SqliteProviderInstanceLedger::open(&ledger_path)
                .expect("open file-backed ledger"),
        );
        let manager = InstanceManager::new(
            lifecycle,
            attach,
            ledger,
            ProviderKind("local".to_string()),
            InstanceManagerConfig::new(100),
        );

        manager
            .start_instance(
                "runtime-restart-e2e".to_string(),
                BackendId("local".to_string()),
                "test-owner".to_string(),
                serde_json::json!({ "workspace_root": workspace.to_string_lossy() }),
            )
            .await
            .expect("start_instance should succeed");
    }

    // "After restart": brand-new provider (empty registry), brand-new
    // manager, same ledger file.
    let restarted_local = Arc::new(LocalProvider::new());
    let restarted_lifecycle: Arc<dyn ProviderLifecycle> = restarted_local.clone();
    let restarted_attach: Arc<dyn OperationAttach> = restarted_local;
    let restarted_ledger: Arc<dyn ProviderInstanceLedger> = Arc::new(
        platform_sandbox::SqliteProviderInstanceLedger::open(&ledger_path)
            .expect("reopen file-backed ledger"),
    );
    let restarted_manager = InstanceManager::new(
        restarted_lifecycle,
        restarted_attach,
        restarted_ledger,
        ProviderKind("local".to_string()),
        InstanceManagerConfig::new(100),
    );

    let outcome = restarted_manager
        .reconcile()
        .await
        .expect("reconcile should succeed");
    assert_eq!(
        outcome.confirmed.len(),
        1,
        "the ledger row must be confirmed live, not orphaned, after restart"
    );
    assert!(outcome.orphaned.is_empty());

    let backend = restarted_manager
        .backend_for("runtime-restart-e2e")
        .expect("backend_for should find the reconciled instance");
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "echo".to_string(),
            args: vec!["reattached-after-restart".to_string()],
            shell: None,
            cwd: None,
            timeout_ms: Some(5_000),
            env: None,
            extra: None,
        })
        .await
        .expect("exec through the reattached backend should succeed");
    assert_eq!(result.exit_code, Some(0));
    assert!(String::from_utf8_lossy(&result.stdout).contains("reattached-after-restart"));

    let _ = std::fs::remove_dir_all(&workspace);
    let _ = std::fs::remove_file(&ledger_path);
}

#[tokio::test]
async fn reconcile_skips_a_scanned_deleting_generation_after_runtime_id_reuse() {
    let (manager, lifecycle, ledger) = manager_with(4);
    start(&manager, "reused", "owner").await.unwrap();
    lifecycle.fail_delete_remaining.store(1, Ordering::SeqCst);
    assert!(manager.stop_instance("reused").await.is_err());
    assert_eq!(
        ledger.rows.lock().unwrap()["reused"].instance.state,
        ProviderLifecycleState::Deleting,
    );
    let gate = Arc::new(Gate {
        entered: tokio::sync::Notify::new(),
        proceed: tokio::sync::Notify::new(),
    });
    *ledger.scan_gate.lock().unwrap() = Some(gate.clone());
    let sweep = tokio::spawn({
        let manager = manager.clone();
        async move { manager.reconcile().await }
    });
    gate.entered.notified().await;

    manager.stop_instance("reused").await.unwrap();
    // Reuse the provider's instance ID too, so only the generation distinguishes the acquisitions.
    lifecycle.next_id.store(0, Ordering::SeqCst);
    let new = start(&manager, "reused", "owner").await.unwrap();
    let calls_before = (
        ledger.cleanup_calls.load(Ordering::SeqCst),
        lifecycle.delete_calls.load(Ordering::SeqCst),
    );
    gate.proceed.notify_one();

    assert!(sweep.await.unwrap().unwrap().orphaned.is_empty());
    assert_eq!(
        (
            ledger.cleanup_calls.load(Ordering::SeqCst),
            lifecycle.delete_calls.load(Ordering::SeqCst)
        ),
        calls_before,
    );
    assert!(Arc::ptr_eq(&new, &manager.backend_for("reused").unwrap()));
    assert_eq!(lifecycle.live_instances.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn reconcile_discards_stale_active_inspect_and_attach_after_id_reuse() {
    for registered in [true, false] {
        let kind = ProviderKind("docker".into());
        let lifecycle = Arc::new(FakeLifecycle {
            provider: kind.clone(),
            ..FakeLifecycle::new()
        });
        let attach = Arc::new(FakeAttach::new());
        let ledger =
            Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open_in_memory().unwrap());
        let make_manager = || {
            Arc::new(InstanceManager::new(
                lifecycle.clone(),
                attach.clone(),
                ledger.clone(),
                kind.clone(),
                InstanceManagerConfig::new(4),
            ))
        };
        let manager = make_manager();
        start(&manager, "reused", "old-owner").await.unwrap();
        let old = ledger
            .recorded_instance(&kind, "reused")
            .await
            .unwrap()
            .unwrap();

        let gate = Arc::new(Gate {
            entered: tokio::sync::Notify::new(),
            proceed: tokio::sync::Notify::new(),
        });
        let manager = if registered {
            lifecycle.live_instances.lock().unwrap().clear();
            *lifecycle.inspect_gate.lock().unwrap() = Some(gate.clone());
            manager
        } else {
            *attach.gate.lock().unwrap() = Some(gate.clone());
            make_manager()
        };
        let sweep = tokio::spawn({
            let manager = manager.clone();
            async move { manager.reconcile().await }
        });
        let new = tokio::time::timeout(Duration::from_secs(5), async {
            gate.entered.notified().await;
            destroy(&manager, "reused").await.unwrap();
            lifecycle.next_id.store(0, Ordering::SeqCst);
            start(&manager, "reused", "new-owner").await.unwrap()
        })
        .await
        .expect("foreground must be able to reuse the ID while provider I/O is paused");
        let current = ledger
            .recorded_instance(&kind, "reused")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.provider, old.provider);
        assert_eq!(current.instance_id, old.instance_id);
        assert_ne!(current.metadata, old.metadata);

        gate.proceed.notify_one();
        let outcome = sweep.await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&new, &manager.backend_for("reused").unwrap()));
        assert!(outcome.confirmed.is_empty());
        assert!(outcome.orphaned.is_empty());
        assert_eq!(manager.global_active_count(), 1);
        assert_eq!(
            ledger.recorded_instance(&kind, "reused").await.unwrap(),
            Some(current)
        );
    }
}

#[tokio::test]
async fn active_reconciliation_cannot_publish_or_settle_a_sqlite_deleting_row() {
    use platform_sandbox::SqliteProviderInstanceLedger;

    for missing in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("ledger.db");
        let kind = ProviderKind("fake".into());
        let lifecycle = Arc::new(FakeLifecycle::new());
        let attach = Arc::new(FakeAttach::new());
        let ledger = Arc::new(SqliteProviderInstanceLedger::open(&path).unwrap());
        let manager = || {
            InstanceManager::new(
                lifecycle.clone(),
                attach.clone(),
                ledger.clone(),
                kind.clone(),
                InstanceManagerConfig::new(1),
            )
        };
        start(&manager(), "pending", "owner").await.unwrap();
        let manager = Arc::new(manager());
        let gate = Arc::new(Gate {
            entered: tokio::sync::Notify::new(),
            proceed: tokio::sync::Notify::new(),
        });
        attach.missing.store(missing, Ordering::SeqCst);
        *attach.gate.lock().unwrap() = Some(gate.clone());
        let sweep = tokio::spawn({
            let manager = manager.clone();
            async move { manager.reconcile().await }
        });
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .expect("the active scan must reach attach");
        lifecycle.fail_delete_remaining.store(1, Ordering::SeqCst);
        assert!(destroy(&manager, "pending").await.is_err());
        gate.proceed.notify_one();

        let outcome = sweep.await.unwrap().unwrap();
        assert!(outcome.confirmed.is_empty() && outcome.orphaned.is_empty());
        assert!(manager.backend_for("pending").is_err());
        assert_eq!(manager.global_active_count(), 0);
        assert_eq!(lifecycle.live_instances.lock().unwrap().len(), 1);
        let db = rusqlite::Connection::open(&path).unwrap();
        let (state, desired_state, reserved): (String, String, bool) = db.query_row(
            "SELECT state, desired_state, EXISTS(SELECT 1 FROM provider_capacity WHERE runtime_id='pending')
             FROM provider_instances WHERE runtime_id='pending'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(state, "\"active\"");
        assert_eq!(desired_state, "\"deleting\"");
        assert!(reserved);
    }
}

#[tokio::test]
async fn startup_keeps_unbound_instances_without_provider_actions() {
    use platform_contracts_agent::DeploymentBinding;
    use platform_sandbox::quota::{ProviderDeployment, PROVIDER_BINDING};
    use serde_json::json;

    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());
    let description = json!({"kind":"fake"});
    let binding = DeploymentBinding::from_description(None, "fake", Some("main"), &description);
    let different =
        DeploymentBinding::from_description(None, "fake", Some("retired"), &description);
    for (id, binding) in [
        ("legacy", None),
        ("retired", Some(&different)),
        ("current", Some(&binding)),
    ] {
        let mut instance = lifecycle.instance(id.into());
        if let Some(binding) = binding {
            instance.metadata[PROVIDER_BINDING] = json!(binding);
        }
        ledger.rows.lock().unwrap().insert(
            id.into(),
            ActiveLedgerEntry {
                runtime_id: id.into(),
                owner_ref: "owner".into(),
                instance,
            },
        );
    }
    let manager = InstanceManager::new(
        lifecycle.clone(),
        attach.clone(),
        ledger.clone(),
        ProviderKind("fake".into()),
        InstanceManagerConfig::new(10),
    )
    .with_deployments(vec![ProviderDeployment {
        binding,
        options: json!({}),
    }]);
    let outcome = manager.reconcile().await.unwrap();
    assert_eq!(outcome.confirmed.len(), 1);
    assert_eq!(outcome.confirmed[0].runtime_id, "current");
    assert_eq!(attach.calls.load(Ordering::SeqCst), 1);
    assert_eq!(manager.quarantined().await.unwrap().len(), 2);
    assert_eq!(
        InstanceManager::quarantined_in_ledger(ledger.as_ref(), &ProviderKind("fake".into()), &[])
            .await
            .unwrap()
            .len(),
        3
    );
    for id in ["legacy", "retired"] {
        assert!(matches!(
            manager.backend_for(id),
            Err(ProviderControlError::Conflict { .. })
        ));
        assert!(matches!(
            manager.cleanup_target(id).await,
            Err(ProviderControlError::Conflict { .. })
        ));
    }
    assert_eq!(lifecycle.delete_calls.load(Ordering::SeqCst), 0);
    assert_eq!(ledger.rows.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn reconcile_preserves_ledger_on_transport_failure_then_recovers() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let attach = Arc::new(FakeAttach::new());
    let ledger = Arc::new(FakeLedger::default());
    ledger.rows.lock().unwrap().insert(
        "runtime-offline".into(),
        ActiveLedgerEntry {
            runtime_id: "runtime-offline".into(),
            owner_ref: "owner-a".into(),
            instance: lifecycle.instance("still-exists".into()),
        },
    );
    let manager = InstanceManager::new(
        lifecycle,
        attach.clone(),
        ledger.clone(),
        ProviderKind("fake".into()),
        InstanceManagerConfig::new(2),
    );
    attach.fail.store(true, Ordering::SeqCst);
    assert!(matches!(
        manager.reconcile().await,
        Err(ProviderControlError::Transport { .. })
    ));
    assert_eq!(ledger.rows.lock().unwrap().len(), 1);
    assert!(matches!(
        manager.backend_for("runtime-offline"),
        Err(ProviderControlError::Transport { .. })
    ));
    attach.fail.store(false, Ordering::SeqCst);
    assert_eq!(manager.reconcile().await.unwrap().confirmed.len(), 1);
    assert_eq!(manager.global_active_count(), 1);
}

#[tokio::test]
async fn docker_reconcile_preserves_live_registry_on_outage_and_retires_only_missing() {
    let lifecycle = Arc::new(FakeLifecycle::new());
    let ledger = Arc::new(FakeLedger::default());
    let mut instance = lifecycle.instance("docker-test".into());
    instance.provider = ProviderKind("docker".into());
    lifecycle
        .live_instances
        .lock()
        .unwrap()
        .push(instance.clone());
    ledger.rows.lock().unwrap().insert(
        "runtime".into(),
        ActiveLedgerEntry {
            runtime_id: "runtime".into(),
            owner_ref: "owner".into(),
            instance,
        },
    );
    let manager = InstanceManager::new(
        lifecycle.clone(),
        Arc::new(FakeAttach::new()),
        ledger.clone(),
        ProviderKind("docker".into()),
        InstanceManagerConfig::new(2),
    );
    manager.reconcile().await.unwrap();
    lifecycle.fail_inspect.store(true, Ordering::SeqCst);
    assert!(manager.reconcile().await.is_err());
    assert!(manager.backend_for("runtime").is_ok());
    assert_eq!(ledger.rows.lock().unwrap().len(), 1);
    lifecycle.fail_inspect.store(false, Ordering::SeqCst);
    manager.reconcile().await.unwrap();
    assert_eq!(manager.global_active_count(), 1);
    lifecycle.live_instances.lock().unwrap().clear();
    assert_eq!(manager.reconcile().await.unwrap().orphaned.len(), 1);
    assert!(matches!(
        manager.backend_for("runtime"),
        Err(ProviderControlError::NotFound { .. })
    ));
    assert_eq!(manager.global_active_count(), 0);
    assert!(ledger.rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn snapshot_absence_must_name_the_exact_requested_reference() {
    let (manager, provider, _) = manager_with(10);
    let snapshot = ProviderSnapshotId("request:source-checkpoint".into());
    *provider.snapshot_absence.lock().unwrap() = Some("image-for-pending-checkpoint".into());
    assert!(matches!(
        manager.delete_snapshot(BackendId("docker".into()), snapshot.clone()).await,
        Err(ProviderControlError::NotFound { resource_ref }) if resource_ref == "image-for-pending-checkpoint"
    ));
    *provider.snapshot_absence.lock().unwrap() = Some(snapshot.0.clone());
    manager
        .delete_snapshot(BackendId("docker".into()), snapshot)
        .await
        .unwrap();
}

#[tokio::test]
async fn e2b_lost_create_response_replays_by_query_and_preserves_returned_instance() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("ledger.sqlite");
    let mut provider = FakeLifecycle::new();
    provider.provider = ProviderKind("e2b".into());
    let provider = Arc::new(provider);
    let open = || {
        InstanceManager::new(
            provider.clone(),
            Arc::new(FakeAttach::new()),
            Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open(&db_path).unwrap()),
            ProviderKind("e2b".into()),
            InstanceManagerConfig::new(10),
        )
    };
    let manager = open();
    provider.lose_create_response.store(true, Ordering::SeqCst);
    provider.hide_instances.store(true, Ordering::SeqCst);
    assert!(start(&manager, "unknown", "owner").await.is_err());
    assert!(start(&manager, "unknown", "owner").await.is_err());
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 1);
    drop(manager);
    provider.hide_instances.store(false, Ordering::SeqCst);
    let manager = open();
    assert_eq!(
        start(&manager, "unknown", "owner")
            .await
            .unwrap()
            .backend_id(),
        "fake-0"
    );
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 1);

    let db = rusqlite::Connection::open(&db_path).unwrap();
    db.execute_batch("CREATE TRIGGER fail_instance_record BEFORE INSERT ON provider_instances
        WHEN NEW.runtime_id='recorded' BEGIN SELECT RAISE(FAIL,'forced instance write failure'); END;").unwrap();
    assert!(start(&manager, "recorded", "owner").await.is_err());
    db.execute_batch("DROP TRIGGER fail_instance_record")
        .unwrap();
    start(&manager, "recorded", "owner").await.unwrap();
    let saved: String = db
        .query_row(
            "SELECT instance_id FROM provider_instances WHERE runtime_id='recorded'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(saved, "fake-1");
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn e2b_lost_restore_response_does_not_dispatch_again_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restore.sqlite");
    let mut provider = FakeLifecycle::new();
    provider.provider = ProviderKind("e2b".into());
    let provider = Arc::new(provider);
    let manager = || {
        InstanceManager::new(
            provider.clone(),
            Arc::new(FakeAttach::new()),
            Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open(&path).unwrap()),
            provider.provider.clone(),
            InstanceManagerConfig::new(10),
        )
    };
    async fn restore(
        mgr: &InstanceManager,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        mgr.load_instance_from_snapshot(
            "restore".into(),
            BackendId("fake".into()),
            "owner".into(),
            ProviderSnapshotId("snapshot".into()),
            Value::Null,
        )
        .await
    }
    provider.lose_create_response.store(true, Ordering::SeqCst);
    assert!(restore(&manager()).await.is_err());
    assert!(restore(&manager()).await.is_ok());
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unreadable_reservation_isolated_from_startup_and_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let provider = Arc::new(FakeLifecycle::new());
    let open = || {
        InstanceManager::new(
            provider.clone(),
            Arc::new(FakeAttach::new()),
            Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open(&path).unwrap()),
            ProviderKind("fake".into()),
            InstanceManagerConfig::new(10),
        )
    };
    let manager = open();
    start(&manager, "bad", "owner").await.unwrap();
    start(&manager, "healthy", "owner").await.unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute(
        "UPDATE provider_capacity SET generation='' WHERE runtime_id='bad'",
        [],
    )
    .unwrap();
    drop(manager);

    let reopened = open();
    let report = reopened.reconcile().await.unwrap();
    assert_eq!(report.confirmed.len(), 1);
    assert_eq!(report.confirmed[0].runtime_id, "healthy");
    assert_eq!(reopened.verified_instances().await.unwrap().len(), 1);
    assert_eq!(reopened.ledger_instance_ids().await.unwrap().len(), 2);
    assert_eq!(provider.delete_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn e2b_correlation_is_owned_by_one_acquisition_before_any_io() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("deployment.sqlite");
    let mut provider = FakeLifecycle::new();
    provider.provider = ProviderKind("e2b".into());
    let provider = Arc::new(provider);
    let open = |scope: &str| {
        InstanceManager::new(
            provider.clone(),
            Arc::new(FakeAttach::new()),
            Arc::new(
                platform_sandbox::SqliteProviderInstanceLedger::open_with_deployment_quota(
                    &dir.path().join(format!("{scope}.sqlite")),
                    &db_path,
                    scope,
                )
                .unwrap(),
            ),
            ProviderKind("e2b".into()),
            InstanceManagerConfig::new(10),
        )
    };
    let first = open("first");
    let second = open("second");
    async fn acquire(
        manager: &InstanceManager,
        request: &str,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        manager
            .start_instance(
                "runtime".into(),
                BackendId("fake".into()),
                "same-owner".into(),
                serde_json::json!({"metadata":{"xgovernor_create_request":request}}),
            )
            .await
    }
    acquire(&first, "owner-of-running-instance").await.unwrap();
    assert!(matches!(
        acquire(&second, "owner-of-running-instance").await,
        Err(ProviderControlError::Conflict { .. })
    ));
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.list_calls.load(Ordering::SeqCst), 0);

    provider.lose_create_response.store(true, Ordering::SeqCst);
    assert!(acquire(&second, "other-acquisition").await.is_err());
    drop(second);
    let second = open("second");
    assert!(matches!(
        acquire(&second, "owner-of-running-instance").await,
        Err(ProviderControlError::Conflict { .. })
    ));
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 2);
    assert_eq!(provider.list_calls.load(Ordering::SeqCst), 0);
    assert_eq!(provider.delete_calls.load(Ordering::SeqCst), 0);
    assert_eq!(first.backend_for("runtime").unwrap().backend_id(), "fake-0");
    assert_eq!(
        acquire(&second, "other-acquisition")
            .await
            .unwrap()
            .backend_id(),
        "fake-1"
    );
    assert_eq!(provider.create_calls.load(Ordering::SeqCst), 2);
}
