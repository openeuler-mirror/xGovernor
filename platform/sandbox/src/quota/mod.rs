use crate::ledger::{
    CapacityReservation, ProvisionAttempt, ProvisionDispatch, INSTANCE_GENERATION,
};
use crate::{ActiveLedgerEntry, OperationAttach, ProviderInstanceLedger};
use platform_contracts_agent::DeploymentBinding;
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::{
    BackendId, ProviderCapability, ProviderControlError, ProviderCreateRequest,
    ProviderDeleteRequest, ProviderInspectRequest, ProviderInstance, ProviderInstanceId,
    ProviderInstanceStatus, ProviderKind, ProviderLifecycle, ProviderLifecycleReason,
    ProviderLifecycleState, ProviderLoadRequest, ProviderLoadSource, ProviderResourceLimits,
    ProviderSnapshot,
};
use platform_deployment::model::{verify_binding, BindingMismatch};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedMutexGuard, Semaphore};
use tokio::time::Instant;

const DEFAULT_MAX_CONCURRENT_CREATES: usize = 16;

/// Backoff policy shared by the create-path retry
/// ([`InstanceManager::create_with_retry`]) and the pending-release retry
/// loop ([`InstanceManager::spawn_retry_loop`]) — same shape, different
/// give-up semantics: the create path gives up after `max_attempts` and
/// surfaces the error to the caller (an in-flight `start_instance` request
/// cannot wait forever); the pending-release queue ignores `max_attempts`
/// entirely and retries indefinitely (giving up there would permanently
/// leak a provider instance, which is strictly worse than an unbounded but
/// capped-backoff retry).
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: platform_deployment::limits::DEFAULT_TRANSIENT_RETRIES + 1,
            base_delay: Duration::from_millis(200),
            max_delay: Duration::from_secs(2),
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstanceManagerConfig {
    pub max_sandboxes_global: usize,
    pub max_concurrent_creates: usize,
    pub retry: RetryPolicy,
}

impl InstanceManagerConfig {
    pub fn from_env(max_sandboxes_global: usize) -> Result<Self, String> {
        let mut config = Self::new(max_sandboxes_global);
        config.retry.max_attempts = platform_deployment::limits::retry_count()?.saturating_add(1);
        Ok(config)
    }

    /// The backend global cap is required; admission concurrency and retry policy get defaults,
    /// overridable via the struct's public fields.
    pub fn new(max_sandboxes_global: usize) -> Self {
        Self {
            max_sandboxes_global,
            max_concurrent_creates: DEFAULT_MAX_CONCURRENT_CREATES,
            retry: RetryPolicy::default(),
        }
    }
}

/// Classifies which `ProviderControlError` variants are worth retrying.
/// `Transport`/`Timeout` are infrastructure blips; `ProviderFailure` is the
/// provider's own "something went wrong on my end" bucket — all three are
/// plausibly transient. Everything else (`InvalidRequest`, `NotFound`,
/// `Conflict`, `UnsupportedCapability`, `InvalidState`,
/// `ResourceLimitExceeded`) describes a request that will fail identically
/// on retry, so retrying it would only add latency for a guaranteed-same
/// outcome.
pub fn is_retryable(error: &ProviderControlError) -> bool {
    matches!(
        error,
        ProviderControlError::Transport { .. }
            | ProviderControlError::Timeout { .. }
            | ProviderControlError::ProviderFailure { .. }
    )
}

/// Same shape as the `ReconcileOutcome` this crate's `reconcile` replaces
/// (formerly on `crate::binding::ProviderBoundRuntime`), redefined here
/// since that type is deleted alongside the file it lived in.
#[derive(Debug)]
pub struct ReconcileOutcome {
    pub confirmed: Vec<ActiveLedgerEntry>,
    pub orphaned: Vec<ActiveLedgerEntry>,
}

#[derive(Clone)]
struct BoundInstance {
    instance: ProviderInstance,
    backend: Arc<dyn OperationBackend>,
}

/// A handle for compensating one instance acquisition.
pub struct AcquiredInstance {
    runtime_id: String,
    record: BoundInstance,
}

impl AcquiredInstance {
    pub fn backend(&self) -> Arc<dyn OperationBackend> {
        self.record.backend.clone()
    }
}

fn same_acquisition(left: &ProviderInstance, right: &ProviderInstance) -> bool {
    left.provider == right.provider
        && left.instance_id == right.instance_id
        && left.metadata[INSTANCE_GENERATION] == right.metadata[INSTANCE_GENERATION]
}

#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum PendingSettlement {
    Settled,
    IdentityChanged,
}

/// The provider identity observed by a caller before it attempts teardown.
pub struct CleanupTarget {
    runtime_id: String,
    provider: ProviderKind,
    recorded: Option<ProviderInstance>,
    reservation: Option<CapacityReservation>,
}

impl CleanupTarget {
    pub fn runtime_id(&self) -> &str {
        &self.runtime_id
    }

    pub fn reservation_generation(&self) -> Option<&str> {
        self.reservation
            .as_ref()
            .and_then(|reservation| reservation.generation.as_deref())
    }

    fn current_record(&self) -> Option<&ProviderInstance> {
        self.recorded.as_ref().filter(|instance| {
            instance.state != ProviderLifecycleState::Deleted
                || self.reservation.as_ref().is_none_or(|reservation| {
                    reservation.provider == instance.provider
                        && instance.metadata[INSTANCE_GENERATION].as_str()
                            == reservation.generation.as_deref()
                })
        })
    }

    pub fn instance(&self) -> Option<&ProviderInstance> {
        self.current_record()
            .filter(|instance| instance.provider == self.provider)
    }
}

/// A teardown target revalidated under the same lock used by starts and stops.
pub struct RuntimeCleanup<'a> {
    manager: &'a InstanceManager,
    target: &'a CleanupTarget,
    guard: Option<OwnedMutexGuard<()>>,
}

impl Drop for RuntimeCleanup<'_> {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            let lock = OwnedMutexGuard::mutex(&guard).clone();
            drop(guard);
            self.manager
                .release_runtime_lock(&self.target.runtime_id, lock);
        }
    }
}

impl RuntimeCleanup<'_> {
    pub async fn destroy(&self) -> Result<(), ProviderControlError> {
        let Some(instance) = self.target.instance() else {
            return Ok(());
        };
        if instance.state == ProviderLifecycleState::Deleted {
            // The run journal may have been committed before its separate quota DB.
            return self
                .manager
                .ledger
                .release_capacity(
                    &instance.provider,
                    &self.target.runtime_id,
                    instance.metadata[INSTANCE_GENERATION].as_str(),
                )
                .await;
        }
        self.manager
            .destroy_recorded_locked(&self.target.runtime_id, instance)
            .await
    }

    /// Retire a resource found through this unrecorded operation's correlation.
    pub async fn reclaim_unrecorded(
        &self,
        backend_id: BackendId,
        instance_id: ProviderInstanceId,
    ) -> Result<(), ProviderControlError> {
        self.manager
            .reclaim_provisioned_instance(backend_id, instance_id)
            .await
    }

    /// Complete admission only after confirming that this operation has no instance.
    pub async fn confirm_instance_absent(&self) -> Result<(), ProviderControlError> {
        if let Some(reservation) = &self.target.reservation {
            self.manager
                .ledger
                .settle_unrecorded(&self.target.runtime_id, reservation)
                .await?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct QuotaState {
    /// owner_ref -> count of instances currently tracked for that owner.
    counts: HashMap<String, usize>,
    /// instance_id -> owner_ref, so a `delete()` (which carries no
    /// owner_ref of its own) can find whose quota to release.
    owners_by_instance: HashMap<String, String>,
    /// Total instances tracked across every owner — the global cap's
    /// counter. Kept in the same lock as `counts` so a `reserve()` check
    /// is a single atomic check-and-increment.
    total: usize,
}

struct PendingRelease {
    runtime_id: String,
    record: BoundInstance,
    attempt: u32,
    next_retry_at: Instant,
}

/// The unified orchestration component `docs/protocol_boundaries.md`
/// describes as "manager" — see the module doc for what it absorbs and adds.
/// Trusted provider deployment settings selected by the session host.
#[derive(Clone)]
pub struct ProviderDeployment {
    pub binding: DeploymentBinding,
    pub options: Value,
}

pub const PROVIDER_BINDING: &str = "xgovernor_binding";

/// Host-supplied correlation for a durably registered provisioning operation.
pub const PROVIDER_OPERATION_REQUEST: &str = "xgovernor_operation_request";

fn take_operation_request(options: &mut Value) -> Option<String> {
    options
        .as_object_mut()?
        .remove(PROVIDER_OPERATION_REQUEST)?
        .as_str()
        .map(str::to_owned)
}

pub struct InstanceManager {
    lifecycle: Arc<dyn ProviderLifecycle>,
    attach: Arc<dyn OperationAttach>,
    ledger: Arc<dyn ProviderInstanceLedger>,
    kind: ProviderKind,
    config: InstanceManagerConfig,
    deployments: Option<Vec<ProviderDeployment>>,
    instances: Mutex<HashMap<String, BoundInstance>>,
    quota: Mutex<QuotaState>,
    restore_errors: Mutex<HashMap<String, ProviderControlError>>,
    /// Striped per-`runtime_id` locks. Lazily created, opportunistically
    /// removed once unreferenced (see `release_runtime_lock`) so this map
    /// does not grow without bound across a long-running daemon's lifetime
    /// — `runtime_id` is a fresh UUID per instance, so without cleanup this
    /// would be an unbounded leak, not just
    /// untidy bookkeeping.
    runtime_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    admission: Semaphore,
    pending_release: Mutex<VecDeque<PendingRelease>>,
}

impl InstanceManager {
    pub fn new(
        lifecycle: Arc<dyn ProviderLifecycle>,
        attach: Arc<dyn OperationAttach>,
        ledger: Arc<dyn ProviderInstanceLedger>,
        kind: ProviderKind,
        config: InstanceManagerConfig,
    ) -> Self {
        let admission = Semaphore::new(config.max_concurrent_creates);
        Self {
            lifecycle,
            attach,
            ledger,
            kind,
            config,
            deployments: None,
            instances: Mutex::new(HashMap::new()),
            quota: Mutex::new(QuotaState::default()),
            restore_errors: Mutex::new(HashMap::new()),
            runtime_locks: Mutex::new(HashMap::new()),
            admission,
            pending_release: Mutex::new(VecDeque::new()),
        }
    }

    pub fn with_deployments(mut self, deployments: Vec<ProviderDeployment>) -> Self {
        self.deployments = Some(deployments);
        self
    }

    fn binding_conflict() -> ProviderControlError {
        ProviderControlError::Conflict {
            message: BindingMismatch.to_string(),
        }
    }

    fn current_deployment(
        &self,
        value: &Value,
    ) -> Result<Option<&ProviderDeployment>, ProviderControlError> {
        let Some(deployments) = self.deployments.as_ref() else {
            return Ok(None);
        };
        Self::match_deployment(deployments, value).map(Some)
    }

    fn match_deployment<'a>(
        deployments: &'a [ProviderDeployment],
        value: &Value,
    ) -> Result<&'a ProviderDeployment, ProviderControlError> {
        let stored = serde_json::from_value::<DeploymentBinding>(value.clone())
            .map_err(|_| Self::binding_conflict())?;
        deployments
            .iter()
            .find(|entry| verify_binding(Some(&stored), &entry.binding).is_ok())
            .ok_or_else(Self::binding_conflict)
    }

    fn verify_instance(&self, instance: &ProviderInstance) -> Result<(), ProviderControlError> {
        if let Some(deployments) = &self.deployments {
            Self::verify_instance_deployment(instance, deployments)?;
        }
        Ok(())
    }

    fn verify_instance_deployment(
        instance: &ProviderInstance,
        deployments: &[ProviderDeployment],
    ) -> Result<(), ProviderControlError> {
        if instance.metadata.get("bootstrap").is_some() {
            return Err(Self::binding_conflict());
        }
        let current = Self::match_deployment(deployments, &instance.metadata[PROVIDER_BINDING])?;
        if current.binding.backend == "docker"
            && ["network_mode", "workspace_root"]
                .iter()
                .any(|field| instance.metadata[*field] != current.options[*field])
        {
            return Err(Self::binding_conflict());
        }
        Ok(())
    }

    fn identify_provisioning(
        &self,
        options: Value,
    ) -> Result<(Value, Option<DeploymentBinding>), ProviderControlError> {
        let Some(deployment) = self.current_deployment(&options[PROVIDER_BINDING])? else {
            return Ok((options, None));
        };
        let mut trusted = deployment.options.clone();
        if let Some(timeout) = options.get("timeout_secs").filter(|_| self.kind.0 == "e2b") {
            trusted["timeout_secs"] = timeout.clone();
        }
        if let Some(metadata) = options.get("metadata").filter(|_| self.kind.0 == "e2b") {
            trusted["metadata"] = metadata.clone();
        }
        if let Some(workspace) = options
            .get("workspace_root")
            .filter(|_| self.kind.0 == "e2b")
        {
            trusted["workspace_root"] = workspace.clone();
        }
        Ok((trusted, Some(deployment.binding.clone())))
    }

    /// Inspect deployment mismatches using only the local ledger.
    pub async fn quarantined(&self) -> Result<Vec<(String, String)>, ProviderControlError> {
        match &self.deployments {
            Some(deployments) => {
                Self::quarantined_in_ledger(self.ledger.as_ref(), &self.kind, deployments).await
            }
            None => Ok(Vec::new()),
        }
    }

    /// Include records for a provider which may no longer be enabled.
    pub async fn quarantined_in_ledger(
        ledger: &dyn ProviderInstanceLedger,
        kind: &ProviderKind,
        deployments: &[ProviderDeployment],
    ) -> Result<Vec<(String, String)>, ProviderControlError> {
        Ok(ledger
            .list_active(kind)
            .await?
            .into_iter()
            .filter(|entry| Self::verify_instance_deployment(&entry.instance, deployments).is_err())
            .map(|entry| (entry.runtime_id, entry.instance.instance_id.0))
            .collect())
    }

    pub fn max_sandboxes_global(&self) -> usize {
        self.config.max_sandboxes_global
    }

    /// Number of instances currently counted against `owner_ref`. Exposed
    /// mainly for tests and diagnostics.
    pub fn active_count(&self, owner_ref: &str) -> usize {
        self.quota_state()
            .map(|state| state.counts.get(owner_ref).copied().unwrap_or(0))
            .unwrap_or(0)
    }

    /// Total instances currently tracked across every owner (the global cap's
    /// live counter). Exposed mainly for tests and diagnostics.
    pub fn global_active_count(&self) -> usize {
        self.quota_state().map(|state| state.total).unwrap_or(0)
    }

    /// Number of provider instances currently awaiting a background delete
    /// retry (see [`Self::spawn_retry_loop`]). Exposed for tests and
    /// diagnostics — a persistently nonzero count is a signal worth
    /// alerting on in a real deployment (the underlying provider is failing
    /// deletes repeatedly).
    pub fn pending_release_count(&self) -> usize {
        self.pending_release.lock().unwrap().len()
    }

    fn quota_state(&self) -> Result<std::sync::MutexGuard<'_, QuotaState>, ProviderControlError> {
        self.quota
            .lock()
            .map_err(|_| ProviderControlError::Transport {
                message: "instance manager quota lock poisoned".to_string(),
            })
    }

    fn get_runtime_lock(&self, runtime_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.runtime_locks
            .lock()
            .expect("InstanceManager runtime_locks lock poisoned")
            .entry(runtime_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Drops `lock` (the caller's own clone) and, if nothing else is holding
    /// a reference to the map's clone afterward, removes the map entry.
    /// Racing with another caller that grabbed a clone in between just skips
    /// the removal this time — the entry gets cleaned up on a later call
    /// instead, never a correctness issue, only a (bounded, self-correcting)
    /// delay in reclaiming memory.
    fn release_runtime_lock(&self, runtime_id: &str, lock: Arc<tokio::sync::Mutex<()>>) {
        drop(lock);
        let mut locks = self
            .runtime_locks
            .lock()
            .expect("InstanceManager runtime_locks lock poisoned");
        if let Some(existing) = locks.get(runtime_id) {
            if Arc::strong_count(existing) == 1 {
                locks.remove(runtime_id);
            }
        }
    }

    /// Atomically reserve against this backend manager's global instance limit.
    fn reserve(&self, owner_ref: &str) -> Result<(), ProviderControlError> {
        let mut state = self.quota_state()?;
        if state.total >= self.config.max_sandboxes_global {
            return Err(ProviderControlError::ResourceLimitExceeded {
                provider: self.kind.clone(),
                owner_ref: owner_ref.to_string(),
                current: state.total,
                max: self.config.max_sandboxes_global,
            });
        }
        *state.counts.entry(owner_ref.to_string()).or_insert(0) += 1;
        state.total += 1;
        Ok(())
    }

    async fn reserve_instance(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        operation_request: Option<&str>,
    ) -> Result<String, ProviderControlError> {
        if self.deployments.is_some() {
            if let Some(instance) = self
                .ledger
                .recorded_instance(&self.kind, runtime_id)
                .await?
            {
                if instance.state != ProviderLifecycleState::Deleted {
                    self.verify_instance(&instance)?;
                }
            }
        }
        self.reserve(owner_ref)?;
        match self
            .ledger
            .reserve_capacity(
                &self.kind,
                runtime_id,
                owner_ref,
                self.config.max_sandboxes_global,
                operation_request,
            )
            .await
        {
            Ok(generation) => Ok(generation),
            Err(error) => {
                self.rollback_reservation(owner_ref);
                Err(error)
            }
        }
    }

    async fn provision_failed(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        generation: &str,
        error: &ProviderControlError,
    ) {
        self.rollback_reservation(owner_ref);
        if matches!(error, ProviderControlError::ResourceLimitExceeded { .. })
            || matches!(error, ProviderControlError::ProviderFailure { details, .. } if details["creation_rejected"] == true)
        {
            if let Err(error) = self
                .ledger
                .release_capacity(&self.kind, runtime_id, Some(generation))
                .await
            {
                tracing::warn!(%runtime_id, %error, "failed to clear rejected capacity reservation");
            }
        }
    }

    /// Detect unreadable reservations before a batch chooses its cleanup targets.
    /// The actual cleanup must still reread the reservation under its runtime lock.
    pub async fn validate_cleanup_reservation(
        &self,
        runtime_id: &str,
    ) -> Result<(), ProviderControlError> {
        self.ledger
            .capacity_reservation(runtime_id)
            .await
            .map(|_| ())
    }

    /// Capture identity before making a stop or absence decision.
    pub async fn cleanup_target(
        &self,
        runtime_id: &str,
    ) -> Result<CleanupTarget, ProviderControlError> {
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self.read_cleanup_target(runtime_id).await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        let target = result?;
        if let Some(instance) = target.instance() {
            self.verify_instance(instance)?;
        }
        Ok(target)
    }

    async fn read_cleanup_target(
        &self,
        runtime_id: &str,
    ) -> Result<CleanupTarget, ProviderControlError> {
        Ok(CleanupTarget {
            runtime_id: runtime_id.to_owned(),
            provider: self.kind.clone(),
            recorded: self
                .ledger
                .recorded_instance_for_cleanup(&self.kind, runtime_id)
                .await?,
            reservation: self.ledger.capacity_reservation(runtime_id).await?,
        })
    }

    /// Keep the target pinned across runtime stop and provider settlement.
    pub async fn lock_cleanup_target<'a>(
        &'a self,
        target: &'a CleanupTarget,
    ) -> Result<Option<RuntimeCleanup<'a>>, ProviderControlError> {
        if target.provider != self.kind {
            return Ok(None);
        }
        let guard = self.get_runtime_lock(&target.runtime_id).lock_owned().await;
        let cleanup = RuntimeCleanup {
            manager: self,
            target,
            guard: Some(guard),
        };
        let current = self.read_cleanup_target(&target.runtime_id).await?;
        let same_record = match (target.current_record(), current.current_record()) {
            (None, None) => true,
            (Some(expected), Some(current)) => {
                same_acquisition(current, expected)
                    && ((current.state == ProviderLifecycleState::Deleted)
                        == (expected.state == ProviderLifecycleState::Deleted))
                    && (current.provider == self.kind
                        || current.state == ProviderLifecycleState::Deleted)
            }
            _ => false,
        };
        let reservation_matches_instance = match (target.instance(), &target.reservation) {
            (Some(instance), Some(reservation)) => {
                instance.metadata[INSTANCE_GENERATION].as_str() == reservation.generation.as_deref()
            }
            _ => true,
        };
        if !same_record
            || !reservation_matches_instance
            || target.reservation != current.reservation
            || current
                .reservation
                .as_ref()
                .is_some_and(|reservation| reservation.provider != self.kind)
            || self
                .instances
                .lock()
                .unwrap()
                .get(&target.runtime_id)
                .is_some_and(|registered| {
                    !target.instance().is_some_and(|expected| {
                        expected.state != ProviderLifecycleState::Deleted
                            && same_acquisition(&registered.instance, expected)
                    })
                })
        {
            return Ok(None);
        }
        if let Some(instance) = current.instance() {
            self.verify_instance(instance)?;
        }
        Ok(Some(cleanup))
    }

    /// Undo a `reserve()` whose subsequent step failed.
    fn rollback_reservation(&self, owner_ref: &str) {
        if let Ok(mut state) = self.quota_state() {
            decrement(&mut state.counts, owner_ref);
            state.total = state.total.saturating_sub(1);
        }
    }

    fn track_instance(&self, instance_id: &str, owner_ref: &str) {
        if let Ok(mut state) = self.quota_state() {
            state
                .owners_by_instance
                .insert(instance_id.to_string(), owner_ref.to_string());
        }
    }

    /// Release the slot held by `instance_id`, if any. No-op if the
    /// instance was never tracked.
    fn release_instance(&self, instance_id: &str) {
        if let Ok(mut state) = self.quota_state() {
            if let Some(owner_ref) = state.owners_by_instance.remove(instance_id) {
                decrement(&mut state.counts, owner_ref.as_str());
                state.total = state.total.saturating_sub(1);
            }
        }
    }

    /// Combined counts-bump + tracking used by `reconcile` — unlike
    /// `reserve()` this does not cap-check (a restart rehydrating already-live
    /// instances must never be rejected by the very cap that governs new
    /// admissions).
    fn rehydrate_one(&self, instance_id: &str, owner_ref: &str) {
        if let Ok(mut state) = self.quota_state() {
            if state.owners_by_instance.contains_key(instance_id) {
                return;
            }
            *state.counts.entry(owner_ref.to_string()).or_insert(0) += 1;
            state.total += 1;
            state
                .owners_by_instance
                .insert(instance_id.to_string(), owner_ref.to_string());
        }
    }

    async fn rollback_create(&self, runtime_id: &str, instance: &ProviderInstance, recorded: bool) {
        if recorded
            && self
                .ledger
                .mark_pending_cleanup(runtime_id, instance)
                .await
                .is_err()
        {
            return;
        }
        let outcome = self
            .lifecycle
            .delete(ProviderDeleteRequest {
                backend_id: instance.backend_id.clone(),
                instance_id: Some(instance.instance_id.clone()),
                snapshot_id: None,
                reason: ProviderLifecycleReason::ErrorCleanup,
                correlation: Value::Null,
            })
            .await;
        match outcome {
            Ok(_) | Err(ProviderControlError::NotFound { .. }) => {
                let settled = if recorded {
                    self.ledger.record_deleted(runtime_id, instance).await
                } else {
                    self.ledger
                        .release_capacity(
                            &instance.provider,
                            runtime_id,
                            instance.metadata[INSTANCE_GENERATION].as_str(),
                        )
                        .await
                };
                if let Err(error) = settled {
                    tracing::warn!(%runtime_id, %error, "rollback could not settle the instance ledger");
                }
            }
            Err(error) => tracing::warn!(
                target: "instance_manager",
                instance_id = %instance.instance_id,
                %error,
                "rollback could not confirm provider instance removal"
            ),
        }
    }

    fn provision_request_id(
        &self,
        runtime_id: &str,
        operation: &str,
        provider_options: &Value,
        operation_request: Option<&str>,
        generation: &str,
    ) -> String {
        let correlation = format!("xgovernor_{operation}_request");
        operation_request
            .or_else(|| provider_options["metadata"][correlation].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if self.kind.0 == "e2b" {
                    format!("{operation}:{runtime_id}:{generation}")
                } else {
                    format!("{operation}:{runtime_id}")
                }
            })
    }

    async fn observe_e2b_provision(
        &self,
        operation: &str,
        request_id: &str,
        owner: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        let correlation = format!("xgovernor_{operation}_request");
        let observed = self
            .pending_correlated_instance(&correlation, request_id)
            .await?;
        let recorded = self
            .ledger
            .provision_result(&self.kind, request_id, None)
            .await?;
        if observed.as_ref().is_some_and(|instance| {
            instance.provider != self.kind
                || instance.state != ProviderLifecycleState::Active
                || instance.metadata["platform_metadata"]["xgovernor_owner_ref"] != owner
                || recorded
                    .as_deref()
                    .is_some_and(|id| id != instance.instance_id.0)
        }) {
            return Err(Self::binding_conflict());
        }
        Ok(observed)
    }

    async fn register_dispatch(
        &self,
        attempt: ProvisionAttempt<'_>,
        owner: &str,
        request: &str,
    ) -> Result<Option<ProvisionDispatch>, ProviderControlError> {
        if self.kind.0 != "e2b" {
            return Ok(None);
        }
        let result = self
            .ledger
            .provision_dispatch(&self.kind, attempt, Some(request))
            .await
            .and_then(|dispatch| dispatch.map(Some).ok_or_else(Self::binding_conflict));
        if result.is_err() {
            // This acquisition has not called the provider.
            self.rollback_reservation(owner);
            self.ledger
                .release_capacity(&self.kind, attempt.runtime, Some(attempt.generation))
                .await?;
        }
        result
    }

    async fn create_with_retry(
        &self,
        backend_id: BackendId,
        owner_ref: String,
        provider_options: Value,
        request_id: &str,
    ) -> Result<ProviderInstance, ProviderControlError> {
        let mut attempt = 0u32;
        let mut delay = self.config.retry.base_delay;
        loop {
            attempt += 1;
            let permit = self
                .admission
                .acquire()
                .await
                .expect("admission semaphore is never closed");
            let outcome = self
                .lifecycle
                .create(ProviderCreateRequest {
                    backend_id: backend_id.clone(),
                    owner_ref: owner_ref.clone(),
                    reason: ProviderLifecycleReason::Acquire,
                    resource_limits: ProviderResourceLimits::default(),
                    provider_options: provider_options.clone(),
                    correlation: serde_json::json!({"request_id": request_id}),
                })
                .await;
            drop(permit);

            match outcome {
                Ok(instance) => {
                    if self.kind.0 == "e2b" {
                        self.ledger
                            .provision_result(&self.kind, request_id, Some(&instance.instance_id.0))
                            .await?;
                    }
                    return Ok(instance);
                }
                Err(error) => {
                    if self.kind.0 == "e2b" {
                        // The reservation survives unknown results. Re-entry
                        // and the owning reconciler observe this request before
                        // doing anything else, without attempting another POST.
                        return Err(error);
                    }
                    if attempt >= self.config.retry.max_attempts || !is_retryable(&error) {
                        return Err(error);
                    }
                    tracing::warn!(
                        target: "instance_manager",
                        attempt,
                        %error,
                        "create() failed with a retryable error; backing off before retry"
                    );
                    tokio::time::sleep(delay).await;
                    delay = std::cmp::min(delay * 2, self.config.retry.max_delay);
                }
            }
        }
    }

    /// Create a provider instance for `runtime_id`, attach its operation
    /// backend, durably record it in the ledger, and register it in-memory.
    ///
    /// Concurrent calls for the *same* `runtime_id` are serialized by a
    /// per-`runtime_id` lock held for this call's full duration. Once the
    /// lock is acquired, if `runtime_id` is already registered (i.e. a
    /// concurrent or duplicate call already won), this returns
    /// `ProviderControlError::Conflict` immediately rather than blocking
    /// further or silently overwriting the winner's registry entry —
    /// `crate::binding::ProviderBoundRuntime`'s module doc had explicitly
    /// posed "reject the second call? queue it?" as an open design question;
    /// reject is the answer, because a `runtime_id` is minted fresh per
    /// session (never reused for two different logical sessions), so a
    /// second concurrent `start_instance` for the same id is definitionally
    /// a bug in the caller, not a legitimate retry to coalesce.
    pub async fn start_instance(
        &self,
        runtime_id: String,
        backend_id: BackendId,
        owner_ref: String,
        provider_options: Value,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        Ok(self
            .start_acquired_instance(runtime_id, backend_id, owner_ref, provider_options)
            .await?
            .backend())
    }

    pub async fn start_acquired_instance(
        &self,
        runtime_id: String,
        backend_id: BackendId,
        owner_ref: String,
        provider_options: Value,
    ) -> Result<AcquiredInstance, ProviderControlError> {
        let lock = self.get_runtime_lock(&runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self
            .start_instance_locked(&runtime_id, backend_id, owner_ref, provider_options)
            .await;
        drop(guard);
        self.release_runtime_lock(&runtime_id, lock);
        result.map(|record| AcquiredInstance { runtime_id, record })
    }

    pub async fn checkpoint_instance(
        &self,
        runtime_id: &str,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        self.checkpoint_instance_correlated(runtime_id, Value::Null)
            .await
    }

    pub async fn checkpoint_instance_correlated(
        &self,
        runtime_id: &str,
        correlation: Value,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        let record = self
            .instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .get(runtime_id)
            .cloned()
            .ok_or_else(|| ProviderControlError::NotFound {
                resource_ref: runtime_id.to_string(),
            })?;
        if !record
            .instance
            .capabilities
            .lifecycle
            .contains(&ProviderCapability::Snapshot)
        {
            return Err(ProviderControlError::UnsupportedCapability {
                provider: self.kind.clone(),
                capability: "checkpoint".to_string(),
            });
        }
        self.lifecycle
            .checkpoint(platform_contracts_sandbox::ProviderCheckpointRequest {
                backend_id: record.instance.backend_id.clone(),
                instance_id: record.instance.instance_id.clone(),
                reason: ProviderLifecycleReason::UserRequested,
                correlation,
            })
            .await
    }

    pub async fn inspect_instance(
        &self,
        runtime_id: &str,
    ) -> Result<ProviderInstanceStatus, ProviderControlError> {
        let record = self
            .instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .get(runtime_id)
            .cloned()
            .ok_or_else(|| ProviderControlError::NotFound {
                resource_ref: runtime_id.to_string(),
            })?;
        self.lifecycle
            .inspect(ProviderInspectRequest {
                backend_id: record.instance.backend_id.clone(),
                instance_id: Some(record.instance.instance_id.clone()),
                reason: ProviderLifecycleReason::Reconcile,
                correlation: Value::Null,
            })
            .await
    }

    /// Resolve an unpublished checkpoint before its identities are durably retired.
    pub async fn pending_checkpoint_snapshots(
        &self,
        backend_id: BackendId,
        request_id: &str,
    ) -> Result<Vec<platform_contracts_sandbox::ProviderSnapshotId>, ProviderControlError> {
        if self.kind.0 != "e2b" {
            return Ok(vec![platform_contracts_sandbox::ProviderSnapshotId(
                format!("request:{request_id}"),
            )]);
        }
        self.lifecycle
            .delete(ProviderDeleteRequest {
                backend_id,
                instance_id: None,
                snapshot_id: None,
                reason: ProviderLifecycleReason::Reconcile,
                correlation: serde_json::json!({"resolve_checkpoint_request":request_id}),
            })
            .await
            .map(|outcome| outcome.retained_snapshots)
    }

    pub async fn delete_snapshot(
        &self,
        backend_id: BackendId,
        snapshot_id: platform_contracts_sandbox::ProviderSnapshotId,
    ) -> Result<(), ProviderControlError> {
        let subject = snapshot_id.0.clone();
        match self
            .lifecycle
            .delete(ProviderDeleteRequest {
                backend_id,
                instance_id: None,
                snapshot_id: Some(snapshot_id),
                reason: ProviderLifecycleReason::UserRequested,
                correlation: Value::Null,
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(ProviderControlError::NotFound { resource_ref }) if resource_ref == subject => {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub async fn load_instance_from_snapshot(
        &self,
        runtime_id: String,
        backend_id: BackendId,
        owner_ref: String,
        snapshot_id: platform_contracts_sandbox::ProviderSnapshotId,
        provider_options: Value,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        Ok(self
            .load_acquired_instance(
                runtime_id,
                backend_id,
                owner_ref,
                snapshot_id,
                provider_options,
            )
            .await?
            .backend())
    }

    pub async fn load_acquired_instance(
        &self,
        runtime_id: String,
        backend_id: BackendId,
        owner_ref: String,
        snapshot_id: platform_contracts_sandbox::ProviderSnapshotId,
        provider_options: Value,
    ) -> Result<AcquiredInstance, ProviderControlError> {
        let lock = self.get_runtime_lock(&runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self
            .load_instance_from_snapshot_locked(
                &runtime_id,
                backend_id,
                owner_ref,
                snapshot_id,
                provider_options,
            )
            .await;
        drop(guard);
        self.release_runtime_lock(&runtime_id, lock);
        result.map(|record| AcquiredInstance { runtime_id, record })
    }

    async fn load_instance_from_snapshot_locked(
        &self,
        runtime_id: &str,
        backend_id: BackendId,
        owner_ref: String,
        snapshot_id: platform_contracts_sandbox::ProviderSnapshotId,
        mut provider_options: Value,
    ) -> Result<BoundInstance, ProviderControlError> {
        if self
            .instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .contains_key(runtime_id)
        {
            return Err(ProviderControlError::Conflict {
                message: format!(
                    "runtime_id '{runtime_id}' already has an active provider instance"
                ),
            });
        }
        let operation_request = take_operation_request(&mut provider_options);
        let (provider_options, binding) = self.identify_provisioning(provider_options)?;
        if let Some(bound) = self
            .resume_e2b_provision(
                runtime_id,
                "load",
                &owner_ref,
                &provider_options,
                operation_request.as_deref(),
                binding.as_ref(),
            )
            .await?
        {
            return Ok(bound);
        }
        let generation = self
            .reserve_instance(runtime_id, &owner_ref, operation_request.as_deref())
            .await?;
        let request = self.provision_request_id(
            runtime_id,
            "load",
            &provider_options,
            operation_request.as_deref(),
            &generation,
        );
        self.register_dispatch(
            ProvisionAttempt {
                runtime: runtime_id,
                generation: &generation,
                operation: "load",
            },
            &owner_ref,
            &request,
        )
        .await?;
        let instance = match self
            .lifecycle
            .load(ProviderLoadRequest {
                backend_id: backend_id.clone(),
                owner_ref: owner_ref.clone(),
                source: ProviderLoadSource::Snapshot(snapshot_id),
                reason: ProviderLifecycleReason::Restore,
                resource_limits: ProviderResourceLimits::default(),
                provider_options,
                correlation: serde_json::json!({"request_id":request}),
            })
            .await
        {
            Ok(v) => v,
            Err(e) => {
                self.provision_failed(runtime_id, &owner_ref, &generation, &e)
                    .await;
                return Err(e);
            }
        };
        if self.kind.0 == "e2b" {
            if let Err(error) = self
                .ledger
                .provision_result(&self.kind, &request, Some(&instance.instance_id.0))
                .await
            {
                self.rollback_reservation(&owner_ref);
                return Err(error);
            }
        }
        self.publish_provision(
            runtime_id,
            &owner_ref,
            instance,
            binding.as_ref(),
            generation,
        )
        .await
    }

    async fn start_instance_locked(
        &self,
        runtime_id: &str,
        backend_id: BackendId,
        owner_ref: String,
        mut provider_options: Value,
    ) -> Result<BoundInstance, ProviderControlError> {
        if self
            .instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .contains_key(runtime_id)
        {
            return Err(ProviderControlError::Conflict {
                message: format!(
                    "runtime_id '{runtime_id}' already has an active provider instance \
                     (concurrent or duplicate start_instance rejected)"
                ),
            });
        }

        let operation_request = take_operation_request(&mut provider_options);
        let (provider_options, binding) = self.identify_provisioning(provider_options)?;
        if let Some(bound) = self
            .resume_e2b_provision(
                runtime_id,
                "create",
                &owner_ref,
                &provider_options,
                operation_request.as_deref(),
                binding.as_ref(),
            )
            .await?
        {
            return Ok(bound);
        }
        let generation = self
            .reserve_instance(runtime_id, &owner_ref, operation_request.as_deref())
            .await?;

        let request = self.provision_request_id(
            runtime_id,
            "create",
            &provider_options,
            operation_request.as_deref(),
            &generation,
        );
        self.register_dispatch(
            ProvisionAttempt {
                runtime: runtime_id,
                generation: &generation,
                operation: "create",
            },
            &owner_ref,
            &request,
        )
        .await?;
        let instance = match self
            .create_with_retry(backend_id, owner_ref.clone(), provider_options, &request)
            .await
        {
            Ok(instance) => instance,
            Err(error) => {
                self.provision_failed(runtime_id, &owner_ref, &generation, &error)
                    .await;
                return Err(error);
            }
        };

        self.publish_provision(
            runtime_id,
            &owner_ref,
            instance,
            binding.as_ref(),
            generation,
        )
        .await
    }

    async fn resume_e2b_provision(
        &self,
        runtime_id: &str,
        operation: &str,
        owner_ref: &str,
        provider_options: &Value,
        operation_request: Option<&str>,
        binding: Option<&DeploymentBinding>,
    ) -> Result<Option<BoundInstance>, ProviderControlError> {
        if self.kind.0 != "e2b" {
            return Ok(None);
        }
        let Some(reservation) = self.ledger.capacity_reservation(runtime_id).await? else {
            return Ok(None);
        };
        let generation = reservation.generation.ok_or_else(Self::binding_conflict)?;
        if reservation.provider != self.kind
            || reservation.owner_ref != owner_ref
            || operation_request.is_some_and(|id| id != generation)
        {
            return Err(Self::binding_conflict());
        }
        let request = self.provision_request_id(
            runtime_id,
            operation,
            provider_options,
            operation_request,
            &generation,
        );
        let attempt = ProvisionAttempt {
            runtime: runtime_id,
            generation: &generation,
            operation,
        };
        let dispatch = self
            .ledger
            .provision_dispatch(&self.kind, attempt, None)
            .await?
            .filter(|entry| entry.request == request)
            .ok_or_else(Self::binding_conflict)?;
        self.ledger
            .verify_provision_correlation(&self.kind, attempt, &dispatch.request)
            .await?;
        let recorded = self
            .ledger
            .recorded_instance(&self.kind, runtime_id)
            .await?;
        let instance = match recorded {
            Some(instance) if instance.state != ProviderLifecycleState::Deleted => {
                self.verify_instance(&instance)?;
                if instance.state != ProviderLifecycleState::Active
                    || !self.acquired_operation_instance(&instance, &generation)
                {
                    return Err(Self::binding_conflict());
                }
                instance
            }
            _ => self
                .observe_e2b_provision(operation, &request, owner_ref)
                .await?
                .ok_or_else(|| ProviderControlError::Conflict {
                    message: "E2B creation outcome remains unknown".into(),
                })?,
        };
        self.ledger
            .provision_result(&self.kind, &request, Some(&instance.instance_id.0))
            .await?;
        self.reserve(owner_ref)?;
        self.publish_provision(runtime_id, owner_ref, instance, binding, generation)
            .await
            .map(Some)
    }

    async fn publish_provision(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        mut instance: ProviderInstance,
        binding: Option<&DeploymentBinding>,
        generation: String,
    ) -> Result<BoundInstance, ProviderControlError> {
        if let Some(binding) = binding {
            instance.metadata[PROVIDER_BINDING] = serde_json::json!(binding);
        }
        instance.metadata[INSTANCE_GENERATION] = Value::String(generation);
        self.register_provisioned(runtime_id, owner_ref, instance)
            .await
    }

    async fn register_provisioned(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: ProviderInstance,
    ) -> Result<BoundInstance, ProviderControlError> {
        self.verify_instance(&instance)?;
        if let Err(error) = self
            .ledger
            .record_created(runtime_id, owner_ref, &instance)
            .await
        {
            if self.kind.0 != "e2b" && !matches!(error, ProviderControlError::Conflict { .. }) {
                self.rollback_create(runtime_id, &instance, false).await;
            }
            self.rollback_reservation(owner_ref);
            return Err(error);
        }
        let backend = match self.attach.attach(&instance).await {
            Ok(backend) => backend,
            Err(error) => {
                if self.kind.0 != "e2b" {
                    self.rollback_create(runtime_id, &instance, true).await;
                }
                self.rollback_reservation(owner_ref);
                return Err(error);
            }
        };
        self.track_instance(instance.instance_id.0.as_str(), owner_ref);
        let bound = BoundInstance { instance, backend };
        self.instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .insert(runtime_id.to_string(), bound.clone());
        Ok(bound)
    }

    /// Delete the provider instance registered for `runtime_id`, record the
    /// deletion in the ledger, release its quota slot, and drop it from the
    /// registry. `Err(ProviderControlError::NotFound)` if `runtime_id` was
    /// never started or was already stopped.
    ///
    /// Read durable identity evidence without querying the platform or claiming
    /// that the resource still exists. Written after successful load and attach.
    pub async fn recorded_instance(
        &self,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        let record = self
            .ledger
            .recorded_instance(&self.kind, runtime_id)
            .await?;
        if let Some(instance) = &record {
            self.verify_instance(instance)?;
        }
        Ok(record)
    }

    /// Find an instance belonging to one exact provisioning attempt.
    pub async fn pending_operation_instance(
        &self,
        runtime_id: &str,
        request: &str,
        create: bool,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        if let Some(instance) = self
            .recorded_operation_instance(runtime_id, request)
            .await?
        {
            if instance.metadata[INSTANCE_GENERATION].as_str() == Some(request) {
                return Ok(Some(instance));
            }
        }
        self.pending_provider_operation_instance(runtime_id, request, create)
            .await
    }

    /// Query only the provider's evidence for the complete request ID.
    pub async fn pending_provider_operation_instance(
        &self,
        runtime_id: &str,
        request: &str,
        create: bool,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        let operation = if create { "create" } else { "load" };
        let attempt = ProvisionAttempt {
            runtime: runtime_id,
            generation: request,
            operation,
        };
        self.ledger
            .verify_provision_correlation(&self.kind, attempt, request)
            .await?;
        if let Some(dispatch) = self
            .ledger
            .provision_dispatch(&self.kind, attempt, None)
            .await?
        {
            if dispatch.request != request {
                return Err(Self::binding_conflict());
            }
        }
        self.pending_correlated_instance(
            if create {
                "xgovernor_create_request"
            } else {
                "xgovernor_load_request"
            },
            request,
        )
        .await
    }

    async fn recorded_operation_instance(
        &self,
        runtime_id: &str,
        request: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        let instance = self
            .ledger
            .recorded_instance(&self.kind, runtime_id)
            .await?;
        if let Some(instance) = &instance {
            if instance.state != ProviderLifecycleState::Deleted
                || self.acquired_operation_instance(instance, request)
            {
                self.verify_instance(instance)?;
            }
        }
        Ok(instance)
    }

    fn acquired_operation_instance(&self, instance: &ProviderInstance, request: &str) -> bool {
        instance.metadata[INSTANCE_GENERATION].as_str() == Some(request)
    }

    /// Retire only the instance and reservation acquired by this attempt.
    pub async fn settle_pending_operation(
        &self,
        runtime_id: &str,
        request: &str,
        resolved: Option<&ProviderInstance>,
        stop_runtime: impl Future<Output = ()>,
    ) -> Result<PendingSettlement, ProviderControlError> {
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self
            .settle_pending_operation_locked(runtime_id, request, resolved, stop_runtime)
            .await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    async fn settle_pending_operation_locked(
        &self,
        runtime_id: &str,
        request: &str,
        resolved: Option<&ProviderInstance>,
        stop_runtime: impl Future<Output = ()>,
    ) -> Result<PendingSettlement, ProviderControlError> {
        if resolved.is_some_and(|instance| {
            instance.provider != self.kind
                || instance.metadata[INSTANCE_GENERATION]
                    .as_str()
                    .is_some_and(|generation| generation != request)
        }) {
            return Err(Self::binding_conflict());
        }
        let current = self.read_cleanup_target(runtime_id).await?;
        let belongs_to_request = |instance: &ProviderInstance| {
            instance.provider == self.kind
                && self.acquired_operation_instance(instance, request)
                && resolved.is_none_or(|found| {
                    found.provider == instance.provider && found.instance_id == instance.instance_id
                })
        };
        if current.reservation.as_ref().is_some_and(|reservation| {
            reservation.provider != self.kind || reservation.generation.as_deref() != Some(request)
        }) || current.recorded.as_ref().is_some_and(|instance| {
            instance.state != ProviderLifecycleState::Deleted && !belongs_to_request(instance)
        }) || self
            .instances
            .lock()
            .unwrap()
            .get(runtime_id)
            .is_some_and(|bound| !belongs_to_request(&bound.instance))
        {
            return Ok(PendingSettlement::IdentityChanged);
        }
        let exact = current
            .instance()
            .filter(|instance| belongs_to_request(instance));
        if let Some(instance) = exact {
            self.verify_instance(instance)?;
            if instance.state != ProviderLifecycleState::Deleted {
                stop_runtime.await;
            }
        }
        if let Some(instance) = exact {
            if instance.state != ProviderLifecycleState::Deleted {
                self.destroy_recorded_locked(runtime_id, instance).await?;
            } else if self.kind.0 == "e2b" && resolved.is_some() {
                self.reclaim_provisioned_instance(
                    instance.backend_id.clone(),
                    instance.instance_id.clone(),
                )
                .await?;
            }
        } else if let Some(instance) = resolved {
            // A provider result recovered by correlation may predate the ledger write.
            self.reclaim_provisioned_instance(
                instance.backend_id.clone(),
                instance.instance_id.clone(),
            )
            .await?;
        }
        self.ledger
            .release_capacity(&self.kind, runtime_id, Some(request))
            .await?;
        Ok(PendingSettlement::Settled)
    }

    /// Settle the displaced request by its own identity, never the current runtime.
    pub async fn settle_displaced_operation(
        &self,
        runtime_id: &str,
        request: &str,
        creating: bool,
        resolved: Option<&ProviderInstance>,
        absence_confirmed: bool,
    ) -> Result<PendingSettlement, ProviderControlError> {
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = async {
            self.ledger.capacity_reservation(runtime_id).await?;
            match self.kind.0.as_str() {
                "e2b" if absence_confirmed => {}
                "e2b" => {
                    let Some(old) = resolved else {
                        return Ok(PendingSettlement::IdentityChanged);
                    };
                    let current = self.read_cleanup_target(runtime_id).await?;
                    let protects = |instance: &ProviderInstance| {
                        instance.provider == old.provider && instance.instance_id == old.instance_id
                    };
                    let correlation = if creating {
                        "xgovernor_create_request"
                    } else {
                        "xgovernor_load_request"
                    };
                    if old.provider != self.kind
                        || old.metadata["platform_metadata"][correlation].as_str() != Some(request)
                        || current.recorded.as_ref().is_some_and(|instance| {
                            instance.state != ProviderLifecycleState::Deleted && protects(instance)
                        })
                        || self
                            .instances
                            .lock()
                            .unwrap()
                            .get(runtime_id)
                            .is_some_and(|bound| protects(&bound.instance))
                    {
                        return Err(Self::binding_conflict());
                    }
                    self.reclaim_provisioned_instance(
                        old.backend_id.clone(),
                        old.instance_id.clone(),
                    )
                    .await?;
                }
                _ => return Ok(PendingSettlement::IdentityChanged),
            }
            self.ledger
                .release_capacity(&self.kind, runtime_id, Some(request))
                .await?;
            Ok(PendingSettlement::Settled)
        }
        .await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    /// Find a restore whose response was lost, without retiring its identity.
    pub async fn pending_snapshot_load_instance(
        &self,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        self.pending_managed_instance(runtime_id, "load", "xgovernor_load_request")
            .await
    }

    pub async fn pending_created_instance(
        &self,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        self.pending_managed_instance(runtime_id, "create", "xgovernor_create_request")
            .await
    }

    async fn pending_managed_instance(
        &self,
        runtime_id: &str,
        operation: &str,
        metadata_key: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        let mut request = format!("{operation}:{runtime_id}");
        if self.kind.0 == "e2b" {
            let capacity = self.ledger.capacity_reservation(runtime_id).await?;
            let generation = capacity
                .as_ref()
                .filter(|row| row.provider == self.kind)
                .and_then(|row| row.generation.as_deref())
                .unwrap_or(&request);
            let attempt = ProvisionAttempt {
                runtime: runtime_id,
                generation,
                operation,
            };
            let dispatch = self
                .ledger
                .provision_dispatch(&self.kind, attempt, None)
                .await?;
            if let Some(dispatch) = dispatch {
                self.ledger
                    .verify_provision_correlation(&self.kind, attempt, &dispatch.request)
                    .await?;
                request = dispatch.request;
            } else {
                // Recovery of older leases uses only their established name.
                self.ledger
                    .verify_provision_correlation(&self.kind, attempt, &request)
                    .await?;
            }
        }
        self.pending_correlated_instance(metadata_key, &request)
            .await
    }

    async fn pending_correlated_instance(
        &self,
        metadata_key: &str,
        request: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        if !matches!(self.kind.0.as_str(), "e2b" | "docker") {
            return Ok(None);
        }
        let instances = self.lifecycle.list_instances().await?;
        let mut matching = instances.into_iter().filter(|i| {
            let found = if self.kind.0 == "e2b" {
                &i.metadata["platform_metadata"][metadata_key]
            } else {
                &i.metadata["request_id"]
            };
            found.as_str() == Some(request)
        });
        let instance = matching.next();
        if matching.next().is_some() {
            return Err(ProviderControlError::Conflict {
                message: "multiple provider resources match the provisioning identity".into(),
            });
        }
        Ok(instance)
    }

    /// Retire an exact provider identity after the caller has persisted and
    /// verified its owner and operation correlation.
    async fn reclaim_provisioned_instance(
        &self,
        backend_id: BackendId,
        instance_id: platform_contracts_sandbox::ProviderInstanceId,
    ) -> Result<(), ProviderControlError> {
        let subject = instance_id.0.clone();
        let (instance_id, correlation) = if self.kind.0 == "e2b" {
            (
                None,
                serde_json::json!({"abort_load_instance": instance_id.0}),
            )
        } else {
            (Some(instance_id), Value::Null)
        };
        match self
            .lifecycle
            .delete(ProviderDeleteRequest {
                backend_id,
                instance_id,
                snapshot_id: None,
                reason: ProviderLifecycleReason::ErrorCleanup,
                correlation,
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(ProviderControlError::NotFound { resource_ref }) if resource_ref == subject => {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub async fn stop_instance(&self, runtime_id: &str) -> Result<(), ProviderControlError> {
        let expected = self
            .instances
            .lock()
            .unwrap()
            .get(runtime_id)
            .map(|record| record.instance.clone())
            .ok_or_else(|| ProviderControlError::NotFound {
                resource_ref: runtime_id.to_owned(),
            })?;
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = match self.stop_instance_locked(runtime_id, &expected).await {
            Err(ProviderControlError::NotFound { .. }) => Ok(()),
            result => result,
        };
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    /// Compensate only the acquisition returned to this operation.
    pub async fn stop_acquired(
        &self,
        acquired: &AcquiredInstance,
    ) -> Result<(), ProviderControlError> {
        let runtime_id = &acquired.runtime_id;
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self
            .stop_instance_locked(runtime_id, &acquired.record.instance)
            .await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    async fn stop_instance_locked(
        &self,
        runtime_id: &str,
        expected: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        let record = self
            .instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .get(runtime_id)
            .filter(|record| same_acquisition(&record.instance, expected))
            .cloned()
            .ok_or_else(|| ProviderControlError::NotFound {
                resource_ref: runtime_id.to_string(),
            })?;

        match self.delete_and_settle(runtime_id, &record).await {
            Ok(()) => Ok(()),
            Err(error) => {
                tracing::warn!(
                    target: "instance_manager",
                    runtime_id,
                    %error,
                    "stop_instance: delete failed; queued for background pending-release retry \
                     (registry entry retained for a possible caller-initiated retry too)"
                );
                self.pending_release
                    .lock()
                    .unwrap()
                    .push_back(PendingRelease {
                        runtime_id: runtime_id.to_string(),
                        record,
                        attempt: 0,
                        next_retry_at: Instant::now() + self.config.retry.base_delay,
                    });
                Err(error)
            }
        }
    }

    async fn delete_and_settle(
        &self,
        runtime_id: &str,
        record: &BoundInstance,
    ) -> Result<(), ProviderControlError> {
        self.ledger.capacity_reservation(runtime_id).await?;
        self.verify_instance(&record.instance)?;
        self.ledger
            .mark_pending_cleanup(runtime_id, &record.instance)
            .await?;
        match self
            .lifecycle
            .delete(ProviderDeleteRequest {
                backend_id: record.instance.backend_id.clone(),
                instance_id: Some(record.instance.instance_id.clone()),
                snapshot_id: None,
                reason: ProviderLifecycleReason::Release,
                correlation: Value::Null,
            })
            .await
        {
            Ok(_) => {}
            Err(ProviderControlError::NotFound { resource_ref })
                if resource_ref == record.instance.instance_id.0 => {}
            Err(error) => return Err(error),
        }
        self.ledger
            .record_deleted(runtime_id, &record.instance)
            .await?;
        self.release_instance(record.instance.instance_id.0.as_str());
        self.instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .remove(runtime_id);
        Ok(())
    }

    /// Runs one sweep of the pending-release queue: every entry whose
    /// backoff has elapsed gets a fresh `delete()` attempt. Success cleans
    /// the instance up fully (same as a direct `stop_instance` success);
    /// failure re-queues with the backoff doubled (capped at
    /// `retry.max_delay`) — there is no attempt ceiling here (see
    /// [`RetryPolicy`]'s doc for why giving up is worse than retrying
    /// forever). Each due entry re-acquires that `runtime_id`'s lock before
    /// touching the registry, so this can never race a concurrent
    /// caller-initiated `start_instance`/`stop_instance` for the same id —
    /// if a caller already cleaned it up first, the entry is silently
    /// dropped (nothing left to do) instead of erroring.
    ///
    /// Public so a caller can flush deterministically (as this crate's own
    /// tests do) instead of waiting on [`Self::spawn_retry_loop`]'s sleep
    /// tick, and so an application can force a drain before shutdown if it
    /// wants to.
    pub async fn retry_pending_releases_once(&self) {
        let due: Vec<PendingRelease> = {
            let now = Instant::now();
            let mut queue = self.pending_release.lock().unwrap();
            let mut due = Vec::new();
            let mut remaining = VecDeque::with_capacity(queue.len());
            while let Some(item) = queue.pop_front() {
                if item.next_retry_at <= now {
                    due.push(item);
                } else {
                    remaining.push_back(item);
                }
            }
            *queue = remaining;
            due
        };

        for mut item in due {
            // Captured up front: `item` may be moved into the pending queue
            // again inside the `Err` arm below, but we still need the id
            // afterward to release the per-runtime_id lock.
            let runtime_id = item.runtime_id.clone();
            let lock = self.get_runtime_lock(&runtime_id);
            let guard = lock.clone().lock_owned().await;

            let still_pending = self
                .instances
                .lock()
                .expect("InstanceManager registry lock poisoned")
                .get(&runtime_id)
                .is_some_and(|current| same_acquisition(&current.instance, &item.record.instance));
            if !still_pending {
                // A concurrent caller-initiated stop_instance already won
                // this race and cleaned it up (or start_instance's Conflict
                // path proves it was never re-registered) — nothing left to
                // retry.
                drop(guard);
                self.release_runtime_lock(&runtime_id, lock);
                continue;
            }

            match self.delete_and_settle(&runtime_id, &item.record).await {
                Ok(()) => {
                    tracing::info!(
                        target: "instance_manager",
                        runtime_id = %runtime_id,
                        attempts = item.attempt + 1,
                        "pending-release retry succeeded; instance cleaned up"
                    );
                }
                Err(error) => {
                    item.attempt += 1;
                    let delay = std::cmp::min(
                        self.config.retry.base_delay * 2u32.saturating_pow(item.attempt.min(16)),
                        self.config.retry.max_delay,
                    );
                    item.next_retry_at = Instant::now() + delay;
                    tracing::warn!(
                        target: "instance_manager",
                        runtime_id = %runtime_id,
                        attempt = item.attempt,
                        %error,
                        "pending-release retry failed again; re-queued"
                    );
                    self.pending_release.lock().unwrap().push_back(item);
                }
            }

            drop(guard);
            self.release_runtime_lock(&runtime_id, lock);
        }
    }

    /// Spawns a detached background task that calls
    /// [`Self::retry_pending_releases_once`] on a fixed 1-second tick for
    /// the life of the process. Dropping the returned `JoinHandle` does not
    /// stop it — same "runs for the life of this process, not aborted on
    /// graceful shutdown" convention as `session_core::
    /// spawn_orphan_reaper` (a stateless periodic sweep with nothing to hand
    /// back to a client, so there is no drain-completeness reason to stop it
    /// early).
    pub fn spawn_retry_loop(self: Arc<Self>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                self.retry_pending_releases_once().await;
            }
        })
    }

    /// Authoritative IDs for provider-scoped orphan cleanup; errors must fail closed.
    pub async fn ledger_instance_ids(&self) -> Result<Vec<String>, ProviderControlError> {
        Ok(self
            .ledger
            .list_active(&self.kind)
            .await?
            .into_iter()
            .map(|e| e.instance.instance_id.0)
            .collect())
    }

    pub async fn verified_instances(&self) -> Result<Vec<ProviderInstance>, ProviderControlError> {
        let mut instances = Vec::new();
        for entry in self.ledger.list_active(&self.kind).await? {
            let validation = self
                .validate_cleanup_reservation(&entry.runtime_id)
                .await
                .and_then(|()| self.verify_instance(&entry.instance));
            if let Err(error) = validation {
                tracing::warn!(runtime = %entry.runtime_id, %error, "skipped maintenance of quarantined instance");
            } else {
                instances.push(entry.instance);
            }
        }
        Ok(instances)
    }

    pub async fn reconcile(&self) -> Result<ReconcileOutcome, ProviderControlError> {
        let active = self.ledger.list_active(&self.kind).await?;

        let mut outcome = ReconcileOutcome {
            confirmed: Vec::new(),
            orphaned: Vec::new(),
        };
        let mut unavailable = None;
        for entry in active {
            if let Err(error) = self.ledger.capacity_reservation(&entry.runtime_id).await {
                tracing::warn!(runtime = %entry.runtime_id, %error, "quarantined provider reservation");
                continue;
            }
            if let Err(error) = self.verify_instance(&entry.instance) {
                self.restore_errors
                    .lock()
                    .unwrap()
                    .insert(entry.runtime_id, error);
                continue;
            }
            if entry.instance.state == ProviderLifecycleState::Deleting {
                match self.reconcile_deleting(&entry).await {
                    Ok(true) => outcome.orphaned.push(entry),
                    Ok(false) => {}
                    Err(error) => unavailable = Some(error),
                }
                continue;
            }
            if let Err(error) = self.reconcile_active(&entry, &mut outcome).await {
                unavailable = Some(error);
            }
        }
        if let Some(error) = unavailable {
            return Err(error);
        }
        Ok(outcome)
    }

    fn registered_acquisition(&self, entry: &ActiveLedgerEntry) -> Option<bool> {
        self.instances
            .lock()
            .expect("instance lock poisoned")
            .get(&entry.runtime_id)
            .map(|bound| same_acquisition(&bound.instance, &entry.instance))
    }

    async fn reconcile_active(
        &self,
        entry: &ActiveLedgerEntry,
        outcome: &mut ReconcileOutcome,
    ) -> Result<(), ProviderControlError> {
        let registration = self.registered_acquisition(entry);
        let result = match registration {
            Some(true) if self.kind.0 == "docker" => {
                // Inspect live Docker identities without reattaching: attach may
                // retire a dirty execution and must never race a running tool.
                match self
                    .lifecycle
                    .inspect(platform_contracts_sandbox::ProviderInspectRequest {
                        backend_id: entry.instance.backend_id.clone(),
                        instance_id: Some(entry.instance.instance_id.clone()),
                        reason: ProviderLifecycleReason::Reconcile,
                        correlation: Value::Null,
                    })
                    .await
                {
                    Ok(_) => return Ok(()),
                    Err(error) => Err(error),
                }
            }
            Some(_) => return Ok(()),
            None => self.attach.attach(&entry.instance).await,
        };

        // Foreground operations can settle and reuse the runtime ID during provider I/O.
        let runtime_id = &entry.runtime_id;
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let applied = self
            .apply_active_observation(entry, registration, result, outcome)
            .await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        applied
    }

    async fn apply_active_observation(
        &self,
        entry: &ActiveLedgerEntry,
        registration: Option<bool>,
        result: Result<Arc<dyn OperationBackend>, ProviderControlError>,
        outcome: &mut ReconcileOutcome,
    ) -> Result<(), ProviderControlError> {
        if self.registered_acquisition(entry) != registration {
            return Ok(());
        }
        let runtime_id = &entry.runtime_id;
        let expected = &entry.instance;
        self.ledger.capacity_reservation(runtime_id).await?;
        let current = self
            .ledger
            .recorded_instance(&expected.provider, runtime_id)
            .await?;
        if !current.is_some_and(|instance| {
            !matches!(
                instance.state,
                ProviderLifecycleState::Deleted | ProviderLifecycleState::Deleting
            ) && same_acquisition(&instance, expected)
        }) {
            return Ok(());
        }

        match result {
            Ok(backend) => {
                self.restore_errors.lock().unwrap().remove(runtime_id);
                self.instances.lock().unwrap().insert(
                    runtime_id.clone(),
                    BoundInstance {
                        instance: expected.clone(),
                        backend,
                    },
                );
                self.rehydrate_one(&expected.instance_id.0, &entry.owner_ref);
                outcome.confirmed.push(entry.clone());
            }
            Err(error @ ProviderControlError::NotFound { .. }) => {
                let reason = if registration.is_some() {
                    self.instances.lock().unwrap().remove(runtime_id);
                    self.release_instance(&expected.instance_id.0);
                    "container explicitly missing"
                } else {
                    self.restore_errors.lock().unwrap().remove(runtime_id);
                    tracing::warn!(
                        target: "instance_manager",
                        %runtime_id,
                        instance_id = %expected.instance_id,
                        %error,
                        "reconcile: re-attach failed; treating as orphaned"
                    );
                    "re-attach failed"
                };
                self.soft_delete_orphan(entry, reason).await;
                outcome.orphaned.push(entry.clone());
            }
            Err(error) => {
                if registration.is_none() {
                    self.restore_errors
                        .lock()
                        .unwrap()
                        .insert(runtime_id.clone(), error.clone());
                }
                return Err(error);
            }
        }
        Ok(())
    }

    async fn reconcile_deleting(
        &self,
        entry: &ActiveLedgerEntry,
    ) -> Result<bool, ProviderControlError> {
        let runtime_id = &entry.runtime_id;
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self.reconcile_deleting_locked(entry).await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    async fn reconcile_deleting_locked(
        &self,
        entry: &ActiveLedgerEntry,
    ) -> Result<bool, ProviderControlError> {
        let runtime_id = &entry.runtime_id;
        let expected = &entry.instance;
        let registered = self.registered_acquisition(entry);
        if registered == Some(false) {
            return Ok(false);
        }
        let current = self
            .ledger
            .recorded_instance(&expected.provider, runtime_id)
            .await?;
        let Some(current) = current.filter(|current| {
            current.state == ProviderLifecycleState::Deleting && same_acquisition(current, expected)
        }) else {
            return Ok(false);
        };
        self.verify_instance(&current)?;
        if registered == Some(true) {
            self.stop_instance_locked(runtime_id, expected).await?;
        } else {
            self.reclaim_ledger_instance(runtime_id, expected).await?;
        }
        Ok(true)
    }

    async fn soft_delete_orphan(&self, entry: &ActiveLedgerEntry, reason: &str) {
        if let Err(error) = self
            .ledger
            .record_deleted(&entry.runtime_id, &entry.instance)
            .await
        {
            tracing::warn!(
                target: "instance_manager",
                runtime_id = %entry.runtime_id,
                reason,
                %error,
                "reconcile: record_deleted failed for an orphaned ledger row; ledger row will lag reality"
            );
        }
    }

    async fn destroy_recorded_locked(
        &self,
        runtime_id: &str,
        expected: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        self.ledger.capacity_reservation(runtime_id).await?;
        let registered = self
            .instances
            .lock()
            .unwrap()
            .get(runtime_id)
            .map(|bound| same_acquisition(&bound.instance, expected));
        match registered {
            Some(true) => self.stop_instance_locked(runtime_id, expected).await,
            Some(false) => Ok(()),
            None => self.reclaim_ledger_instance(runtime_id, expected).await,
        }
    }

    async fn reclaim_ledger_instance(
        &self,
        runtime_id: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        self.ledger.capacity_reservation(runtime_id).await?;
        self.verify_instance(instance)?;
        self.ledger
            .mark_pending_cleanup(runtime_id, instance)
            .await?;
        self.reclaim_provisioned_instance(
            instance.backend_id.clone(),
            instance.instance_id.clone(),
        )
        .await?;
        self.ledger.record_deleted(runtime_id, instance).await
    }

    /// Look up the attached operation backend for `runtime_id`.
    /// `Err(ProviderControlError::NotFound)` if it was never started.
    pub fn backend_for(
        &self,
        runtime_id: &str,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        self.instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .get(runtime_id)
            .map(|record| record.backend.clone())
            .ok_or_else(|| {
                self.restore_errors
                    .lock()
                    .unwrap()
                    .get(runtime_id)
                    .cloned()
                    .unwrap_or_else(|| ProviderControlError::NotFound {
                        resource_ref: runtime_id.to_string(),
                    })
            })
    }
}

fn decrement(counts: &mut HashMap<String, usize>, owner_ref: &str) {
    if let Some(count) = counts.get_mut(owner_ref) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            counts.remove(owner_ref);
        }
    }
}
