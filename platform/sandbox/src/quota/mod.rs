use crate::{ActiveLedgerEntry, OperationAttach, ProviderInstanceLedger};
use platform_contracts_agent::{verify_binding, BindingMismatch, DeploymentBinding};
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::{
    BackendId, ProviderCapability, ProviderControlError, ProviderCreateRequest,
    ProviderDeleteRequest, ProviderInspectRequest, ProviderInstance, ProviderInstanceStatus,
    ProviderKind, ProviderLifecycle, ProviderLifecycleReason, ProviderLoadRequest,
    ProviderLoadSource, ProviderResourceLimits, ProviderSnapshot,
};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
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
            max_attempts: 3,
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
    ) -> Result<(), ProviderControlError> {
        self.reserve(owner_ref)?;
        if let Err(error) = self
            .ledger
            .reserve_capacity(
                &self.kind,
                runtime_id,
                owner_ref,
                self.config.max_sandboxes_global,
            )
            .await
        {
            self.rollback_reservation(owner_ref);
            return Err(error);
        }
        Ok(())
    }

    async fn provision_failed(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        error: &ProviderControlError,
    ) {
        self.rollback_reservation(owner_ref);
        if matches!(error, ProviderControlError::ResourceLimitExceeded { .. })
            || matches!(error, ProviderControlError::ProviderFailure { details, .. } if details["creation_rejected"] == true)
        {
            if let Err(error) = self.ledger.release_capacity(runtime_id).await {
                tracing::warn!(%runtime_id, %error, "failed to clear rejected capacity reservation");
            }
        }
    }

    /// Settle durable admission after an owning reconciliation pass proves
    /// that an uncertain provider operation has no live resource.
    pub async fn confirm_instance_absent(
        &self,
        runtime_id: &str,
    ) -> Result<(), ProviderControlError> {
        if self.deployments.is_some() {
            self.recorded_instance(runtime_id).await?;
        }
        self.ledger.record_deleted(runtime_id).await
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

    async fn rollback_create(&self, runtime_id: &str, instance: &ProviderInstance) {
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
                if let Err(error) = self.confirm_instance_absent(runtime_id).await {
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

    async fn create_with_retry(
        &self,
        runtime_id: &str,
        backend_id: BackendId,
        owner_ref: String,
        provider_options: Value,
    ) -> Result<ProviderInstance, ProviderControlError> {
        let request_id = provider_options["metadata"]["xgovernor_create_request"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("create:{runtime_id}"));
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
                Ok(instance) => return Ok(instance),
                Err(error) => {
                    if (self.kind.0 == "e2b"
                        && provider_options["metadata"]["xgovernor_create_request"].is_string())
                        || attempt >= self.config.retry.max_attempts
                        || !is_retryable(&error)
                    {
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
        let lock = self.get_runtime_lock(&runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self
            .start_instance_locked(&runtime_id, backend_id, owner_ref, provider_options)
            .await;
        drop(guard);
        self.release_runtime_lock(&runtime_id, lock);
        result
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
        self.lifecycle
            .delete(ProviderDeleteRequest {
                backend_id,
                instance_id: None,
                snapshot_id: Some(snapshot_id),
                reason: ProviderLifecycleReason::UserRequested,
                correlation: Value::Null,
            })
            .await
            .map(|_| ())
    }

    pub async fn load_instance_from_snapshot(
        &self,
        runtime_id: String,
        backend_id: BackendId,
        owner_ref: String,
        snapshot_id: platform_contracts_sandbox::ProviderSnapshotId,
        provider_options: Value,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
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
        result
    }

    async fn load_instance_from_snapshot_locked(
        &self,
        runtime_id: &str,
        backend_id: BackendId,
        owner_ref: String,
        snapshot_id: platform_contracts_sandbox::ProviderSnapshotId,
        provider_options: Value,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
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
        let (provider_options, binding) = self.identify_provisioning(provider_options)?;
        if self.deployments.is_some() && self.recorded_instance(runtime_id).await?.is_some() {
            return Err(Self::binding_conflict());
        }
        self.reserve_instance(runtime_id, &owner_ref).await?;
        let mut instance = match self
            .lifecycle
            .load(ProviderLoadRequest {
                backend_id: backend_id.clone(),
                owner_ref: owner_ref.clone(),
                source: ProviderLoadSource::Snapshot(snapshot_id),
                reason: ProviderLifecycleReason::Restore,
                resource_limits: ProviderResourceLimits::default(),
                provider_options,
                correlation: serde_json::json!({"request_id":format!("load:{runtime_id}")}),
            })
            .await
        {
            Ok(v) => v,
            Err(e) => {
                self.provision_failed(runtime_id, &owner_ref, &e).await;
                return Err(e);
            }
        };
        if let Some(binding) = binding {
            instance.metadata[PROVIDER_BINDING] = serde_json::json!(binding);
        }
        self.register_provisioned(runtime_id, &owner_ref, instance)
            .await
    }

    async fn start_instance_locked(
        &self,
        runtime_id: &str,
        backend_id: BackendId,
        owner_ref: String,
        provider_options: Value,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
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

        let (provider_options, binding) = self.identify_provisioning(provider_options)?;
        if self.deployments.is_some() && self.recorded_instance(runtime_id).await?.is_some() {
            return Err(Self::binding_conflict());
        }
        self.reserve_instance(runtime_id, &owner_ref).await?;

        let mut instance = match self
            .create_with_retry(runtime_id, backend_id, owner_ref.clone(), provider_options)
            .await
        {
            Ok(instance) => instance,
            Err(error) => {
                self.provision_failed(runtime_id, &owner_ref, &error).await;
                return Err(error);
            }
        };

        if let Some(binding) = binding {
            instance.metadata[PROVIDER_BINDING] = serde_json::json!(binding);
        }
        self.register_provisioned(runtime_id, &owner_ref, instance)
            .await
    }

    async fn register_provisioned(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: ProviderInstance,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        self.verify_instance(&instance)?;
        if let Err(error) = self
            .ledger
            .record_created(runtime_id, owner_ref, &instance)
            .await
        {
            self.rollback_create(runtime_id, &instance).await;
            self.rollback_reservation(owner_ref);
            return Err(error);
        }
        let backend = match self.attach.attach(&instance).await {
            Ok(backend) => backend,
            Err(error) => {
                self.rollback_create(runtime_id, &instance).await;
                self.rollback_reservation(owner_ref);
                return Err(error);
            }
        };
        self.track_instance(instance.instance_id.0.as_str(), owner_ref);
        self.instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .insert(
                runtime_id.to_string(),
                BoundInstance {
                    instance,
                    backend: backend.clone(),
                },
            );
        Ok(backend)
    }

    /// Delete the provider instance registered for `runtime_id`, record the
    /// deletion in the ledger, release its quota slot, and drop it from the
    /// registry. `Err(ProviderControlError::NotFound)` if `runtime_id` was
    /// never started or was already stopped.
    ///
    /// If the underlying `delete()` call fails, the registry entry and
    /// quota reservation are both left in place (so a caller-initiated retry
    /// can still find and retry it) *and* the instance is enqueued for
    /// automatic background retry — see [`Self::spawn_retry_loop`]. Either
    /// path can win the race to clean it up; both are serialized against
    /// each other by the same per-`runtime_id` lock `start_instance` uses.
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

    /// Find a restore whose response was lost, without retiring its identity.
    pub async fn pending_snapshot_load_instance(
        &self,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        if matches!(self.kind.0.as_str(), "e2b" | "docker") {
            if let Some(instance) = self.recorded_instance(runtime_id).await? {
                return Ok(Some(instance));
            }
        }
        self.pending_correlated_instance("xgovernor_load_request", &format!("load:{runtime_id}"))
            .await
    }

    pub async fn pending_created_instance(
        &self,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        if self.deployments.is_some() {
            if let Some(instance) = self.recorded_instance(runtime_id).await? {
                return Ok(Some(instance));
            }
        }
        self.pending_correlated_instance(
            "xgovernor_create_request",
            &format!("create:{runtime_id}"),
        )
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
    pub async fn reclaim_provisioned_instance(
        &self,
        backend_id: BackendId,
        instance_id: platform_contracts_sandbox::ProviderInstanceId,
    ) -> Result<(), ProviderControlError> {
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
            Ok(_) | Err(ProviderControlError::NotFound { .. }) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Delete only an identity already persisted by the owning restore intent.
    pub async fn abort_pending_snapshot_load(
        &self,
        runtime_id: &str,
        resolved: Option<ProviderInstance>,
    ) -> Result<(), ProviderControlError> {
        if self.kind.0 == "e2b" {
            let instance = resolved.ok_or_else(|| ProviderControlError::Conflict {
                message: "E2B restore identity remains unresolved".into(),
            })?;
            self.lifecycle
                .delete(ProviderDeleteRequest {
                    backend_id: instance.backend_id,
                    instance_id: None,
                    snapshot_id: None,
                    reason: ProviderLifecycleReason::ErrorCleanup,
                    correlation: serde_json::json!({"abort_load_instance":instance.instance_id.0}),
                })
                .await?;
            return Ok(());
        }
        if self.kind.0 != "docker" {
            return Ok(());
        }
        self.lifecycle
            .delete(ProviderDeleteRequest {
                backend_id: BackendId(self.kind.0.clone()),
                instance_id: None,
                snapshot_id: None,
                reason: ProviderLifecycleReason::ErrorCleanup,
                correlation: serde_json::json!({"abort_load_request":format!("load:{runtime_id}")}),
            })
            .await
            .map(|_| ())
    }

    pub async fn stop_instance(&self, runtime_id: &str) -> Result<(), ProviderControlError> {
        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self.stop_instance_locked(runtime_id).await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    async fn stop_instance_locked(&self, runtime_id: &str) -> Result<(), ProviderControlError> {
        let record = self
            .instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .get(runtime_id)
            .cloned()
            .ok_or_else(|| ProviderControlError::NotFound {
                resource_ref: runtime_id.to_string(),
            })?;

        match self.delete_instance(&record).await {
            Ok(()) => {
                self.finish_release(runtime_id, &record).await;
                Ok(())
            }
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

    async fn delete_instance(&self, record: &BoundInstance) -> Result<(), ProviderControlError> {
        self.verify_instance(&record.instance)?;
        self.lifecycle
            .delete(ProviderDeleteRequest {
                backend_id: record.instance.backend_id.clone(),
                instance_id: Some(record.instance.instance_id.clone()),
                snapshot_id: None,
                reason: ProviderLifecycleReason::Release,
                correlation: Value::Null,
            })
            .await
            .map(|_| ())
    }

    /// Common "delete already succeeded" cleanup shared by
    /// `stop_instance_locked`'s direct path and the pending-release retry
    /// loop's eventual-success path: record the deletion durably (best
    /// effort — a ledger write failure here is logged, not propagated,
    /// matching the ledger's existing "lags reality" tolerance), release the
    /// quota slot, and drop the registry entry.
    async fn finish_release(&self, runtime_id: &str, record: &BoundInstance) {
        if let Err(error) = self.ledger.record_deleted(runtime_id).await {
            tracing::warn!(
                target: "instance_manager",
                runtime_id,
                %error,
                "provider instance deleted but ledger record_deleted failed; ledger row will lag reality"
            );
        }
        self.release_instance(record.instance.instance_id.0.as_str());
        self.instances
            .lock()
            .expect("InstanceManager registry lock poisoned")
            .remove(runtime_id);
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
                .contains_key(&runtime_id);
            if !still_pending {
                // A concurrent caller-initiated stop_instance already won
                // this race and cleaned it up (or start_instance's Conflict
                // path proves it was never re-registered) — nothing left to
                // retry.
                drop(guard);
                self.release_runtime_lock(&runtime_id, lock);
                continue;
            }

            match self.delete_instance(&item.record).await {
                Ok(()) => {
                    self.finish_release(&runtime_id, &item.record).await;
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
        Ok(self
            .ledger
            .list_active(&self.kind)
            .await?
            .into_iter()
            .map(|entry| entry.instance)
            .filter(|instance| self.verify_instance(instance).is_ok())
            .collect())
    }

    pub async fn reconcile(&self) -> Result<ReconcileOutcome, ProviderControlError> {
        let active = self.ledger.list_active(&self.kind).await?;

        let mut confirmed = Vec::new();
        let mut orphaned = Vec::new();

        let mut unavailable = None;
        for entry in active {
            if let Err(error) = self.verify_instance(&entry.instance) {
                self.restore_errors
                    .lock()
                    .unwrap()
                    .insert(entry.runtime_id, error);
                continue;
            }
            let registered = self
                .instances
                .lock()
                .expect("instance lock poisoned")
                .contains_key(&entry.runtime_id);
            if registered {
                // Inspect live Docker identities without reattaching: attach may
                // retire a dirty execution and must never race a running tool.
                if self.kind.0 == "docker" {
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
                        Err(ProviderControlError::NotFound { .. }) => {
                            self.instances.lock().unwrap().remove(&entry.runtime_id);
                            self.release_instance(&entry.instance.instance_id.0);
                            self.soft_delete_orphan(&entry, "container explicitly missing")
                                .await;
                            orphaned.push(entry);
                        }
                        Err(error) => unavailable = Some(error),
                        Ok(_) => {}
                    }
                }
                continue;
            }
            match self.attach.attach(&entry.instance).await {
                Ok(backend) => {
                    self.restore_errors
                        .lock()
                        .unwrap()
                        .remove(&entry.runtime_id);
                    self.instances
                        .lock()
                        .expect("InstanceManager registry lock poisoned")
                        .insert(
                            entry.runtime_id.clone(),
                            BoundInstance {
                                instance: entry.instance.clone(),
                                backend,
                            },
                        );
                    self.rehydrate_one(entry.instance.instance_id.0.as_str(), &entry.owner_ref);
                    confirmed.push(entry);
                }
                Err(error @ ProviderControlError::NotFound { .. }) => {
                    self.restore_errors
                        .lock()
                        .unwrap()
                        .remove(&entry.runtime_id);
                    tracing::warn!(
                        target: "instance_manager",
                        runtime_id = %entry.runtime_id,
                        instance_id = %entry.instance.instance_id,
                        %error,
                        "reconcile: re-attach failed; treating as orphaned"
                    );
                    self.soft_delete_orphan(&entry, "re-attach failed").await;
                    orphaned.push(entry);
                }
                Err(error) => {
                    self.restore_errors
                        .lock()
                        .unwrap()
                        .insert(entry.runtime_id.clone(), error.clone());
                    unavailable = Some(error);
                }
            }
        }
        if let Some(error) = unavailable {
            return Err(error);
        }
        Ok(ReconcileOutcome {
            confirmed,
            orphaned,
        })
    }

    async fn soft_delete_orphan(&self, entry: &ActiveLedgerEntry, reason: &str) {
        if let Err(error) = self.ledger.record_deleted(&entry.runtime_id).await {
            tracing::warn!(
                target: "instance_manager",
                runtime_id = %entry.runtime_id,
                reason,
                %error,
                "reconcile: record_deleted failed for an orphaned ledger row; ledger row will lag reality"
            );
        }
    }

    pub async fn destroy_by_runtime_id(
        &self,
        runtime_id: &str,
    ) -> Result<(), ProviderControlError> {
        match self.stop_instance(runtime_id).await {
            Ok(()) => return Ok(()),
            Err(ProviderControlError::NotFound { .. }) => {}
            Err(error) => return Err(error),
        }

        let lock = self.get_runtime_lock(runtime_id);
        let guard = lock.clone().lock_owned().await;
        let result = self.destroy_by_ledger_locked(runtime_id).await;
        drop(guard);
        self.release_runtime_lock(runtime_id, lock);
        result
    }

    async fn destroy_by_ledger_locked(&self, runtime_id: &str) -> Result<(), ProviderControlError> {
        let active = self.ledger.list_active(&self.kind).await?;
        let Some(entry) = active
            .into_iter()
            .find(|entry| entry.runtime_id == runtime_id)
        else {
            // Nothing this manager's ledger believes is active under this
            // runtime_id — already gone (or never existed under this
            // backend), which is the success case here, not an error.
            return Ok(());
        };

        self.verify_instance(&entry.instance)?;
        self.reclaim_provisioned_instance(entry.instance.backend_id, entry.instance.instance_id)
            .await?;

        if let Err(error) = self.ledger.record_deleted(runtime_id).await {
            tracing::warn!(
                target: "instance_manager",
                runtime_id,
                %error,
                "destroy_by_runtime_id: delete succeeded but ledger record_deleted failed; ledger row will lag reality"
            );
        }
        Ok(())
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
