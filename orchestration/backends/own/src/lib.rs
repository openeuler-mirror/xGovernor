//! Run-owned execution over the shared execution platform.
mod borrowed_root;
mod diff;
#[cfg(test)]
mod e2b_test_fixture;
mod host;
mod package;
pub use package::WorkspaceUpload;
mod reap;
pub use borrowed_root::{borrowed_root_ready, BorrowedRoot};
pub use reap::{lock_run, RunLock};
mod runtime;
mod store;

use async_trait::async_trait;
use base64::Engine;
use orchestration_contract::execution::*;
use platform_contracts_agent::{
    AgentRuntime, ResolvedModel, RuntimeEvent, RuntimeExtensions, RuntimeTraceCoverage,
    RuntimeTurnOutcome, RuntimeTurnRequest, RuntimeTurnTrace, RuntimeUsage,
};
use platform_contracts_operation::{
    capability::{
        exec::ExecResult,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    OperationError,
};
use platform_execution::{
    self as execution, OperationExecutionExt, SnapshotAccess, SnapshotManifest, TurnGate,
};
use platform_sandbox::{quota::InstanceManager, worktree::WorktreeProvider};
use runtime::{CaptureIntent, ProvisionIntent};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, RwLock};
use uuid::Uuid;

pub(crate) fn error(code: ErrorCode, message: impl Into<String>) -> BackendError {
    BackendError::Rejected {
        code,
        message: message.into(),
    }
}
pub(crate) fn internal(e: impl std::fmt::Display) -> BackendError {
    error(ErrorCode::Internal, e.to_string())
}
enum MutationFailure {
    Definite(BackendError),
    Uncertain(BackendError),
}
impl From<BackendError> for MutationFailure {
    fn from(error: BackendError) -> Self {
        match error {
            BackendError::Rejected {
                code: ErrorCode::Internal,
                ..
            } => Self::Uncertain(error),
            _ => Self::Definite(error),
        }
    }
}
impl MutationFailure {
    fn project(self, operation: &OperationIdentity) -> BackendError {
        match self {
            Self::Definite(error) => error,
            Self::Uncertain(BackendError::Rejected { message, .. }) => {
                BackendError::OutcomeUnknown {
                    operation: operation.clone(),
                    message,
                }
            }
            Self::Uncertain(error) => error,
        }
    }
}

fn unknown(op: &OperationIdentity) -> BackendError {
    BackendError::OutcomeUnknown {
        operation: op.clone(),
        message: "mutation is unresolved; reconcile this identity".into(),
    }
}
fn id() -> String {
    Uuid::new_v4().to_string()
}

#[derive(Clone, Serialize, Deserialize)]
struct BranchRecord {
    released: bool,
    output: String,
    #[serde(default)]
    root: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct StateRecord {
    manifest: SnapshotManifest,
    expires_at: String,
}
#[derive(Clone, Serialize, Deserialize)]
struct JobRecord {
    branch: String,
    agent: bool,
    turn_id: String,
    state: JobState,
    #[serde(default)]
    cancelling: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<PendingSettlement>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingSettlement {
    state: JobState,
    cleanup_pending: bool,
}

/// One backend per persisted run. The owner, grants, network policy and model
/// bootstrap are trusted inputs from run admission, never from algorithm args.
#[derive(Clone)]
pub struct OwnBackend(
    Arc<Inner>,
    orchestration_workspace_pack::limits::WorkspaceLimits,
);
#[derive(Clone, Copy, PartialEq, Eq)]
enum Environment {
    E2b,
    Docker,
    Worktree,
}

impl Environment {
    fn backend_id(self) -> &'static str {
        match self {
            Self::E2b => "e2b",
            Self::Docker => "docker",
            Self::Worktree => "worktree",
        }
    }

    fn network_options(self, policy: NetworkPolicy) -> serde_json::Value {
        match self {
            Self::E2b => {
                serde_json::json!({"allow_internet_access": policy == NetworkPolicy::AllowInternet})
            }
            Self::Docker if policy == NetworkPolicy::Offline => {
                serde_json::json!({"network_mode":"none"})
            }
            Self::Docker => serde_json::json!({"network_mode":"bridge","isolate_peers":true}),
            Self::Worktree => serde_json::json!({"offline": policy == NetworkPolicy::Offline}),
        }
    }
}

struct WorktreeSource {
    provider: Arc<WorktreeProvider>,
    repository: String,
    _execution_lock: RunLock,
}

const JOB_POLL_INTERVAL: Duration = Duration::from_millis(20);

type BranchLock = AsyncMutex<Option<(String, PendingSettlement)>>;
type BranchGuard = OwnedMutexGuard<Option<(String, PendingSettlement)>>;

struct Inner {
    runtime: Arc<dyn AgentRuntime>,
    manager: Arc<InstanceManager>,
    provider_options: serde_json::Value,
    owner: String,
    context: CallContext,
    grants: BTreeSet<Capability>,
    policy: NetworkPolicy,
    environment: Environment,
    snapshot_ttl: Option<chrono::Duration>,
    borrowed_root: OnceLock<BorrowedRoot>,
    workspace_upload: OnceLock<WorkspaceUpload>,
    worktree: Option<WorktreeSource>,
    llm: Option<ResolvedModel>,
    bootstrap: RuntimeExtensions,
    store: store::Store,
    locks: Mutex<HashMap<String, Arc<BranchLock>>>,
    turns: TurnGate,
    turn_traces: Mutex<HashMap<String, RuntimeTurnTrace>>,
    turn_activity: Mutex<HashMap<String, TurnActivity>>,
    snapshots: SnapshotAccess,
    run_gate: Arc<RwLock<()>>,
    reclaim_gate: AsyncMutex<()>,
}

impl OwnBackend {
    pub fn set_workspace_limits(
        &mut self,
        limits: orchestration_workspace_pack::limits::WorkspaceLimits,
    ) {
        self.1 = limits;
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        provider_options: serde_json::Value,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
    ) -> BackendResult<Self> {
        let backend = Self::open_for_environment(
            path,
            runtime,
            manager,
            provider_options,
            owner,
            context,
            grants,
            policy,
            llm,
            bootstrap,
            Environment::E2b,
            None,
            None,
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    /// Admit a run against a host-configured Docker provider and coordinator.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_docker(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        provider_options: serde_json::Value,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
        provider: &platform_sandbox::docker::DockerProvider,
    ) -> BackendResult<Self> {
        let ttl = provider.snapshot_ttl().ok_or_else(|| {
            error(
                ErrorCode::Unsupported,
                "Docker filesystem snapshots are required",
            )
        })?;
        let ttl = chrono::Duration::from_std(ttl).map_err(internal)?;
        provider
            .preflight()
            .await
            .map_err(|e| error(ErrorCode::Unsupported, e.to_string()))?;
        if policy == NetworkPolicy::AllowInternet {
            provider
                .preflight_isolated_bridge()
                .await
                .map_err(|e| error(ErrorCode::CapabilityDenied, e.to_string()))?;
        }
        let backend = Self::open_for_environment(
            path,
            runtime,
            manager,
            provider_options,
            owner,
            context,
            grants,
            policy,
            llm,
            bootstrap,
            Environment::Docker,
            Some(ttl),
            None,
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    /// Register the run's trusted local Git source.
    #[allow(clippy::too_many_arguments)]
    pub fn open_worktree(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
        provider: Arc<WorktreeProvider>,
        repository: String,
    ) -> BackendResult<Self> {
        if policy == NetworkPolicy::Offline {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "worktree does not support offline execution",
            ));
        }
        if repository.is_empty() {
            return Err(error(
                ErrorCode::InvalidParams,
                "worktree repository identity is required",
            ));
        }
        let directory = provider.run_directory().to_path_buf();
        let execution_lock = lock_run(&directory).map_err(internal)?.ok_or_else(|| {
            error(
                ErrorCode::BranchBusy,
                "run is locked by its worker or recovery process",
            )
        })?;
        let backend = Self::open_for_environment(
            path,
            runtime,
            manager,
            serde_json::json!({}),
            owner,
            context,
            grants,
            policy,
            llm,
            bootstrap,
            Environment::Worktree,
            None,
            Some(WorktreeSource {
                provider,
                repository,
                _execution_lock: execution_lock,
            }),
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    #[allow(clippy::too_many_arguments)]
    fn open_for_environment(
        path: &Path,
        runtime: Arc<dyn AgentRuntime>,
        manager: Arc<InstanceManager>,
        provider_options: serde_json::Value,
        owner: String,
        context: CallContext,
        grants: BTreeSet<Capability>,
        policy: NetworkPolicy,
        llm: Option<ResolvedModel>,
        bootstrap: RuntimeExtensions,
        environment: Environment,
        snapshot_ttl: Option<chrono::Duration>,
        worktree: Option<WorktreeSource>,
    ) -> BackendResult<Self> {
        if environment == Environment::E2b && platform_deployment::limits::e2b_lenient_cleanup() {
            return Err(error(
                ErrorCode::Unsupported,
                "strict E2B cleanup is required",
            ));
        }
        if owner.is_empty() || context.run_id.is_empty() || context.plugin_id.is_empty() {
            return Err(error(
                ErrorCode::InvalidParams,
                "owner, run and plugin identities are required",
            ));
        }
        let store = store::Store::open(path)?;
        let mut admission = serde_json::json!({"run":context.run_id,"plugin":context.plugin_id,"grants":grants,"network_policy":policy,"owner":owner});
        admission["execution_version"] = serde_json::json!(1);
        if environment != Environment::E2b {
            admission["environment"] = serde_json::json!(environment.backend_id());
        }
        if let Some(source) = &worktree {
            admission["worktree"] = serde_json::json!({
                "repository": source.repository,
            });
        }
        if let Some(old) = store.get::<serde_json::Value>("admission", "run")? {
            if old != admission {
                return Err(error(
                    ErrorCode::CapabilityDenied,
                    "persisted run admission differs",
                ));
            }
        } else {
            store.put("admission", "run", &admission)?;
        }
        let backend = Self(
            Arc::new(Inner {
                runtime,
                manager,
                provider_options,
                owner,
                context,
                grants,
                policy,
                environment,
                snapshot_ttl,
                borrowed_root: OnceLock::new(),
                workspace_upload: OnceLock::new(),
                worktree,
                llm,
                bootstrap,
                store,
                locks: Mutex::new(HashMap::new()),
                turn_traces: Mutex::new(HashMap::new()),
                turn_activity: Mutex::new(HashMap::new()),
                turns: TurnGate::default(),
                snapshots: SnapshotAccess::default(),
                run_gate: Arc::new(RwLock::new(())),
                reclaim_gate: AsyncMutex::new(()),
            }),
            Default::default(),
        );
        Ok(backend)
    }
    fn check(&self, c: &CallContext, cap: Option<Capability>) -> BackendResult<()> {
        if c.run_id != self.0.context.run_id || c.plugin_id != self.0.context.plugin_id {
            return Err(error(
                ErrorCode::RunNotFound,
                "run is not owned by this caller",
            ));
        }
        if c.timeout_ms == Some(0) {
            return Err(error(
                ErrorCode::InvalidParams,
                "timeout_ms must be positive",
            ));
        }
        if cap.is_some_and(|cap| !self.0.grants.contains(&cap)) {
            return Err(error(ErrorCode::CapabilityDenied, "capability not granted"));
        }
        Ok(())
    }
    fn lock(&self, branch: &str) -> BackendResult<BranchGuard> {
        self.check_idle(branch)?;
        self.branch_lock(branch)
            .try_lock_owned()
            .map_err(|_| error(ErrorCode::BranchBusy, "branch has an active mutation"))
    }

    fn with_turn_trace(&self, job: &str, mut state: JobState) -> JobState {
        let trace = match &mut state {
            JobState::Completed(result) => &mut result.trace,
            JobState::Failed(result) => &mut result.trace,
            _ => return state,
        };
        *trace = self.0.turn_traces.lock().unwrap().remove(job);
        state
    }

    fn branch_lock(&self, branch: &str) -> Arc<BranchLock> {
        self.0
            .locks
            .lock()
            .unwrap()
            .entry(branch.into())
            .or_insert_with(|| Arc::new(BranchLock::new(None)))
            .clone()
    }

    fn check_idle(&self, branch: &str) -> BackendResult<()> {
        if self
            .0
            .store
            .list::<JobRecord>("job")?
            .iter()
            .any(|(_, job)| {
                job.branch == branch
                    && !matches!(job.state, JobState::Completed(_) | JobState::Failed(_))
            })
        {
            return Err(error(ErrorCode::BranchBusy, "branch has an unresolved job"));
        }
        Ok(())
    }

    fn branch(&self, branch: &str) -> BackendResult<BranchRecord> {
        if !self.run_live()? {
            return Err(error(
                ErrorCode::BranchNotFound,
                "run resources are reclaiming",
            ));
        }
        self.0
            .store
            .get::<BranchRecord>("branch", branch)?
            .filter(|b| !b.released && !b.root)
            .ok_or_else(|| error(ErrorCode::BranchNotFound, "branch not found"))
    }
    fn state(&self, state: &str) -> BackendResult<StateRecord> {
        if self
            .0
            .store
            .get::<bool>("retiring_snapshot", state)?
            .unwrap_or(false)
        {
            return Err(error(ErrorCode::StateExpired, "snapshot is retiring"));
        }
        let s = self
            .0
            .store
            .get::<StateRecord>("state", state)?
            .ok_or_else(|| error(ErrorCode::StateExpired, "snapshot not found"))?;
        if self.0.environment == Environment::Docker
            && chrono::DateTime::parse_from_rfc3339(&s.expires_at).map_err(internal)?
                <= chrono::Utc::now()
        {
            return Err(error(ErrorCode::StateExpired, "snapshot expired"));
        }
        Ok(s)
    }
    async fn read<T>(
        &self,
        c: &CallContext,
        f: impl Future<Output = BackendResult<T>>,
    ) -> BackendResult<T> {
        execution::with_timeout(c.timeout_ms.map(Duration::from_millis), f)
            .await
            .map_err(|_| error(ErrorCode::DeadlineExceeded, "read deadline expired"))?
    }
    async fn mutation<
        R: Serialize + Send,
        F: Future<Output = Result<MutationResult, MutationFailure>> + Send + 'static,
    >(
        &self,
        c: &MutationContext,
        method: &str,
        request: &R,
        f: F,
    ) -> BackendResult<MutationResult> {
        self.dispatch_mutation(c, method, request, startup_deadline(&c.call), None, f)
            .await
    }

    fn replay_mutation(
        &self,
        op: &OperationIdentity,
        result: BackendResult<MutationResult>,
    ) -> BackendResult<MutationResult> {
        if matches!(&result, Err(BackendError::OutcomeUnknown { .. })) {
            return result;
        }
        match self.0.store.resolution(op)? {
            OperationResolution::Unknown => Err(unknown(op)),
            _ => result,
        }
    }

    async fn dispatch_mutation<
        R: Serialize + Send,
        F: Future<Output = Result<MutationResult, MutationFailure>> + Send + 'static,
    >(
        &self,
        c: &MutationContext,
        method: &str,
        request: &R,
        deadline: Option<Instant>,
        run_guard: Option<OwnedRwLockReadGuard<()>>,
        f: F,
    ) -> BackendResult<MutationResult> {
        let op = OperationIdentity {
            run_id: c.call.run_id.clone(),
            method: method.into(),
            idempotency_key: c.idempotency_key.clone(),
        };
        if let Some(result) = self.0.store.begin(
            method,
            &c.idempotency_key,
            serde_json::to_value(request).map_err(internal)?,
        )? {
            return self.replay_mutation(&op, result);
        }
        let backend = self.clone();
        let identity = op.clone();
        let method = method.to_string();
        let task = tokio::spawn(async move {
            let _run_guard = run_guard;
            let _gate = if _run_guard.is_some() || method == "host.reclaim_run" {
                None
            } else {
                Some(backend.0.run_gate.read().await)
            };
            let admitted = matches!(method.as_str(), "host.renew_run_lease" | "host.reclaim_run")
                .then_some(Ok(()))
                .unwrap_or_else(|| backend.require_live());
            let result = async {
                admitted?;
                f.await
            }
            .await
            .map_err(|error: MutationFailure| error.project(&identity));
            backend.0.store.finish(&identity, &result)?;
            result
        });
        // Timeout drops only the join handle: the supervised mutation continues,
        // retaining its branch guard and original durable operation identity.
        match execution::with_deadline(deadline, task).await {
            Ok(Ok(result)) => result,
            _ => Err(unknown(&op)),
        }
    }
    /// Register an already-open, run-owned execution instance as the root.
    /// This is an admission/bootstrap action, outside the algorithm interface.
    pub async fn register_root(&self, runtime_id: &str) -> BackendResult<Snapshot> {
        self.check(&self.0.context, Some(Capability::Snapshot))?;
        self.require_live()?;
        let workspace = self.execution_workspace(runtime_id)?;
        let backend = self.0.manager.backend_for(runtime_id).map_err(internal)?;
        self.verify_root_instance(runtime_id).await?;
        if self.0.environment == Environment::Docker {
            let git = platform_contracts_operation::BackendPath(format!(
                "{}/.git",
                workspace.root.trim_end_matches('/')
            ));
            if backend.files().stat(&git).await.map_err(internal)?.exists {
                return Err(error(
                    ErrorCode::InvalidParams,
                    "Docker root must omit Git history",
                ));
            }
        }
        self.0.store.put(
            "branch",
            runtime_id,
            &BranchRecord {
                released: false,
                output: String::new(),
                root: true,
            },
        )?;
        let context = MutationContext {
            call: self.0.context.clone(),
            idempotency_key: format!("root:{runtime_id}"),
        };
        let backend = self.clone();
        let source = runtime_id.to_string();
        let result = self
            .mutation(
                &context,
                "host.snapshot",
                &serde_json::json!({"branch_id":source}),
                async move {
                    let _guard = backend.lock(&source)?;
                    backend
                        .save_snapshot(&source)
                        .await
                        .map(MutationResult::Snapshot)
                        .map_err(Into::into)
                },
            )
            .await?;
        match result {
            MutationResult::Snapshot(value) => self.snapshot_receipt(value),
            _ => Err(internal("invalid root snapshot result")),
        }
    }
    fn snapshot_receipt(&self, mut snapshot: Snapshot) -> BackendResult<Snapshot> {
        if self.0.environment != Environment::Docker {
            snapshot.expires_at = self.run_lease_expiry()?;
        }
        Ok(snapshot)
    }

    fn job(&self, job: &str) -> BackendResult<JobRecord> {
        self.0
            .store
            .get("job", job)?
            .ok_or_else(|| error(ErrorCode::JobNotFound, "job not found"))
    }
    fn terminal(&self, job: &str, state: JobState) -> BackendResult<()> {
        let record = self.job(job)?;
        if matches!(record.state, JobState::Completed(_) | JobState::Failed(_)) {
            return Ok(());
        }
        if let JobState::Completed(result) = &state {
            if let Some(mut branch) = self.0.store.get::<BranchRecord>("branch", &record.branch)? {
                branch.output.clone_from(&result.output);
                self.0.store.put("branch", &record.branch, &branch)?;
            }
        }
        self.0.store.update("job", job, |record: &mut JobRecord| {
            record.state = state;
            record.pending = None;
        })?;
        Ok(())
    }

    fn settle_job(
        &self,
        guard: &mut BranchGuard,
        job: String,
        state: JobState,
        cleanup_pending: bool,
    ) {
        if !cleanup_pending && self.terminal(&job, state.clone()).is_ok() {
            return;
        }
        let pending = PendingSettlement {
            state,
            cleanup_pending,
        };
        if self
            .0
            .store
            .update("job", &job, |record: &mut JobRecord| {
                record.pending = Some(pending.clone());
            })
            .is_err()
        {
            **guard = Some((job, pending));
        }
    }

    async fn cancel_inner(&self, job: &str) -> BackendResult<CancelJobResponse> {
        self.job(job)?;
        let r = self.0.store.update("job", job, |r: &mut JobRecord| {
            if !matches!(r.state, JobState::Completed(_) | JobState::Failed(_)) {
                r.cancelling = true;
            }
        })?;
        if matches!(r.state, JobState::Completed(_) | JobState::Failed(_)) {
            return Ok(CancelJobResponse {
                job_id: job.into(),
                status: CancelJobStatus::Stopped,
            });
        }
        if r.agent {
            execution::cancel_turn(self.0.runtime.as_ref(), &r.branch, Some(&r.turn_id))
                .await
                .map_err(|e| internal(format!("{e:?}")))?;
        } else {
            let backend = self.0.manager.backend_for(&r.branch).map_err(internal)?;
            backend.cancel_turn(job).await.map_err(internal)?;
        }
        // The worker that owns the execution guard publishes its terminal only
        // after execution control has confirmed all descendants stopped.
        Ok(CancelJobResponse {
            job_id: job.into(),
            status: CancelJobStatus::Cancelling,
        })
    }
    /// Retry run-owned cleanup and expire published snapshots.
    pub async fn heartbeat(&self) -> BackendResult<()> {
        let _run = self.0.run_gate.read().await;
        let blocked = self.quarantined_runtimes(&[]).await?;
        let diff = self.reconcile_diff_baselines(&blocked);
        let provisions = self.reconcile_provisions(&blocked).await;
        let captures = self.reconcile_capture_intents_except(&blocked).await;
        let snapshots = self.expire_snapshots(&blocked).await;
        let jobs = self.reconcile_jobs(&blocked).await;
        diff.and(provisions).and(captures).and(snapshots).and(jobs)
    }

    /// Reclaim run-owned resources through the same gate as lease expiration.
    /// Failed or uncertain identities remain durable for subsequent recovery.
    pub async fn cleanup(&self) -> BackendResult<()> {
        let budget = Duration::from_millis(self.0.context.timeout_ms.unwrap_or(120_000));
        let reclaimed = self.reclaim_resources(budget, false, &[]).await?;
        if reclaimed.status == ReclaimStatus::Complete && reclaimed.message.is_empty() {
            Ok(())
        } else if reclaimed.message.is_empty() {
            Err(internal("run resources remain after reclamation"))
        } else {
            Err(internal(reclaimed.message))
        }
    }

    async fn quarantined_runtimes(&self, unverified: &[String]) -> BackendResult<Vec<String>> {
        let (branches, mut blocked) = self.0.store.scan::<BranchRecord>("branch")?;
        let (provisions, damaged_provisions) = self.0.store.scan::<ProvisionIntent>("provision")?;
        let (baselines, damaged_baselines) = self.0.store.scan::<bool>(diff::BASELINE)?;
        blocked.extend_from_slice(unverified);
        blocked.extend(damaged_provisions);
        blocked.extend(damaged_baselines);
        if blocked.iter().any(String::is_empty) {
            return Err(internal(
                "cannot identify the runtime of a quarantined record",
            ));
        }
        let mut runtimes = branches
            .into_iter()
            .map(|(runtime, _)| runtime)
            .chain(provisions.into_iter().map(|(runtime, _)| runtime))
            .chain(baselines.into_iter().map(|(runtime, _)| runtime))
            .collect::<std::collections::HashSet<_>>();
        runtimes.extend(
            self.0
                .store
                .list::<CaptureIntent>("capture")?
                .into_iter()
                .map(|(_, capture)| capture.source),
        );
        runtimes.extend(
            self.0
                .store
                .list::<StateRecord>("state")?
                .into_iter()
                .map(|(_, state)| state.manifest.workspace.workspace_id),
        );
        for runtime in runtimes.into_iter().filter(|runtime| !runtime.is_empty()) {
            if let Err(error) = self.0.manager.validate_cleanup_reservation(&runtime).await {
                eprintln!("retained unverified runtime {runtime:?}: {error}");
                blocked.push(runtime);
            }
        }
        Ok(blocked)
    }

    async fn cleanup_except(&self, unverified: &[String]) -> BackendResult<()> {
        let blocked = self.quarantined_runtimes(unverified).await?;
        let branches = self.0.store.list::<BranchRecord>("branch")?;
        for (job, record) in self.0.store.list::<JobRecord>("job")? {
            if !blocked.contains(&record.branch)
                && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            {
                let _ = self.cancel_inner(&job).await;
            }
        }
        let mut failure = None;
        for (branch, record) in branches {
            if !record.released && !blocked.contains(&branch) {
                let result = if self.0.store.get::<bool>(diff::BASELINE, &branch)?.is_some() {
                    self.reclaim_diff_baseline(&branch).await
                } else {
                    self.reclaim_branch(&branch, false).await
                };
                if let Err(error) = result {
                    failure.get_or_insert(error);
                }
            }
        }
        for (snapshot, record) in self.0.store.list::<StateRecord>("state")? {
            let source = &record.manifest.workspace.workspace_id;
            if blocked.contains(source) || (source.is_empty() && !blocked.is_empty()) {
                continue;
            }
            if let Err(error) = self.delete_snapshot(&snapshot).await {
                failure.get_or_insert(error);
            }
        }
        if let Err(error) = self.reconcile_capture_intents_except(&blocked).await {
            failure.get_or_insert(error);
        }
        if !blocked.is_empty() {
            failure
                .get_or_insert_with(|| internal("managed recovery retained quarantined runtimes"));
        }
        if failure.is_none() {
            if let Some(source) = &self.0.worktree {
                WorktreeProvider::cleanup_run(source.provider.run_directory(), &self.0.owner)
                    .await
                    .map_err(internal)?;
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn reconcile_jobs(&self, blocked: &[String]) -> BackendResult<()> {
        let mut first = None;
        for (_, record) in self.0.store.list::<JobRecord>("job")? {
            if !blocked.contains(&record.branch)
                && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            {
                if let Err(reason) = self.reclaim_branch(&record.branch, true).await {
                    if !matches!(
                        reason,
                        BackendError::Rejected {
                            code: ErrorCode::BranchBusy,
                            ..
                        }
                    ) {
                        first.get_or_insert(reason);
                    }
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    async fn reclaim_branch(&self, branch: &str, only_unresolved: bool) -> BackendResult<()> {
        let mut guard = self
            .branch_lock(branch)
            .try_lock_owned()
            .map_err(|_| error(ErrorCode::BranchBusy, "execution has not stopped"))?;
        let jobs = self.unresolved_jobs(branch, &guard)?;
        self.settle_branch_jobs(branch, &mut guard, jobs, only_unresolved)
            .await
    }

    fn unresolved_jobs(
        &self,
        branch: &str,
        guard: &BranchGuard,
    ) -> BackendResult<Vec<(String, JobRecord)>> {
        Ok(self
            .0
            .store
            .list::<JobRecord>("job")?
            .into_iter()
            .filter(|(_, record)| {
                record.branch == branch
                    && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            })
            .map(|(job, mut record)| {
                if record.pending.is_none() {
                    record.pending = guard
                        .as_ref()
                        .filter(|(pending_job, _)| pending_job == &job)
                        .map(|(_, pending)| pending.clone());
                }
                (job, record)
            })
            .collect::<Vec<_>>())
    }

    async fn settle_branch_jobs(
        &self,
        branch: &str,
        guard: &mut BranchGuard,
        jobs: Vec<(String, JobRecord)>,
        only_unresolved: bool,
    ) -> BackendResult<()> {
        if only_unresolved && jobs.is_empty() {
            return Ok(());
        }
        let attached = self.0.manager.backend_for(branch);
        let needs_reclaim = !only_unresolved
            || attached.is_err()
            || jobs.iter().any(|(_, record)| match &record.pending {
                None => true,
                Some(pending) => {
                    !record.agent
                        && pending.cleanup_pending
                        && matches!(&pending.state, JobState::Failed(failure)
                        if failure.failure.code == "operation_result_unknown")
                }
            });
        if needs_reclaim {
            self.stop_branch(branch).await?;
        }
        for (job, record) in jobs {
            let terminal = match record.pending {
                Some(pending) => {
                    if let (false, true, Ok(backend)) =
                        (needs_reclaim, pending.cleanup_pending, &attached)
                    {
                        if backend.finish_turn(&record.turn_id).await.is_err() {
                            return Err(error(
                                ErrorCode::BranchBusy,
                                "execution cleanup is unconfirmed",
                            ));
                        }
                    }
                    pending.state
                }
                None => failed(
                    "interrupted",
                    "execution instance reclaimed",
                    BTreeMap::new(),
                ),
            };
            self.terminal(&job, terminal)?;
            if record.agent {
                self.0.turns.release(branch, &record.turn_id);
            }
        }
        guard.take();
        Ok(())
    }
    async fn snapshot_guard(&self, branch: &str) -> BackendResult<BranchGuard> {
        loop {
            self.branch(branch)?;
            let mut guard = self.branch_lock(branch).lock_owned().await;
            self.branch(branch)?;
            let jobs = self.unresolved_jobs(branch, &guard)?;
            if jobs.iter().any(|(_, job)| {
                !matches!(&job.pending, Some(pending) if matches!(pending.state, JobState::Completed(_)))
            }) {
                return Err(error(ErrorCode::BranchBusy, "branch has an unresolved job"));
            }
            match self
                .settle_branch_jobs(branch, &mut guard, jobs, true)
                .await
            {
                Ok(()) => return Ok(guard),
                Err(BackendError::Rejected {
                    code: ErrorCode::BranchBusy,
                    ..
                }) => {}
                Err(error) => return Err(error),
            }
            drop(guard);
            tokio::time::sleep(JOB_POLL_INTERVAL).await;
        }
    }
}

fn startup_deadline(call: &CallContext) -> Option<Instant> {
    call.timeout_ms
        .map(|ms| Instant::now() + Duration::from_millis(ms))
}

#[async_trait]
impl ExecutionBackend for OwnBackend {
    fn capabilities(&self) -> BackendCapabilities {
        let mut declaration = BackendCapabilities {
            capabilities: [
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
            network_policies: match self.0.environment {
                Environment::E2b => [NetworkPolicy::Offline, NetworkPolicy::AllowInternet].into(),
                Environment::Docker | Environment::Worktree => [self.0.policy].into(),
            },
            isolation: match self.0.environment {
                Environment::E2b => Isolation::Sandbox,
                Environment::Docker => Isolation::Container,
                Environment::Worktree => Isolation::Workspace,
            },
            joint_snapshots: true,
            independent_branches: true,
            can_reset_history: true,
        };
        if self.supports_workspace_packages() {
            declaration
                .capabilities
                .insert(Capability::PrepareWorkspacePackage);
        }
        declaration
    }
    async fn prepare_root(&self, r: PrepareRootRequest) -> BackendResult<Snapshot> {
        self.prepare_root_impl(r).await
    }
    async fn renew_run_lease(&self, r: RenewRunLeaseRequest) -> BackendResult<RunLease> {
        self.renew_run_lease_impl(r).await
    }
    async fn reclaim_run(&self, r: ReclaimRunRequest) -> BackendResult<RunReclaimed> {
        self.reclaim_run_impl(r).await
    }
    async fn export_workspace(
        &self,
        r: ExportWorkspaceRequest,
    ) -> BackendResult<WorkspaceExported> {
        self.export_workspace_impl(r).await
    }
    async fn snapshot(&self, r: SnapshotRequest) -> BackendResult<Snapshot> {
        let deadline = startup_deadline(&r.context.call);
        self.check(&r.context.call, Some(Capability::Snapshot))?;
        let method = "host.snapshot";
        let op = OperationIdentity {
            run_id: r.context.call.run_id.clone(),
            method: method.into(),
            idempotency_key: r.context.idempotency_key.clone(),
        };
        let result = if let Some(result) = self.0.store.lookup(
            method,
            &op.idempotency_key,
            serde_json::to_value(&r).map_err(internal)?,
        )? {
            self.replay_mutation(&op, result)?
        } else {
            // Leave the key available until the predecessor has settled.
            let (run_guard, branch_guard) = execution::with_deadline(deadline, async {
                let run_guard = self.0.run_gate.clone().read_owned().await;
                let branch_guard = self.snapshot_guard(&r.branch_id).await?;
                Ok::<_, BackendError>((run_guard, branch_guard))
            })
            .await
            .map_err(|_| {
                error(
                    ErrorCode::DeadlineExceeded,
                    "snapshot readiness deadline expired",
                )
            })??;
            let backend = self.clone();
            let branch = r.branch_id.clone();
            let capture = async move {
                let _guard = branch_guard;
                backend
                    .save_snapshot(&branch)
                    .await
                    .map(MutationResult::Snapshot)
                    .map_err(Into::into)
            };
            self.dispatch_mutation(&r.context, method, &r, deadline, Some(run_guard), capture)
                .await?
        };
        match result {
            MutationResult::Snapshot(v) => self.snapshot_receipt(v),
            _ => Err(internal("invalid snapshot result")),
        }
    }
    async fn fork(&self, r: ForkRequest) -> BackendResult<Branch> {
        let deadline = startup_deadline(&r.context.call);
        self.check(&r.context.call, Some(Capability::Fork))?;
        if r.network_policy != self.0.policy {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "fork policy differs from admitted run policy",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.fork", &r, async move {
                let branch = id();
                b.load(
                    &request.parent_state_id,
                    &branch,
                    request.inherit_history,
                    deadline,
                )
                .await?;
                Ok(MutationResult::Fork(Branch { branch_id: branch }))
            })
            .await?;
        match result {
            MutationResult::Fork(v) => Ok(v),
            _ => Err(internal("invalid fork result")),
        }
    }
    async fn inspect(&self, r: InspectRequest) -> BackendResult<Content> {
        self.check(&r.context, Some(Capability::Inspect))?;
        let branch = self.branch(&r.branch_id)?;
        self.read(&r.context, async {
            Ok(Content {
                content: match r.view {
                    InspectView::Output => branch.output,
                    InspectView::Summary => {
                        serde_json::json!({"branch_id":r.branch_id,"network_policy":self.0.policy})
                            .to_string()
                    }
                },
            })
        })
        .await
    }
    async fn file_read(&self, r: FileReadRequest) -> BackendResult<FileContent> {
        self.check(&r.context, Some(Capability::FileRead))?;
        self.branch(&r.branch_id)?;
        self.read(&r.context, async {
            let _guard = self.lock(&r.branch_id)?;
            let backend = self.0.manager.backend_for(&r.branch_id).map_err(internal)?;
            let path = runtime::resolve_path(backend.as_ref(), r.path)
                .await
                .map_err(internal)?;
            let bytes = backend
                .files()
                .read_bytes(ReadBytesRequest { path })
                .await
                .map_err(internal)?;
            Ok(FileContent {
                content_base64: base64::engine::general_purpose::STANDARD.encode(bytes),
            })
        })
        .await
    }
    async fn file_write(&self, r: FileWriteRequest) -> BackendResult<FileWritten> {
        self.check(&r.context.call, Some(Capability::FileWrite))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.file_write", &r, async move {
                b.branch(&request.branch_id)?;
                let _guard = b.lock(&request.branch_id)?;
                let content = base64::engine::general_purpose::STANDARD
                    .decode(request.content_base64)
                    .map_err(|_| {
                        error(
                            ErrorCode::InvalidParams,
                            "content_base64 is not valid base64",
                        )
                    })?;
                let written_bytes = content.len() as u64;
                let backend =
                    b.0.manager
                        .backend_for(&request.branch_id)
                        .map_err(internal)?;
                let path = runtime::resolve_path(backend.as_ref(), request.path)
                    .await
                    .map_err(internal)?;
                if let Some((parent, _)) = path.0.rsplit_once('/') {
                    if !parent.is_empty() {
                        backend
                            .files()
                            .create_dir_all(&platform_contracts_operation::BackendPath(
                                parent.into(),
                            ))
                            .await
                            .map_err(internal)?;
                    }
                }
                backend
                    .files()
                    .write_bytes(WriteBytesRequest {
                        path,
                        content,
                        mode: WriteMode::Overwrite,
                    })
                    .await
                    .map_err(internal)?;
                Ok(MutationResult::FileWrite(FileWritten { written_bytes }))
            })
            .await?;
        match result {
            MutationResult::FileWrite(v) => Ok(v),
            _ => Err(internal("invalid file result")),
        }
    }
    async fn release(&self, r: ReleaseRequest) -> BackendResult<Released> {
        self.check(&r.context.call, Some(Capability::Release))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.release", &r, async move {
                let branch =
                    b.0.store
                        .get::<BranchRecord>("branch", &request.branch_id)?
                        .ok_or_else(|| error(ErrorCode::BranchNotFound, "branch not found"))?;
                let _guard = b.lock(&request.branch_id)?;
                if !branch.released {
                    b.stop_branch(&request.branch_id).await?;
                }
                Ok(MutationResult::Release(Released { released: true }))
            })
            .await?;
        match result {
            MutationResult::Release(v) => Ok(v),
            _ => Err(internal("invalid release result")),
        }
    }
    async fn cancel_job(&self, r: CancelJobRequest) -> BackendResult<CancelJobResponse> {
        self.check(&r.context.call, Some(Capability::CancelJob))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.cancel_job", &r, async move {
                b.cancel_inner(&request.job_id)
                    .await
                    .map(MutationResult::CancelJob)
                    .map_err(Into::into)
            })
            .await?;
        match result {
            MutationResult::CancelJob(v) => Ok(v),
            _ => Err(internal("invalid cancel result")),
        }
    }
    fn take_turn_activity(&self, job_id: &str) -> Option<TurnActivity> {
        self.0.turn_activity.lock().unwrap().remove(job_id)
    }
    async fn wait_job(&self, c: CallContext, job: &str) -> BackendResult<JobState> {
        self.check(&c, None)?;
        let deadline = c
            .timeout_ms
            .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        loop {
            let record = self.job(job)?;
            if matches!(record.state, JobState::Completed(_) | JobState::Failed(_)) {
                return Ok(self.with_turn_trace(job, record.state));
            }
            if let Some(pending) = record.pending {
                return Ok(self.with_turn_trace(job, pending.state));
            }
            if let Ok(guard) = self.branch_lock(&record.branch).try_lock() {
                if let Some((pending_job, pending)) = guard.as_ref() {
                    if pending_job == job {
                        return Ok(self.with_turn_trace(job, pending.state.clone()));
                    }
                }
            }
            let state = record.state;
            if deadline.is_some_and(|end| tokio::time::Instant::now() >= end) {
                return Ok(state);
            }
            tokio::time::sleep(JOB_POLL_INTERVAL).await;
        }
    }
    async fn reconcile(
        &self,
        c: CallContext,
        op: OperationIdentity,
    ) -> BackendResult<OperationResolution> {
        self.check(&c, None)?;
        if op.run_id != c.run_id {
            return Err(error(
                ErrorCode::RunNotFound,
                "operation belongs to another run",
            ));
        }
        let resolution = self.0.store.resolution(&op)?;
        if matches!(
            resolution,
            OperationResolution::Unknown | OperationResolution::Pending
        ) {
            tokio::time::sleep(Duration::from_millis(c.timeout_ms.unwrap_or(20).min(20))).await;
        }
        Ok(resolution)
    }
    async fn exec(&self, r: ExecRequest) -> BackendResult<JobReceipt> {
        self.check(&r.context.call, Some(Capability::Exec))?;
        if r.argv.first().is_none_or(|v| v.is_empty()) {
            return Err(error(
                ErrorCode::InvalidParams,
                "command executable is required",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.exec", &r, async move {
                b.branch(&request.branch_id)?;
                let guard = b.lock(&request.branch_id)?;
                let backend =
                    b.0.manager
                        .backend_for(&request.branch_id)
                        .map_err(internal)?;
                if backend.execution_control().is_none() {
                    return Err(error(
                        ErrorCode::Unsupported,
                        "execution cancellation unavailable",
                    )
                    .into());
                }
                let job = id();
                backend.begin_turn(&job).await.map_err(internal)?;
                b.0.store.put(
                    "job",
                    &job,
                    &JobRecord {
                        branch: request.branch_id.clone(),
                        agent: false,
                        turn_id: job.clone(),
                        state: JobState::Accepted,
                        cancelling: false,
                        pending: None,
                    },
                )?;
                let worker = b.clone();
                let job_id = job.clone();
                tokio::spawn(async move {
                    let mut guard = guard;
                    let result = execution::with_operation_context(
                        platform_contracts_operation::OperationContext {
                            turn_id: job_id.clone(),
                            operation_id: job_id.clone(),
                        },
                        async {
                            let path = runtime::resolve_path(backend.as_ref(), request.cwd).await?;
                            let mut argv = request.argv.into_iter();
                            backend
                                .exec()
                                .exec(
                                    platform_contracts_operation::capability::exec::ExecRequest {
                                        command: argv
                                            .next()
                                            .expect("command validated before dispatch"),
                                        args: argv.collect(),
                                        cwd: Some(path),
                                        env: Some(Default::default()),
                                        timeout_ms: request.context.call.timeout_ms,
                                        ..Default::default()
                                    },
                                )
                                .await
                        },
                    )
                    .await;
                    let cleanup = backend.finish_turn(&job_id).await;
                    if let (Err(cleanup_error), Err(command_error)) = (&cleanup, &result) {
                        let failure = failure_with_output(
                            failed(
                                "operation_result_unknown",
                                &format!("{cleanup_error}; {command_error}"),
                                BTreeMap::new(),
                            ),
                            command_partial(&result),
                        );
                        worker.settle_job(&mut guard, job_id, failure, true);
                        return;
                    }
                    let cancelling = worker.job(&job_id).is_ok_and(|job| job.cancelling);
                    let state = if cancelling {
                        let message = match &result {
                            Err(error @ OperationError::ExecutionInterrupted { .. }) => {
                                format!("command cancelled: {error}")
                            }
                            _ => "command cancelled".into(),
                        };
                        failure_with_output(
                            failed("cancelled", &message, BTreeMap::new()),
                            command_partial(&result),
                        )
                    } else {
                        match result {
                            Ok(result) if !result.timed_out && result.exit_code.is_some() => {
                                JobState::Completed(JobCompleted {
                                    trace: None,
                                    output: format!(
                                        "{}{}",
                                        String::from_utf8_lossy(&result.stdout),
                                        String::from_utf8_lossy(&result.stderr)
                                    ),
                                    usage: BTreeMap::new(),
                                    exit_code: result.exit_code.map(i64::from),
                                    truncated: false,
                                    outcome: None,
                                })
                            }
                            result => {
                                let failure = match &result {
                                    Ok(result) if result.timed_out => failed(
                                        "deadline_exceeded",
                                        &format!(
                                            "command timed out (exit_code={:?})",
                                            result.exit_code
                                        ),
                                        BTreeMap::new(),
                                    ),
                                    Ok(_) => failed(
                                        "execution_failed",
                                        "command exited without a reported exit code",
                                        BTreeMap::new(),
                                    ),
                                    Err(error) => failed(
                                        "execution_failed",
                                        &error.to_string(),
                                        BTreeMap::new(),
                                    ),
                                };
                                failure_with_output(failure, command_partial(&result))
                            }
                        }
                    };
                    worker.settle_job(&mut guard, job_id, state, cleanup.is_err());
                });
                Ok(MutationResult::Exec(JobReceipt {
                    job_id: job,
                    status: Accepted::Accepted,
                }))
            })
            .await?;
        match result {
            MutationResult::Exec(v) => Ok(v),
            _ => Err(internal("invalid exec result")),
        }
    }
    async fn agent_turn(&self, r: AgentTurnRequest) -> BackendResult<JobReceipt> {
        self.check(&r.context.call, Some(Capability::AgentTurn))?;
        if r.profile.is_some() {
            return Err(error(
                ErrorCode::Unsupported,
                "runtime profiles are not configured",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        let result = self.mutation(&r.context, "host.agent_turn", &r, async move {
            b.branch(&request.branch_id)?;
            let guard = b.lock(&request.branch_id)?;
            let job = id();
            let mut record = JobRecord {
                branch: request.branch_id.clone(),
                agent: true,
                turn_id: job.clone(),
                state: JobState::Accepted,
                cancelling: false,
                pending: None,
            };
            b.0.store.put("job", &job, &record)?;
            let input = RuntimeTurnRequest {
                runtime_id: request.branch_id.clone(), turn_id: job.clone(),
                text: request.input, entry: Default::default(), model: None,
                binding: b.agent_binding(b.0.llm.as_ref()),
                reasoning_effort: None, ext: Default::default(),
            };
            let mut events = match execution::submit_turn(
                &b.0.turns, b.0.runtime.as_ref(), input,
            ).await {
                Ok(events) => events,
                Err(reason) => {
                    b.0.store.remove("job", &job)?;
                    return Err(match reason {
                        execution::SubmitTurnError::Busy(active) => error(ErrorCode::BranchBusy, active),
                        execution::SubmitTurnError::Runtime(e) => internal(format!("{e:?}")),
                    }.into());
                }
            };
            record.state = JobState::Running;
            b.0.store.put("job", &job, &record)?;
            let worker = b.clone();
            let job_id = job.clone();
            tokio::spawn(async move {
                let mut guard = guard;
                let mut output = String::new();
                let mut tools = BTreeMap::new();
                let publish = |tools: &BTreeMap<String, String>| {
                    worker.0.turn_activity.lock().unwrap().insert(job_id.clone(), TurnActivity {
                        model: worker.0.llm.as_ref().map(|model| model.model.clone()),
                        tools: tools.values().cloned().collect(),
                    });
                };
                publish(&tools);
                let mut usage_incomplete = false;
                let mut observed_usage = None;
                let mut expired = false;
                let deadline = execution::with_timeout(
                    request.context.call.timeout_ms.map(Duration::from_millis),
                    std::future::pending::<()>(),
                );
                tokio::pin!(deadline);
                let (state, cleanup_pending, trace) = loop {
                    tokio::select! {
                        _ = &mut deadline, if !expired => {
                            expired = true;
                            let _ = worker.cancel_inner(&job_id).await;
                        }
                        event = events.recv() => match event {
                            Some(RuntimeEvent::OutputDelta { delta, .. }) => output.push_str(&delta),
                            Some(RuntimeEvent::ToolActivity { activity_id, phase, name, .. }) => {
                                match phase {
                                    platform_contracts_agent::RuntimeToolActivityPhase::Begin => { tools.insert(activity_id, name); }
                                    platform_contracts_agent::RuntimeToolActivityPhase::End => { tools.remove(&activity_id); }
                                }
                                publish(&tools);
                            }

                            Some(RuntimeEvent::Extension { namespace, payload })
                                if namespace == "opencode" && payload["kind"] == "usage_observation"
                                    && payload["status"] == "incomplete" =>
                            {
                                usage_incomplete = true;
                            }
                            Some(RuntimeEvent::Extension { namespace, payload })
                                if namespace == "xiaoo" && payload["kind"] == "usage_observation" =>
                            {
                                observed_usage = Some(observed_usage_counts(&payload["observed_usage"]));
                            }
                            Some(RuntimeEvent::Completed { outcome, usage, trace }) => {
                                let usage = if let Some(observed) = observed_usage.take() {
                                    observed
                                } else if usage_incomplete {
                                    usage_counts(usage).into_iter()
                                        .map(|(key, count)| (format!("observed_{key}"), count)).collect()
                                } else {
                                    usage_counts(usage)
                                };
                                let state = if expired {
                                    failure_with_output(failed("deadline_exceeded", "Agent deadline expired", usage), Some(output))
                                } else if outcome == RuntimeTurnOutcome::Cancelled {
                                    failure_with_output(failed("cancelled", "Agent turn cancelled", usage), Some(output))
                                } else {
                                    completed_turn(outcome, usage, output)
                                };
                                break (state, false, trace);
                            }
                            Some(RuntimeEvent::Failed { error, usage, trace }) => {
                                let cleanup_pending = error.code == "operation_result_unknown";
                                let observed = cleanup_pending.then(|| {
                                    serde_json::from_value::<RuntimeTurnOutcome>(
                                        error.details["observed_outcome"].clone(),
                                    ).ok()
                                }).flatten();
                                let state = failed_runtime_turn(
                                    error, usage, expired,
                                );
                                let state = match (observed, state) {
                                    (Some(outcome), JobState::Failed(failure))
                                        if !expired && outcome != RuntimeTurnOutcome::Cancelled =>
                                        completed_turn(outcome, failure.usage, output),
                                    (_, state) => failure_with_output(state, Some(output)),
                                };
                                break (state, cleanup_pending, trace);
                            }
                            None => {
                                let state = failure_with_output(
                                    failed("operation_result_unknown", "Agent event stream ended before a terminal", BTreeMap::new()),
                                    Some(output),
                                );
                                break (state, true, None);
                            }
                            _ => {}
                        }
                    }
                };
                worker.0.turn_activity.lock().unwrap().remove(&job_id);
                if let Some(mut trace) = trace {
                    if matches!(&state, JobState::Failed(_)) {
                        trace.coverage = RuntimeTraceCoverage::Partial;
                    }
                    worker.0.turn_traces.lock().unwrap().insert(job_id.clone(), trace);
                }
                if !cleanup_pending {
                    worker.0.turns.release(&request.branch_id, &job_id);
                }
                worker.settle_job(&mut guard, job_id, state, cleanup_pending);
            });
            Ok(MutationResult::AgentTurn(JobReceipt { job_id: job, status: Accepted::Accepted }))
        }).await?;
        match result {
            MutationResult::AgentTurn(v) => Ok(v),
            _ => Err(internal("invalid turn result")),
        }
    }
    async fn diff(&self, r: DiffRequest) -> BackendResult<Content> {
        self.diff_impl(r).await
    }
}

fn completed_turn(
    outcome: RuntimeTurnOutcome,
    usage: BTreeMap<String, u64>,
    output: String,
) -> JobState {
    let truncated = outcome == RuntimeTurnOutcome::ModelOutputLimit;
    let outcome = match outcome {
        RuntimeTurnOutcome::MaxTurns => Some(AgentTurnOutcome::MaxTurns),
        RuntimeTurnOutcome::ModelOutputLimit => Some(AgentTurnOutcome::ModelOutputLimit),
        _ => None,
    };
    JobState::Completed(JobCompleted {
        trace: None,
        output,
        usage,
        exit_code: None,
        truncated,
        outcome,
    })
}

fn failed(code: &str, message: &str, usage: BTreeMap<String, u64>) -> JobState {
    JobState::Failed(JobFailed {
        trace: None,
        failure: Failure {
            code: code.into(),
            message: message.into(),
        },
        usage,
        partial_output: None,
    })
}
fn failure_with_output(mut state: JobState, output: Option<String>) -> JobState {
    if let JobState::Failed(ref mut failed) = state {
        failed.partial_output = output.filter(|output| !output.is_empty());
    }
    state
}

fn command_partial(result: &Result<ExecResult, OperationError>) -> Option<String> {
    let (stdout, stderr) = match result {
        Ok(result) => (&result.stdout, &result.stderr),
        Err(OperationError::ExecutionInterrupted { stdout, stderr, .. }) => (stdout, stderr),
        Err(_) => return None,
    };
    let mut output = String::new();
    for (label, bytes) in [("stdout", stdout), ("stderr", stderr)] {
        if !bytes.is_empty() {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&format!("{label}:\n{}", String::from_utf8_lossy(bytes)));
        }
    }
    Some(output)
}

fn failed_runtime_turn(
    error: platform_contracts_agent::RuntimeFailure,
    usage: RuntimeUsage,
    expired: bool,
) -> JobState {
    let observed = &error.details["observed_usage"];
    let counts = if error.details["usage_complete"] != false {
        usage_counts(usage)
    } else if observed.is_object() {
        observed_usage_counts(observed)
    } else {
        [("observed_total_tokens".into(), usage.total_tokens)].into()
    };
    if expired && error.code != "operation_result_unknown" {
        failed("deadline_exceeded", "Agent deadline expired", counts)
    } else {
        let message = match error.details["observed_error"]["message"].as_str() {
            Some(observed) => format!("{}; original turn result: {observed}", error.message),
            None => error.message,
        };
        failed(&error.code, &message, counts)
    }
}

fn observed_usage_counts(observed: &Value) -> BTreeMap<String, u64> {
    let mut counts = BTreeMap::new();
    for key in ["input_tokens", "output_tokens"] {
        if let Some(count) = observed[key].as_u64() {
            counts.insert(format!("observed_{key}"), count);
        }
    }
    if !counts.is_empty() {
        let total = counts.values().copied().fold(0u64, u64::saturating_add);
        counts.insert("observed_total_tokens".into(), total);
    }
    counts
}

fn usage_counts(usage: RuntimeUsage) -> BTreeMap<String, u64> {
    [
        ("input_tokens".into(), usage.input_tokens),
        ("output_tokens".into(), usage.output_tokens),
        ("total_tokens".into(), usage.total_tokens),
    ]
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use diff::workspace_diff;
    use runtime::classify_restore_error;

    #[test]
    fn expired_turn_preserves_only_observed_counts_in_receipt() {
        let state = failed_runtime_turn(
            platform_contracts_agent::RuntimeFailure {
                code: "cancelled".into(),
                message: "cancelled".into(),
                retryable: false,
                details: serde_json::json!({"usage_complete": false, "observed_usage": {"input_tokens": 7, "output_tokens": null}}),
            },
            RuntimeUsage {
                input_tokens: 7,
                output_tokens: 0,
                total_tokens: 7,
            },
            true,
        );
        let JobState::Failed(receipt) = state else {
            panic!("expected cancellation receipt")
        };
        assert_eq!(receipt.failure.code, "deadline_exceeded");
        assert_eq!(
            receipt.usage,
            [
                ("observed_input_tokens".into(), 7),
                ("observed_total_tokens".into(), 7)
            ]
            .into()
        );
    }

    #[test]
    fn workspace_diff_applies_empty_additions_and_deletions() {
        use std::{
            fs,
            io::Write,
            process::{Command, Stdio},
        };
        let path = std::env::temp_dir().join(id());
        fs::create_dir(&path).unwrap();
        let base = BTreeMap::from([
            ("remove-empty.py".into(), vec![]),
            ("remove.py".into(), b"old\n".to_vec()),
        ]);
        let current = BTreeMap::from([("__init__.py".into(), vec![])]);
        for (name, content) in &base {
            fs::write(path.join(name), content).unwrap();
        }
        let patch = workspace_diff(&base, &current);
        let mut git = Command::new("git")
            .args(["apply", "-"])
            .current_dir(&path)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        git.stdin
            .take()
            .unwrap()
            .write_all(patch.as_bytes())
            .unwrap();
        let applied = git.wait().unwrap().success();
        let empty = fs::read(path.join("__init__.py"));
        let removed = !path.join("remove-empty.py").exists() && !path.join("remove.py").exists();
        fs::remove_dir_all(&path).unwrap();
        assert!(applied, "{patch}");
        assert_eq!(empty.unwrap(), b"");
        assert!(removed);
    }

    #[tokio::test]
    async fn recovery_publishes_the_original_settlement_after_restart() {
        let path = std::env::temp_dir().join(format!("own-{}.sqlite", id()));
        let context = CallContext {
            run_id: "run".into(),
            plugin_id: "plugin".into(),
            timeout_ms: Some(1000),
        };
        let open = || {
            let provider = Arc::new(platform_sandbox::e2b::E2bProvider::new());
            let manager = Arc::new(InstanceManager::new(
                provider.clone(),
                provider,
                Arc::new(platform_sandbox::SqliteProviderInstanceLedger::open_in_memory().unwrap()),
                platform_contracts_sandbox::ProviderKind("e2b".into()),
                platform_sandbox::quota::InstanceManagerConfig::new(1),
            ));
            OwnBackend::open(
                &path,
                Arc::new(platform_agent_opencode::OpenCodeRuntime::new("unused")),
                manager,
                serde_json::json!({}),
                "owner".into(),
                context.clone(),
                BTreeSet::new(),
                NetworkPolicy::Offline,
                None,
                Default::default(),
            )
            .unwrap()
        };
        let backend = open();
        let database = rusqlite::Connection::open(&path).unwrap();
        database
            .execute_batch(
                "CREATE TRIGGER reject_terminal BEFORE UPDATE ON own_objects
             WHEN NEW.kind = 'job' AND json_extract(NEW.body, '$.state.status') = 'completed'
             BEGIN SELECT RAISE(FAIL, 'terminal write failed'); END;",
            )
            .unwrap();
        let failure = failure_with_output(
            failed(
                "operation_result_unknown",
                "waiting for exit receipt",
                BTreeMap::new(),
            ),
            Some("captured command output".into()),
        );
        let complete = completed_turn(
            RuntimeTurnOutcome::ModelOutputLimit,
            BTreeMap::new(),
            "final answer".into(),
        );
        for (job, state, cleanup_pending) in [("exec", failure, true), ("agent", complete, false)] {
            let record = JobRecord {
                branch: job.into(),
                turn_id: job.into(),
                agent: !cleanup_pending,
                state: JobState::Running,
                cancelling: false,
                pending: None,
            };
            backend.0.store.put("job", job, &record).unwrap();
            let mut guard = backend.branch_lock(job).lock_owned().await;
            backend.settle_job(&mut guard, job.into(), state.clone(), cleanup_pending);
            assert_eq!(backend.wait_job(context.clone(), job).await.unwrap(), state);
            assert!(matches!(backend.job(job).unwrap().state, JobState::Running));
        }
        drop(backend);
        database
            .execute_batch("DROP TRIGGER reject_terminal")
            .unwrap();
        drop(database);
        let backend = open();
        for job in ["exec", "agent"] {
            let pending = backend.job(job).unwrap().pending.unwrap();
            backend.reclaim_branch(job, true).await.unwrap();
            let record = backend.job(job).unwrap();
            assert_eq!(record.state, pending.state);
            assert!(record.pending.is_none());
        }
        drop(backend);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn restore_failures_keep_definite_results_and_reconcile_uncertain_calls() {
        use platform_sandbox::{e2b::E2bProvider, SqliteProviderInstanceLedger};
        let provider = Arc::new(E2bProvider::new());
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            platform_contracts_sandbox::ProviderKind("e2b".into()),
            platform_sandbox::quota::InstanceManagerConfig::new(1),
        ));
        let context = CallContext {
            run_id: "run".into(),
            plugin_id: "plugin".into(),
            timeout_ms: Some(1000),
        };
        let backend = OwnBackend::open(
            Path::new(":memory:"),
            Arc::new(platform_agent_opencode::OpenCodeRuntime::new("unused")),
            manager,
            serde_json::json!({}),
            "owner".into(),
            context.clone(),
            BTreeSet::new(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )
        .unwrap();
        backend.0.store.put("lease", "run", &serde_json::json!({"expires_at":(chrono::Utc::now()+chrono::Duration::minutes(1)).to_rfc3339(),"reclaiming":false})).unwrap();
        let request = MutationContext {
            call: context,
            idempotency_key: "restore".into(),
        };
        let result = backend
            .mutation(&request, "host.fork", &serde_json::json!({}), async {
                Err(classify_restore_error(
                    ErrorCode::Internal,
                    "plugin activation failed",
                    true,
                ))
            })
            .await;
        assert_eq!(
            result,
            Err(error(ErrorCode::Internal, "plugin activation failed"))
        );
        assert_eq!(
            backend
                .mutation(&request, "host.fork", &serde_json::json!({}), async {
                    panic!("must replay")
                })
                .await,
            result
        );
        let store = &backend.0.store;
        let op = OperationIdentity {
            run_id: "run".into(),
            method: "host.fork".into(),
            idempotency_key: "restore".into(),
        };
        assert!(matches!(
            store.resolution(&op).unwrap(),
            OperationResolution::Rejected {
                code: ErrorCode::Internal,
                ..
            }
        ));
        assert!(store.unresolved().unwrap().is_empty());
        let unknown = classify_restore_error(ErrorCode::Internal, "provider response lost", false)
            .project(&op);
        assert!(matches!(unknown, BackendError::OutcomeUnknown { .. }));
        store.finish(&op, &Err(unknown)).unwrap();
        assert!(matches!(
            store.resolution(&op).unwrap(),
            OperationResolution::Unknown
        ));
        assert_eq!(store.unresolved().unwrap().len(), 1);
        assert!(matches!(
            classify_restore_error(ErrorCode::DeadlineExceeded, "provider load timed out", true)
                .project(&op),
            BackendError::OutcomeUnknown { .. }
        ));
    }
}
