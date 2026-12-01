//! Run-owned execution over the shared execution platform.
mod borrowed_root;
mod diff;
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
    AgentRuntime, ResolvedModel, RuntimeEvent, RuntimeExtensions, RuntimeTurnOutcome,
    RuntimeTurnRequest, RuntimeUsage,
};
use platform_contracts_operation::capability::filesystem::{
    ReadBytesRequest, WriteBytesRequest, WriteMode,
};
use platform_execution::{
    self as execution, OperationExecutionExt, SnapshotAccess, SnapshotManifest, TurnGate,
};
use platform_sandbox::{
    quota::InstanceManager,
    worktree::{WorktreeDeployment, WorktreeProvider},
};
use runtime::{CaptureIntent, ProvisionIntent};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    path::Path,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, RwLock};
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
}

/// One backend per persisted run. The owner, grants, network policy and model
/// bootstrap are trusted inputs from run admission, never from algorithm args.
#[derive(Clone)]
pub struct OwnBackend(Arc<Inner>);
#[derive(Clone, Copy, PartialEq, Eq)]
enum Environment {
    E2b,
    Docker,
    Worktree(WorktreeDeployment),
}

impl Environment {
    fn backend_id(self) -> &'static str {
        match self {
            Self::E2b => "e2b",
            Self::Docker => "docker",
            Self::Worktree(_) => "worktree",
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
            Self::Worktree(_) => serde_json::json!({"offline": policy == NetworkPolicy::Offline}),
        }
    }
}

struct WorktreeSource {
    provider: Arc<WorktreeProvider>,
    repository: String,
    _execution_lock: RunLock,
}

struct Inner {
    runtime: Arc<dyn AgentRuntime>,
    manager: Arc<InstanceManager>,
    provider_options: serde_json::Value,
    owner: String,
    context: CallContext,
    grants: BTreeSet<Capability>,
    policy: NetworkPolicy,
    environment: Environment,
    snapshot_ttl: chrono::Duration,
    borrowed_root: OnceLock<BorrowedRoot>,
    workspace_upload: OnceLock<WorkspaceUpload>,
    worktree: Option<WorktreeSource>,
    llm: Option<ResolvedModel>,
    bootstrap: RuntimeExtensions,
    store: store::Store,
    locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    turns: TurnGate,
    snapshots: SnapshotAccess,
    run_gate: RwLock<()>,
    reclaim_gate: AsyncMutex<()>,
}

impl OwnBackend {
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
            chrono::Duration::hours(24),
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
            ttl,
            None,
        )?;
        backend.start_reaper();
        Ok(backend)
    }

    /// Register the run's trusted local Git source and enclosing deployment.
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
        let deployment = provider.deployment();
        if deployment.network_isolated != (policy == NetworkPolicy::Offline) {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "worktree deployment does not supply the requested network policy",
            ));
        }
        if repository.is_empty() {
            return Err(error(
                ErrorCode::InvalidParams,
                "worktree repository identity is required",
            ));
        }
        let ttl = chrono::Duration::from_std(provider.snapshot_ttl()).map_err(internal)?;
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
            Environment::Worktree(deployment),
            ttl,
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
        snapshot_ttl: chrono::Duration,
        worktree: Option<WorktreeSource>,
    ) -> BackendResult<Self> {
        if environment == Environment::E2b
            && matches!(
                std::env::var("XGOVERNOR_E2B_LENIENT_CLEANUP").as_deref(),
                Ok("1") | Ok("true")
            )
        {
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
            let deployment = source.provider.deployment();
            admission["worktree"] = serde_json::json!({
                "repository": source.repository,
                "container_isolated": deployment.container_isolated,
                "network_isolated": deployment.network_isolated,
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
        let backend = Self(Arc::new(Inner {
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
            turns: TurnGate::default(),
            snapshots: SnapshotAccess::default(),
            run_gate: RwLock::new(()),
            reclaim_gate: AsyncMutex::new(()),
        }));
        Ok(backend)
    }
    fn check(&self, c: &CallContext, cap: Option<Capability>) -> BackendResult<()> {
        if c.run_id != self.0.context.run_id || c.plugin_id != self.0.context.plugin_id {
            return Err(error(
                ErrorCode::RunNotFound,
                "run is not owned by this caller",
            ));
        }
        if c.timeout_ms == 0 || c.timeout_ms > 3_600_000 {
            return Err(error(
                ErrorCode::InvalidParams,
                "timeout_ms must be between 1 and 3600000",
            ));
        }
        if cap.is_some_and(|cap| !self.0.grants.contains(&cap)) {
            return Err(error(ErrorCode::CapabilityDenied, "capability not granted"));
        }
        Ok(())
    }
    fn lock(&self, branch: &str) -> BackendResult<OwnedMutexGuard<()>> {
        self.check_idle(branch)?;
        self.branch_lock(branch)
            .try_lock_owned()
            .map_err(|_| error(ErrorCode::BranchBusy, "branch has an active mutation"))
    }

    fn branch_lock(&self, branch: &str) -> Arc<AsyncMutex<()>> {
        self.0
            .locks
            .lock()
            .unwrap()
            .entry(branch.into())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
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
        if chrono::DateTime::parse_from_rfc3339(&s.expires_at).map_err(internal)?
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
        tokio::time::timeout(Duration::from_millis(c.timeout_ms), f)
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
            if matches!(&result, Err(BackendError::OutcomeUnknown { .. })) {
                return result;
            }
            return match self.0.store.resolution(&op)? {
                OperationResolution::Unknown => Err(unknown(&op)),
                _ => result,
            };
        }
        let backend = self.clone();
        let identity = op.clone();
        let method = method.to_string();
        let task = tokio::spawn(async move {
            let _gate = if method == "host.reclaim_run" {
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
        match tokio::time::timeout(Duration::from_millis(c.call.timeout_ms), task).await {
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
            MutationResult::Snapshot(value) => Ok(value),
            _ => Err(internal("invalid root snapshot result")),
        }
    }
    fn job(&self, job: &str) -> BackendResult<JobRecord> {
        self.0
            .store
            .get("job", job)?
            .ok_or_else(|| error(ErrorCode::JobNotFound, "job not found"))
    }
    fn terminal(&self, job: &str, state: JobState) -> BackendResult<()> {
        let r = self.0.store.update("job", job, |r: &mut JobRecord| {
            if !matches!(r.state, JobState::Completed(_) | JobState::Failed(_)) {
                r.state = state;
            }
        })?;
        if let JobState::Completed(result) = r.state {
            if let Some(mut branch) = self.0.store.get::<BranchRecord>("branch", &r.branch)? {
                branch.output = result.output;
                self.0.store.put("branch", &r.branch, &branch)?;
            }
        }
        Ok(())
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
        diff.and(provisions).and(captures).and(snapshots)
    }

    /// Reclaim run-owned resources through the same gate as lease expiration.
    /// Failed or uncertain identities remain durable for subsequent recovery.
    pub async fn cleanup(&self) -> BackendResult<()> {
        let budget = Duration::from_millis(self.0.context.timeout_ms);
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
                    self.reclaim_branch(&branch).await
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
        failure.map_or(Ok(()), Err)
    }

    async fn reclaim_branch(&self, branch: &str) -> BackendResult<()> {
        let _guard = self
            .branch_lock(branch)
            .try_lock_owned()
            .map_err(|_| error(ErrorCode::BranchBusy, "execution has not stopped"))?;
        self.stop_branch(branch).await?;
        for (job, record) in self.0.store.list::<JobRecord>("job")? {
            if record.branch == branch
                && !matches!(record.state, JobState::Completed(_) | JobState::Failed(_))
            {
                self.terminal(
                    &job,
                    failed(
                        "interrupted",
                        "execution instance reclaimed",
                        BTreeMap::new(),
                    ),
                )?;
            }
        }
        Ok(())
    }
}

fn startup_deadline(call: &CallContext) -> Instant {
    Instant::now() + Duration::from_millis(call.timeout_ms.min(120_000))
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
                Environment::Docker | Environment::Worktree(_) => [self.0.policy].into(),
            },
            isolation: match self.0.environment {
                Environment::E2b => Isolation::Sandbox,
                Environment::Docker => Isolation::Container,
                Environment::Worktree(deployment) if deployment.container_isolated => {
                    Isolation::Container
                }
                Environment::Worktree(_) => Isolation::Workspace,
            },
            joint_snapshots: true,
            independent_branches: true,
            can_reset_history: true,
        };
        if execution::supports_turn_token_budget(self.0.runtime.as_ref()) {
            declaration
                .capabilities
                .insert(Capability::AgentTurnTokenBudget);
        }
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
        self.check(&r.context.call, Some(Capability::Snapshot))?;
        let b = self.clone();
        let request = r.clone();
        let result = self
            .mutation(&r.context, "host.snapshot", &r, async move {
                b.branch(&request.branch_id)?;
                let _guard = b.branch_lock(&request.branch_id).lock_owned().await;
                b.branch(&request.branch_id)?;
                b.check_idle(&request.branch_id)?;
                b.save_snapshot(&request.branch_id)
                    .await
                    .map(MutationResult::Snapshot)
                    .map_err(Into::into)
            })
            .await?;
        match result {
            MutationResult::Snapshot(v) => Ok(v),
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
    async fn wait_job(&self, c: CallContext, job: &str) -> BackendResult<JobState> {
        self.check(&c, None)?;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(c.timeout_ms);
        loop {
            let state = self.job(job)?.state;
            if matches!(state, JobState::Completed(_) | JobState::Failed(_)) {
                return Ok(state);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(state);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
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
            tokio::time::sleep(Duration::from_millis(c.timeout_ms.min(20))).await;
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
                    },
                )?;
                let worker = b.clone();
                let job_id = job.clone();
                tokio::spawn(async move {
                    let _guard = guard;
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
                                        timeout_ms: Some(request.context.call.timeout_ms),
                                        ..Default::default()
                                    },
                                )
                                .await
                        },
                    )
                    .await;
                    let control = backend.finish_turn(&job_id).await;
                    if control.is_err() {
                        // Keep the job unresolved and the branch fenced until run
                        // reclamation confirms the provider instance has stopped.
                        return;
                    }
                    let cancelling = worker.job(&job_id).is_ok_and(|r| r.cancelling);
                    let state = match (result, control) {
                        _ if cancelling => {
                            failed("cancelled", "command cancelled", BTreeMap::new())
                        }
                        (Ok(v), Ok(())) if !v.timed_out => JobState::Completed(JobCompleted {
                            output: format!(
                                "{}{}",
                                String::from_utf8_lossy(&v.stdout),
                                String::from_utf8_lossy(&v.stderr)
                            ),
                            usage: BTreeMap::new(),
                            exit_code: v.exit_code.map(i64::from),
                            truncated: false,
                            outcome: None,
                        }),
                        (Ok(_), _) => {
                            failed("deadline_exceeded", "command timed out", BTreeMap::new())
                        }
                        (Err(e), _) => failed(
                            if e.to_string().to_ascii_lowercase().contains("cancel") {
                                "cancelled"
                            } else {
                                "execution_failed"
                            },
                            &e.to_string(),
                            BTreeMap::new(),
                        ),
                    };
                    let _ = worker.terminal(&job_id, state);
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
        if r.token_budget.is_some()
            && !execution::supports_turn_token_budget(self.0.runtime.as_ref())
        {
            return Err(error(
                ErrorCode::Unsupported,
                "runtime does not enforce a turn token budget",
            ));
        }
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
            };
            b.0.store.put("job", &job, &record)?;
            let input = RuntimeTurnRequest {
                runtime_id: request.branch_id.clone(), turn_id: job.clone(),
                text: request.input, entry: Default::default(), model: None,
                binding: b.agent_binding(b.0.llm.as_ref()),
                reasoning_effort: None, ext: Default::default(),
            };
            let mut events = execution::submit_turn_with_budget(
                &b.0.turns, b.0.runtime.as_ref(), input, request.token_budget,
            )
                .await.map_err(|e| match e {
                    execution::SubmitTurnError::Busy(active) => error(ErrorCode::BranchBusy, active),
                    execution::SubmitTurnError::Runtime(e) => internal(format!("{e:?}")),
                })?;
            record.state = JobState::Running;
            b.0.store.put("job", &job, &record)?;
            let worker = b.clone();
            let job_id = job.clone();
            tokio::spawn(async move {
                let _guard = guard;
                let mut output = String::new();
                let mut expired = false;
                let deadline = tokio::time::sleep(Duration::from_millis(request.context.call.timeout_ms));
                tokio::pin!(deadline);
                let state = loop {
                    tokio::select! {
                        _ = &mut deadline, if !expired => {
                            expired = true;
                            let _ = worker.cancel_inner(&job_id).await;
                        }
                        event = events.recv() => match event {
                            Some(RuntimeEvent::OutputDelta { delta, .. }) => output.push_str(&delta),
                            Some(RuntimeEvent::Completed { outcome, usage }) => {
                                let usage = usage_counts(usage);
                                break if expired { failed("deadline_exceeded", "Agent deadline expired", usage) }
                                else if outcome == RuntimeTurnOutcome::Cancelled { failed("cancelled", "Agent turn cancelled", usage) }
                                else {
                                    let budget_outcome = (request.token_budget.is_some()
                                        && outcome == RuntimeTurnOutcome::BudgetExhausted)
                                        .then_some(AgentTurnOutcome::BudgetExhausted);
                                    JobState::Completed(JobCompleted {
                                        output, usage, exit_code: None, truncated: false, outcome: budget_outcome,
                                    })
                                };
                            }
                            Some(RuntimeEvent::Failed { error, usage }) => {
                                break failed_runtime_turn(error, usage, request.token_budget.is_some(), expired);
                            }
                            None => {
                                if worker.stop_branch(&request.branch_id).await.is_err() { return; }
                                break failed("stream_closed", "Agent event stream ended before a terminal", BTreeMap::new());
                            }
                            _ => {}
                        }
                    }
                };
                worker.0.turns.release(&request.branch_id, &job_id);
                let _ = worker.terminal(&job_id, state);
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

fn failed(code: &str, message: &str, usage: BTreeMap<String, u64>) -> JobState {
    JobState::Failed(JobFailed {
        failure: Failure {
            code: code.into(),
            message: message.into(),
        },
        usage,
    })
}
fn failed_runtime_turn(
    error: platform_contracts_agent::RuntimeFailure,
    usage: RuntimeUsage,
    budgeted: bool,
    expired: bool,
) -> JobState {
    let observed = &error.details["observed_usage"];
    let counts = if error.details["usage_complete"] != false {
        usage_counts(usage)
    } else if observed.is_object() {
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
    } else if budgeted {
        [("observed_total_tokens".into(), usage.total_tokens)].into()
    } else {
        BTreeMap::new()
    };
    if expired && error.code != "operation_result_unknown" {
        failed("deadline_exceeded", "Agent deadline expired", counts)
    } else {
        failed(&error.code, &error.message, counts)
    }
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
            false,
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
            timeout_ms: 1000,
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
