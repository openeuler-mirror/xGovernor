//! Platform execution and run-private resource settlement.
use super::*;
use platform_contracts_agent::{
    AdmissionPurpose, DeploymentBinding, RuntimeError, RuntimeStartRequest, RuntimeStateSnapshot,
    RuntimeWorkspace, RuntimeWorkspaceAccess,
};
use platform_contracts_operation::{
    capability::path::{ResolveBase, ResolvePathRequest},
    BackendPath, OperationBackend, OperationError,
};
use platform_contracts_sandbox::{
    BackendId, ProviderControlError, ProviderInstance, ProviderInstanceId, ProviderLifecycle,
    ProviderSnapshotId,
};
use platform_execution::{
    CaptureCheckpointError, QuiescentCheckpointError, RestoreInstanceError, StartInstanceError,
};
use serde_json::{json, Value};

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ProvisionKind {
    Create,
    Load,
    Unknown,
}

#[derive(Serialize, Deserialize)]
pub(super) struct ProvisionIntent {
    kind: ProvisionKind,
    started_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_finished_ms: Option<i64>,
    absent_since_ms: Option<i64>,
    resolved_instance: Option<ProviderInstanceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    observed_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_step: Option<String>,
}

impl ProvisionIntent {
    fn absence_start_ms(&self, environment: Environment) -> i64 {
        if environment == Environment::E2b {
            // Older workers did not record completion. Allow their full
            // 120-second HTTP deadline before starting the observation window.
            self.request_finished_ms
                .unwrap_or_else(|| self.started_ms.saturating_add(120_000))
        } else {
            self.started_ms
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct CaptureIntent {
    pub(super) source: String,
    state: Option<RuntimeStateSnapshot>,
    snapshot: Option<ProviderSnapshotId>,
    started_ms: i64,
    absent_since_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider_step: Option<String>,
}

fn absence_confirmed(started_ms: i64, observed: &mut Option<i64>) -> bool {
    let now = chrono::Utc::now().timestamp_millis();
    let first = *observed.get_or_insert(now);
    absence_window_elapsed(started_ms, first, now)
}

fn absence_window_elapsed(started_ms: i64, first_absence_ms: i64, now: i64) -> bool {
    now.saturating_sub(started_ms) >= 120_000 && now.saturating_sub(first_absence_ms) >= 5_000
}

fn awaiting_provision_absence() -> BackendError {
    error(
        ErrorCode::BranchBusy,
        "provider creation absence is not yet confirmed; retry reclamation after the observation window",
    )
}

pub(super) fn classify_restore_error(
    code: ErrorCode,
    message: impl Into<String>,
    identity_known: bool,
) -> MutationFailure {
    let uncertain = code == ErrorCode::DeadlineExceeded || !identity_known;
    let error = error(code, message);
    if uncertain {
        MutationFailure::Uncertain(error)
    } else {
        MutationFailure::Definite(error)
    }
}

fn provider_code(e: &ProviderControlError) -> ErrorCode {
    match e {
        ProviderControlError::InvalidRequest { .. } => ErrorCode::InvalidParams,
        ProviderControlError::NotFound { .. } => ErrorCode::StateExpired,
        ProviderControlError::Conflict { .. } | ProviderControlError::InvalidState { .. } => {
            ErrorCode::BranchBusy
        }
        ProviderControlError::UnsupportedCapability { .. } => ErrorCode::Unsupported,
        ProviderControlError::ResourceLimitExceeded { .. } => ErrorCode::BudgetExhausted,
        ProviderControlError::Timeout { .. } => ErrorCode::DeadlineExceeded,
        ProviderControlError::ProviderFailure { .. } | ProviderControlError::Transport { .. } => {
            ErrorCode::Internal
        }
    }
}

fn runtime_failure(e: RuntimeError) -> BackendError {
    let (code, message) = match e {
        RuntimeError::InvalidRequest { message, .. } | RuntimeError::StateCorrupt { message } => {
            (ErrorCode::InvalidParams, message)
        }
        RuntimeError::NotFound { runtime_id } => (ErrorCode::BranchNotFound, runtime_id),
        RuntimeError::Conflict { message, .. } => (ErrorCode::BranchBusy, message),
        RuntimeError::UnsupportedCapability { capability } => (ErrorCode::Unsupported, capability),
        RuntimeError::DeadlineExceeded { message } => (ErrorCode::DeadlineExceeded, message),
        RuntimeError::OperationResultUnknown { code, message } => {
            (ErrorCode::Internal, format!("{code}: {message}"))
        }
        RuntimeError::Protocol { message, .. }
        | RuntimeError::WorkerUnavailable { message, .. }
        | RuntimeError::Internal { message } => (ErrorCode::Internal, message),
    };
    error(code, message)
}

fn definite_rejection(error: &ProviderControlError) -> bool {
    matches!(error, ProviderControlError::ResourceLimitExceeded { .. })
        || matches!(error, ProviderControlError::ProviderFailure { details, .. } if details["creation_rejected"] == true)
}

pub(super) async fn resolve_path(
    backend: &dyn OperationBackend,
    path: String,
) -> Result<BackendPath, OperationError> {
    backend
        .paths()
        .resolve_path(ResolvePathRequest {
            raw_path: path,
            base: ResolveBase::WorkspaceRoot,
        })
        .await
}

impl OwnBackend {
    pub(super) fn backend_id(&self) -> BackendId {
        BackendId(self.0.environment.backend_id().into())
    }

    pub(super) fn execution_workspace(&self, branch: &str) -> BackendResult<RuntimeWorkspace> {
        self.0.store.get("execution", branch)?.ok_or_else(|| {
            error(
                ErrorCode::BranchNotFound,
                "run-owned execution instance missing",
            )
        })
    }

    pub(super) fn provider_options(&self, root: &str, selection: &Value) -> BackendResult<Value> {
        let path = Path::new(root);
        if !path.is_absolute()
            || path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(error(
                ErrorCode::InvalidParams,
                "absolute normalized workspace required",
            ));
        }
        let mut options = self.0.provider_options.clone();
        if options.is_null() {
            options = json!({});
        }
        if !options.is_object() {
            return Err(error(
                ErrorCode::InvalidParams,
                "provider settings must be an object",
            ));
        }
        let selection = selection.as_object().ok_or_else(|| {
            error(
                ErrorCode::InvalidParams,
                "workspace options must be an object",
            )
        })?;
        for (key, value) in selection {
            match (self.0.environment, key.as_str()) {
                (Environment::E2b, "template_id")
                | (Environment::Docker, "image" | "bootstrap")
                | (Environment::Worktree, "commit") => {
                    options[key] = value.clone();
                }
                _ => {
                    return Err(error(
                        ErrorCode::InvalidParams,
                        format!("provider option is not permitted: {key}"),
                    ))
                }
            }
        }
        if self.0.environment != Environment::Worktree {
            options["workspace_root"] = json!(root);
        }
        let network = self.0.environment.network_options(self.0.policy);
        for (key, value) in network
            .as_object()
            .expect("provider network settings are an object")
        {
            options[key] = value.clone();
        }
        Ok(options)
    }

    pub(super) fn agent_binding(&self, model: Option<&ResolvedModel>) -> DeploymentBinding {
        platform_deployment::model::deployment_binding(
            model,
            self.0.environment.backend_id(),
            None,
            &json!({
                "run_id": self.0.context.run_id,
                "network_policy": self.0.policy,
            }),
        )
    }

    fn branch_start(
        &self,
        branch: &str,
        workspace: RuntimeWorkspace,
        model: Option<ResolvedModel>,
    ) -> RuntimeStartRequest {
        RuntimeStartRequest {
            runtime_id: branch.into(),
            conversation_id: branch.into(),
            sender_id: self.0.owner.clone(),
            workspace,
            state: None,
            binding: self.agent_binding(model.as_ref()),
            model,
            ext: self.0.bootstrap.clone(),
        }
    }

    fn record_provision(&self, branch: &str, kind: ProvisionKind, root: bool) -> BackendResult<()> {
        self.0.store.put(
            "branch",
            branch,
            &BranchRecord {
                released: false,
                output: String::new(),
                root,
            },
        )?;
        self.0.store.insert(
            "provision",
            branch,
            &ProvisionIntent {
                kind,
                started_ms: chrono::Utc::now().timestamp_millis(),
                request_finished_ms: None,
                absent_since_ms: None,
                resolved_instance: None,
                observed_generation: None,
                provider_step: None,
            },
        )
    }

    fn record_provision_finished(&self, branch: &str) -> BackendResult<()> {
        if self.0.environment == Environment::E2b {
            self.0
                .store
                .update("provision", branch, |intent: &mut ProvisionIntent| {
                    intent.request_finished_ms = Some(chrono::Utc::now().timestamp_millis());
                })?;
        }
        Ok(())
    }

    /// Open a root for a trusted host before registering its initial snapshot.
    /// The immutable run policy supplies network settings.
    pub async fn provision_root(
        &self,
        branch: &str,
        root: &str,
        selection: Value,
    ) -> BackendResult<()> {
        self.provision_root_with_model(branch, root, selection, self.0.llm.clone())
            .await
    }

    /// Allows a host to supply different credential references for source and
    /// restored branches while keeping model identity in the adapter contract.
    pub async fn provision_root_with_model(
        &self,
        branch: &str,
        root: &str,
        selection: Value,
        llm: Option<ResolvedModel>,
    ) -> BackendResult<()> {
        let deadline = startup_deadline(&self.0.context);
        let _run = self.0.run_gate.read().await;
        self.provision_root_inner(branch, root, selection, llm, deadline)
            .await
            .map_err(|failure| match failure {
                MutationFailure::Definite(error) | MutationFailure::Uncertain(error) => error,
            })
    }

    pub(super) async fn provision_root_inner(
        &self,
        branch: &str,
        root: &str,
        selection: Value,
        llm: Option<ResolvedModel>,
        deadline: Option<Instant>,
    ) -> Result<(), MutationFailure> {
        self.require_live()?;
        let branch_gate = self.branch_lock(branch);
        let _branch = branch_gate.lock().await;
        if self
            .0
            .store
            .get::<BranchRecord>("branch", branch)?
            .is_some()
        {
            return Err(error(
                ErrorCode::IdempotencyConflict,
                "execution identity is already recorded",
            )
            .into());
        }
        let mut options = self.provider_options(root, &selection)?;
        if self.0.environment == Environment::E2b {
            if !options["metadata"].is_object() {
                options["metadata"] = json!({});
            }
            options["metadata"]["xgovernor_create_request"] = json!(format!("create:{branch}"));
        }
        let workspace = RuntimeWorkspace {
            workspace_id: branch.into(),
            root: root.into(),
            access: RuntimeWorkspaceAccess::ReadWrite,
            revision: None,
            metadata: Value::Null,
        };
        let request = self.branch_start(branch, workspace.clone(), llm);
        let target = execution::StartupTarget::new(
            self.backend_id(),
            options,
            AdmissionPurpose::NewRoot,
            deadline,
        );
        match execution::start_instance(
            self.0.runtime.as_ref(),
            &self.0.manager,
            self.0.owner.clone(),
            request,
            target,
            async || self.record_provision(branch, ProvisionKind::Create, true),
        )
        .await?
        {
            Err(StartInstanceError::Preflight(error)) => return Err(runtime_failure(error).into()),
            Ok(_) => {}
            Err(StartInstanceError::Provider(e)) => {
                let failure = error(provider_code(&e), e.to_string());
                if definite_rejection(&e) {
                    self.mark_released(branch)?;
                    return Err(MutationFailure::Definite(failure));
                }
                self.record_provision_finished(branch)?;
                return Err(failure.into());
            }
            Err(StartInstanceError::Runtime { error: e, released }) => {
                if released {
                    self.mark_released(branch)?;
                } else {
                    self.record_provision_finished(branch)?;
                }
                return Err(runtime_failure(e).into());
            }
        }
        self.publish_execution(branch, &workspace)
            .map_err(Into::into)
    }

    fn publish_execution(&self, branch: &str, workspace: &RuntimeWorkspace) -> BackendResult<()> {
        self.0.store.insert("execution", branch, workspace)?;
        self.0.store.remove("provision", branch)
    }

    /// Prepared roots have no algorithm branch guard. Keep the heartbeat
    /// from treating the checkpoint intent as abandoned while it is published.
    pub(super) async fn capture_prepared_root(
        &self,
        branch: &str,
        capture: impl Future<Output = BackendResult<Snapshot>>,
    ) -> BackendResult<Snapshot> {
        let _guard = self.branch_lock(branch).lock_owned().await;
        capture.await
    }

    pub(super) async fn save_snapshot(&self, branch: &str) -> BackendResult<Snapshot> {
        let workspace = self.execution_workspace(branch)?;
        let state_id = format!("checkpoint-{}", id());
        let started = chrono::Utc::now();
        let mut intent = CaptureIntent {
            source: branch.into(),
            state: None,
            snapshot: None,
            started_ms: started.timestamp_millis(),
            absent_since_ms: None,
            provider_step: None,
        };
        self.0.store.insert("capture", &state_id, &intent)?;
        let record_export = async |state: RuntimeStateSnapshot| {
            intent.state = Some(state.clone());
            if let Err(error) = self.0.store.put("capture", &state_id, &intent) {
                let _ = self.0.runtime.delete_checkpoint_state(&state).await;
                return Err(error);
            }
            Ok(state)
        };
        let captured = execution::capture_quiescent_checkpoint(
            self.0.runtime.as_ref(),
            &self.0.manager,
            &self.backend_id(),
            branch,
            &state_id,
            false,
            record_export,
        )
        .await;
        let (state, snapshot) = match captured {
            Ok(value) => value,
            Err(QuiescentCheckpointError::Control(e)) => {
                self.0.store.remove("capture", &state_id)?;
                return Err(error(
                    if matches!(e, OperationError::Unsupported { .. }) {
                        ErrorCode::Unsupported
                    } else {
                        ErrorCode::BranchBusy
                    },
                    e.to_string(),
                ));
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::Export(e))) => {
                self.0.store.remove("capture", &state_id)?;
                return Err(runtime_failure(e));
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::RecordExport(e))) => {
                return Err(e)
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::Snapshot {
                error: e,
                state,
            })) => {
                if self.0.environment == Environment::E2b {
                    intent.started_ms = chrono::Utc::now().timestamp_millis();
                    intent.absent_since_ms = None;
                    self.0.store.put("capture", &state_id, &intent)?;
                    if definite_rejection(&e) {
                        self.0
                            .runtime
                            .delete_checkpoint_state(&state)
                            .await
                            .map_err(runtime_failure)?;
                        self.0.store.remove("capture", &state_id)?;
                        return Err(error(provider_code(&e), e.to_string()));
                    }
                }
                if let Some(snapshot) = match &e {
                    ProviderControlError::ProviderFailure { details, .. } => {
                        details["snapshot_id"].as_str()
                    }
                    _ => None,
                } {
                    intent.snapshot = Some(ProviderSnapshotId(snapshot.into()));
                    self.0.store.put("capture", &state_id, &intent)?;
                }
                // An uncertain provider response keeps the operation and intent
                // open for reconciliation under the original identity.
                let code = if definite_rejection(&e) {
                    provider_code(&e)
                } else {
                    ErrorCode::Internal
                };
                return Err(error(code, e.to_string()));
            }
        };
        intent.snapshot = Some(snapshot.snapshot_id.clone());
        self.0.store.put("capture", &state_id, &intent)?;
        let provider_expiry = snapshot.metadata["expires_at_ms"]
            .as_i64()
            .and_then(chrono::DateTime::from_timestamp_millis);
        let manifest =
            SnapshotManifest::new(self.backend_id(), snapshot.snapshot_id, workspace, state)
                .map_err(runtime_failure)?;
        let ttl_start = if self.0.environment == Environment::Docker {
            started
        } else {
            chrono::Utc::now()
        };
        let expires_at = match self.0.environment {
            Environment::E2b => self.run_lease_expiry()?,
            Environment::Docker => {
                (ttl_start + self.0.snapshot_ttl.expect("Docker snapshot TTL")).to_rfc3339()
            }
            Environment::Worktree => provider_expiry
                .ok_or_else(|| internal("worktree checkpoint expiry missing"))?
                .to_rfc3339(),
        };
        self.0.store.insert(
            "state",
            &state_id,
            &StateRecord {
                manifest,
                expires_at: expires_at.clone(),
            },
        )?;
        self.0.store.remove("capture", &state_id)?;
        Ok(Snapshot {
            state_id,
            expires_at,
        })
    }

    pub(super) async fn load(
        &self,
        state_id: &str,
        branch: &str,
        inherit: bool,
        deadline: Option<Instant>,
    ) -> Result<(), MutationFailure> {
        let _snapshot = self.0.snapshots.restoring(state_id).await;
        let state = self.state(state_id)?;
        self.restore_manifest(
            state.manifest,
            branch,
            inherit,
            AdmissionPurpose::Restore,
            deadline,
        )
        .await
    }

    pub(super) async fn load_diff_baseline(
        &self,
        branch: &str,
        manifest: &SnapshotManifest,
    ) -> BackendResult<Arc<dyn OperationBackend>> {
        if manifest.backend_id != self.backend_id() {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "snapshot uses a different environment",
            ));
        }
        let options = self.provider_options(&manifest.workspace.root, &json!({}))?;
        self.record_provision(branch, ProvisionKind::Load, true)?;
        self.0.store.insert(diff::BASELINE, branch, &true)?;
        match self
            .0
            .manager
            .load_instance_from_snapshot(
                branch.into(),
                self.backend_id(),
                self.0.owner.clone(),
                manifest.snapshot_id.clone(),
                options,
            )
            .await
        {
            Ok(backend) => {
                self.0.store.remove("provision", branch)?;
                Ok(backend)
            }
            Err(e) => {
                if definite_rejection(&e) {
                    self.mark_released(branch)?;
                } else {
                    self.record_provision_finished(branch)?;
                }
                Err(error(provider_code(&e), e.to_string()))
            }
        }
    }

    pub(super) async fn restore_manifest(
        &self,
        manifest: SnapshotManifest,
        branch: &str,
        inherit: bool,
        purpose: AdmissionPurpose,
        deadline: Option<Instant>,
    ) -> Result<(), MutationFailure> {
        if manifest.backend_id != self.backend_id() {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "snapshot uses a different environment",
            )
            .into());
        }
        let history = manifest
            .restore_state(self.0.runtime.as_ref(), inherit)
            .map_err(runtime_failure)?;
        let mut workspace = manifest.workspace;
        workspace.workspace_id = branch.into();
        workspace.metadata = Value::Null;
        let mut request = self.branch_start(branch, workspace.clone(), self.0.llm.clone());
        request.state = history;
        let options = self.provider_options(&workspace.root, &json!({}))?;
        let _branch = self.branch_lock(branch).lock_owned().await;
        let mut target =
            execution::StartupTarget::new(self.backend_id(), options, purpose, deadline);
        target.source = Some(manifest.snapshot_id);
        match execution::start_instance(
            self.0.runtime.as_ref(),
            &self.0.manager,
            self.0.owner.clone(),
            request,
            target,
            async || self.record_provision(branch, ProvisionKind::Load, false),
        )
        .await?
        {
            Ok(_) => self
                .publish_execution(branch, &workspace)
                .map_err(Into::into),
            Err(RestoreInstanceError::Provider(e)) => {
                let definite = definite_rejection(&e);
                if definite {
                    self.mark_released(branch)?;
                } else {
                    self.record_provision_finished(branch)?;
                }
                Err(classify_restore_error(
                    provider_code(&e),
                    e.to_string(),
                    definite,
                ))
            }
            Err(RestoreInstanceError::Preflight(e)) => Err(runtime_failure(e).into()),
            Err(RestoreInstanceError::Runtime {
                error: e,
                released: confirmed,
            }) => {
                if confirmed {
                    self.mark_released(branch)?;
                } else {
                    self.record_provision_finished(branch)?;
                }
                let failure = runtime_failure(e);
                match failure {
                    BackendError::Rejected { code, message } => {
                        Err(classify_restore_error(code, message, confirmed))
                    }
                    failure => Err(failure.into()),
                }
            }
        }
    }

    /// Older or interrupted writes can leave deployment capacity without a
    /// private instance row. Give the original runtime ID a recoverable intent.
    pub(super) fn recover_reservation(
        &self,
        runtime_id: &str,
        created_at_ms: i64,
    ) -> BackendResult<()> {
        if self
            .0
            .store
            .get::<BranchRecord>("branch", runtime_id)?
            .is_none_or(|record| record.released)
        {
            self.0.store.put(
                "branch",
                runtime_id,
                &BranchRecord {
                    released: false,
                    output: String::new(),
                    root: false,
                },
            )?;
        }
        if self
            .0
            .store
            .get::<ProvisionIntent>("provision", runtime_id)?
            .is_none()
            && self
                .0
                .store
                .get::<RuntimeWorkspace>("execution", runtime_id)?
                .is_none()
        {
            self.0.store.insert(
                "provision",
                runtime_id,
                &ProvisionIntent {
                    kind: ProvisionKind::Unknown,
                    started_ms: created_at_ms,
                    request_finished_ms: None,
                    absent_since_ms: None,
                    resolved_instance: None,
                    observed_generation: None,
                    provider_step: None,
                },
            )?;
        }
        Ok(())
    }

    pub(super) async fn stop_branch(&self, branch: &str) -> BackendResult<()> {
        let target = self
            .0
            .manager
            .cleanup_target(branch)
            .await
            .map_err(internal)?;
        self.stop_branch_target(&target).await
    }

    pub(super) async fn stop_branch_target(
        &self,
        target: &platform_sandbox::quota::CleanupTarget,
    ) -> BackendResult<()> {
        let branch = target.runtime_id();
        let cleanup = self
            .0
            .manager
            .lock_cleanup_target(target)
            .await
            .map_err(internal)?
            .ok_or_else(|| {
                error(
                    ErrorCode::BranchBusy,
                    "execution identity changed during stop",
                )
            })?;
        let known = target.instance();
        if let Some(instance) = known {
            if self.0.environment == Environment::E2b
                && (instance.backend_id != self.backend_id()
                    || instance.metadata["owner_ref"].as_str() != Some(self.0.owner.as_str()))
            {
                return Err(error(
                    ErrorCode::CapabilityDenied,
                    "recorded instance does not match run ownership",
                ));
            }
        }
        match self.0.runtime.stop(branch).await {
            Ok(()) | Err(RuntimeError::NotFound { .. }) => {}
            Err(e) if !matches!(self.0.runtime.check_alive(branch).await, Ok(false)) => {
                return Err(runtime_failure(e))
            }
            Err(_) => {}
        }
        if known.is_some() {
            cleanup.destroy().await.map_err(internal)?;
        } else if let Some(mut intent) = self.0.store.get::<ProvisionIntent>("provision", branch)? {
            let generation = target.reservation_generation();
            if intent.observed_generation.as_deref() != generation {
                intent.observed_generation = generation.map(str::to_owned);
                intent.resolved_instance = None;
                intent.absent_since_ms = None;
                self.0.store.put("provision", branch, &intent)?;
            }
            if intent.provider_step.take().is_some() {
                intent.absent_since_ms = None;
                self.0.store.put("provision", branch, &intent)?;
            }
            if let Some(instance_id) = &intent.resolved_instance {
                cleanup
                    .reclaim_unrecorded(self.backend_id(), instance_id.clone())
                    .await
                    .map_err(internal)?;
            } else {
                let absence_start = intent.absence_start_ms(self.0.environment);
                // A successful empty E2B listing cannot confirm absence until
                // the observation window ends. Avoid polling the API meanwhile.
                if self.0.environment == Environment::E2b
                    && intent.absent_since_ms.is_some_and(|first| {
                        !absence_window_elapsed(
                            absence_start,
                            first,
                            chrono::Utc::now().timestamp_millis(),
                        )
                    })
                {
                    return Err(awaiting_provision_absence());
                }
                intent.provider_step = Some(uuid::Uuid::new_v4().simple().to_string());
                self.0.store.put("provision", branch, &intent)?;
                let instance = match self.pending_provision(branch, intent.kind).await {
                    Ok(instance) => instance,
                    Err(error) => {
                        intent.absent_since_ms = None;
                        self.0.store.put("provision", branch, &intent)?;
                        return Err(error);
                    }
                };
                intent.provider_step = None;
                if let Some(instance) = instance {
                    intent.absent_since_ms = None;
                    let owner = match self.0.environment {
                        Environment::E2b => {
                            &instance.metadata["platform_metadata"]["xgovernor_owner_ref"]
                        }
                        Environment::Docker | Environment::Worktree => {
                            &instance.metadata["owner_ref"]
                        }
                    };
                    if owner.as_str() != Some(&self.0.owner)
                        || instance.backend_id != self.backend_id()
                    {
                        self.0.store.put("provision", branch, &intent)?;
                        return Err(error(
                            ErrorCode::CapabilityDenied,
                            "provider identity does not match run ownership",
                        ));
                    }
                    intent.resolved_instance = Some(instance.instance_id.clone());
                    self.0.store.put("provision", branch, &intent)?;
                    cleanup
                        .reclaim_unrecorded(self.backend_id(), instance.instance_id)
                        .await
                        .map_err(internal)?;
                } else if !matches!(self.0.environment, Environment::Worktree)
                    && !absence_confirmed(absence_start, &mut intent.absent_since_ms)
                {
                    // Worktree inventory and provisioning hold the same
                    // provider lock. Engine/API operations can outlive a call.
                    self.0.store.put("provision", branch, &intent)?;
                    return Err(awaiting_provision_absence());
                }
            }
            cleanup.confirm_instance_absent().await.map_err(internal)?;
        }
        self.mark_released(branch)
    }

    async fn pending_provision(
        &self,
        branch: &str,
        kind: ProvisionKind,
    ) -> BackendResult<Option<ProviderInstance>> {
        let create = matches!(kind, ProvisionKind::Create | ProvisionKind::Unknown);
        let load = matches!(kind, ProvisionKind::Load | ProvisionKind::Unknown);
        let (created, loaded) = if let Some(source) = &self.0.worktree {
            let instances = source.provider.list_instances().await.map_err(internal)?;
            let find = |prefix| {
                let request = format!("{prefix}:{branch}");
                instances
                    .iter()
                    .find(|instance| instance.metadata["request_id"].as_str() == Some(&request))
                    .cloned()
            };
            (
                create.then(|| find("create")).flatten(),
                load.then(|| find("load")).flatten(),
            )
        } else {
            tokio::try_join!(
                async {
                    if create {
                        self.0.manager.pending_created_instance(branch).await
                    } else {
                        Ok(None)
                    }
                },
                async {
                    if load {
                        self.0.manager.pending_snapshot_load_instance(branch).await
                    } else {
                        Ok(None)
                    }
                },
            )
            .map_err(|error| {
                internal(format!(
                    "cannot query pending provider provisioning; check provider access and rerun cleanup: {error}"
                ))
            })?
        };
        if let (Some(created), Some(loaded)) = (&created, &loaded) {
            if created.instance_id != loaded.instance_id {
                return Err(error(
                    ErrorCode::CapabilityDenied,
                    "multiple owned resources match the capacity identity",
                ));
            }
        }
        Ok(created.or(loaded))
    }

    fn mark_released(&self, branch: &str) -> BackendResult<()> {
        self.0.store.remove("execution", branch)?;
        self.0.store.remove("provision", branch)?;
        self.0.turns.forget(branch);
        self.0.store.put(
            "branch",
            branch,
            &BranchRecord {
                released: true,
                output: String::new(),
                root: false,
            },
        )?;
        self.0.store.remove(diff::BASELINE, branch)
    }

    pub(super) async fn reconcile_provisions(&self, blocked: &[String]) -> BackendResult<()> {
        let mut first = None;
        for (branch, _) in self.0.store.list::<ProvisionIntent>("provision")? {
            if blocked.contains(&branch) {
                continue;
            }
            let Ok(_branch) = self.branch_lock(&branch).try_lock_owned() else {
                continue;
            };
            if self
                .0
                .store
                .get::<ProvisionIntent>("provision", &branch)?
                .is_none()
                || self.0.store.get::<bool>(diff::BASELINE, &branch)?.is_some()
            {
                continue;
            }
            if self
                .0
                .store
                .get::<RuntimeWorkspace>("execution", &branch)?
                .is_some()
            {
                self.0.store.remove("provision", &branch)?;
                continue;
            }
            if let Err(error) = self.stop_branch(&branch).await {
                if first.is_none() {
                    first = Some(error);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    pub(super) async fn reconcile_capture_intents_except(
        &self,
        unverified: &[String],
    ) -> BackendResult<()> {
        let mut first = None;
        for (id, candidate) in self.0.store.list::<CaptureIntent>("capture")? {
            if unverified.contains(&candidate.source) {
                continue;
            }
            let Ok(_branch) = self.branch_lock(&candidate.source).try_lock_owned() else {
                continue;
            };
            let result: BackendResult<()> = async {
                let Some(mut intent) = self.0.store.get::<CaptureIntent>("capture", &id)? else {
                    return Ok(());
                };
                if self.0.store.get::<StateRecord>("state", &id)?.is_some() {
                    self.0.store.remove("capture", &id)?;
                    return Ok(());
                }
                if let Some(state) = intent.state.clone() {
                    if intent.provider_step.take().is_some() {
                        intent.absent_since_ms = None;
                    }
                    intent.provider_step = Some(uuid::Uuid::new_v4().simple().to_string());
                    self.0.store.put("capture", &id, &intent)?;
                    let ids = match &intent.snapshot {
                        Some(id) => vec![id.clone()],
                        None => self
                            .0
                            .manager
                            .pending_checkpoint_snapshots(self.backend_id(), &id)
                            .await
                            .map_err(internal)?,
                    };
                    intent.provider_step = None;
                    if !ids.is_empty() {
                        intent.absent_since_ms = None;
                        if self.0.environment == Environment::E2b && ids.len() == 1 {
                            // Preserve the positively identified resource if
                            // the worker is lost while deleting it.
                            intent.snapshot = Some(ids[0].clone());
                        }
                    }
                    if ids.is_empty() {
                        let elapsed =
                            absence_confirmed(intent.started_ms, &mut intent.absent_since_ms);
                        // A successful inventory read never proves that an
                        // E2B snapshot POST has reached a terminal state.
                        if self.0.environment == Environment::E2b || !elapsed {
                            self.0.store.put("capture", &id, &intent)?;
                            return Ok(());
                        }
                    }
                    self.0.store.put("capture", &id, &intent)?;
                    for id in ids {
                        self.0
                            .manager
                            .delete_snapshot(self.backend_id(), id)
                            .await
                            .map_err(internal)?;
                    }
                    self.0
                        .runtime
                        .delete_checkpoint_state(&state)
                        .await
                        .map_err(runtime_failure)?;
                }
                self.0.store.remove("capture", &id)?;
                Ok(())
            }
            .await;
            if let Err(error) = result {
                eprintln!("retained capture {id:?}: {error:?}");
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }

    pub(super) async fn expire_snapshots(&self, blocked: &[String]) -> BackendResult<()> {
        if self.0.environment == Environment::E2b {
            return Ok(());
        }
        let mut first = None;
        for (id, state) in self.0.store.list::<StateRecord>("state")? {
            let source = &state.manifest.workspace.workspace_id;
            if blocked.contains(source) || (source.is_empty() && !blocked.is_empty()) {
                continue;
            }
            let result: BackendResult<()> = async {
                if chrono::DateTime::parse_from_rfc3339(&state.expires_at).map_err(internal)?
                    <= chrono::Utc::now()
                {
                    self.delete_snapshot(&id).await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                eprintln!("retained snapshot {id:?}: {error:?}");
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }

    pub(super) async fn delete_snapshot(&self, state_id: &str) -> BackendResult<()> {
        let _snapshot = self.0.snapshots.deleting(state_id).await;
        if let Some(state) = self.0.store.get::<StateRecord>("state", state_id)? {
            self.0.store.put("retiring_snapshot", state_id, &true)?;
            self.0
                .manager
                .delete_snapshot(
                    state.manifest.backend_id.clone(),
                    state.manifest.snapshot_id.clone(),
                )
                .await
                .map_err(internal)?;
            self.0
                .runtime
                .delete_checkpoint_state(state.manifest.agent_state())
                .await
                .map_err(runtime_failure)?;
            self.0.store.remove(diff::MANIFEST, state_id)?;
            self.0.store.remove("state", state_id)?;
            self.0.store.remove("retiring_snapshot", state_id)?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use platform_agent_opencode::OpenCodeRuntime;
    use platform_sandbox::{
        e2b::E2bProvider, quota::InstanceManagerConfig, SqliteProviderInstanceLedger,
    };

    pub(crate) fn provider_fixture_runtime(allow_stop: bool) -> Arc<dyn AgentRuntime> {
        use platform_contracts_agent::{
            RuntimeCancelRequest, RuntimeCapability, RuntimeEventReceiver, RuntimeExecutionContext,
            RuntimeInteractionRequest, RuntimeTurnRequest,
        };

        struct Runtime(bool);
        #[async_trait::async_trait]
        impl AgentRuntime for Runtime {
            fn runtime_kind(&self) -> &str {
                "test"
            }
            fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
                BTreeSet::new()
            }
            async fn start(
                &self,
                _: RuntimeStartRequest,
                _: RuntimeExecutionContext,
            ) -> Result<(), RuntimeError> {
                unreachable!()
            }
            async fn attach(
                &self,
                _: &str,
                _: RuntimeExecutionContext,
            ) -> Result<(), RuntimeError> {
                unreachable!()
            }
            async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
                assert!(self.0, "stale stop reached the Agent");
                Err(RuntimeError::NotFound {
                    runtime_id: runtime_id.into(),
                })
            }
            async fn check_alive(&self, _: &str) -> Result<bool, RuntimeError> {
                unreachable!()
            }
            async fn submit_turn(
                &self,
                _: RuntimeTurnRequest,
            ) -> Result<RuntimeEventReceiver, RuntimeError> {
                unreachable!()
            }
            async fn answer_interaction(
                &self,
                _: RuntimeInteractionRequest,
            ) -> Result<(), RuntimeError> {
                unreachable!()
            }
            async fn cancel(&self, _: RuntimeCancelRequest) -> Result<(), RuntimeError> {
                unreachable!()
            }
        }

        Arc::new(Runtime(allow_stop))
    }

    #[tokio::test]
    async fn host_exec_reclaims_only_the_instance_with_a_lost_receipt() {
        use crate::e2b_test_fixture::{run, ADDRESS};
        use platform_contracts_sandbox::{ProviderInstance, ProviderKind};
        use platform_sandbox::ProviderInstanceLedger;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;

        let Ok(address) = std::env::var(ADDRESS) else {
            run(
                "runtime::tests::host_exec_reclaims_only_the_instance_with_a_lost_receipt",
                include_str!("../tests/fixtures/e2b_exec.py"),
                Duration::from_secs(40),
            )
            .await;
            return;
        };
        let provider = Arc::new(E2bProvider::new().with_cleanup_options(json!({
            "api_base": address, "api_key":"fixture", "domain":"fixture.invalid",
            "envd_scheme":"http", "workspace_root":"/workspace"
        })));
        let ledger = Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap());
        for id in ["branch", "sibling"] {
            let instance: ProviderInstance = serde_json::from_value(json!({
                "backend_id":"e2b", "provider":"e2b", "instance_id":id, "state":"active",
                "metadata":{"workspace_root":"/workspace", "owner_ref":"owner"},
                "created_at_ms":1, "updated_at_ms":1,
            }))
            .unwrap();
            ledger.record_created(id, "owner", &instance).await.unwrap();
        }
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            ledger.clone(),
            ProviderKind("e2b".into()),
            InstanceManagerConfig::new(2),
        ));
        assert_eq!(manager.reconcile().await.unwrap().confirmed.len(), 2);
        let sibling = manager.backend_for("sibling").unwrap();
        let context = CallContext {
            plugin_id: "plugin".into(),
            run_id: "run".into(),
            timeout_ms: None,
        };
        let host = OwnBackend::open(
            Path::new(":memory:"),
            provider_fixture_runtime(true),
            manager.clone(),
            json!({}),
            "owner".into(),
            context.clone(),
            [Capability::Exec].into(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )
        .unwrap();
        host.0
            .store
            .put(
                "lease",
                "run",
                &crate::host::LeaseRecord {
                    expires_at: (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
                    reclaiming: false,
                },
            )
            .unwrap();
        host.0
            .store
            .put(
                "branch",
                "branch",
                &BranchRecord {
                    released: false,
                    output: String::new(),
                    root: false,
                },
            )
            .unwrap();
        for command in ["receipt", "disconnect"] {
            let job = host
                .exec(ExecRequest {
                    context: MutationContext {
                        call: context.clone(),
                        idempotency_key: command.into(),
                    },
                    branch_id: "branch".into(),
                    argv: vec![command.into()],
                    cwd: "/workspace".into(),
                })
                .await
                .unwrap();
            if command == "disconnect" {
                let endpoint = address.strip_prefix("http://").unwrap();
                let mut fixture = TcpStream::connect(endpoint).await.unwrap();
                fixture
                    .write_all(b"GET /fixture/reconnected HTTP/1.0\r\n\r\n")
                    .await
                    .unwrap();
                let mut status = String::new();
                fixture.read_to_string(&mut status).await.unwrap();
                assert!(status.starts_with("HTTP/1.0 200"));
                assert!(matches!(
                    host.job(&job.job_id).unwrap().state,
                    JobState::Accepted
                ));
                manager
                    .backend_for("branch")
                    .unwrap()
                    .execution_control()
                    .unwrap()
                    .block_turn(&job.job_id)
                    .unwrap();
            }
            let result = tokio::time::timeout(
                Duration::from_secs(30),
                host.wait_job(context.clone(), &job.job_id),
            )
            .await
            .unwrap()
            .unwrap();
            if command == "receipt" {
                assert!(
                    matches!(result, JobState::Completed(job) if job.output == "receipt" && job.exit_code == Some(7))
                );
                assert!(manager.backend_for("branch").is_ok());
            } else {
                assert!(matches!(&result, JobState::Failed(job)
                    if job.failure.code == "operation_result_unknown" && job.partial_output.as_deref() == Some("stdout:\npartial")));
                assert!(matches!(
                    host.job(&job.job_id).unwrap().state,
                    JobState::Accepted
                ));
                assert!(host.heartbeat().await.is_err());
                assert!(manager.backend_for("branch").is_ok());
                host.heartbeat().await.unwrap();
                assert_eq!(host.job(&job.job_id).unwrap().state, result);
                assert!(manager.backend_for("branch").is_err());
                let retired = ledger
                    .recorded_instance(&ProviderKind("e2b".into()), "branch")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(retired.instance_id.0, "branch");
                assert_eq!(
                    retired.state,
                    platform_contracts_sandbox::ProviderLifecycleState::Deleted
                );
            }
            assert!(Arc::ptr_eq(
                &sibling,
                &manager.backend_for("sibling").unwrap()
            ));
        }
    }

    #[tokio::test]
    async fn managed_stop_skips_a_replaced_generation() {
        use platform_contracts_sandbox::ProviderKind;
        use platform_sandbox::local::LocalProvider;
        let provider = Arc::new(LocalProvider::new());
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            ProviderKind("local".into()),
            InstanceManagerConfig::new(1),
        ));
        let backend = OwnBackend::open_for_environment(
            Path::new(":memory:"),
            provider_fixture_runtime(false),
            manager.clone(),
            Value::Null,
            "owner".into(),
            CallContext {
                plugin_id: "plugin".into(),
                run_id: "run".into(),
                timeout_ms: Some(1000),
            },
            BTreeSet::new(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
            Environment::Docker,
            Some(chrono::Duration::hours(24)),
            None,
        )
        .unwrap();
        let start = || {
            manager.start_instance(
                "reused".into(),
                BackendId("local".into()),
                "owner".into(),
                json!({"workspace_root": std::env::current_dir().unwrap()}),
            )
        };
        start().await.unwrap();
        let stale = manager.cleanup_target("reused").await.unwrap();
        manager.stop_instance("reused").await.unwrap();
        let live = start().await.unwrap();

        assert!(matches!(
            backend.stop_branch_target(&stale).await,
            Err(BackendError::Rejected {
                code: ErrorCode::BranchBusy,
                ..
            })
        ));
        assert!(Arc::ptr_eq(&live, &manager.backend_for("reused").unwrap()));
        assert_eq!(provider.list_instances().await.unwrap().len(), 1);
        assert_eq!(manager.global_active_count(), 1);
    }

    struct SnapshotTestDir(std::path::PathBuf);

    impl Drop for SnapshotTestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn snapshot_test_backend(path: &Path, environment: Environment) -> OwnBackend {
        use platform_sandbox::docker::{DockerConfig, DockerLimits, DockerProvider};

        let provider = Arc::new(
            DockerProvider::new(DockerConfig {
                executable: "/unused-docker-for-local-receipt".into(),
                socket: "/var/run/docker.sock".into(),
                image: "test:v2".into(),
                deployment: "heartbeat-receipt".into(),
                state_dir: path.to_owned(),
                limits: DockerLimits::default(),
            })
            .unwrap(),
        );
        let ttl = provider
            .snapshot_ttl()
            .map(|value| chrono::Duration::from_std(value).unwrap());
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            platform_contracts_sandbox::ProviderKind("docker".into()),
            InstanceManagerConfig::new(1),
        ));
        OwnBackend::open_for_environment(
            &path.join("own.sqlite"),
            Arc::new(OpenCodeRuntime::new("unused")),
            manager,
            json!({}),
            "owner".into(),
            CallContext {
                plugin_id: "plugin".into(),
                run_id: "run".into(),
                timeout_ms: Some(1000),
            },
            BTreeSet::new(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
            environment,
            ttl,
            None,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn root_rejection_precedes_the_provider_intent() {
        let dir = SnapshotTestDir(std::env::temp_dir().join(id()));
        let backend = snapshot_test_backend(&dir.0, Environment::E2b);
        let expires_at = chrono::Utc::now() + chrono::Duration::minutes(1);
        let lease = json!({"expires_at": expires_at.to_rfc3339(), "reclaiming": false});
        backend.0.store.put("lease", "run", &lease).unwrap();
        let error = backend
            .provision_root("rejected", "/testbed", json!({}))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            BackendError::Rejected {
                code: ErrorCode::InvalidParams,
                ..
            }
        ));
        assert!(backend
            .0
            .store
            .get::<ProvisionIntent>("provision", "rejected")
            .unwrap()
            .is_none());
        assert_eq!(backend.0.manager.global_active_count(), 0);
    }

    #[tokio::test]
    async fn heartbeat_settles_uncreated_snapshot_by_exact_reference() {
        let dir = SnapshotTestDir(std::env::temp_dir().join(id()));
        let backend = snapshot_test_backend(&dir.0, Environment::E2b);
        backend
            .0
            .store
            .put(
                "capture",
                "never-dispatched",
                &CaptureIntent {
                    source: "root".into(),
                    state: Some(RuntimeStateSnapshot::try_new("opencode", 1, &json!({})).unwrap()),
                    snapshot: None,
                    started_ms: 0,
                    absent_since_ms: None,
                    provider_step: None,
                },
            )
            .unwrap();

        backend.heartbeat().await.unwrap();
        assert!(backend
            .0
            .store
            .get::<CaptureIntent>("capture", "never-dispatched")
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn unreadable_runtime_rows_protect_snapshots_during_heartbeat_and_cleanup() {
        let dir = SnapshotTestDir(std::env::temp_dir().join(id()));
        let backend = snapshot_test_backend(&dir.0, Environment::Docker);
        let db = rusqlite::Connection::open(dir.0.join("own.sqlite")).unwrap();
        for (kind, runtime) in [
            ("branch", "damaged-branch"),
            ("provision", "damaged-provision"),
        ] {
            db.execute(
                "INSERT INTO own_objects(kind,id,body) VALUES(?1,?2,'{')",
                [kind, runtime],
            )
            .unwrap();
        }

        let store = &backend.0.store;
        let expired = (chrono::Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
        let add_snapshot = |snapshot: &str, source: &str| {
            let manifest = SnapshotManifest::new(
                BackendId("docker".into()),
                ProviderSnapshotId(format!("request:{snapshot}")),
                RuntimeWorkspace {
                    workspace_id: source.into(),
                    root: "/testbed".into(),
                    access: RuntimeWorkspaceAccess::ReadWrite,
                    revision: None,
                    metadata: Value::Null,
                },
                RuntimeStateSnapshot::try_new("opencode", 1, &json!({})).unwrap(),
            )
            .unwrap();
            store
                .put(
                    "state",
                    snapshot,
                    &StateRecord {
                        manifest,
                        expires_at: expired.clone(),
                    },
                )
                .unwrap();
        };
        add_snapshot("branch-snapshot", "damaged-branch");
        add_snapshot("provision-snapshot", "damaged-provision");
        add_snapshot("heartbeat-snapshot", "healthy");

        backend.heartbeat().await.unwrap();
        assert!(store
            .get::<StateRecord>("state", "heartbeat-snapshot")
            .unwrap()
            .is_none());
        for snapshot in ["branch-snapshot", "provision-snapshot"] {
            assert!(store
                .get::<StateRecord>("state", snapshot)
                .unwrap()
                .is_some());
        }

        add_snapshot("cleanup-snapshot", "healthy");
        assert!(backend.cleanup().await.is_err());
        assert!(store
            .get::<StateRecord>("state", "cleanup-snapshot")
            .unwrap()
            .is_none());
        for snapshot in ["branch-snapshot", "provision-snapshot"] {
            assert!(store
                .get::<StateRecord>("state", snapshot)
                .unwrap()
                .is_some());
        }
    }

    #[tokio::test]
    async fn heartbeat_cannot_delete_unpublished_snapshot_of_prepared_root() {
        use sha2::{Digest, Sha256};
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
            sync::atomic::{AtomicBool, Ordering},
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let finished = Arc::new(AtomicBool::new(false));
        let provider_snapshot_deleted = Arc::new(AtomicBool::new(false));
        let snapshot_visible = Arc::new(AtomicBool::new(true));
        let state_id = "checkpoint-root";
        let responder = {
            let finished = finished.clone();
            let deleted = provider_snapshot_deleted.clone();
            let visible = snapshot_visible.clone();
            std::thread::spawn(move || {
                let alias = format!("xgovernor-checkpoint-{:x}", Sha256::digest(state_id));
                while !finished.load(Ordering::Acquire) {
                    let (mut stream, _) = match listener.accept() {
                        Ok(connection) => connection,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                            continue;
                        }
                        Err(error) => panic!("{error}"),
                    };
                    stream
                        .set_read_timeout(Some(Duration::from_secs(2)))
                        .unwrap();
                    let mut input = BufReader::new(&mut stream);
                    let mut request = String::new();
                    input.read_line(&mut request).unwrap();
                    loop {
                        let mut header = String::new();
                        assert_ne!(input.read_line(&mut header).unwrap(), 0);
                        if header == "\r\n" {
                            break;
                        }
                    }
                    let (status, body) = if request.starts_with("GET /snapshots?") {
                        let entries = if visible.load(Ordering::Acquire) {
                            json!([{"snapshotID":"snapshot-live","names":[format!("team/{alias}:default")]}])
                        } else {
                            json!([])
                        };
                        ("200 OK", entries.to_string())
                    } else {
                        assert!(request.starts_with("DELETE /templates/snapshot-live "));
                        deleted.store(true, Ordering::Release);
                        ("204 No Content", String::new())
                    };
                    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                }
            })
        };
        let provider = Arc::new(E2bProvider::new().with_cleanup_options(json!({
            "api_base":format!("http://{address}"), "api_key":"local-fixture"
        })));
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            platform_contracts_sandbox::ProviderKind("e2b".into()),
            InstanceManagerConfig::new(1),
        ));
        let backend = OwnBackend::open(
            Path::new(":memory:"),
            Arc::new(OpenCodeRuntime::new("unused")),
            manager,
            json!({}),
            "owner".into(),
            CallContext {
                plugin_id: "plugin".into(),
                run_id: "run".into(),
                timeout_ms: Some(1000),
            },
            BTreeSet::new(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )
        .unwrap();
        let lease = |minutes| crate::host::LeaseRecord {
            expires_at: (chrono::Utc::now() + chrono::Duration::minutes(minutes)).to_rfc3339(),
            reclaiming: false,
        };
        backend.0.store.put("lease", "run", &lease(1)).unwrap();
        let published = backend
            .capture_prepared_root("root", async {
                // The provider lookup can see the new snapshot while the capture
                // response is still outstanding and the journal has its intent.
                let agent = RuntimeStateSnapshot::try_new("opencode", 1, &json!({})).unwrap();
                backend.0.store.put(
                    "capture",
                    state_id,
                    &CaptureIntent {
                        source: "root".into(),
                        started_ms: chrono::Utc::now().timestamp_millis(),
                        state: Some(agent.clone()),
                        snapshot: None,
                        absent_since_ms: None,
                        provider_step: None,
                    },
                )?;
                backend.heartbeat().await?;
                let expires_at = (chrono::Utc::now() - chrono::Duration::hours(24)).to_rfc3339();
                let manifest = SnapshotManifest::new(
                    BackendId("e2b".into()),
                    ProviderSnapshotId("snapshot-live".into()),
                    RuntimeWorkspace {
                        workspace_id: "root".into(),
                        root: "/testbed".into(),
                        access: RuntimeWorkspaceAccess::ReadWrite,
                        revision: None,
                        metadata: Value::Null,
                    },
                    agent,
                )
                .map_err(runtime_failure)?;
                backend.0.store.insert(
                    "state",
                    state_id,
                    &StateRecord {
                        manifest,
                        expires_at: expires_at.clone(),
                    },
                )?;
                backend.0.store.remove("capture", state_id)?;
                Ok(Snapshot {
                    state_id: state_id.into(),
                    expires_at,
                })
            })
            .await;
        let published = published.unwrap();
        assert_eq!(published.state_id, state_id);
        backend.heartbeat().await.unwrap();
        assert!(backend.state(state_id).is_ok());
        let renewed = lease(2);
        backend.0.store.put("lease", "run", &renewed).unwrap();
        assert_eq!(
            backend.snapshot_receipt(published).unwrap().expires_at,
            renewed.expires_at
        );
        assert!(
            !provider_snapshot_deleted.load(Ordering::Acquire),
            "heartbeat deleted the provider snapshot before root publication"
        );

        backend.0.store.remove("state", state_id).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        backend
            .0
            .store
            .put(
                "capture",
                state_id,
                &CaptureIntent {
                    source: "root".into(),
                    started_ms: now - 130_000,
                    state: Some(RuntimeStateSnapshot::try_new("opencode", 1, &json!({})).unwrap()),
                    snapshot: None,
                    absent_since_ms: Some(now - 6_000),
                    provider_step: None,
                },
            )
            .unwrap();
        snapshot_visible.store(false, Ordering::Release);
        backend.heartbeat().await.unwrap();
        assert!(backend
            .0
            .store
            .get::<CaptureIntent>("capture", state_id)
            .unwrap()
            .is_some());
        assert!(!provider_snapshot_deleted.load(Ordering::Acquire));

        snapshot_visible.store(true, Ordering::Release);
        backend.heartbeat().await.unwrap();
        assert!(backend
            .0
            .store
            .get::<CaptureIntent>("capture", state_id)
            .unwrap()
            .is_none());
        assert!(provider_snapshot_deleted.load(Ordering::Acquire));
        finished.store(true, Ordering::Release);
        responder.join().unwrap();
    }

    #[tokio::test]
    async fn root_options_cannot_override_host_connection_or_network_policy() {
        let provider = Arc::new(E2bProvider::new());
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
            platform_contracts_sandbox::ProviderKind("e2b".into()),
            InstanceManagerConfig::new(1),
        ));
        let backend = OwnBackend::open(
            Path::new(":memory:"),
            Arc::new(OpenCodeRuntime::new("unused")),
            manager,
            json!({"api_base": "https://trusted.invalid"}),
            "host".into(),
            CallContext {
                plugin_id: "plugin".into(),
                run_id: "run".into(),
                timeout_ms: Some(1000),
            },
            BTreeSet::new(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )
        .unwrap();
        let options = backend
            .provider_options("/testbed", &json!({"template_id":"template"}))
            .unwrap();
        assert_eq!(options["allow_internet_access"], false);
        assert!(backend
            .provider_options("/testbed", &json!({"api_base":"https://untrusted.invalid"}))
            .is_err());
        assert!(backend
            .provider_options("/testbed", &json!({"allow_internet_access":true}))
            .is_err());
    }
}
