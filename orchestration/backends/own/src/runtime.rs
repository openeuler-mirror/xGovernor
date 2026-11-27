//! Platform execution and run-private resource settlement.
use super::*;
use platform_contracts_agent::{
    RuntimeError, RuntimeStartRequest, RuntimeStateSnapshot, RuntimeWorkspace,
    RuntimeWorkspaceAccess,
};
use platform_contracts_operation::{
    capability::path::{ResolveBase, ResolvePathRequest},
    BackendPath, OperationBackend, OperationError,
};
use platform_contracts_sandbox::{
    BackendId, ProviderControlError, ProviderInstance, ProviderInstanceId, ProviderLifecycle,
    ProviderSnapshot, ProviderSnapshotId,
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
    source: String,
    state: Option<RuntimeStateSnapshot>,
    snapshot: Option<ProviderSnapshotId>,
    started_ms: i64,
    absent_since_ms: Option<i64>,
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
        RuntimeError::WorkerUnavailable { message, .. } | RuntimeError::Internal { message } => {
            (ErrorCode::Internal, message)
        }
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
                | (Environment::Worktree(_), "commit") => {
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
        options["workspace_root"] = json!(root);
        let network = self.0.environment.network_options(self.0.policy);
        for (key, value) in network
            .as_object()
            .expect("provider network settings are an object")
        {
            options[key] = value.clone();
        }
        Ok(options)
    }

    fn branch_start(&self, branch: &str, workspace: RuntimeWorkspace) -> RuntimeStartRequest {
        RuntimeStartRequest {
            runtime_id: branch.into(),
            conversation_id: branch.into(),
            sender_id: self.0.owner.clone(),
            workspace,
            state: None,
            llm: self.0.llm.clone(),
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
        llm: Option<LlmOverrideRequest>,
    ) -> BackendResult<()> {
        let _run = self.0.run_gate.read().await;
        self.provision_root_inner(branch, root, selection, llm)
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
        llm: Option<LlmOverrideRequest>,
    ) -> Result<(), MutationFailure> {
        self.require_live()?;
        if llm.as_ref().is_some_and(|config| config.api_key.is_some()) {
            return Err(error(
                ErrorCode::InvalidParams,
                "use host environment model credentials",
            )
            .into());
        }
        self.0
            .runtime
            .validate_llm_config(llm.as_ref())
            .map_err(runtime_failure)?;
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
        let mut request = self.branch_start(branch, workspace.clone());
        request.llm = llm;
        self.0
            .runtime
            .probe_llm(&request)
            .await
            .map_err(runtime_failure)?;
        self.record_provision(branch, ProvisionKind::Create, true)?;
        match execution::start_instance(
            self.0.runtime.as_ref(),
            &self.0.manager,
            self.backend_id(),
            self.0.owner.clone(),
            options,
            request,
        )
        .await
        {
            Ok(()) => {}
            Err(StartInstanceError::Provider(e)) => {
                let failure = error(provider_code(&e), e.to_string());
                if definite_rejection(&e) {
                    self.mark_released(branch)?;
                    return Err(MutationFailure::Definite(failure));
                }
                self.record_provision_finished(branch)?;
                return Err(failure.into());
            }
            Err(StartInstanceError::Runtime(e)) => {
                let _ = self.stop_branch(branch).await;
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
        let captured = if self.0.worktree.is_some() {
            self.capture_worktree(branch, &state_id, record_export)
                .await
        } else {
            execution::capture_quiescent_checkpoint(
                self.0.runtime.as_ref(),
                &self.0.manager,
                &self.backend_id(),
                branch,
                &state_id,
                false,
                record_export,
            )
            .await
        };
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
                ..
            })) => {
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
        let expires_at = if self.0.worktree.is_some() {
            provider_expiry.ok_or_else(|| internal("worktree checkpoint expiry missing"))?
        } else {
            ttl_start + self.0.snapshot_ttl
        }
        .to_rfc3339();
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

    async fn capture_worktree<F>(
        &self,
        branch: &str,
        request_id: &str,
        record_export: impl FnOnce(RuntimeStateSnapshot) -> F,
    ) -> Result<(RuntimeStateSnapshot, ProviderSnapshot), QuiescentCheckpointError<BackendError>>
    where
        F: Future<Output = BackendResult<RuntimeStateSnapshot>>,
    {
        let operation = self.0.manager.backend_for(branch).map_err(|error| {
            QuiescentCheckpointError::Control(OperationError::Transport {
                message: error.to_string(),
            })
        })?;
        let fence = format!("checkpoint:{request_id}");
        operation
            .begin_turn(&fence)
            .await
            .map_err(QuiescentCheckpointError::Control)?;
        if let Err(error) = operation.block_turn(&fence) {
            let _ = operation.finish_turn(&fence).await;
            return Err(QuiescentCheckpointError::Control(error));
        }
        let result = async {
            let state = self
                .0
                .runtime
                .export_checkpoint_state(branch)
                .await
                .map_err(CaptureCheckpointError::Export)?;
            let state = record_export(state)
                .await
                .map_err(CaptureCheckpointError::RecordExport)?;
            match self
                .0
                .manager
                .checkpoint_instance_correlated(
                    branch,
                    json!({ "request_id": request_id, "memory": false }),
                )
                .await
            {
                Ok(snapshot) => Ok((state, snapshot)),
                Err(error) => Err(CaptureCheckpointError::Snapshot { error, state }),
            }
        }
        .await;
        let cleanup = operation.finish_turn(&fence).await;
        if let (Ok((state, snapshot)), Err(error)) = (&result, cleanup) {
            return Err(QuiescentCheckpointError::Capture(
                CaptureCheckpointError::Snapshot {
                    error: ProviderControlError::ProviderFailure {
                        provider: snapshot.provider.clone(),
                        message: error.to_string(),
                        details: json!({"snapshot_id": snapshot.snapshot_id}),
                    },
                    state: state.clone(),
                },
            ));
        }
        result.map_err(QuiescentCheckpointError::Capture)
    }

    pub(super) async fn load(
        &self,
        state_id: &str,
        branch: &str,
        inherit: bool,
    ) -> Result<(), MutationFailure> {
        let _snapshot = self.0.snapshots.restoring(state_id).await;
        let state = self.state(state_id)?;
        self.restore_manifest(state.manifest, branch, inherit).await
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
        self.0
            .runtime
            .validate_llm_config(self.0.llm.as_ref())
            .map_err(runtime_failure)?;
        let mut workspace = manifest.workspace;
        workspace.workspace_id = branch.into();
        workspace.metadata = Value::Null;
        let mut request = self.branch_start(branch, workspace.clone());
        request.state = history;
        let options = self.provider_options(&workspace.root, &json!({}))?;
        let _branch = self.branch_lock(branch).lock_owned().await;
        self.record_provision(branch, ProvisionKind::Load, false)?;
        match execution::restore_instance(
            self.0.runtime.as_ref(),
            &self.0.manager,
            self.backend_id(),
            self.0.owner.clone(),
            manifest.snapshot_id,
            options,
            request,
        )
        .await
        {
            Ok(()) => self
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
            Err(RestoreInstanceError::Runtime(e)) => {
                let confirmed = self.stop_branch(branch).await.is_ok();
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
                },
            )?;
        }
        Ok(())
    }

    pub(super) async fn stop_branch(&self, branch: &str) -> BackendResult<()> {
        match self.0.runtime.stop(branch).await {
            Ok(()) | Err(RuntimeError::NotFound { .. }) => {}
            Err(e) if !matches!(self.0.runtime.check_alive(branch).await, Ok(false)) => {
                return Err(runtime_failure(e))
            }
            Err(_) => {}
        }
        let known = self
            .0
            .manager
            .recorded_instance(branch)
            .await
            .map_err(internal)?;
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
            self.0
                .manager
                .destroy_by_runtime_id(branch)
                .await
                .map_err(internal)?;
            self.0
                .manager
                .confirm_instance_absent(branch)
                .await
                .map_err(internal)?;
        } else if let Some(mut intent) = self.0.store.get::<ProvisionIntent>("provision", branch)? {
            if let Some(instance_id) = &intent.resolved_instance {
                self.0
                    .manager
                    .reclaim_provisioned_instance(self.backend_id(), instance_id.clone())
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
                let instance = self.pending_provision(branch, intent.kind).await?;
                if let Some(instance) = instance {
                    let owner = match self.0.environment {
                        Environment::E2b => {
                            &instance.metadata["platform_metadata"]["xgovernor_owner_ref"]
                        }
                        Environment::Docker | Environment::Worktree(_) => {
                            &instance.metadata["owner_ref"]
                        }
                    };
                    if owner.as_str() != Some(&self.0.owner)
                        || instance.backend_id != self.backend_id()
                    {
                        return Err(error(
                            ErrorCode::CapabilityDenied,
                            "provider identity does not match run ownership",
                        ));
                    }
                    intent.resolved_instance = Some(instance.instance_id.clone());
                    self.0.store.put("provision", branch, &intent)?;
                    self.0
                        .manager
                        .reclaim_provisioned_instance(self.backend_id(), instance.instance_id)
                        .await
                        .map_err(internal)?;
                } else if !matches!(self.0.environment, Environment::Worktree(_))
                    && !absence_confirmed(absence_start, &mut intent.absent_since_ms)
                {
                    // Worktree inventory and provisioning hold the same
                    // provider lock. Engine/API operations can outlive a call.
                    self.0.store.put("provision", branch, &intent)?;
                    return Err(awaiting_provision_absence());
                }
            }
            self.0
                .manager
                .confirm_instance_absent(branch)
                .await
                .map_err(internal)?;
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

    pub(super) async fn reconcile_provisions(&self) -> BackendResult<()> {
        let mut first = None;
        for (branch, _) in self.0.store.list::<ProvisionIntent>("provision")? {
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

    pub(super) async fn reconcile_capture_intents(&self) -> BackendResult<()> {
        for (id, candidate) in self.0.store.list::<CaptureIntent>("capture")? {
            let Ok(_branch) = self.branch_lock(&candidate.source).try_lock_owned() else {
                continue;
            };
            let Some(mut intent) = self.0.store.get::<CaptureIntent>("capture", &id)? else {
                continue;
            };
            if self.0.store.get::<StateRecord>("state", &id)?.is_some() {
                self.0.store.remove("capture", &id)?;
                continue;
            }
            if let Some(state) = &intent.state {
                let ids = match &intent.snapshot {
                    Some(id) => vec![id.clone()],
                    None => self
                        .0
                        .manager
                        .pending_checkpoint_snapshots(self.backend_id(), &id)
                        .await
                        .map_err(internal)?,
                };
                if ids.is_empty()
                    && !absence_confirmed(intent.started_ms, &mut intent.absent_since_ms)
                {
                    self.0.store.put("capture", &id, &intent)?;
                    continue;
                }
                for id in ids {
                    self.0
                        .manager
                        .delete_snapshot(self.backend_id(), id)
                        .await
                        .map_err(internal)?;
                }
                self.0
                    .runtime
                    .delete_checkpoint_state(state)
                    .await
                    .map_err(runtime_failure)?;
            }
            self.0.store.remove("capture", &id)?;
        }
        Ok(())
    }

    pub(super) async fn expire_snapshots(&self) -> BackendResult<()> {
        for (id, state) in self.0.store.list::<StateRecord>("state")? {
            if chrono::DateTime::parse_from_rfc3339(&state.expires_at).map_err(internal)?
                <= chrono::Utc::now()
            {
                self.delete_snapshot(&id).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn delete_snapshot(&self, state_id: &str) -> BackendResult<()> {
        let _snapshot = self.0.snapshots.deleting(state_id).await;
        if let Some(state) = self.0.store.get::<StateRecord>("state", state_id)? {
            self.0.store.put("retiring_snapshot", state_id, &true)?;
            match self
                .0
                .manager
                .delete_snapshot(
                    state.manifest.backend_id.clone(),
                    state.manifest.snapshot_id.clone(),
                )
                .await
            {
                Ok(()) | Err(ProviderControlError::NotFound { .. }) => {}
                Err(e) => return Err(internal(e)),
            }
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
mod tests {
    use super::*;
    use platform_agent_opencode::OpenCodeRuntime;
    use platform_sandbox::{
        e2b::E2bProvider, quota::InstanceManagerConfig, SqliteProviderInstanceLedger,
    };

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
        let state_id = "checkpoint-root";
        let responder = {
            let finished = finished.clone();
            let deleted = provider_snapshot_deleted.clone();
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
                        ("200 OK", json!([{"snapshotID":"snapshot-live","names":[format!("team/{alias}:default")]}]).to_string())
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
                timeout_ms: 1000,
            },
            BTreeSet::new(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )
        .unwrap();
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
                    },
                )?;
                backend.heartbeat().await?;
                let expires_at = (chrono::Utc::now() + chrono::Duration::hours(24)).to_rfc3339();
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
        finished.store(true, Ordering::Release);
        responder.join().unwrap();
        assert_eq!(published.unwrap().state_id, state_id);
        assert!(
            !provider_snapshot_deleted.load(Ordering::Acquire),
            "heartbeat deleted the provider snapshot before root publication"
        );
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
                timeout_ms: 1000,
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
