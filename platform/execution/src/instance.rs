use crate::{admit_instance, AdmissionProvider, AdmittedStart, InstanceAdmission};
use platform_contracts_agent::{
    AdmissionPurpose, AdmissionRequest, AgentDriver, AgentRuntime, ExecutionFailure,
    ExecutionFailureKind, RestoreMode, RuntimeCapabilities, RuntimeCapability, RuntimeError,
    RuntimeExecutionContext, RuntimeStartRequest,
};
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::{
    BackendId, ProviderCapabilities, ProviderCapability, ProviderControlError, ProviderSnapshotId,
};
use platform_sandbox::docker::{DockerNetworkMode, DockerProviderOptions};
use platform_sandbox::quota::{AcquiredInstance, InstanceManager};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Debug)]
pub enum StartInstanceError {
    Provider(ProviderControlError),
    Preflight(RuntimeError),
    Runtime { error: RuntimeError, released: bool },
}

pub struct StartupTarget {
    pub backend: BackendId,
    pub options: Value,
    pub source: Option<ProviderSnapshotId>,
    pub purpose: AdmissionPurpose,
    pub snapshot: bool,
    pub required: BTreeSet<RuntimeCapability>,
    deadline: Instant,
}

impl StartupTarget {
    pub fn new(
        backend: BackendId,
        options: Value,
        purpose: AdmissionPurpose,
        deadline: Instant,
    ) -> Self {
        Self {
            backend,
            options,
            purpose,
            source: None,
            snapshot: false,
            required: BTreeSet::new(),
            deadline,
        }
    }

    async fn admit<'a>(
        &self,
        driver: &'a dyn AgentDriver,
        request: &RuntimeStartRequest,
    ) -> Result<AdmittedStart<'a>, RuntimeError> {
        let restore_mode = match (self.source.is_some(), request.state.is_some()) {
            (true, true) => Some(RestoreMode::InheritHistory),
            (true, false) => Some(RestoreMode::FilesystemOnly),
            (false, true) => Some(RestoreMode::Resume),
            (false, false) => None,
        };
        let backend = self.backend.0.as_str();
        let mut capabilities = ProviderCapabilities::default();
        let snapshot = backend == "e2b" || self.snapshot;
        if snapshot {
            capabilities.lifecycle.insert(ProviderCapability::Snapshot);
        }
        if backend == "e2b" && platform_sandbox::e2b::network_isolated(&self.options) {
            capabilities
                .lifecycle
                .insert(ProviderCapability::NetworkIsolation);
        } else {
            capabilities.operation_plane.network = backend == "e2b";
        }
        // Short requests still leave time to launch after admission.
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        admit_instance(
            driver,
            InstanceAdmission {
                request: AdmissionRequest {
                    purpose: self.purpose,
                    restore_mode,
                    start: request,
                },
                required_capabilities: &self.required,
                binding: &request.binding,
                provider: AdmissionProvider {
                    backend: self.backend.clone(),
                    options: self.options.clone(),
                    capabilities,
                    supports_restore: snapshot,
                    supports_quiescence: snapshot,
                    supports_supervised_execution: matches!(backend, "e2b" | "docker" | "worktree"),
                },
                restore_source: self.source.clone(),
                expected_installation: None::<&platform_contracts_agent::ExecutableIdentity>,
                startup_reserve: (remaining / 4).min(Duration::from_secs(30)),
                deadline: self.deadline,
            },
        )
        .await
        .map_err(runtime_error)
    }
}

/// Admit before recording provider dispatch. The existing acquisition handle
/// is the only environment that can be released on startup failure.
pub async fn start_instance<E>(
    runtime: &dyn AgentRuntime,
    manager: &InstanceManager,
    owner: String,
    request: RuntimeStartRequest,
    target: StartupTarget,
    before_provider: impl AsyncFnOnce() -> Result<(), E>,
) -> Result<Result<(AcquiredInstance, Option<RuntimeCapabilities>), StartInstanceError>, E> {
    let driver = runtime.agent_driver();
    let admitted = match prepare_start(runtime, &driver, &target, &request).await {
        Ok(admitted) => admitted,
        Err(error) => return Ok(Err(StartInstanceError::Preflight(error))),
    };
    before_provider().await?;
    let id = request.runtime_id.clone();
    let acquired = match match target.source {
        Some(snapshot) => {
            manager
                .load_acquired_instance(id, target.backend, owner, snapshot, target.options)
                .await
        }
        None => {
            manager
                .start_acquired_instance(id, target.backend, owner, target.options)
                .await
        }
    } {
        Ok(acquired) => acquired,
        Err(error) => return Ok(Err(StartInstanceError::Provider(error))),
    };
    Ok(
        match bind_start(runtime, request, acquired.backend(), admitted).await {
            Ok(capabilities) => Ok((acquired, capabilities)),
            Err(error) => {
                let released = manager.stop_acquired(&acquired).await.is_ok();
                Err(StartInstanceError::Runtime { error, released })
            }
        },
    )
}

async fn prepare_start<'a>(
    runtime: &dyn AgentRuntime,
    driver: &'a Result<Box<dyn AgentDriver + '_>, RuntimeError>,
    target: &StartupTarget,
    request: &RuntimeStartRequest,
) -> Result<Option<AdmittedStart<'a>>, RuntimeError> {
    match driver {
        Ok(driver) => target.admit(driver.as_ref(), request).await.map(Some),
        Err(RuntimeError::UnsupportedCapability { capability })
            if capability == "instance_admission" =>
        {
            crate::verify_restore_request(
                runtime,
                &request.runtime_id,
                request.state.as_ref(),
                &request.binding,
            )
            .await?;
            Ok(None)
        }
        Err(error) => Err(error.clone()),
    }
}

async fn bind_start(
    runtime: &dyn AgentRuntime,
    request: RuntimeStartRequest,
    backend: Arc<dyn OperationBackend>,
    admitted: Option<AdmittedStart<'_>>,
) -> Result<Option<RuntimeCapabilities>, RuntimeError> {
    match admitted {
        Some(start) => start.start(backend).await.map(Some).map_err(runtime_error),
        None => runtime
            .start(
                request,
                RuntimeExecutionContext {
                    operation_backend: backend,
                },
            )
            .await
            .map(|()| None),
    }
}

/// Admit a cold continuation on an existing environment.
pub async fn start_runtime(
    runtime: &dyn AgentRuntime,
    request: RuntimeStartRequest,
    backend: Arc<dyn OperationBackend>,
    options: Value,
    deadline: Instant,
) -> Result<(), RuntimeError> {
    let target = StartupTarget::new(
        BackendId(backend.backend_id().into()),
        options,
        AdmissionPurpose::Restore,
        deadline,
    );
    let driver = runtime.agent_driver();
    let admitted = prepare_start(runtime, &driver, &target, &request).await?;
    bind_start(runtime, request, backend, admitted)
        .await
        .map(|_| ())
}

fn runtime_error(error: ExecutionFailure) -> RuntimeError {
    use ExecutionFailureKind::*;
    let ExecutionFailure {
        kind,
        code,
        message,
        retryable,
        ..
    } = error;
    match kind {
        DeadlineExceeded => RuntimeError::DeadlineExceeded { message },
        Busy | BindingConflict => RuntimeError::Conflict { code, message },
        StateCorrupt => RuntimeError::StateCorrupt { message },
        ResultUnknown => RuntimeError::OperationResultUnknown { code, message },
        WorkerUnavailable => RuntimeError::WorkerUnavailable { message, retryable },
        Unsupported => RuntimeError::UnsupportedCapability {
            capability: "unsupported_capability".into(),
        },
        _ => RuntimeError::InvalidRequest { code, message },
    }
}

/// The workspace and network facts used for Docker admission.
pub struct DockerWorkspace {
    pub root: String,
    pub network_isolated: bool,
}

pub fn docker_workspace(options: &Value) -> Result<DockerWorkspace, ProviderControlError> {
    let options = DockerProviderOptions::parse(options)?;
    Ok(DockerWorkspace {
        root: options.workspace_root().to_owned(),
        network_isolated: options.network_mode == DockerNetworkMode::None,
    })
}

pub enum LegacyStartInstanceError {
    Provider(ProviderControlError),
    Runtime { error: RuntimeError, released: bool },
}

/// Provision an environment for the caller-supplied owner and start the
/// runtime with the provisioned operation backend.
pub async fn start_instance_legacy(
    runtime: &dyn AgentRuntime,
    manager: &InstanceManager,
    backend_id: BackendId,
    owner_ref: String,
    provider_options: Value,
    request: RuntimeStartRequest,
) -> Result<AcquiredInstance, LegacyStartInstanceError> {
    let acquired = manager
        .start_acquired_instance(
            request.runtime_id.clone(),
            backend_id,
            owner_ref,
            provider_options,
        )
        .await
        .map_err(LegacyStartInstanceError::Provider)?;

    if let Err(error) = start_runtime_legacy(runtime, request, acquired.backend()).await {
        let released = manager.stop_acquired(&acquired).await.is_ok();
        return Err(LegacyStartInstanceError::Runtime { error, released });
    }
    Ok(acquired)
}

/// Start the runtime bound to an existing environment. The environment's
/// owner is responsible for recording and cleaning up a failed restore.
pub async fn start_runtime_legacy(
    runtime: &dyn AgentRuntime,
    request: RuntimeStartRequest,
    operation_backend: Arc<dyn OperationBackend>,
) -> Result<(), RuntimeError> {
    runtime
        .start(request, RuntimeExecutionContext { operation_backend })
        .await
}
