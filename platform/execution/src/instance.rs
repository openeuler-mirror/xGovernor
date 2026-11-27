use platform_contracts_agent::{
    AgentRuntime, RuntimeError, RuntimeExecutionContext, RuntimeStartRequest,
};
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::{BackendId, ProviderControlError};
use platform_sandbox::docker::{DockerNetworkMode, DockerProviderOptions};
use platform_sandbox::quota::InstanceManager;
use serde_json::Value;
use std::sync::Arc;

pub enum StartInstanceError {
    Provider(ProviderControlError),
    Runtime(RuntimeError),
}

/// Provision an environment for the caller-supplied owner and start the
/// runtime with the provisioned operation backend.
pub async fn start_instance(
    runtime: &dyn AgentRuntime,
    manager: &InstanceManager,
    backend_id: BackendId,
    owner_ref: String,
    provider_options: Value,
    request: RuntimeStartRequest,
) -> Result<(), StartInstanceError> {
    let runtime_id = request.runtime_id.clone();
    let backend = manager
        .start_instance(runtime_id.clone(), backend_id, owner_ref, provider_options)
        .await
        .map_err(StartInstanceError::Provider)?;

    if let Err(error) = start_runtime(runtime, request, backend).await {
        let _ = manager.stop_instance(&runtime_id).await;
        return Err(StartInstanceError::Runtime(error));
    }
    Ok(())
}

/// Start the runtime bound to an existing environment. The environment's
/// owner is responsible for recording and cleaning up a failed restore.
pub async fn start_runtime(
    runtime: &dyn AgentRuntime,
    request: RuntimeStartRequest,
    operation_backend: Arc<dyn OperationBackend>,
) -> Result<(), RuntimeError> {
    runtime
        .start(request, RuntimeExecutionContext { operation_backend })
        .await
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
