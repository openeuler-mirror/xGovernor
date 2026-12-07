pub mod bridge;
mod error;
pub mod git;
pub mod process;
pub mod redact;
pub mod tool_output;

pub use error::RuntimeHostError;

pub use platform_execution::{
    docker_workspace, model_probe_key, operation_context, process_group, validate_start_credential,
    with_operation_context, OperationExecutionExt,
};

pub use platform_execution::{
    e2b_network_isolation, ExecutionEnvironment, ExecutionEnvironmentNormalizer,
    ExecutionEnvironmentRequest, IsolationBoundary, IsolationFacts, NetworkIsolation,
    SandboxCapability, WorkspaceSource,
};

/// Preserve direct runtime callers during the driver migration.
pub async fn start_prepared_compat(
    driver: &dyn platform_contracts_agent::AgentDriver,
    runtime_id: &str,
    material: Box<dyn platform_contracts_agent::PreparedAgentStart>,
    context: platform_contracts_agent::RuntimeExecutionContext,
) -> Result<(), platform_contracts_agent::RuntimeError> {
    use platform_contracts_agent::{AgentNetworkPolicy, DriverExecutionContext, RuntimeError};
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let conflict = |error: platform_contracts_agent::ExecutionFailure| RuntimeError::Conflict {
        code: error.code,
        message: error.message,
    };
    let reservation = platform_execution::reserve_start(runtime_id, deadline)
        .await
        .map_err(conflict)?;
    driver
        .start(
            material,
            DriverExecutionContext {
                operation_backend: context.operation_backend,
                network_policy: AgentNetworkPolicy::Offline,
                startup_deadline: Some(deadline),
                generation: reservation.generation(),
                credential: reservation.credential().map_err(conflict)?,
            },
        )
        .await
}
