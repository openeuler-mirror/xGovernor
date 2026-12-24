mod admission;
mod checkpoint;
mod instance;
mod tool_permission;
pub use tool_permission::{
    PermissionBroker, PermissionQuery, ToolPolicyContext, PERMISSION_BROKER,
};
mod turn;

pub use admission::*;
pub use checkpoint::*;
pub use instance::*;
pub use platform_sandbox::{
    execution::OperationExecutionExt, policy::for_backend as provider_policy, process_group,
};
pub use turn::*;

use platform_contracts_operation::OperationContext;
use platform_sandbox::execution::OPERATION_CONTEXT;
use std::future::Future;

/// Run a tool operation with its originating turn and operation identifiers.
pub async fn with_operation_context<F: Future>(context: OperationContext, future: F) -> F::Output {
    OPERATION_CONTEXT.scope(context, future).await
}

pub async fn with_timeout<F: Future>(
    limit: Option<std::time::Duration>,
    future: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, future).await,
        None => Ok(future.await),
    }
}

pub async fn with_deadline<F: Future>(
    deadline: Option<std::time::Instant>,
    future: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), future).await,
        None => Ok(future.await),
    }
}
