mod admission;
mod checkpoint;
mod environment;
mod instance;
pub mod lease;
pub mod maintenance;
mod turn;
pub mod turn_cancellation;
mod turn_timing;

pub use admission::*;
pub use checkpoint::*;
pub use environment::*;
pub use instance::*;
pub use platform_sandbox::{execution::OperationExecutionExt, process_group};
pub use turn::*;

use platform_contracts_operation::OperationContext;
use platform_sandbox::execution::OPERATION_CONTEXT;
use std::future::Future;

/// Run a tool operation with its originating turn and operation identifiers.
pub async fn with_operation_context<F: Future>(context: OperationContext, future: F) -> F::Output {
    OPERATION_CONTEXT.scope(context, future).await
}

/// Return the turn and operation identifiers bound to the current task.
pub fn operation_context() -> Option<OperationContext> {
    OPERATION_CONTEXT.try_with(Clone::clone).ok()
}
