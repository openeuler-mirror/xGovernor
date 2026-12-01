mod admission;
mod checkpoint;
mod environment;
mod instance;
pub mod lease;
pub mod maintenance;
mod turn;
mod turn_backlog;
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

#[cfg(test)]
mod deadline_tests {
    use super::with_deadline;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn startup_deadline_only_stops_work_when_explicit() {
        let start = || tokio::time::sleep(Duration::from_millis(5));
        assert!(with_deadline(None, start()).await.is_ok());
        assert!(
            with_deadline(Some(Instant::now() - Duration::from_secs(1)), start())
                .await
                .is_err()
        );
    }
}
