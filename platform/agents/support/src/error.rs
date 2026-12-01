use platform_contracts_agent::{ProtocolCode, RuntimeError};
use thiserror::Error;

// Keep the diagnostic text stable for worker failures that embed this error.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum RuntimeHostError {
    #[error("invalid request: {message}")]
    InvalidRequest { message: String },
    #[error("session not found: {runtime_id}")]
    NotFound { runtime_id: String },
    #[error("session conflict: {message}")]
    Conflict { message: String },
    #[error("unsupported runtime capability: {capability}")]
    UnsupportedCapability { capability: String },
    #[error("session unavailable: {message}")]
    Unavailable { message: String },
    #[error("deadline exceeded: {message}")]
    DeadlineExceeded { message: String },
    #[error("runtime protocol error ({code:?}): {message}")]
    Protocol { code: ProtocolCode, message: String },
    #[error("{code}: {message}")]
    OperationResultUnknown { code: String, message: String },
    #[error("internal session failure: {message}")]
    Internal { message: String },
}

impl From<RuntimeHostError> for RuntimeError {
    fn from(error: RuntimeHostError) -> Self {
        match error {
            RuntimeHostError::InvalidRequest { message } => Self::InvalidRequest {
                code: "invalid_request".into(),
                message,
            },
            RuntimeHostError::NotFound { runtime_id } => Self::NotFound { runtime_id },
            RuntimeHostError::Conflict { message } => Self::Conflict {
                code: "conflict".into(),
                message,
            },
            RuntimeHostError::UnsupportedCapability { capability } => {
                Self::UnsupportedCapability { capability }
            }
            RuntimeHostError::Unavailable { message } => Self::WorkerUnavailable {
                message,
                retryable: true,
            },
            RuntimeHostError::DeadlineExceeded { message } => Self::DeadlineExceeded { message },
            RuntimeHostError::Protocol { code, message } => Self::Protocol { code, message },
            RuntimeHostError::OperationResultUnknown { code, message } => {
                Self::OperationResultUnknown { code, message }
            }
            error @ RuntimeHostError::Internal { .. } => Self::Internal {
                message: error.to_string(),
            },
        }
    }
}

impl From<RuntimeError> for RuntimeHostError {
    fn from(error: RuntimeError) -> Self {
        match error {
            RuntimeError::InvalidRequest { message, .. }
            | RuntimeError::StateCorrupt { message } => Self::InvalidRequest { message },
            RuntimeError::NotFound { runtime_id } => Self::NotFound { runtime_id },
            RuntimeError::Conflict { message, .. } => Self::Conflict { message },
            RuntimeError::UnsupportedCapability { capability } => {
                Self::UnsupportedCapability { capability }
            }
            RuntimeError::WorkerUnavailable { message, .. } => Self::Unavailable { message },
            RuntimeError::DeadlineExceeded { message } => Self::DeadlineExceeded { message },
            RuntimeError::Protocol { code, message } => Self::Protocol { code, message },
            RuntimeError::OperationResultUnknown { code, message } => {
                Self::OperationResultUnknown { code, message }
            }
            RuntimeError::Internal { message } => Self::Internal { message },
        }
    }
}
