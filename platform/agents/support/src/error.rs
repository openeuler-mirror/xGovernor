use platform_contracts_agent::RuntimeError;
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
            RuntimeError::Internal { message } => Self::Internal { message },
        }
    }
}
