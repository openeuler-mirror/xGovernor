use std::fmt;

/// Error building a local operation backend before it is ready to serve
/// requests (invalid config, unsupported isolation on this OS, missing
/// directories, etc).
#[derive(Debug, Clone)]
pub enum LocalBuildError {
    InvalidConfig { message: String },
    Unsupported { message: String },
}

impl fmt::Display for LocalBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig { message } => {
                write!(f, "invalid local backend config: {message}")
            }
            Self::Unsupported { message } => {
                write!(f, "unsupported local backend config: {message}")
            }
        }
    }
}

impl std::error::Error for LocalBuildError {}
