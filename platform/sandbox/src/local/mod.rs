//! Local operation backend shared with worktree.

mod backend;
mod error;
mod exec;
mod export;
mod factory;
mod filesystem;
mod path;
mod policy;
mod search;

pub use error::LocalBuildError;
pub use factory::{local_backend, local_backend_with_isolation};
#[cfg(unix)]
pub(crate) use {
    backend::{io_error_for_path, normalize_absolute_host_path, LocalOperationBackend},
    factory::build_local_backend,
};
