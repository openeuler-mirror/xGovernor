use crate::RuntimeHostError;
use platform_contracts_operation::{capability::exec::ExecRequest, OperationBackend};

pub use platform_execution::validate_git_workspace;

/// Prepare a workspace on behalf of the host, without an Agent tool context.
pub async fn materialize_git_workspace(
    backend: &dyn OperationBackend,
    source: &str,
    reference: Option<&str>,
    subdirectory: Option<&str>,
) -> Result<(), RuntimeHostError> {
    let url = validate_git_workspace(source, subdirectory)?;
    let mut args = vec!["clone".to_owned()];
    if let Some(reference) = reference {
        args.extend(["--branch".into(), reference.into()]);
    }
    args.extend([
        "--".into(),
        url.into(),
        backend.paths().workspace_root().0.clone(),
    ]);
    let failure = || RuntimeHostError::Unavailable {
        message: "Git workspace clone failed or timed out".into(),
    };
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "git".into(),
            args,
            timeout_ms: Some(120_000),
            ..Default::default()
        })
        .await
        .map_err(|_| failure())?;
    if result.exit_code != Some(0) || result.timed_out {
        return Err(failure());
    }
    Ok(())
}
