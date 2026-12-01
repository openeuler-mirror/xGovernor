use crate::RuntimeHostError;
use platform_contracts_operation::{capability::exec::ExecRequest, OperationBackend};
use platform_deployment::limits::git_clone_timeout_ms;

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
    let timeout_ms =
        git_clone_timeout_ms().map_err(|message| RuntimeHostError::Unavailable { message })?;
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "git".into(),
            args,
            timeout_ms,
            ..Default::default()
        })
        .await
        .map_err(|error| match error {
            platform_contracts_operation::OperationError::ExecutionInterrupted { .. } => {
                RuntimeHostError::Unavailable {
                    message: "Git workspace clone interrupted; command cleanup unconfirmed".into(),
                }
            }
            _ => failure(),
        })?;
    if result.exit_code != Some(0) || result.timed_out {
        return Err(failure());
    }
    Ok(())
}
