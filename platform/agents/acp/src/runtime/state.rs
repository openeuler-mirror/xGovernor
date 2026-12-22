use super::{unavailable, AcpCommand};
use crate::{
    schema::{LoadSessionRequest, NewSessionResponse, SessionConfigOption, SessionId},
    Client,
};
use platform_agent_support::{
    process::{run_probe, ControlledChild, ProcessGroup},
    redact::read_stderr,
};
use platform_contracts_agent::RuntimeError;
use serde_json::{json, Value};
use std::{
    io::Write,
    path::Path,
    process::{ExitStatus, Stdio},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

pub enum AcpStateTransfer {
    Extension {
        export: &'static str,
        import: &'static str,
    },
    Standalone,
}

pub(super) enum Restore {
    Extension { method: &'static str, state: Value },
    Standalone(SessionId),
}

impl Restore {
    pub async fn prepare(
        transfer: AcpStateTransfer,
        launch: &AcpCommand,
        cwd: &Path,
        state: &Value,
    ) -> Result<Self, RuntimeError> {
        match transfer {
            AcpStateTransfer::Extension { import, .. } => Ok(Self::Extension {
                method: import,
                state: state.clone(),
            }),
            AcpStateTransfer::Standalone => {
                let mut file = tempfile::NamedTempFile::new().map_err(unavailable)?;
                file.write_all(state.as_str().ok_or_else(invalid_state)?.as_bytes())
                    .map_err(unavailable)?;
                let mut command = launch();
                let text = standalone(command.arg("import").arg(file.path()).arg(cwd)).await?;
                let id = text.trim();
                if id.is_empty() {
                    return Err(invalid_state());
                }
                Ok(Self::Standalone(SessionId::new(id.to_owned())))
            }
        }
    }

    pub async fn load(
        self,
        client: &mut Client,
        cwd: &Path,
    ) -> Result<(SessionId, Vec<SessionConfigOption>), RuntimeError> {
        match self {
            Self::Extension { method, state } => {
                let result = client
                    .extension(method, json!({"cwd":cwd,"state":state,"mcpServers":[]}))
                    .await
                    .map_err(unavailable)?;
                let response: NewSessionResponse =
                    serde_json::from_value(result).map_err(unavailable)?;
                Ok((
                    response.session_id,
                    response.config_options.unwrap_or_default(),
                ))
            }
            Self::Standalone(id) => {
                let response = client
                    .load_session(LoadSessionRequest::new(id.clone(), cwd), |_| {})
                    .await
                    .map_err(unavailable)?;
                Ok((id, response.config_options.unwrap_or_default()))
            }
        }
    }
}

impl AcpStateTransfer {
    pub(super) async fn export(
        self,
        launch: &AcpCommand,
        client: &mut Client,
        id: &SessionId,
    ) -> Result<Value, RuntimeError> {
        match self {
            Self::Extension { export, .. } => {
                let mut result = client
                    .extension(export, json!({"sessionId":id}))
                    .await
                    .map_err(export_error)?;
                result
                    .as_object_mut()
                    .and_then(|reply| reply.remove("state"))
                    .ok_or_else(invalid_state)
            }
            Self::Standalone => {
                let mut command = launch();
                standalone(command.args(["export", id.0.as_ref()]))
                    .await
                    .map(Value::String)
            }
        }
    }
}

fn export_error(error: crate::Error) -> RuntimeError {
    match error {
        // A matching RPC error settles the export before any provider snapshot.
        // Keep the code, but don't persist diagnostics that may echo session data.
        crate::Error::Rpc { error, .. } => RuntimeError::InvalidRequest {
            code: "acp_export_rejected".into(),
            message: format!("ACP state export rejected (RPC {})", i32::from(error.code)),
        },
        other => unavailable(other),
    }
}

/// Fallback for standalone commands whose caller supplies no startup deadline.
pub const STANDALONE_TIMEOUT: Duration = Duration::from_secs(120);

/// Drain pipes concurrently and confirm group cleanup before exposing the result.
/// The caller must redact any diagnostics before reporting them.
pub async fn run_standalone(
    command: &mut Command,
    input: Option<&[u8]>,
    deadline: Instant,
) -> Result<(ExitStatus, Vec<u8>, String), RuntimeError> {
    let timed_out = || RuntimeError::DeadlineExceeded {
        message: "ACP standalone command timed out".into(),
    };
    if deadline <= Instant::now() {
        return Err(timed_out());
    }
    let stdin = input.map_or_else(Stdio::null, |_| Stdio::piped());
    command
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = ControlledChild::spawn(command, ProcessGroup::Own).map_err(unavailable)?;
    let mut output = Vec::new();
    let mut stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let stdin = child.stdin.take();
    let (status, _, _, diagnostic) = run_probe(
        &mut child,
        deadline,
        async |child| {
            tokio::try_join!(
                child.wait(),
                async {
                    if let (Some(mut pipe), Some(bytes)) = (stdin, input) {
                        pipe.write_all(bytes).await?;
                    }
                    Ok(())
                },
                stdout.read_to_end(&mut output),
                read_stderr(stderr, &[]),
            )
        },
        ControlledChild::reap_probe,
    )
    .await?
    .map_err(|_| timed_out())?
    .map_err(unavailable)?;
    Ok((status, output, diagnostic))
}

async fn standalone(command: &mut Command) -> Result<String, RuntimeError> {
    let (status, output, _) =
        run_standalone(command, None, Instant::now() + STANDALONE_TIMEOUT).await?;
    if !status.success() {
        return Err(unavailable("ACP standalone state transfer failed"));
    }
    String::from_utf8(output).map_err(unavailable)
}

pub(super) fn invalid_state() -> RuntimeError {
    RuntimeError::StateCorrupt {
        message: "invalid native ACP state".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_export_reply_is_not_a_rejection() {
        let error = crate::Error::Connection {
            reason: "unexpected EOF",
            stderr: String::new(),
            cleanup_confirmed: true,
        };
        assert!(matches!(
            export_error(error),
            RuntimeError::WorkerUnavailable { .. }
        ));
    }
}
