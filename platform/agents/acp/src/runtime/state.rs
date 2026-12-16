use super::{unavailable, AcpAgent};
use crate::{
    schema::{LoadSessionRequest, SessionId},
    Client,
};
use platform_contracts_agent::RuntimeError;
use serde_json::{json, Value};
use std::{io::Write, path::Path};
use tokio::process::Command;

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
        agent: &impl AcpAgent,
        cwd: &Path,
        instance: &str,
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
                let mut command = agent.command(cwd, instance)?;
                let text = standalone(command.arg("import").arg(file.path()).arg(cwd)).await?;
                let id = text.trim();
                if id.is_empty() {
                    return Err(invalid_state());
                }
                Ok(Self::Standalone(SessionId::new(id.to_owned())))
            }
        }
    }

    pub async fn load(self, client: &mut Client, cwd: &Path) -> Result<SessionId, RuntimeError> {
        match self {
            Self::Extension { method, state } => {
                let result = client
                    .extension(method, json!({"cwd":cwd,"state":state,"mcpServers":[]}))
                    .await
                    .map_err(unavailable)?;
                serde_json::from_value(result["sessionId"].clone()).map_err(unavailable)
            }
            Self::Standalone(id) => {
                client
                    .load_session(LoadSessionRequest::new(id.clone(), cwd), |_| {})
                    .await
                    .map_err(unavailable)?;
                Ok(id)
            }
        }
    }
}

impl AcpStateTransfer {
    pub(super) async fn export(
        self,
        agent: &impl AcpAgent,
        client: &mut Client,
        cwd: &Path,
        instance: &str,
        id: &SessionId,
    ) -> Result<Value, RuntimeError> {
        match self {
            Self::Extension { export, .. } => {
                let mut result = client
                    .extension(export, json!({"sessionId":id}))
                    .await
                    .map_err(unavailable)?;
                result
                    .as_object_mut()
                    .and_then(|reply| reply.remove("state"))
                    .ok_or_else(invalid_state)
            }
            Self::Standalone => {
                let mut command = agent.command(cwd, instance)?;
                standalone(command.args(["export", id.0.as_ref()]))
                    .await
                    .map(Value::String)
            }
        }
    }
}

async fn standalone(command: &mut Command) -> Result<String, RuntimeError> {
    let output = command
        .kill_on_drop(true)
        .output()
        .await
        .map_err(unavailable)?;
    if !output.status.success() {
        return Err(unavailable("ACP standalone state transfer failed"));
    }
    String::from_utf8(output.stdout).map_err(unavailable)
}

fn invalid_state() -> RuntimeError {
    RuntimeError::StateCorrupt {
        message: "invalid native ACP state".into(),
    }
}
