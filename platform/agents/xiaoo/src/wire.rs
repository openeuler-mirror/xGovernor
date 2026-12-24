use crate::{unavailable, ExecutableIdentity, RuntimeError, XiaooRuntime};
use platform_agent_acp::{Error, Wire as Transport};
use serde_json::{json, Value};
use std::{
    path::Path,
    time::{Duration, Instant},
};

const BUILD: &str = "org.openeuler.xiaoo/build";
const PROFILE: &str = "org.openeuler.xiaoo/acp";
pub const USAGE: &str = "org.openeuler.xiaoo/usage";
const FORMAT: &str = "xiaoo-acp-conversation";
pub const EXPORT: &str = "_org.openeuler.xiaoo/session/export";
pub const IMPORT: &str = "_org.openeuler.xiaoo/session/import";
const INCOMPATIBLE: &str = "The installed xiaoO version is not supported by xg-go.";
const RPC_DEADLINE: Duration = Duration::from_secs(15);

pub struct Wire {
    transport: Transport,
}

impl Wire {
    pub(super) async fn launcher(
        runtime: &XiaooRuntime,
    ) -> Result<impl Fn(&Path) -> tokio::process::Command + Send + Sync + 'static, RuntimeError>
    {
        let configured = &runtime.executable;
        let executable = if configured.components().count() == 1 && !configured.is_absolute() {
            platform_agent_support::process::launcher_executable(configured.as_os_str())
                .ok_or_else(|| unavailable("xiaoo was not found on the launcher PATH"))?
        } else {
            configured.clone()
        };
        let executable = tokio::fs::canonicalize(executable)
            .await
            .map_err(|_| unavailable("cannot resolve xiaoo executable"))?;
        let config = std::env::var_os("XIAOO_CONFIG")
            .map(std::path::absolute)
            .transpose()
            .map_err(|_| unavailable("cannot resolve XIAOO_CONFIG"))?;
        Ok(move |root: &Path| {
            let mut command = tokio::process::Command::new(&executable);
            if let Some(path) = &config {
                command.env("XIAOO_CONFIG", path);
            }
            command
                .args(["acp", "--config"])
                .arg(root.join("acp.toml"))
                .current_dir(root);
            command
        })
    }

    pub(super) async fn spawn(runtime: &XiaooRuntime, root: &Path) -> Result<Self, RuntimeError> {
        let mut command = Self::launcher(runtime).await?(root);
        let mut transport = Transport::spawn(&mut command, None)
            .map_err(|_| unavailable("could not start xiaoo acp"))?;
        transport.request_timeout = Some(RPC_DEADLINE);
        Ok(Self { transport })
    }

    pub(super) async fn initialize(&mut self) -> Result<ExecutableIdentity, RuntimeError> {
        let capabilities = json!({
            "terminal": true,
            "fs": {"readTextFile": true, "writeTextFile": true},
        });
        let init = self
            .transport
            .exchange(
                "initialize",
                json!({"protocolVersion": 1, "clientCapabilities": capabilities}),
            )
            .await
            .map_err(|error| match error {
                Error::Rpc { error, .. } if i32::from(error.code) == -32601 => {
                    unsupported_installation("initialize")
                }
                other => transport_error(other),
            })?;
        check_initialize(&init)?;
        Ok(ExecutableIdentity {
            version: String::new(),
            build_commit: None,
        })
    }

    pub(super) async fn finish_probe(&mut self, deadline: Instant) -> Result<(), RuntimeError> {
        self.transport.process().reap_probe(deadline).await
    }
}

fn transport_error(error: Error) -> RuntimeError {
    match error {
        Error::Protocol(message)
        | Error::Connection {
            reason: message, ..
        } => unavailable(message),
        Error::Timeout { .. } => unavailable("ACP request timed out"),
        _ => unavailable("ACP request failed"),
    }
}

fn unsupported_installation(missing: &str) -> RuntimeError {
    tracing::warn!(missing, "Missing required xiaoO ACP capability");
    unavailable(INCOMPATIBLE)
}

fn check_initialize(init: &Value) -> Result<(), RuntimeError> {
    let version = init["agentInfo"]["version"].as_str();
    let commit = init["_meta"][BUILD]["commit"].as_str();
    if version.is_some() || commit.is_some() {
        tracing::debug!(?version, ?commit, "xiaoO ACP agent");
    }
    if init["protocolVersion"] != 1 {
        return Err(unsupported_installation("protocolVersion=1"));
    }
    let profile = &init["agentCapabilities"]["_meta"][PROFILE];
    let mode = "controlled-coding";
    if profile["mode"] != mode {
        return Err(unsupported_installation(mode));
    }
    let state = &profile["state"];
    if state["format"] != FORMAT {
        return Err(unsupported_installation("portable state format"));
    }
    for key in ["readVersions", "writeVersions"] {
        if !state[key]
            .as_array()
            .is_some_and(|versions| versions.contains(&json!(1)))
        {
            return Err(unsupported_installation(key));
        }
    }
    Ok(())
}
