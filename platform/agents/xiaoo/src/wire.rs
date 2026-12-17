use crate::{unavailable, ExecutableIdentity, RuntimeError, XiaooRuntime};
use platform_agent_acp::{Error, Wire as Transport};
use serde_json::{json, Value};
use std::{
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
const BUILD: &str = "org.openeuler.xiaoo/build";
pub const PROFILE: &str = "org.openeuler.xiaoo/acp";
pub const USAGE: &str = "org.openeuler.xiaoo/usage";
pub const FORMAT: &str = "xiaoo-acp-conversation";
pub const EXPORT: &str = "_org.openeuler.xiaoo/session/export";
pub const IMPORT: &str = "_org.openeuler.xiaoo/session/import";
pub(super) const INCOMPATIBLE: &str = "The installed xiaoO version is not supported by xg-go.";
const RPC_DEADLINE: Duration = Duration::from_secs(15);

pub struct Wire {
    pub(super) transport: Transport,
    pub(super) turn_tool_policy: bool,
    pub(super) close_session: bool,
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
        Ok(Self {
            transport,
            turn_tool_policy: false,
            close_session: false,
        })
    }

    pub(super) async fn initialize(
        &mut self,
        coding: bool,
        interactive: bool,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let mut capabilities = match coding {
            true => json!({"terminal":true,"fs":{"readTextFile":true,"writeTextFile":true}}),
            false => json!({}),
        };
        if interactive {
            capabilities["elicitation"] = json!({"form":{}});
        }
        let init = self
            .exchange(
                "initialize",
                json!({
                    "protocolVersion":1, "clientCapabilities": capabilities,
                }),
                None,
            )
            .await?;
        check_initialize(&init, coding)?;
        let caps = &init["agentCapabilities"];
        self.turn_tool_policy = caps["_meta"][PROFILE]["turnToolPolicy"] == true;
        self.close_session = caps["sessionCapabilities"]["close"].is_object();
        Ok(ExecutableIdentity {
            version: String::new(),
            build_commit: None,
        })
    }

    pub fn alive(&mut self) -> bool {
        self.transport.alive()
    }

    pub(super) async fn finish_probe(&mut self, deadline: Instant) -> Result<(), RuntimeError> {
        self.transport.process().reap_probe(deadline).await
    }

    pub async fn terminate(&mut self) {
        self.transport.terminate().await;
    }

    pub async fn select(
        &mut self,
        session: &str,
        id: &str,
        value: &str,
    ) -> Result<(), RuntimeError> {
        let result = self
            .exchange(
                "session/set_config_option",
                json!({
                    "sessionId":session, "configId":id, "value":value,
                }),
                None,
            )
            .await?;
        if !result["configOptions"].as_array().is_some_and(|options| {
            options
                .iter()
                .any(|option| option["id"] == id && option["currentValue"] == value)
        }) {
            return Err(unsupported_installation("interactive form selection"));
        }
        Ok(())
    }

    pub async fn exchange(
        &mut self,
        method: &str,
        params: Value,
        poisoned: Option<&AtomicBool>,
    ) -> Result<Value, RuntimeError> {
        let error = match self.transport.exchange(method, params).await {
            Ok(result) => return Ok(result),
            Err(Error::Rpc { error, .. }) => error,
            Err(error) => {
                if matches!(error, Error::Connection { .. } | Error::Timeout { .. }) {
                    if let Some(poisoned) = poisoned {
                        poisoned.store(true, Ordering::Release);
                    }
                }
                return Err(transport_error(error));
            }
        };
        if matches!(method, "session/new" | IMPORT)
            && i32::from(error.code) == -32000
            && matches!(
                error.message.as_str(),
                "user model config not found"
                    | "cannot load user model config"
                    | "user model is not configured"
                    | "cannot load user model credentials"
                    | "invalid user model config"
                    | "model API credential unavailable"
            )
        {
            return Err(unavailable(
                "xiaoO has no usable model. Configure it in xiaoO.",
            ));
        }
        if method == IMPORT && error.message == "unknown saved model profile" {
            return Err(crate::state_error("unknown saved model profile"));
        }
        if i32::from(error.code) == -32601
            && matches!(
                method,
                "initialize" | "session/new" | "session/set_config_option" | IMPORT | EXPORT
            )
        {
            return Err(unsupported_installation(method));
        }
        Err(unavailable("ACP request failed"))
    }
}

pub(super) fn transport_error(error: Error) -> RuntimeError {
    match error {
        Error::Protocol(message)
        | Error::Connection {
            reason: message, ..
        } => unavailable(message),
        Error::Timeout { .. } => unavailable("ACP request timed out"),
        _ => unavailable("ACP request failed"),
    }
}

pub(super) fn unsupported_installation(missing: &str) -> RuntimeError {
    log_diagnostic(format_args!("Missing required ACP capability: {missing}"));
    unavailable(INCOMPATIBLE)
}

fn check_initialize(init: &Value, coding: bool) -> Result<(), RuntimeError> {
    let version = init["agentInfo"]["version"].as_str();
    let commit = init["_meta"][BUILD]["commit"].as_str();
    if version.is_some() || commit.is_some() {
        log_diagnostic(format_args!(
            "ACP agent version: {version:?}, build: {commit:?}"
        ));
    }
    if init["protocolVersion"] != 1 {
        return Err(unsupported_installation("protocolVersion=1"));
    }
    let profile = &init["agentCapabilities"]["_meta"][PROFILE];
    let mode = if coding {
        "controlled-coding"
    } else {
        "controlled-text"
    };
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

fn log_diagnostic(message: std::fmt::Arguments<'_>) {
    let directory = std::env::var_os("XGOVERNOR_DATA_DIR")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".xgovernor")));
    if let Some(directory) = directory {
        let result = std::fs::create_dir_all(&directory).and_then(|()| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(directory.join("xiaoo-acp.log"))
        });
        if let Ok(mut file) = result {
            let _ = file.write_all(format!("{message}\n").as_bytes());
        }
    }
}

pub(super) fn session_id(response: &Value) -> Result<String, RuntimeError> {
    response["sessionId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| unavailable("ACP response omitted session identity"))
}
