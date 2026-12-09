use crate::{unavailable, ExecutableIdentity, RuntimeError, XiaooRuntime};
use platform_agent_support::process::{ControlledChild, ProcessGroup};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout},
    time::timeout,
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
    child: ControlledChild,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    partial: Vec<u8>,
    incoming: VecDeque<Value>,
    next_id: u64,
    pub(super) turn_tool_policy: bool,
    pub(super) close_session: bool,
}

impl Wire {
    pub(super) async fn spawn(
        runtime: &XiaooRuntime,
        root: &Path,
    ) -> Result<Self, RuntimeError> {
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
        let mut command = tokio::process::Command::new(executable);
        if let Some(path) = std::env::var_os("XIAOO_CONFIG").map(PathBuf::from) {
            let path = std::path::absolute(path)
                .map_err(|_| unavailable("cannot resolve XIAOO_CONFIG"))?;
            command.env("XIAOO_CONFIG", path);
        }
        command
            .arg("acp")
            .arg("--config")
            .arg(root.join("acp.toml"))
            .current_dir(root)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = ControlledChild::spawn(&mut command, ProcessGroup::Own)
            .map_err(|_| unavailable("could not start xiaoo acp"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| unavailable("missing ACP stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| unavailable("missing ACP stdout"))?;
        Ok(Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            partial: Vec::new(),
            incoming: VecDeque::new(),
            next_id: 0,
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
        matches!(self.child.try_wait(), Ok(None))
    }

    pub(super) async fn finish_probe(&mut self, deadline: Instant) -> Result<(), RuntimeError> {
        self.child.reap_probe(deadline).await
    }

    pub async fn terminate(&mut self) {
        self.child.terminate().await;
    }

    pub async fn write(&mut self, message: &Value) -> Result<(), RuntimeError> {
        let mut line =
            serde_json::to_vec(message).map_err(|_| unavailable("could not encode ACP message"))?;
        line.push(b'\n');
        let write = self.stdin.write_all(&line);
        tokio::pin!(write);
        loop {
            tokio::select! {
                biased;
                result = &mut write => return result.map_err(|_| unavailable("ACP write failed")),
                // A large callback can fill stdin while xiaoO is still writing
                // notifications. Advance both halves of the pipe.
                message = Self::read_message(&mut self.stdout, &mut self.partial) => {
                    self.incoming.push_back(message?);
                }
            }
        }
    }

    pub async fn read(&mut self) -> Result<Value, RuntimeError> {
        match self.incoming.pop_front() {
            Some(message) => Ok(message),
            None => Self::read_message(&mut self.stdout, &mut self.partial).await,
        }
    }

    async fn read_message(
        stdout: &mut BufReader<ChildStdout>,
        partial: &mut Vec<u8>,
    ) -> Result<Value, RuntimeError> {
        loop {
            let available = stdout
                .fill_buf()
                .await
                .map_err(|_| unavailable("ACP read failed"))?;
            if available.is_empty() {
                return Err(unavailable("ACP process closed stdout"));
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let length = newline.map_or(available.len(), |index| index + 1);
            partial.extend_from_slice(&available[..length]);
            stdout.consume(length);
            if newline.is_some() {
                let parsed: Value = serde_json::from_slice(partial)
                    .map_err(|_| unavailable("invalid ACP JSON-RPC frame"))?;
                partial.clear();
                if parsed["jsonrpc"] != "2.0" {
                    return Err(unavailable("unsupported ACP JSON-RPC envelope"));
                }
                return Ok(parsed);
            }
        }
    }

    pub async fn request(&mut self, method: &str, params: Value) -> Result<u64, RuntimeError> {
        self.next_id += 1;
        self.write(&json!({"jsonrpc":"2.0","id":self.next_id,"method":method,"params":params}))
            .await?;
        Ok(self.next_id)
    }

    pub async fn notify(&mut self, method: &str, params: Value) -> Result<(), RuntimeError> {
        self.write(&json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await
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

    pub async fn exchange(&mut self, method: &str, params: Value) -> Result<Value, RuntimeError> {
        timeout(RPC_DEADLINE, async {
            let id = self.request(method, params).await?;
            let response = self.read().await?;
            if response.get("method").is_some() || response["id"] != id {
                return Err(unavailable("unexpected ACP response"));
            }
            if let Some(result) = response.get("result") {
                return Ok(result.clone());
            }
            let error = &response["error"];
            if matches!(method, "session/new" | IMPORT)
                && error["code"] == -32000
                && matches!(
                    error["message"].as_str(),
                    Some(
                        "user model config not found"
                            | "cannot load user model config"
                            | "user model is not configured"
                            | "cannot load user model credentials"
                            | "invalid user model config"
                            | "model API credential unavailable"
                    )
                )
            {
                return Err(unavailable(
                    "xiaoO has no usable model. Configure it in xiaoO.",
                ));
            }
            if method == IMPORT && error["message"] == "unknown saved model profile" {
                return Err(crate::state_error("unknown saved model profile"));
            }
            if error["code"] == -32601
                && matches!(
                    method,
                    "initialize" | "session/new" | "session/set_config_option" | IMPORT | EXPORT
                )
            {
                return Err(unsupported_installation(method));
            }
            Err(unavailable("ACP request failed"))
        })
        .await
        .map_err(|_| unavailable("ACP request timed out"))?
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
