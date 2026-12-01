use crate::{invalid, unavailable, Credentials, ExecutableIdentity, RuntimeError, XiaooRuntime};
use platform_agent_support::process::{isolated_command, ControlledChild, ProcessGroup};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    path::Path,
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
const RPC_DEADLINE: Duration = Duration::from_secs(15);

pub struct Wire {
    child: ControlledChild,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    partial: Vec<u8>,
    incoming: VecDeque<Value>,
    next_id: u64,
}

impl Wire {
    pub(super) async fn launch(
        runtime: &XiaooRuntime,
        root: &Path,
        credentials: &Credentials,
        coding: bool,
        interactive: bool,
    ) -> Result<Self, RuntimeError> {
        let mut wire = Self::spawn(runtime, root, credentials).await?;
        let identity = wire.initialize(coding, interactive).await?;
        verify_executable_identity(&identity)?;
        Ok(wire)
    }

    pub(super) async fn spawn(
        runtime: &XiaooRuntime,
        root: &Path,
        credentials: &Credentials,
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
        let mut command = isolated_command(executable, root, "/usr/bin:/bin");
        command
            .arg("acp")
            .arg("--config")
            .arg(root.join("acp.toml"))
            .env("HOME", root)
            .env("XDG_CONFIG_HOME", root)
            .envs(credentials)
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
        check_initialize(&init, coding, interactive)
    }

    pub async fn probe(&mut self) -> Result<(), RuntimeError> {
        let session = session_id(
            &self
                .exchange("session/new", json!({"cwd":"/workspace","mcpServers":[]}))
                .await?,
        )?;
        let id = self
            .request(
                "session/prompt",
                json!({
                    "sessionId":session, "prompt":[{"type":"text","text":"Reply with OK."}],
                }),
            )
            .await?;
        loop {
            let message = self.read().await?;
            if message["id"] == id
                && message.get("error").is_none()
                && matches!(
                    message["result"]["stopReason"].as_str(),
                    Some("end_turn" | "max_tokens")
                )
            {
                return Ok(());
            }
            if message["method"] != "session/update"
                || message.get("id").is_some()
                || message["params"]["sessionId"] != session
            {
                return Err(invalid("xiaoO model probe did not report a successful prompt").into());
            }
        }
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
            return Err(unavailable(
                "ACP did not confirm the selected session option",
            ));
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
            response
                .get("result")
                .cloned()
                .ok_or_else(|| unavailable("ACP request failed"))
        })
        .await
        .map_err(|_| unavailable("ACP request timed out"))?
    }
}

pub(super) fn verify_executable_identity(
    identity: &ExecutableIdentity,
) -> Result<(), RuntimeError> {
    if identity.version != crate::SUPPORTED_VERSION {
        return Err(invalid("unsupported xiaoO ACP identity, version or ACP protocol").into());
    }
    if identity.build_commit.as_deref() != Some(crate::SUPPORTED_BUILD_COMMIT) {
        return Err(invalid("unsupported xiaoO ACP preview build").into());
    }
    Ok(())
}

fn check_initialize(
    init: &Value,
    coding: bool,
    interactive: bool,
) -> Result<ExecutableIdentity, RuntimeError> {
    if init["protocolVersion"] != 1 || init["agentInfo"]["name"] != "xiaoo" {
        return Err(invalid("unsupported xiaoO ACP identity, version or ACP protocol").into());
    }
    let version = init["agentInfo"]["version"]
        .as_str()
        .filter(|version| !version.is_empty())
        .ok_or_else(|| invalid("xiaoO ACP omitted its release version"))?;
    let build_commit = init["_meta"][BUILD]["commit"].as_str().map(str::to_owned);
    let caps = &init["agentCapabilities"];
    let profile = &caps["_meta"][PROFILE];
    if profile["version"] != 1
        || profile["mode"]
            != if coding {
                "controlled-coding"
            } else {
                "controlled-text"
            }
        || profile["turnToolPolicy"] != true
        || (interactive && profile["elicitationForm"] != true)
        || caps["loadSession"] != true
        || profile["state"]["format"] != FORMAT
        || profile["state"]["version"] != 1
        || !profile["state"]["readVersions"]
            .as_array()
            .is_some_and(|v| v.contains(&json!(1)))
    {
        return Err(
            invalid("xiaoo acp did not negotiate controlled profile and portable state").into(),
        );
    }
    Ok(ExecutableIdentity {
        version: version.into(),
        build_commit,
    })
}

pub(super) fn session_id(response: &Value) -> Result<String, RuntimeError> {
    response["sessionId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| unavailable("ACP response omitted session identity"))
}
