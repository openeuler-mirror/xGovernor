use crate::{invalid, unavailable, Credentials, RuntimeError, XiaooRuntime};
use serde_json::{json, Value};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};

const BUILD: &str = "org.openeuler.xiaoo/build";
pub const PROFILE: &str = "org.openeuler.xiaoo/acp";
pub const USAGE: &str = "org.openeuler.xiaoo/usage";
pub const FORMAT: &str = "xiaoo-acp-conversation";
pub const EXPORT: &str = "_org.openeuler.xiaoo/session/export";
pub const IMPORT: &str = "_org.openeuler.xiaoo/session/import";
const MAX_FRAME: usize = 4 * 1024 * 1024;
const RPC_DEADLINE: Duration = Duration::from_secs(15);

pub struct Wire {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    partial: Vec<u8>,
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
        let configured = &runtime.executable;
        let executable = if configured.components().count() == 1 && !configured.is_absolute() {
            use std::os::unix::fs::PermissionsExt;
            std::env::var_os("PATH")
                .into_iter()
                .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
                .filter(|dir| dir.is_absolute())
                .map(|dir| dir.join(configured))
                .find(|path| {
                    path.metadata()
                        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
                })
                .ok_or_else(|| unavailable("xiaoo was not found on the launcher PATH"))?
        } else {
            configured.clone()
        };
        let executable = executable
            .canonicalize()
            .map_err(|_| unavailable("cannot resolve xiaoo executable"))?;
        let mut child = Command::new(executable)
            .arg("acp")
            .arg("--config")
            .arg(root.join("acp.toml"))
            .current_dir(root)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", root)
            .env("XDG_CONFIG_HOME", root)
            .envs(credentials)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| unavailable("could not start xiaoo acp"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| unavailable("missing ACP stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| unavailable("missing ACP stdout"))?;
        let mut wire = Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            partial: Vec::new(),
            next_id: 0,
        };
        let mut capabilities = match coding {
            true => json!({"terminal":true,"fs":{"readTextFile":true,"writeTextFile":true}}),
            false => json!({}),
        };
        if interactive {
            capabilities["elicitation"] = json!({"form":{}});
        }
        let init = wire
            .exchange(
                "initialize",
                json!({
                    "protocolVersion":1, "clientCapabilities": capabilities,
                }),
            )
            .await?;
        check_initialize(&init, coding, interactive)?;
        Ok(wire)
    }

    pub async fn probe(&mut self) -> Result<(), RuntimeError> {
        timeout(RPC_DEADLINE, async {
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
            let mut text_seen = false;
            loop {
                let message = self.read().await?;
                if message["id"] == id && message["result"]["stopReason"] == "end_turn" && text_seen
                {
                    return Ok(());
                }
                if message["method"] != "session/update"
                    || message.get("id").is_some()
                    || message["params"]["sessionId"] != session
                {
                    return Err(invalid(
                        "xiaoO model preflight failed connectivity or authentication",
                    )
                    .into());
                }
                let update = &message["params"]["update"];
                text_seen |= update["sessionUpdate"] == "agent_message_chunk"
                    && update["content"]["text"]
                        .as_str()
                        .is_some_and(|text| !text.is_empty());
            }
        })
        .await
        .map_err(|_| unavailable("xiaoO model preflight timed out"))?
    }

    pub fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    pub async fn terminate(&mut self) {
        let _ = self.child.kill().await;
    }

    pub async fn write(&mut self, message: &Value) -> Result<(), RuntimeError> {
        let mut line =
            serde_json::to_vec(message).map_err(|_| unavailable("could not encode ACP message"))?;
        if line.len() > MAX_FRAME {
            return Err(invalid("ACP message exceeds transport limit").into());
        }
        line.push(b'\n');
        self.stdin
            .write_all(&line)
            .await
            .map_err(|_| unavailable("ACP write failed"))
    }

    pub async fn read(&mut self) -> Result<Value, RuntimeError> {
        loop {
            let available = self
                .stdout
                .fill_buf()
                .await
                .map_err(|_| unavailable("ACP read failed"))?;
            if available.is_empty() {
                return Err(unavailable("ACP process closed stdout"));
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let length = newline.map_or(available.len(), |index| index + 1);
            if self.partial.len() + length > MAX_FRAME {
                return Err(unavailable("ACP frame exceeds transport limit"));
            }
            self.partial.extend_from_slice(&available[..length]);
            self.stdout.consume(length);
            if newline.is_some() {
                let parsed: Value = serde_json::from_slice(&self.partial)
                    .map_err(|_| unavailable("invalid ACP JSON-RPC frame"))?;
                self.partial.clear();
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

fn check_initialize(init: &Value, coding: bool, interactive: bool) -> Result<(), RuntimeError> {
    if init["protocolVersion"] != 1
        || init["agentInfo"]["name"] != "xiaoo"
        || init["agentInfo"]["version"] != crate::SUPPORTED_VERSION
    {
        return Err(invalid("unsupported xiaoO ACP identity, version or ACP protocol").into());
    }
    let caps = &init["agentCapabilities"];
    if init["_meta"][BUILD]["commit"] != crate::SUPPORTED_BUILD_COMMIT {
        return Err(invalid("unsupported xiaoO ACP preview build").into());
    }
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
    Ok(())
}

pub(super) fn session_id(response: &Value) -> Result<String, RuntimeError> {
    response["sessionId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| unavailable("ACP response omitted session identity"))
}
