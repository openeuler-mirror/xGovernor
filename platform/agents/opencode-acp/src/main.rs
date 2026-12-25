use anyhow::{anyhow, bail, Context, Result};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    env,
    ffi::{OsStr, OsString},
    io::BufRead,
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::Path,
    process::Stdio,
};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    process::Command,
    sync::{mpsc, oneshot},
};

const BRIDGE: &[u8] = include_bytes!("../plugin/bridge.js");

fn executable() -> OsString {
    env::var_os("OPENCODE_EXECUTABLE").unwrap_or_else(|| "opencode".into())
}

fn rule(action: &str, resource: &str, effect: &str) -> Value {
    json!({"action": action, "resource": resource, "effect": effect})
}

fn config(plugin: &Path) -> Value {
    json!({
        "update": "disable", "share": "disabled", "snapshots": false,
        "lsp": false, "formatter": false, "warming": false,
        "permissions": [
            rule("*", "*", "deny"),
            rule("read", "*", "ask"),
            rule("edit", "*", "ask"),
            rule("glob", "*", "ask"),
            rule("grep", "*", "ask"),
            rule("shell", "*", "ask"),
            rule("question", "*", "deny"),
        ],
        "policies": [
            rule("plugin.use", "*", "deny"),
            rule("plugin.use", &plugin.to_string_lossy(), "allow"),
            rule("mcp.use", "*", "deny"),
            rule("skill.use", "*", "deny"),
        ],
    })
}

async fn send(writer: &mut (impl AsyncWrite + Unpin), frame: &Value) -> Result<()> {
    let mut line = serde_json::to_vec(frame)?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await?;
    Ok(())
}

type PluginRequest = (Value, oneshot::Sender<Value>);

async fn plugin_request(
    stream: UnixStream,
    queue: mpsc::UnboundedSender<PluginRequest>,
) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let line = BufReader::new(read)
        .lines()
        .next_line()
        .await?
        .context("empty plugin request")?;
    let (reply, result) = oneshot::channel();
    queue
        .send((serde_json::from_str(&line)?, reply))
        .map_err(|_| anyhow!("ACP connection closed"))?;
    send(&mut write, &result.await?).await
}

fn host_supports(capabilities: &Value, method: &str) -> bool {
    match method {
        "fs/read_text_file" => capabilities["fs"]["readTextFile"] == true,
        "fs/write_text_file" => capabilities["fs"]["writeTextFile"] == true,
        "terminal/create"
        | "terminal/wait_for_exit"
        | "terminal/output"
        | "terminal/kill"
        | "terminal/release" => capabilities["terminal"] == true,
        _ => false,
    }
}

fn error(message: &str) -> Value {
    json!({"code": -32602, "message": message})
}

async fn serve() -> Result<()> {
    let root = tempfile::Builder::new()
        .prefix("xg-oc-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let plugins = root.path().join("plugins");
    tokio::fs::create_dir(&plugins).await?;
    let plugin = plugins.join("bridge.js");
    tokio::fs::write(&plugin, BRIDGE).await?;
    let socket = root.path().join("acp.sock");
    let listener = UnixListener::bind(&socket)?;
    let mut settings = config(&plugin);
    // Carry only the selected model into the controlled configuration.
    if let Some(model) = env::var("OPENCODE_CONFIG_CONTENT")
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|value| value["model"].as_str().map(str::to_owned))
    {
        settings["model"] = json!(model);
        settings["agents"]["build"]["model"] = json!(model);
    }
    let mut child = Command::new(executable())
        .arg("acp")
        .env("OPENCODE_CONFIG_DIR", root.path())
        .env("OPENCODE_CONFIG_CONTENT", settings.to_string())
        .env("OPENCODE_CONFIG_PROJECT_DISABLE", "1")
        .env("OPENCODE_FILEWATCHER_DISABLE", "1")
        .env("XG_OPENCODE_ACP_SOCKET", socket)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("start OpenCode ACP")?;
    let mut child_in = child.stdin.take().context("missing OpenCode stdin")?;
    let mut child_out =
        BufReader::new(child.stdout.take().context("missing OpenCode stdout")?).lines();
    // A detached reader lets the endpoint exit if the child closes stdout
    // while the ACP client still has stdin open.
    let (input, mut host_in) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            if input.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut host_out = io::stdout();
    let (queue, mut requests) = mpsc::unbounded_channel();
    let mut pending = HashMap::<String, oneshot::Sender<Value>>::new();
    let mut ready = HashSet::new();
    let mut setups = HashMap::new();
    let mut sessions = HashMap::new();
    // A remote workspace only exists on the client. Keep native session data local.
    let remote = env::var_os("XG_OPENCODE_REMOTE_ROOT").is_some();
    let mut capabilities = Value::Null;
    loop {
        tokio::select! {
            line = host_in.recv() => {
                let Some(line) = line else { break };
                let mut frame: Value = serde_json::from_str(&line?)?;
                if remote && matches!(frame["method"].as_str(), Some("session/new" | "session/load")) {
                    frame["params"]["cwd"] = json!(env::current_dir()?);
                }
                let method = frame["method"].as_str();
                let params = &frame["params"];
                if method.is_none() {
                    if let Some(reply) = frame["id"].as_str().and_then(|id| pending.remove(id)) {
                        let _ = reply.send(frame);
                        continue;
                    }
                }
                match method {
                    Some("initialize") => capabilities = params["clientCapabilities"].clone(),
                    Some("session/new" | "session/load" | "session/resume" | "session/fork") => {
                        setups.insert(frame["id"].clone(), (params["cwd"].clone(), params["sessionId"].clone(), method == Some("session/fork")));
                    }
                    Some("session/prompt") => {
                        if !sessions.get(&params["sessionId"]).is_some_and(|cwd| ready.contains(cwd)) {
                            send(&mut host_out, &json!({"jsonrpc":"2.0", "id":frame["id"], "error":error("The OpenCode workspace bridge is not active")})).await?;
                            continue;
                        }
                    }
                    _ => {}
                }
                send(&mut child_in, &frame).await?;
            }
            line = child_out.next_line() => {
                let Some(line) = line? else { break };
                let frame: Value = serde_json::from_str(&line)?;
                if frame.get("method").is_none() {
                    if let Some((cwd, original_session, fork)) = setups.remove(&frame["id"]) {
                        if let Some(result) = frame.get("result") {
                            let inherited = sessions.get(&original_session).cloned().unwrap_or(Value::Null);
                            let cwd = if cwd.is_null() && fork { inherited } else { cwd };
                            let session = result.get("sessionId").cloned().unwrap_or(original_session);
                            sessions.insert(session, cwd);
                        }
                    }
                }
                send(&mut host_out, &frame).await?;
            }
            stream = listener.accept() => {
                let (stream, _) = stream?;
                tokio::spawn(plugin_request(stream, queue.clone()));
            }
            Some((request, reply)) = requests.recv() => {
                let method = request["method"].as_str().unwrap_or_default();
                let params = &request["params"];
                if method == "ready" {
                    ready.insert(params["cwd"].clone());
                    let _ = reply.send(json!({"result": {}}));
                } else if host_supports(&capabilities, method) {
                    let id = format!("opencode-acp:{}", uuid::Uuid::new_v4());
                    send(&mut host_out, &json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params})).await?;
                    pending.insert(id, reply);
                } else {
                    let _ = reply.send(json!({"error":error("The ACP client does not support this operation")}));
                }
            }
        }
    }
    // Unblock plugin sockets before waiting for OpenCode to finish its tools.
    drop(listener);
    drop(requests);
    drop(pending);
    drop(child_in);
    let status = child.wait().await?;
    if !status.success() {
        bail!("OpenCode ACP exited with {status}");
    }
    Ok(())
}

fn standalone(args: &[&OsStr]) -> std::process::Command {
    let mut command = std::process::Command::new(executable());
    command.arg("session").args(args).arg("--standalone");
    command
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args
        .iter()
        .map(OsString::as_os_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        [] => serve().await,
        [cmd, session] if *cmd == "export" => Err(standalone(&[cmd, session]).exec().into()),
        [cmd, file, cwd] if *cmd == "import" => {
            let directory = if env::var_os("XG_OPENCODE_REMOTE_ROOT").is_some() {
                env::current_dir()?
            } else {
                Path::new(cwd).to_owned()
            };
            let output = standalone(&[cmd, file, OsStr::new("--directory"), directory.as_os_str()])
                .stderr(Stdio::inherit())
                .output()?;
            if !output.status.success() {
                bail!("OpenCode session import exited with {}", output.status);
            }
            let text = std::str::from_utf8(&output.stdout)?;
            let id = text
                .split_whitespace()
                .last()
                .context("missing session ID")?;
            println!("{id}");
            Ok(())
        }
        _ => bail!("usage: xg-opencode-acp [export SESSION | import FILE WORKTREE]"),
    }
}
