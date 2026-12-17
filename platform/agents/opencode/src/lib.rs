mod bridge;

use async_trait::async_trait;
use bridge::{Bridge, TOOLS, WEB_TOOLS};
use futures_util::StreamExt;
use platform_agent_support::{
    process::{
        create_private_dir, isolated_command, private_tempdir, run_probe, write_private_file,
        ControlledChild, ProcessGroup,
    },
    redact::{read_stderr, StreamingRedactor},
    OperationExecutionExt,
};
use platform_contracts_agent::*;
use platform_contracts_operation::OperationError;
use platform_deployment::{limits::AgentLimits, paths::xg_go_data_dir};
use platform_execution::{compare_versions, VersionRequirement};
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap},
    error::Error,
    fs::{DirBuilder, File, OpenOptions},
    io::SeekFrom,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    process::Command,
    sync::{mpsc, watch, Mutex, RwLock},
};

// The controlled runtime requires the websearch.use policy in addition to plugin and MCP policies.
pub const MIN_OPENCODE_VERSION: &str = "2.2.6";

fn supports_version(version: &str) -> bool {
    VersionRequirement::AtLeast(MIN_OPENCODE_VERSION.into()).satisfied_by(version)
}

fn unsupported_version() -> RuntimeError {
    invalid(&format!(
        "OpenCode version must be {MIN_OPENCODE_VERSION} or later"
    ))
}

const ACTIVE_PLUGINS: &[&str] = &[
    "opencode.models.dev",
    "opencode.provider.opencode",
    "opencode.provider.dynamic",
    "opencode.config.policy",
    "opencode.agent",
    "opencode.config.provider",
    "opencode.config.agent",
    "opencode.tool.shell",
    "opencode.tool.read",
    "opencode.tool.write",
    "opencode.tool.edit",
    "opencode.tool.glob",
    "opencode.tool.grep",
    "xgovernor.operation-bridge",
];
const DISABLED_PLUGINS: &[&str] = &[
    "opencode.mcp.codemode.defaults",
    "opencode.tool.patch",
    "opencode.tool.subagent",
    "opencode.tool.skill",
    "opencode.tool.schedule",
    "opencode.tool.question",
    "opencode.browser",
    "opencode.config.shell",
    "opencode.config.mcp",
    "opencode.skill",
    "opencode.config.skill",
    "opencode.vcs.git",
    "opencode.vcs.hg",
    "opencode.config.worktree",
    "opencode.tools",
    "opencode.tools.mcp-events",
    "opencode.tools.mcp-resources",
    "opencode.config.instruction",
    "opencode.config.reference",
];
const FETCH_PLUGINS: &[&str] = &["opencode.tool.webfetch"];
const SEARCH_PLUGINS: &[&str] = &[
    "opencode.tool.websearch",
    "opencode.config.websearch",
    "opencode.websearch.exa",
    "opencode.websearch.firecrawl",
    "opencode.websearch.parallel",
    "opencode.websearch.tavily",
    "opencode.websearch.tinyfish",
];
const SEARCH_INTEGRATIONS: &[&str] = &["exa", "firecrawl", "parallel", "tavily", "tinyfish"];
const STATE_VERSION: u32 = 2;
const PLUGIN: &str = include_str!("../plugin/bridge.js");

/// Each runtime owns a separate OpenCode server, database and operation binding.
#[derive(Clone)]
pub struct OpenCodeRuntime {
    executable: PathBuf,
    limits: AgentLimits,
    run_directory: Option<PathBuf>,
    model: Option<ModelSelection>,
    providers: BTreeSet<String>,
    sessions: Arc<RwLock<HashMap<String, Arc<Session>>>>,
}
#[derive(Clone, serde::Serialize)]
struct ModelSelection {
    #[serde(rename = "providerID")]
    provider: String,
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
}

impl ModelSelection {
    fn config_name(&self) -> String {
        let mut name = format!("{}/{}", self.provider, self.id);
        if let Some(variant) = &self.variant {
            name.push('#');
            name.push_str(variant);
        }
        name
    }
}

struct Session {
    child: Mutex<ControlledChild>,
    _background: Background,
    output_leaked: Arc<std::sync::atomic::AtomicBool>,
    root: tempfile::TempDir,
    api: Api,
    bridge: Arc<Bridge>,
    gate: Arc<Mutex<LogOffsets>>,
    cancel: watch::Sender<bool>,
    version: String,
    provider_plugin: String,
    poisoned: std::sync::atomic::AtomicBool,
    cancellation: Mutex<()>,
    turn_timeout: Option<Duration>,
}
struct Background(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Background {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}
type LogOffsets = HashMap<PathBuf, (u64, u64, u64)>;

fn capture_output<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: R,
    secrets: Vec<String>,
    leaked: Arc<std::sync::atomic::AtomicBool>,
    announcement: mpsc::Sender<String>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        const ANNOUNCEMENT: &str = "server listening on ";
        let mut prefix = Vec::new();
        let mut skip_line = false;
        let mut chunk = [0; 8192];
        let mut window = Vec::new();
        let secrets = secrets.iter().map(String::as_str).collect::<Vec<_>>();
        while let Ok(size) = reader.read(&mut chunk).await {
            if size == 0 {
                break;
            }
            if scan_credentials(&mut window, &chunk[..size], &secrets) {
                leaked.store(true, Ordering::Release);
            }
            if announcement.is_closed() {
                continue;
            }
            for bytes in chunk[..size].split_inclusive(|byte| *byte == b'\n') {
                if !skip_line {
                    // A valid announcement is a loopback address plus its port.
                    if prefix.len() + bytes.len()
                        <= ANNOUNCEMENT.len() + "http://127.0.0.1:65535/\r\n".len()
                    {
                        prefix.extend_from_slice(bytes);
                    } else {
                        skip_line = true;
                    }
                }
                if bytes.ends_with(b"\n") {
                    if !skip_line {
                        let line = String::from_utf8_lossy(&prefix);
                        if let Some(url) = line.trim().strip_prefix(ANNOUNCEMENT) {
                            let _ = announcement.try_send(url.to_owned());
                        }
                    }
                    prefix.clear();
                    skip_line = false;
                }
            }
        }
    })
}

fn scan_credentials(window: &mut Vec<u8>, chunk: &[u8], secrets: &[&str]) -> bool {
    window.extend_from_slice(chunk);
    let found = secrets.iter().any(|secret| {
        !secret.is_empty()
            && window
                .windows(secret.len())
                .any(|bytes| bytes == secret.as_bytes())
    });
    let overlap = secrets
        .iter()
        .map(|secret| secret.len())
        .max()
        .unwrap_or(0)
        .saturating_sub(1);
    window.drain(..window.len().saturating_sub(overlap));
    found
}

fn active_plugins(web_tools: &[&str]) -> impl Iterator<Item = &'static &'static str> {
    ACTIVE_PLUGINS
        .iter()
        .chain(
            web_tools
                .contains(&"webfetch")
                .then_some(FETCH_PLUGINS)
                .into_iter()
                .flatten(),
        )
        .chain(
            web_tools
                .contains(&"websearch")
                .then_some(SEARCH_PLUGINS)
                .into_iter()
                .flatten(),
        )
}

fn plugins_ready(
    value: &Value,
    provider_plugin: &str,
    web_tools: &[&str],
) -> Result<bool, RuntimeError> {
    let plugins = value["data"]
        .as_array()
        .ok_or_else(|| failure("OpenCode omitted plugin inventory"))?;
    let mut active = BTreeSet::new();
    for plugin in plugins {
        if plugin["state"]["status"] == "active" {
            let id = plugin["id"]
                .as_str()
                .ok_or_else(|| failure("Invalid plugin identity"))?;
            if id != provider_plugin && !active_plugins(web_tools).any(|allowed| *allowed == id) {
                return Err(invalid("Unexpected active OpenCode plugin"));
            }
            active.insert(id);
        } else if plugin["state"]["status"] == "failed" {
            return Err(failure("OpenCode plugin activation failed"));
        }
    }
    Ok(active_plugins(web_tools).all(|id| active.contains(id)))
}
#[derive(Clone)]
struct Api {
    client: reqwest::Client,
    url: String,
    password: String,
}
fn opencode_control_client() -> Result<reqwest::Client, reqwest::Error> {
    // OpenCode closes idle HTTP connections. Reusing one from the pool can
    // race that close and lose the response headers, including for event streams.
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(0)
        .build()
}

const RUNTIME_DIRECTORY_PREFIX: &str = "opencode-";

async fn private_runtime_directory(run: Option<&Path>) -> Result<tempfile::TempDir, RuntimeError> {
    let root = private_tempdir(RUNTIME_DIRECTORY_PREFIX, run)
        .map_err(|_| failure("Cannot create private runtime directory"))?;
    for name in [
        "workspace",
        "home",
        "xdg-config",
        "data",
        "cache",
        "state",
        "tmp",
    ] {
        create_private_dir(&root.path().join(name))
            .await
            .map_err(|_| failure("Cannot prepare private runtime directories"))?;
    }
    Ok(root)
}

fn private_opencode_command(executable: &Path, root: &Path) -> Command {
    // Even --version can initialize OpenCode's log and state directories.
    let mut command = isolated_command(
        executable,
        &root.join("workspace"),
        "/usr/local/bin:/usr/bin:/bin",
    );
    command
        .env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("xdg-config"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("TMPDIR", root.join("tmp"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

async fn lock_user_opencode(data_dir: &Path) -> Result<File, RuntimeError> {
    let directory = data_dir.join("opencode");
    let lock_error = || failure("Cannot lock user OpenCode configuration and credentials");
    tokio::task::spawn_blocking(move || {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)?;
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("auth.lock"))?;
        lock.lock()?;
        Ok::<_, std::io::Error>(lock)
    })
    .await
    .map_err(|_| lock_error())?
    .map_err(|_| lock_error())
}

async fn export_login(mut command: Command, provider: &str) -> Result<Vec<Value>, RuntimeError> {
    let message = format!("Cannot read OpenCode credentials for provider {provider}");
    let export_error = || failure(&message);
    let mut child = ControlledChild::spawn(
        command
            .args(["auth", "export", provider, "--standalone"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
        ProcessGroup::Own,
    )
    .map_err(|_| export_error())?;
    let mut stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let mut output = Vec::new();
    let (status, _, stderr) = tokio::try_join!(
        child.wait(),
        stdout.read_to_end(&mut output),
        read_stderr(stderr, &[]),
    )
    .map_err(|_| export_error())?;
    if !status.success() {
        let line = stderr.lines().next().unwrap_or_default().trim();
        if line.is_empty() {
            return Err(export_error());
        }
        // Export can fail before returning the login values needed to redact stderr.
        let missing_integration = format!("Integration not found: {provider}");
        let diagnostic = if line == missing_integration
            || line == "Standalone server exited before reporting readiness"
        {
            line
        } else {
            "[redacted]"
        };
        return Err(failure(&format!("{message}: {diagnostic}")));
    }
    serde_json::from_slice(&output).map_err(|_| export_error())
}

fn key_credential(provider: &str, key: &str) -> Value {
    json!({
        "id": format!("cred_{}", uuid::Uuid::new_v4().simple()),
        "integrationID": provider,
        "label": "OpenCode configuration",
        "active": true,
        "value": {"type": "key", "key": key},
    })
}

async fn connected_search(
    user_command: impl Fn() -> Command,
    selection: Option<&Value>,
) -> Option<(&'static str, Value)> {
    if selection == Some(&Value::Bool(false)) {
        return None;
    }
    let output = user_command()
        .args(["auth", "list", "--format", "json", "--standalone"])
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let integrations: Vec<Value> = serde_json::from_slice(&output.stdout).ok()?;
    let preferred = selection.and_then(|choice| choice["provider"].as_str());
    for &provider in SEARCH_INTEGRATIONS {
        if preferred.is_some_and(|id| id != "random" && id != provider) {
            continue;
        }
        let Some(connection) = integrations
            .iter()
            .find(|entry| entry["id"] == provider)
            .and_then(|entry| entry["connections"].get(0))
            .filter(|entry| entry["status"].is_null())
        else {
            continue;
        };
        let credential = match connection["type"].as_str() {
            Some("credential") if connection["method"] == "key" => {
                export_login(user_command(), provider)
                    .await
                    .ok()
                    .and_then(|entries| {
                        entries.into_iter().find(|entry| {
                            entry["id"] == connection["id"] && entry["value"]["type"] == "key"
                        })
                    })
            }
            Some("env") => connection["name"]
                .as_str()
                .and_then(|name| std::env::var(name).ok())
                .filter(|key| !key.is_empty())
                .map(|key| key_credential(provider, &key)),
            _ => None,
        };
        if let Some(mut credential) = credential {
            if credential["value"]["key"]
                .as_str()
                .is_some_and(|key| !key.is_empty())
            {
                credential["active"] = Value::Bool(true);
                return Some((provider, credential));
            }
        }
    }
    None
}

async fn import_credentials(
    executable: &Path,
    root: &Path,
    data_dir: &Path,
    allow_web: bool,
    selected_provider: Option<&str>,
    providers: &BTreeSet<String>,
) -> Result<(Option<PathBuf>, String, Option<&'static str>), RuntimeError> {
    let user_command = || {
        // OpenCode expands configuration references with the caller's HOME and environment.
        let mut command = Command::new(executable);
        command
            .current_dir(root.join("workspace"))
            .env("OPENCODE_CONFIG_PROJECT_DISABLE", "1")
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("TMPDIR", root.join("tmp"))
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        command
    };
    // Standalone reads share the user's OpenCode state across branches and xg-go workers.
    let account_lock = lock_user_opencode(data_dir).await?;
    let config = user_command()
        .args(["api", "GET", "/api/config", "--standalone"])
        .output()
        .await
        .ok()
        .filter(|output| output.status.success())
        .ok_or_else(|| failure("Cannot read OpenCode global configuration"))?;
    let sources: Vec<Value> = serde_json::from_slice(&config.stdout)
        .map_err(|_| failure("Cannot read OpenCode global configuration"))?;
    let default_model = sources.iter().rev().find_map(|source| {
        Some((
            PathBuf::from(source["path"].as_str()?),
            source["info"]["model"]["providerID"].as_str()?.to_owned(),
        ))
    });
    let (config, provider) = if let Some(provider) = selected_provider {
        // A signed-in provider can be selected without any global default model.
        let path = sources.iter().rev().find_map(|source| {
            source["info"]["providers"].get(provider)?;
            source["path"].as_str().map(PathBuf::from)
        });
        (
            path.or_else(|| default_model.map(|(path, _)| path)),
            provider.to_owned(),
        )
    } else {
        let (path, provider) =
            default_model.ok_or_else(|| invalid("OpenCode has no default model configured"))?;
        (Some(path), provider)
    };

    let mut credentials = Vec::new();
    for provider in std::iter::once(&provider).chain(providers.iter().filter(|p| *p != &provider)) {
        if provider.is_empty() || provider.starts_with('-') {
            return Err(invalid("Invalid OpenCode provider"));
        }
        let login = export_login(user_command(), provider).await?;
        if !login.is_empty() {
            credentials.extend(login);
            continue;
        }
        let key = sources
            .iter()
            .rev()
            .find_map(|source| source["info"]["providers"][provider]["settings"]["apiKey"].as_str())
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                invalid(&format!(
                    "OpenCode has no credentials for provider {provider}. Sign in with /connect or set its apiKey in the OpenCode global configuration."
                ))
            })?;
        credentials.push(key_credential(provider, key));
    }
    let mut search_provider = None;
    if allow_web {
        let selection = sources
            .iter()
            .rev()
            .find_map(|source| source["info"].get("websearch"));
        if let Some((id, credential)) = connected_search(user_command, selection).await {
            if !credentials
                .iter()
                .any(|entry| entry["id"] == credential["id"])
            {
                credentials.push(credential);
            }
            search_provider = Some(id);
        }
    }
    drop(account_lock);
    let payload = Value::Array(credentials).to_string();

    let transfer_error = || {
        failure(&format!(
            "Cannot import OpenCode credentials for provider {provider}"
        ))
    };
    let mut import = ControlledChild::spawn(
        private_opencode_command(executable, root)
            .args(["auth", "import", "--standalone"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
        ProcessGroup::Own,
    )
    .map_err(|_| transfer_error())?;
    import
        .stdin
        .take()
        .unwrap()
        .write_all(payload.as_bytes())
        .await
        .map_err(|_| transfer_error())?;
    if !import.wait().await.is_ok_and(|status| status.success()) {
        return Err(transfer_error());
    }
    Ok((config, provider, search_provider))
}

async fn probe_output_tail(mut pipe: impl AsyncRead + Unpin) -> std::io::Result<(Vec<u8>, bool)> {
    const CAPACITY: usize = 2048;
    let mut tail = Vec::with_capacity(CAPACITY);
    let mut chunk = [0; CAPACITY];
    let mut truncated = false;
    loop {
        let size = pipe.read(&mut chunk).await?;
        if size == 0 {
            return Ok((tail, truncated));
        }
        let discard = (tail.len() + size).saturating_sub(CAPACITY);
        if discard > 0 {
            tail.drain(..discard);
            truncated = true;
        }
        tail.extend_from_slice(&chunk[..size]);
    }
}

fn probe_diagnostic(output: &[u8], truncated: bool, key: &str) -> String {
    let output = if truncated {
        // A line cut at the capture boundary can contain a partial credential.
        output
            .iter()
            .position(|&byte| byte == b'\n')
            .map_or(&[][..], |newline| &output[newline + 1..])
    } else {
        output
    };
    let output = String::from_utf8_lossy(output);
    let lines = output
        .lines()
        .map(|line| line.chars().filter(|c| !c.is_control()).collect::<String>())
        .filter(|line| {
            let line = line.trim_start();
            let line = line.strip_prefix("export ").unwrap_or(line);
            // Suppress environment assignments if a launcher prints its environment.
            !line.split_once('=').is_some_and(|(name, _)| {
                !name.is_empty() && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
        })
        .collect::<Vec<_>>()
        .join(" ");
    if key.is_empty() {
        lines.trim().to_owned()
    } else {
        lines.trim().replace(key, "[redacted]")
    }
}

async fn read_opencode_version(
    executable: &Path,
    root: &Path,
    key: &str,
    deadline: Instant,
) -> Result<String, RuntimeError> {
    let mut command = private_opencode_command(executable, root);
    let mut child =
        ControlledChild::spawn(command.arg("--version"), ProcessGroup::Own).map_err(|error| {
            failure(&format!(
                "Cannot launch OpenCode version probe ({}): check the configured executable",
                error.kind()
            ))
        })?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let result = run_probe(
        &mut child,
        deadline,
        async |child| {
            tokio::try_join!(
                child.wait(),
                probe_output_tail(stdout),
                probe_output_tail(stderr)
            )
        },
        ControlledChild::reap_probe,
    )
    .await?;
    let (status, (stdout, stdout_truncated), (stderr, stderr_truncated)) = result
        .map_err(|_| RuntimeError::DeadlineExceeded {
            message: "OpenCode version probe timed out".into(),
        })?
        .map_err(|error| {
            failure(&format!(
                "Cannot read OpenCode version probe result ({})",
                error.kind()
            ))
        })?;
    if !status.success() {
        let detail = probe_diagnostic(&stderr, stderr_truncated, key);
        let start = detail
            .char_indices()
            .rev()
            .nth(511)
            .map_or(0, |(index, _)| index);
        let tail = &detail[start..];
        return Err(failure(&format!(
            "OpenCode version probe failed ({status}). Stderr tail: {}",
            if tail.is_empty() {
                "(no diagnostic text)"
            } else {
                tail
            }
        )));
    }
    let version = std::str::from_utf8(&stdout)
        .ok()
        .and_then(|output| output.trim().strip_prefix("opencode v"))
        .filter(|version| {
            !stdout_truncated
                && !version.is_empty()
                && version.len() <= 128
                && version
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'+'))
        })
        .ok_or_else(unsupported_version)?;
    if !key.is_empty() && version.contains(key) && !supports_version(version) {
        return Err(unsupported_version());
    }
    Ok(version.into())
}

fn failure(message: &str) -> RuntimeError {
    RuntimeError::WorkerUnavailable {
        message: message.into(),
        retryable: false,
    }
}
fn event_stream_failure(stage: &str, error: reqwest::Error) -> RuntimeError {
    let reason = if error.is_timeout() {
        "request timed out"
    } else if error.is_connect() {
        "connection failed"
    } else if error.is_body() {
        "response body failed"
    } else if error.is_decode() {
        "response decoding failed"
    } else {
        "HTTP transport failed"
    };
    // Transport errors can include URLs, header values and proxy credentials.
    // Project typed causes without including the original error text.
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            return failure(&format!(
                "OpenCode event stream {stage}: {reason} ({})",
                io.kind()
            ));
        }
        let detail = match cause.to_string().as_str() {
            "connection closed before message completed" => {
                Some("connection closed before message completed")
            }
            "message head is too large" => Some("response headers too large"),
            "invalid HTTP version parsed" => Some("invalid HTTP response version"),
            "invalid HTTP header parsed" => Some("invalid HTTP response header"),
            _ => None,
        };
        if let Some(detail) = detail {
            return failure(&format!(
                "OpenCode event stream {stage}: {reason} ({detail})"
            ));
        }
        source = cause.source();
    }
    failure(&format!("OpenCode event stream {stage}: {reason}"))
}
fn invalid(message: &str) -> RuntimeError {
    RuntimeError::InvalidRequest {
        code: "invalid_opencode_configuration".into(),
        message: message.into(),
    }
}
fn busy() -> RuntimeError {
    RuntimeError::Conflict {
        code: "runtime_busy".into(),
        message: "OpenCode session is busy".into(),
    }
}
impl Api {
    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, RuntimeError> {
        let mut r = self
            .client
            .request(method.clone(), format!("{}{path}", self.url))
            .basic_auth("opencode", Some(&self.password));
        if !path.ends_with("/export") {
            r = r.timeout(Duration::from_secs(15));
        }
        if let Some(b) = body {
            r = r.json(&b);
        }
        let r = r.send().await.map_err(|e| {
            failure(&format!(
                "OpenCode {method} {path}: {}",
                if e.is_timeout() {
                    "request timed out"
                } else if e.is_connect() {
                    "connection failed"
                } else {
                    "transport failed"
                }
            ))
        })?;
        if !r.status().is_success() {
            return Err(failure(&format!(
                "OpenCode {method} {path}: HTTP {}",
                r.status()
            )));
        }
        if r.status() == reqwest::StatusCode::NO_CONTENT {
            return Ok(Value::Null);
        }
        r.json().await.map_err(|e| {
            failure(&format!(
                "OpenCode {method} {path}: {}",
                if e.is_timeout() {
                    "response body timed out"
                } else {
                    "invalid response body"
                }
            ))
        })
    }
    async fn get(&self, path: &str) -> Result<Value, RuntimeError> {
        self.call(reqwest::Method::GET, path, None).await
    }
    async fn post(&self, path: &str, body: Value) -> Result<Value, RuntimeError> {
        self.call(reqwest::Method::POST, path, Some(body)).await
    }
}
impl OpenCodeRuntime {
    pub fn new(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            limits: AgentLimits::default(),
            run_directory: None,
            model: None,
            providers: BTreeSet::new(),
            sessions: Arc::new(RwLock::new(HashMap::new())),
        }
    }
    pub fn with_limits(mut self, limits: AgentLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Pin all sessions and restored forks for this run to its submitting message.
    pub fn with_model(mut self, provider: &str, id: &str, variant: Option<&str>) -> Self {
        self.model = Some(ModelSelection {
            provider: provider.to_owned(),
            id: id.to_owned(),
            variant: variant.map(str::to_owned),
        });
        self
    }

    fn session_payload(&self, workspace: PathBuf) -> Value {
        let mut payload = json!({"location":{"directory":workspace},"title":"Workspace session"});
        if let Some(model) = &self.model {
            payload["model"] = json!(model);
        }
        payload
    }

    pub fn with_role_models<'a>(mut self, models: impl Iterator<Item = &'a str>) -> Self {
        self.providers = models
            .filter_map(|m| m.split_once('/'))
            .map(|(provider, _)| provider.to_owned())
            .collect();
        self
    }

    pub fn with_run_directory(mut self, directory: &Path) -> Self {
        self.run_directory = Some(directory.to_path_buf());
        self
    }

    /// Remove private runtime directories once the caller holds the run lock.
    pub fn reap_run_directory(directory: &Path) -> std::io::Result<usize> {
        use std::os::unix::fs::MetadataExt;

        let owner = directory.metadata()?.uid();
        let mut removed = 0;
        for entry in directory.read_dir()? {
            let entry = entry?;
            let name = entry.file_name();
            let owned_name = name
                .to_str()
                .and_then(|name| name.strip_prefix(RUNTIME_DIRECTORY_PREFIX))
                .is_some_and(|suffix| {
                    suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
                });
            if !owned_name {
                continue;
            }
            let metadata = entry.path().symlink_metadata()?;
            if metadata.is_dir() && metadata.uid() == owner && metadata.mode() & 0o777 == 0o700 {
                std::fs::remove_dir_all(entry.path())?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    async fn session(&self, id: &str) -> Result<Arc<Session>, RuntimeError> {
        self.sessions
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| RuntimeError::NotFound {
                runtime_id: id.into(),
            })
    }
    async fn launch_prepared(
        &self,
        prepared: OpenCodeStart,
        backend: Arc<dyn platform_contracts_operation::OperationBackend>,
        plugin_source: &str,
        network_policy: AgentNetworkPolicy,
    ) -> Result<Arc<Session>, RuntimeError> {
        let control_client = opencode_control_client()
            .map_err(|_| failure("Cannot initialize OpenCode control client"))?;
        let root = private_runtime_directory(self.run_directory.as_deref()).await?;
        let allow_web = network_policy == AgentNetworkPolicy::AllowInternet;
        let xdg_data_home = std::env::var_os("XDG_DATA_HOME");
        let data_dir = xg_go_data_dir(
            xdg_data_home.as_deref().map(Path::new),
            std::env::home_dir().as_deref(),
        )
        .ok_or_else(|| failure("Cannot locate user data directory for the OpenCode lock"))?;
        let (user_config, provider, search_provider) = import_credentials(
            &self.executable,
            root.path(),
            &data_dir,
            allow_web,
            self.model.as_ref().map(|model| model.provider.as_str()),
            &self.providers,
        )
        .await?;
        let config_dir = root.path().join("config");
        create_private_dir(&config_dir)
            .await
            .map_err(|_| failure("Cannot prepare bundled plugin"))?;
        create_private_dir(&config_dir.join("plugins"))
            .await
            .map_err(|_| failure("Cannot prepare bundled plugin"))?;
        write_private_file(
            &config_dir.join("plugins/bridge.js"),
            plugin_source.as_bytes(),
        )
        .await
        .map_err(|_| failure("Cannot prepare bundled plugin"))?;
        let password = uuid::Uuid::new_v4().to_string();
        let limits = prepared.limits;
        // Native web tools use the OpenCode host's network, independently of the sandbox.
        let web_tools = match (allow_web, search_provider) {
            (true, Some(_)) => WEB_TOOLS,
            (true, None) => &["webfetch"],
            (false, _) => &[],
        };
        let bridge = Bridge::new(backend, password.clone(), limits, web_tools);
        let (bridge_url, bridge_task) = bridge
            .listen()
            .await
            .map_err(|_| failure("Cannot start operation bridge"))?;
        let mut background = Background(vec![bridge_task]);
        let provider_plugin = format!("opencode.provider.{provider}");
        let mut config = controlled_config(
            &provider,
            &provider_plugin,
            &config_dir.join("plugins/bridge.js").to_string_lossy(),
            web_tools,
            search_provider,
        );
        if let Some(model) = &self.model {
            // Config uses provider/model#variant, while the session API uses Model.Ref.
            let name = model.config_name();
            config["model"] = json!(name);
            config["agents"]["build"]["model"] = json!(name);
        }
        let mut command = private_opencode_command(&self.executable, root.path());
        if let Some(path) = user_config {
            command.env("OPENCODE_CONFIG", path);
        }
        command
            .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
            .env("OPENCODE_CONFIG_DIR", &config_dir)
            .env("OPENCODE_CONFIG_CONTENT", config.to_string())
            .env("OPENCODE_PASSWORD", &password)
            .env("OPENCODE_CONFIG_PROJECT_DISABLE", "1")
            .env("OPENCODE_DISABLE_CLAUDE_CODE", "1")
            .env("OPENCODE_FILEWATCHER_DISABLE", "1")
            .env("OPENCODE_FLAGS", "-all")
            .env("XG_OPERATION_URL", &bridge_url)
            .env("XG_OPERATION_TOKEN", &bridge.token)
            .env("XG_OPERATION_WEB_TOOLS", json!(web_tools).to_string());
        let mut child = match ControlledChild::spawn(&mut command, ProcessGroup::Own) {
            Ok(c) => c,
            Err(_) => {
                return Err(failure("Cannot start OpenCode"));
            }
        };
        let output_leaked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (announcement, mut announcements) = mpsc::channel(2);
        let secrets = vec![password.clone(), bridge.token.clone()];
        background.0.extend([
            capture_output(
                child.stdout.take().unwrap(),
                secrets.clone(),
                output_leaked.clone(),
                announcement.clone(),
            ),
            capture_output(
                child.stderr.take().unwrap(),
                secrets,
                output_leaked.clone(),
                announcement,
            ),
        ]);
        let ready_deadline = Instant::now() + Duration::from_secs(25);
        let url = match tokio::time::timeout_at(ready_deadline.into(), announcements.recv()).await {
            Ok(Some(url)) => url,
            _ => return Err(failure("OpenCode listen announcement unavailable")),
        };
        let parsed =
            reqwest::Url::parse(&url).map_err(|_| failure("Invalid OpenCode listen address"))?;
        if parsed.scheme() != "http"
            || parsed.host_str() != Some("127.0.0.1")
            || parsed.port().is_none_or(|p| p == 0)
            || parsed.path() != "/"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(invalid("OpenCode must listen on a private loopback port"));
        }
        let (cancel, _) = watch::channel(false);
        let mut session = Session {
            child: Mutex::new(child),
            _background: background,
            output_leaked,
            root,
            api: Api {
                client: control_client,
                url,
                password,
            },
            bridge,
            gate: Arc::new(Mutex::new(LogOffsets::new())),
            cancel,
            poisoned: std::sync::atomic::AtomicBool::new(false),
            cancellation: Mutex::new(()),
            turn_timeout: limits
                .turn_timeout_s
                .map(|seconds| Duration::from_secs(seconds.into())),
            provider_plugin,
            version: String::new(),
        };
        let ready = async {
            session.version = session.wait_ready().await?;
            let unauthenticated = session
                .api
                .client
                .get(format!("{}/api/info", session.api.url))
                .send()
                .await
                .map_err(|_| failure("Cannot check OpenCode authentication"))?;
            if unauthenticated.status() != reqwest::StatusCode::UNAUTHORIZED {
                return Err(invalid("OpenCode control plane requires authentication"));
            }
            session.check_logs(&mut *session.gate.lock().await).await?;
            let created = session
                .api
                .post(
                    "/api/session",
                    self.session_payload(session.root.path().join("workspace")),
                )
                .await?;
            let id = created["data"]["id"]
                .as_str()
                .ok_or_else(|| failure("OpenCode omitted session identity"))?
                .to_owned();
            *session.bridge.session.write().await = id;
            if let Some(snapshot) = prepared.snapshot {
                session.restore(snapshot).await?;
            }
            session.wait_ready().await?;
            Ok(())
        };
        if let Err(e) = ready.await {
            session.child.lock().await.terminate().await;
            return Err(e);
        }
        Ok(Arc::new(session))
    }
    /// Authenticated local attach arguments for a retained selected branch.
    /// This live handle contains a control-plane credential; do not persist it in a checkpoint or log it.
    pub async fn continuation(&self, id: &str) -> Result<Continuation, RuntimeError> {
        let s = self.session(id).await?;
        let sid = s.bridge.session.read().await.clone();
        Ok(Continuation {
            url: s.api.url.clone(),
            session_id: sid,
            password: s.api.password.clone(),
        })
    }
}
/// A live control-plane handle, deliberately without Debug or Serialize.
pub struct Continuation {
    pub url: String,
    pub session_id: String,
    pub password: String,
}

struct OpenCodeStart {
    runtime_id: String,
    limits: AgentLimits,
    snapshot: Option<Value>,
}
impl PreparedAgentStart for OpenCodeStart {}

struct VerifiedOpenCode(Value);
impl VerifiedAgentState for VerifiedOpenCode {}

fn verify_snapshot(snapshot: &RuntimeStateSnapshot) -> Result<Value, RuntimeError> {
    snapshot.validate("opencode", STATE_VERSION)?;
    let export = &snapshot.state["export"];
    if !export["messages"].is_array() {
        return Err(RuntimeError::StateCorrupt {
            message: "OpenCode history is missing".into(),
        });
    }
    Ok(snapshot.state.clone())
}

impl OpenCodeStart {
    fn prepare(
        request: &RuntimeStartRequest,
        snapshot: Option<Value>,
        deployment: AgentLimits,
    ) -> Result<Self, RuntimeError> {
        let requested: AgentLimits = serde_json::from_value(
            request
                .ext
                .get("opencode")
                .cloned()
                .unwrap_or_else(|| json!({})),
        )
        .map_err(|_| invalid("Invalid OpenCode turn limits"))?;
        let limits = deployment
            .validate()
            .map_err(invalid)?
            .tightened_by(requested.validate().map_err(invalid)?)
            .with_tool_environment(|name| std::env::var_os(name))
            .map_err(|error| invalid(&error))?;
        if std::path::Path::new("/etc/opencode").exists() {
            return Err(invalid(
                "System OpenCode configuration must be absent in controlled mode",
            ));
        }
        Ok(Self {
            runtime_id: request.runtime_id.clone(),
            limits,
            snapshot,
        })
    }
}

fn controlled_config(
    provider: &str,
    provider_plugin: &str,
    plugin: &str,
    web_tools: &[&str],
    search_provider: Option<&str>,
) -> Value {
    let mut permissions = vec![json!({"action":"*","resource":"*","effect":"deny"})];
    for t in TOOLS.iter().chain(web_tools) {
        permissions.push(json!({"action":t,"resource":"*","effect":"allow"}));
    }
    let mut policies = vec![
        json!({"action":"plugin.use","resource":"*","effect":"deny"}),
        json!({"action":"plugin.use","resource":plugin,"effect":"allow"}),
        json!({"action":"mcp.use","resource":"*","effect":"deny"}),
        json!({"action":"skill.use","resource":"*","effect":"deny"}),
        json!({"action":"integration.connect","resource":"*","effect":"deny"}),
        json!({"action":"integration.use","resource":"*","effect":"deny"}),
        json!({"action":"integration.use","resource":provider,"effect":"allow"}),
    ];
    if let Some(id) = search_provider {
        policies.push(json!({"action":"integration.use","resource":id,"effect":"allow"}));
    } else {
        policies.push(json!({"action":"websearch.use","resource":"*","effect":"deny"}));
    }
    let disabled = DISABLED_PLUGINS
        .iter()
        .chain(
            (!web_tools.contains(&"webfetch"))
                .then_some(FETCH_PLUGINS)
                .into_iter()
                .flatten(),
        )
        .chain(
            search_provider
                .is_none()
                .then_some(SEARCH_PLUGINS)
                .into_iter()
                .flatten(),
        );
    let plugins = std::iter::once("-*".to_owned())
        .chain(disabled.map(|id| format!("-{id}")))
        .chain(active_plugins(web_tools).map(|id| id.to_string()))
        .chain([provider_plugin.to_owned()])
        .collect::<Vec<_>>();
    let agent = json!({"system":"Work only in the remote sandbox through the provided tools. Paths are sandbox paths. No user interaction or background execution is available."});
    let mut config = json!({"update":"disable","share":"disabled","snapshots":false,"lsp":false,"formatter":false,"warming":false,
        "permissions":permissions,
        "plugins":plugins,
        "policies":policies,
        "default_agent":"build","agents":{"build":agent}});
    if let Some(id) = search_provider {
        config["websearch"] = json!({"provider": id});
    }
    config
}
impl Session {
    async fn wait_ready(&self) -> Result<String, RuntimeError> {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if self.child.lock().await.try_wait().map_err(|_| failure("Cannot inspect OpenCode"))?.is_some() {
                    return Err(failure("OpenCode exited before controlled plugin activation"));
                }
                if let Ok(info) = self.api.get("/api/info").await {
                    let version = self.validate_info(&info).await?;
                    // /ready is sent inside setup; inventory is published only after setup returns.
                    let plugins = self.api.get("/api/plugin").await?;
                    if plugins_ready(&plugins, &self.provider_plugin, self.bridge.web_tools)? && self.bridge.ready.load(Ordering::Acquire) {
                        return Ok(version);
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await.map_err(|_| failure("OpenCode controlled plugin activation timed out: handshake and required active inventory were not both ready"))?
    }
    async fn validate_info(&self, info: &Value) -> Result<String, RuntimeError> {
        let version = info["version"]
            .as_str()
            .filter(|version| supports_version(version))
            .ok_or_else(unsupported_version)?;
        if !info["capabilities"]["persistentPty"].is_boolean() {
            return Err(invalid("OpenCode server identity or capability mismatch"));
        }
        if info["urls"]
            .as_array()
            .is_none_or(|urls| urls.len() != 1 || urls[0].as_str() != Some(&self.api.url))
        {
            return Err(invalid(
                "OpenCode listener does not match private loopback address",
            ));
        }
        let root = self
            .root
            .path()
            .canonicalize()
            .map_err(|_| failure("Cannot inspect private root"))?;
        let tmp = info["paths"]["tmp"]
            .as_str()
            .ok_or_else(|| failure("OpenCode omitted temporary directory"))?;
        for path in [PathBuf::from(tmp), self.root.path().join("data/opencode")] {
            let path = path
                .canonicalize()
                .map_err(|_| failure("Cannot inspect OpenCode private directory"))?;
            if !path.starts_with(&root) || path == root {
                return Err(invalid("OpenCode directory escaped private root"));
            }
        }
        Ok(version.into())
    }
    async fn check_logs(&self, offsets: &mut LogOffsets) -> Result<(), RuntimeError> {
        if self.output_leaked.load(Ordering::Acquire) {
            return Err(failure(
                "OpenCode process output failed credential boundary",
            ));
        }
        let mut pending = vec![self.root.path().join("data")];
        let secrets = [self.api.password.as_str(), self.bridge.token.as_str()];
        let overlap = secrets
            .iter()
            .map(|secret| secret.len())
            .max()
            .unwrap_or(0)
            .saturating_sub(1) as u64;
        let mut seen = BTreeSet::new();
        while let Some(path) = pending.pop() {
            let mut entries = tokio::fs::read_dir(path)
                .await
                .map_err(|_| failure("Cannot inspect OpenCode logs"))?;
            while let Some(entry) = entries
                .next_entry()
                .await
                .map_err(|_| failure("Cannot inspect OpenCode logs"))?
            {
                let kind = entry
                    .file_type()
                    .await
                    .map_err(|_| failure("Cannot inspect OpenCode logs"))?;
                if kind.is_symlink() {
                    return Err(invalid("Unexpected link in OpenCode data directory"));
                }
                if kind.is_dir() {
                    pending.push(entry.path());
                } else if entry.path().extension().is_some_and(|e| e == "log") {
                    let path = entry.path();
                    seen.insert(path.clone());
                    let map_error = |_| failure("Cannot inspect OpenCode logs");
                    let mut file = tokio::fs::File::open(&path).await.map_err(map_error)?;
                    let metadata = file.metadata().await.map_err(map_error)?;
                    let (dev, inode) = (metadata.dev(), metadata.ino());
                    let previous = offsets
                        .get(&path)
                        .filter(|&&(old_dev, old_inode, pos)| {
                            old_dev == dev && old_inode == inode && pos <= metadata.len()
                        })
                        .map_or(0, |&(_, _, pos)| pos);
                    if previous == metadata.len() {
                        continue;
                    }
                    let mut offset = previous.saturating_sub(overlap);
                    file.seek(SeekFrom::Start(offset))
                        .await
                        .map_err(map_error)?;
                    let mut window = Vec::new();
                    let mut chunk = [0; 8192];
                    while offset < metadata.len() {
                        let amount = chunk.len().min((metadata.len() - offset) as usize);
                        let size = file.read(&mut chunk[..amount]).await.map_err(map_error)?;
                        if size == 0 {
                            break;
                        }
                        offset += size as u64;
                        if scan_credentials(&mut window, &chunk[..size], &secrets) {
                            return Err(failure("OpenCode log failed credential boundary"));
                        }
                    }
                    offsets.insert(path, (dev, inode, offset));
                }
            }
        }
        offsets.retain(|path, _| seen.contains(path));
        Ok(())
    }

    async fn messages(&self) -> Option<Vec<Value>> {
        let id = self.bridge.session.read().await.clone();
        let mut value = self
            .api
            .get(&format!("/api/experimental/session/{id}/export"))
            .await
            .ok()?;
        value["data"]["messages"].as_array_mut().map(std::mem::take)
    }

    async fn snapshot(&self) -> Result<RuntimeStateSnapshot, RuntimeError> {
        let id = self.bridge.session.read().await.clone();
        let value = self
            .api
            .get(&format!("/api/experimental/session/{id}/export"))
            .await
            .map_err(|error| failure(&format!("OpenCode state export failed: {error:?}")))?;
        let mut export = value["data"].clone();
        if !export["messages"].is_array() {
            return Err(failure("OpenCode export omitted history"));
        }
        // Identity, local locations, permissions and arbitrary metadata are never checkpoint authority.
        let info = export["info"]
            .as_object_mut()
            .ok_or_else(|| failure("OpenCode export omitted session"))?;
        info.retain(|k, _| {
            matches!(
                k.as_str(),
                "id" | "projectID" | "model" | "cost" | "tokens" | "time" | "title"
            )
        });
        export["info"]["location"] = json!({"directory":"/workspace"});
        let mut state = json!({"export":export,"opencode_version":self.version});
        sanitize(
            &mut state,
            &[
                &self.bridge.token,
                &self.api.password,
                &self.root.path().to_string_lossy(),
            ],
        );
        RuntimeStateSnapshot::try_new("opencode", STATE_VERSION, &state)
    }
    async fn restore(&self, state: Value) -> Result<(), RuntimeError> {
        let version = state["opencode_version"].as_str().unwrap_or_default();
        if !supports_version(version) {
            return Err(unsupported_version());
        }
        if !compare_versions(version, &self.version).is_some_and(|order| !order.is_gt()) {
            return Err(invalid(
                "OpenCode checkpoint requires a newer installed version",
            ));
        }
        let mut export = state["export"].clone();
        let id = self.bridge.session.read().await.clone();
        let old = self.api.get(&format!("/api/session/{id}")).await?;
        export["info"] = old["data"].clone();
        export["location"] = json!({"directory":self.root.path().join("workspace")});
        self.api
            .call(reqwest::Method::DELETE, &format!("/api/session/{id}"), None)
            .await?;
        let imported = self
            .api
            .post("/api/experimental/session/import", export)
            .await?;
        if imported["data"]["id"].as_str() != Some(&id) {
            return Err(failure("Imported session identity mismatch"));
        }
        *self.bridge.session.write().await = id;
        Ok(())
    }
}
fn sanitize(value: &mut Value, secrets: &[&str]) {
    match value {
        Value::String(s) => {
            for secret in secrets {
                if !secret.is_empty() {
                    *s = s.replace(secret, "[redacted]");
                }
            }
        }
        Value::Array(v) => {
            for x in v {
                sanitize(x, secrets);
            }
        }
        Value::Object(m) => {
            m.retain(|k, _| {
                !matches!(
                    k.as_str(),
                    "apiKey" | "api_key" | "authorization" | "password" | "credential" | "headers"
                )
            });
            for v in m.values_mut() {
                sanitize(v, secrets);
            }
        }
        _ => {}
    }
}

fn cleanup_failure_message(
    cleanup: &OperationError,
    primary: Option<&RuntimeError>,
    secrets: &[&str],
) -> String {
    const MAX_BYTES: usize = 2048;
    // Display names the error category and omits any captured command output.
    let mut message = format!("Sandbox cleanup failed: {cleanup}");
    if let Some(primary) = primary {
        message.push_str(&format!("; turn error: {primary:?}"));
    }
    let mut value = Value::String(message);
    sanitize(&mut value, secrets);
    let Value::String(mut message) = value else {
        unreachable!("sanitizing a string preserves its type");
    };
    if message.len() > MAX_BYTES {
        let mut end = MAX_BYTES - '…'.len_utf8();
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push('…');
    }
    message
}

#[async_trait]
impl platform_agent_acp::AcpAgent for OpenCodeRuntime {
    fn kind(&self) -> &str {
        "opencode"
    }

    fn probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Ok(self)
    }

    fn state_transfer(&self) -> Option<platform_agent_acp::AcpStateTransfer> {
        Some(platform_agent_acp::AcpStateTransfer::Standalone)
    }

    async fn prepare(
        &self,
        cwd: &Path,
        _: &str,
        backend: &str,
    ) -> Result<platform_agent_acp::AcpCommand, RuntimeError> {
        let wrapper = std::env::current_exe()
            .map_err(|_| failure("Cannot locate xg-go"))?
            .with_file_name("xg-opencode-acp");
        let executable = self.executable.clone();
        let root = private_runtime_directory(self.run_directory.as_deref()).await?;
        let xdg_data_home = std::env::var_os("XDG_DATA_HOME");
        let data_dir = xg_go_data_dir(
            xdg_data_home.as_deref().map(Path::new),
            std::env::home_dir().as_deref(),
        )
        .ok_or_else(|| failure("Cannot locate user data directory for the OpenCode lock"))?;
        let (config, _, _) = import_credentials(
            &executable,
            root.path(),
            &data_dir,
            false,
            self.model.as_ref().map(|model| model.provider.as_str()),
            &self.providers,
        )
        .await?;
        let model = self.model.as_ref().map(ModelSelection::config_name);
        let remote = matches!(backend, "e2b" | "docker").then(|| cwd.to_owned());
        // The wrapper binds a Unix socket, even when the run directory has a long path.
        let tmp = private_tempdir("xg-oc-", Some(Path::new("/tmp")))
            .map_err(|_| failure("Cannot prepare OpenCode temporary directory"))?;
        Ok(Box::new(move || {
            let mut command = private_opencode_command(&wrapper, root.path());
            if let Some(cwd) = &remote {
                command.env("XG_OPENCODE_REMOTE_ROOT", cwd);
            }
            if let Some(path) = &config {
                command.env("OPENCODE_CONFIG", path);
            }
            if let Some(model) = &model {
                command.env(
                    "OPENCODE_CONFIG_CONTENT",
                    json!({"model": model}).to_string(),
                );
            }
            command
                .env("TMPDIR", tmp.path())
                .env("OPENCODE_EXECUTABLE", &executable);
            command
        }))
    }
}

#[async_trait]
impl ExecutableProbe for OpenCodeRuntime {
    fn executable_path(&self) -> &Path {
        &self.executable
    }

    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let directory = private_runtime_directory(None).await?;
        let version =
            read_opencode_version(&self.executable, directory.path(), "", deadline).await?;
        Ok(ExecutableIdentity {
            version,
            build_commit: None,
        })
    }
}

struct OpenCodeDriver<'a>(&'a OpenCodeRuntime);

#[async_trait]
impl ExecutableProbe for OpenCodeDriver<'_> {
    fn executable_path(&self) -> &Path {
        self.0.executable_path()
    }
    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let identity = self.0.probe_executable(deadline).await?;
        if !supports_version(&identity.version) {
            return Err(unsupported_version());
        }
        Ok(identity)
    }
}

#[async_trait]
impl AgentDriver for OpenCodeDriver<'_> {
    fn runtime_kind(&self) -> &str {
        self.0.runtime_kind()
    }
    fn capabilities(&self) -> RuntimeCapabilities {
        RuntimeCapabilities {
            features: self.0.capabilities(),
            checkpoint: CheckpointCapability::Inline,
            cancel_reuse: CancelReuse::RequiresReplacement,
        }
    }
    async fn verify_restore_state(
        &self,
        _: &AdmissionRequest<'_>,
        state: &RuntimeStateSnapshot,
        _: Instant,
    ) -> Result<Box<dyn VerifiedAgentState>, RuntimeError> {
        Ok(Box::new(VerifiedOpenCode(verify_snapshot(state)?)))
    }
    async fn prepare_start(
        &self,
        request: &AdmissionRequest<'_>,
        restore: Option<Box<dyn VerifiedAgentState>>,
        _: Instant,
    ) -> Result<PreparedAdmission, RuntimeError> {
        let snapshot = restore
            .map(|state| {
                (state as Box<dyn std::any::Any + Send + Sync>)
                    .downcast::<VerifiedOpenCode>()
                    .map(|state| state.0)
                    .map_err(|_| invalid("Foreign OpenCode restore state"))
            })
            .transpose()?;
        let material = OpenCodeStart::prepare(request.start, snapshot, self.0.limits)?;
        Ok(PreparedAdmission {
            features: self.capabilities(),
            model_probe: ModelProbeTarget::AgentManaged,
            probe_key: None,
            material: Box::new(material),
        })
    }
    async fn start(
        &self,
        material: Box<dyn PreparedAgentStart>,
        context: DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        let prepared = (material as Box<dyn std::any::Any + Send + Sync>)
            .downcast::<OpenCodeStart>()
            .map_err(|_| invalid("Foreign OpenCode startup material"))?;
        let id = prepared.runtime_id.clone();
        platform_agent_support::validate_start_credential(
            &*context.credential,
            &id,
            context.generation,
        )?;
        if self.0.sessions.read().await.contains_key(&id) {
            return Err(busy());
        }
        let session = self
            .0
            .launch_prepared(
                *prepared,
                context.operation_backend,
                PLUGIN,
                context.network_policy,
            )
            .await?;
        self.0.sessions.write().await.insert(id, session);
        Ok(())
    }
}

#[async_trait]
impl AgentRuntime for OpenCodeRuntime {
    fn agent_driver(&self) -> Result<Box<dyn AgentDriver + '_>, RuntimeError> {
        Ok(Box::new(OpenCodeDriver(self)))
    }

    fn executable_probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Ok(self)
    }

    fn runtime_kind(&self) -> &str {
        "opencode"
    }
    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::from([RuntimeCapability::StateExport])
    }
    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let snapshot = request.state.as_ref().map(verify_snapshot).transpose()?;
        let prepared = OpenCodeStart::prepare(&request, snapshot, self.limits)?;
        platform_agent_support::start_prepared_compat(
            &OpenCodeDriver(self),
            &request.runtime_id,
            Box::new(prepared),
            context,
        )
        .await
    }
    async fn attach(&self, id: &str, context: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        let s = self.session(id).await?;
        if !Arc::ptr_eq(&s.bridge.backend, &context.operation_backend) {
            return Err(invalid("Execution backend cannot be rebound on attach"));
        }
        Ok(())
    }
    async fn check_alive(&self, id: &str) -> Result<bool, RuntimeError> {
        match self.sessions.read().await.get(id).cloned() {
            Some(s) => Ok(s
                .child
                .lock()
                .await
                .try_wait()
                .map_err(|_| failure("Cannot inspect OpenCode"))?
                .is_none()),
            None => Ok(false),
        }
    }
    async fn stop(&self, id: &str) -> Result<(), RuntimeError> {
        let s = self.session(id).await?;
        self.cancel(RuntimeCancelRequest {
            runtime_id: id.into(),
            turn_id: None,
        })
        .await?;
        let _gate = s.gate.lock().await;
        s.child.lock().await.terminate().await;
        self.sessions.write().await.remove(id);
        Ok(())
    }
    async fn submit_turn(
        &self,
        request: RuntimeTurnRequest,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        if request.reasoning_effort.is_some() {
            return Err(invalid("OpenCode does not accept reasoning overrides"));
        }
        let s = self.session(&request.runtime_id).await?;
        let gate = s.gate.clone().try_lock_owned().map_err(|_| busy())?;
        if s.poisoned.load(Ordering::Acquire) {
            return Err(failure("OpenCode session requires replacement"));
        }
        s.bridge
            .backend
            .begin_turn(&request.turn_id)
            .await
            .map_err(|_| failure("Sandbox turn could not begin"))?;
        *s.bridge.turn.write().await = Some(request.turn_id.clone());
        s.cancel.send_replace(false);
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut gate = gate;
            let before = s.messages().await;
            let turn = drive_turn(&s, &request, &tx, &mut gate);
            let driven = match s.turn_timeout {
                Some(limit) => tokio::time::timeout(limit, turn).await,
                None => Ok(turn.await),
            };
            let timed_out = driven.is_err();
            let mut result = driven.unwrap_or_else(|_| Err(failure("OpenCode turn timed out")));
            let _cancel = s.cancellation.lock().await;
            if timed_out || result.is_err() {
                if !timed_out {
                    s.poisoned.store(true, Ordering::Release);
                }
                // Retire tool admission before interrupting; completed writes remain in the sandbox.
                *s.bridge.turn.write().await = None;
                let id = s.bridge.session.read().await.clone();
                if let Err(interrupt) = s
                    .api
                    .post(&format!("/api/session/{id}/interrupt"), json!({}))
                    .await
                {
                    s.poisoned.store(true, Ordering::Release);
                    result = Err(failure(&format!(
                        "{result:?}; interrupt failed: {interrupt:?}"
                    )));
                }
                if let Err(cleanup) = s.bridge.backend.cancel_turn(&request.turn_id).await {
                    s.poisoned.store(true, Ordering::Release);
                    result = Err(failure(&format!(
                        "{result:?}; sandbox cancellation failed: {cleanup}"
                    )));
                }
            }
            // Fence new calls before draining existing backend work and publishing a terminal event.
            *s.bridge.turn.write().await = None;
            let cleanup = s.bridge.backend.finish_turn(&request.turn_id).await;
            let _activity = s.bridge.activity.write().await;
            if cleanup.is_err() {
                s.poisoned.store(true, Ordering::Release);
            }
            let after = if before.is_some() {
                s.messages().await
            } else {
                None
            };
            let messages = before.as_deref().zip(after.as_deref());
            let (usage, usage_complete) = messages
                .map(|(before, after)| turn_usage(before, after))
                .unwrap_or_default();
            let mut event = match (result, cleanup) {
                (Ok(outcome), Ok(())) => RuntimeEvent::Completed {
                    outcome,
                    usage,
                    trace: None,
                },
                (result, cleanup) => {
                    let mut details = json!({"usage_complete": usage_complete});
                    let code = if let (Ok(outcome), Err(_)) = (&result, &cleanup) {
                        details["observed_outcome"] = json!(outcome);
                        if !usage_complete {
                            details["observed_usage"] = json!(usage);
                        }
                        "operation_result_unknown"
                    } else if timed_out {
                        "deadline_exceeded"
                    } else {
                        "opencode_turn_failed"
                    };
                    let message = match cleanup {
                        Err(error) => cleanup_failure_message(
                            &error,
                            result.as_ref().err(),
                            &[&s.bridge.token, &s.api.password],
                        ),
                        Ok(()) => format!("{:?}", result.expect_err("failed turn")),
                    };
                    RuntimeEvent::Failed {
                        error: RuntimeFailure {
                            code: code.into(),
                            message,
                            retryable: false,
                            details,
                        },
                        usage,
                        trace: None,
                    }
                }
            };
            if let Some((before, after)) = messages {
                event.set_trace(turn_trace(
                    before,
                    after,
                    &[&s.bridge.token, &s.api.password],
                ));
            }
            drop(_activity);
            drop(gate);
            if !usage_complete && matches!(event, RuntimeEvent::Completed { .. }) {
                let _ = tx
                    .send(RuntimeEvent::Extension {
                        namespace: "opencode".into(),
                        payload: json!({
                            "kind": "usage_observation",
                            "status": "incomplete",
                            "observed_usage": usage,
                        }),
                    })
                    .await;
            }
            let _ = tx.send(event).await;
        });
        Ok(rx)
    }
    async fn answer_interaction(&self, _: RuntimeInteractionRequest) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "interaction".into(),
        })
    }
    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        let s = self.session(&request.runtime_id).await?;
        let _cancel = s.cancellation.lock().await;
        let mut turn = s.bridge.turn.write().await;
        let Some(active) = turn.clone() else {
            if request.turn_id.is_none() {
                s.cancel.send_replace(true);
            }
            return Ok(());
        };
        if request.turn_id.as_ref().is_some_and(|id| id != &active) {
            return Err(invalid("Cancel turn identity mismatch"));
        }
        s.bridge
            .backend
            .block_turn(&active)
            .map_err(|_| failure("Sandbox turn could not be fenced"))?;
        *turn = None;
        drop(turn);
        let id = s.bridge.session.read().await.clone();
        let interrupt = s
            .api
            .post(&format!("/api/session/{id}/interrupt"), json!({}))
            .await;
        let cleanup = s.bridge.backend.cancel_turn(&active).await;
        let _activity = s.bridge.activity.write().await;
        s.cancel.send_replace(true);
        s.poisoned.store(true, Ordering::Release);
        interrupt?;
        cleanup.map_err(|_| failure("Sandbox cancellation cleanup is unconfirmed"))?;
        Ok(())
    }
    async fn export_state(&self, id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        let s = self.session(id).await?;
        let _gate = s.gate.try_lock().map_err(|_| busy())?;
        let mut cancel = s.cancel.subscribe();
        tokio::select! {
            _ = cancel.changed() => Err(failure("OpenCode state export cancelled")),
            snapshot = async {
                let _activity = s.bridge.activity.write().await;
                s.snapshot().await
            } => snapshot,
        }
    }
}

fn turn_usage(before: &[Value], after: &[Value]) -> (RuntimeUsage, bool) {
    let ids: BTreeSet<_> = before.iter().map(|item| item["id"].as_str()).collect();
    let mut usage = RuntimeUsage::default();
    let mut complete = None;
    let add = |total: u64, count: Option<u64>| total.saturating_add(count.unwrap_or_default());
    for message in after {
        if message["type"] != "assistant" || ids.contains(&message["id"].as_str()) {
            continue;
        }
        let tokens = &message["tokens"];
        let (input, output) = (tokens["input"].as_u64(), tokens["output"].as_u64());
        complete = Some(complete.unwrap_or(true) && input.is_some() && output.is_some());
        usage.input_tokens = add(usage.input_tokens, input);
        usage.output_tokens = add(usage.output_tokens, output);
        for count in [
            &tokens["reasoning"],
            &tokens["cache"]["read"],
            &tokens["cache"]["write"],
        ] {
            usage.total_tokens = add(usage.total_tokens, count.as_u64());
        }
    }
    usage.total_tokens = usage
        .total_tokens
        .saturating_add(usage.input_tokens.saturating_add(usage.output_tokens));
    (usage, complete == Some(true))
}

fn turn_trace(before: &[Value], after: &[Value], secrets: &[&str]) -> RuntimeTurnTrace {
    let history: BTreeSet<_> = before
        .iter()
        .filter_map(|message| message["id"].as_str())
        .collect();
    let mut complete = true;
    let mut steps = Vec::new();
    for message in after
        .iter()
        .filter(|message| message["type"] == "assistant")
    {
        let Some(id) = message["id"].as_str() else {
            complete = false;
            continue;
        };
        if history.contains(id) {
            continue;
        }
        let Some(parts) = message["content"].as_array() else {
            complete = false;
            continue;
        };
        for part in parts {
            let kind = match part["type"].as_str() {
                Some("text") => RuntimeStepKind::Reply,
                Some("reasoning") => RuntimeStepKind::Thought,
                Some("tool") => RuntimeStepKind::Tool,
                _ => continue,
            };
            let mut part = part.clone();
            sanitize(&mut part, secrets);
            let mut step = RuntimeTurnStep::new(kind);
            let time = &part["time"];
            step.at = time["ran"].as_u64().or_else(|| time["created"].as_u64());
            step.duration_ms = step
                .at
                .zip(time["completed"].as_u64())
                .and_then(|(start, end)| end.checked_sub(start));
            step.timing_source = step.at.map(|_| RuntimeStepTiming::Agent);
            if kind == RuntimeStepKind::Tool {
                let state = &part["state"];
                step.tool = part["name"].as_str().map(str::to_owned);
                step.status = match state["status"].as_str() {
                    Some("streaming" | "running") => Some(RuntimeToolActivityStatus::Running),
                    Some("completed") => Some(RuntimeToolActivityStatus::Succeeded),
                    Some("error") => Some(RuntimeToolActivityStatus::Failed),
                    _ => None,
                };
                step.args_excerpt =
                    state
                        .get("input")
                        .filter(|input| !input.is_null())
                        .map(|input| {
                            input
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| input.to_string())
                        });
                step.output_excerpt = state["content"]
                    .as_array()
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| item["text"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n")
                    })
                    .filter(|text| !text.is_empty())
                    .or_else(|| state["error"]["message"].as_str().map(str::to_owned));
            } else {
                step.text_excerpt = part["text"].as_str().map(str::to_owned);
            }
            steps.push(step);
        }
    }
    RuntimeTurnTrace::new(steps, complete)
}

fn interaction_error(event: &Value) -> Option<RuntimeError> {
    let kind = event["type"].as_str()?;
    let data = &event["data"];
    let (message, name) = match kind {
        "permission.asked" => ("OpenCode asked for permission", data["action"].as_str()),
        "form.created" => (
            "OpenCode opened a form",
            data["form"]["metadata"]["kind"]
                .as_str()
                .or_else(|| data["form"]["metadata"]["integrationID"].as_str()),
        ),
        "question.asked" => ("OpenCode asked a question", Some("question")),
        _ => return None,
    };
    // Form fields and permission resources can contain credentials or user input.
    let name = name
        .filter(|name| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
        .unwrap_or("unknown");
    Some(failure(&format!("{message}: {name} ({kind})")))
}

async fn drive_turn(
    s: &Session,
    r: &RuntimeTurnRequest,
    tx: &mpsc::Sender<RuntimeEvent>,
    offsets: &mut LogOffsets,
) -> Result<RuntimeTurnOutcome, RuntimeError> {
    let id = s.bridge.session.read().await.clone();
    let response = s
        .api
        .client
        .get(format!("{}/api/event", s.api.url))
        .basic_auth("opencode", Some(&s.api.password))
        .send()
        .await
        .map_err(|error| event_stream_failure("open failed", error))?;
    if !response.status().is_success() {
        return Err(failure(&format!(
            "OpenCode event stream rejected: HTTP {}",
            response.status().as_u16()
        )));
    }
    let mut stream = response.bytes_stream();
    s.api
        .post(&format!("/api/session/{id}/prompt"), json!({"text":r.text}))
        .await?;
    let mut cancelled = s.cancel.subscribe();
    if *cancelled.borrow() {
        return Ok(RuntimeTurnOutcome::Cancelled);
    }
    let mut buffer = Vec::new();
    let mut sequence = 0;
    let mut names = HashMap::<String, String>::new();
    let mut redactor = StreamingRedactor::new(&[&s.bridge.token, &s.api.password]);
    let outcome = 'events: loop {
        let chunk = tokio::select! {
            chunk = stream.next() => chunk,
            _ = cancelled.changed() => {
                if *cancelled.borrow() { break 'events RuntimeTurnOutcome::Cancelled; }
                continue;
            }
        }
        .ok_or_else(|| failure("OpenCode event stream ended before terminal"))?
        .map_err(|error| event_stream_failure("read failed", error))?;
        let mut scan_from = buffer.len().saturating_sub(1);
        buffer.extend_from_slice(&chunk);
        while let Some(end) = buffer[scan_from..].windows(2).position(|w| w == b"\n\n") {
            let end = scan_from + end;
            scan_from = 0;
            let frame: Vec<u8> = buffer.drain(..end + 2).collect();
            let text =
                std::str::from_utf8(&frame).map_err(|_| failure("Invalid OpenCode event"))?;
            for line in text.lines().filter_map(|l| l.strip_prefix("data: ")) {
                let mut event: Value =
                    serde_json::from_str(line).map_err(|_| failure("Invalid OpenCode event"))?;
                let relevant = event["data"]["sessionID"]
                    .as_str()
                    .or_else(|| event["data"]["form"]["sessionID"].as_str())
                    == Some(&id);
                if !relevant {
                    continue;
                }
                if let Some(error) = interaction_error(&event) {
                    return Err(error);
                }
                if event["type"] == "session.text.delta" {
                    let text = event["data"]["delta"].as_str().unwrap_or("");
                    let delta = redactor.push(text.as_bytes());
                    event["data"]["delta"] = String::from_utf8_lossy(&delta).into_owned().into();
                }
                sanitize(&mut event, &[&s.bridge.token, &s.api.password]);
                let data = &event["data"];
                if data["sessionID"].as_str() != Some(&id) {
                    continue;
                }
                match event["type"].as_str().unwrap_or("") {
                    "session.text.delta" => {
                        sequence += 1;
                        tx.send(RuntimeEvent::OutputDelta {
                            stream_id: r.turn_id.clone(),
                            sequence,
                            delta: data["delta"].as_str().unwrap_or("").into(),
                        })
                        .await
                        .map_err(|_| failure("Runtime receiver closed"))?;
                    }
                    "session.tool.input.started"
                    | "session.tool.success"
                    | "session.tool.failed" => {
                        use platform_contracts_agent::{
                            RuntimeToolActivityPhase as Phase, RuntimeToolActivityStatus as Status,
                        };
                        let tool_id = data["id"].as_str().unwrap_or("").to_owned();
                        let begin = event["type"] == "session.tool.input.started";
                        if begin {
                            names.insert(
                                tool_id.clone(),
                                data["name"].as_str().unwrap_or("").into(),
                            );
                        }
                        tx.send(RuntimeEvent::ToolActivity {
                            activity_id: tool_id.clone(),
                            phase: if begin { Phase::Begin } else { Phase::End },
                            name: names.get(&tool_id).cloned().unwrap_or_default(),
                            status: if begin {
                                Status::Running
                            } else if event["type"] == "session.tool.success" {
                                Status::Succeeded
                            } else {
                                Status::Failed
                            },
                            summary: None,
                            ext: Default::default(),
                        })
                        .await
                        .map_err(|_| failure("Runtime receiver closed"))?;
                    }
                    "session.execution.succeeded" => break 'events RuntimeTurnOutcome::Complete,
                    "session.execution.interrupted" => break 'events RuntimeTurnOutcome::Cancelled,
                    "session.execution.failed" => {
                        let mut error = data["error"].clone();
                        sanitize(&mut error, &[&s.bridge.token, &s.api.password]);
                        return Err(failure(&format!("OpenCode execution failed: {error}")));
                    }
                    _ => {}
                }
            }
        }
    };
    let tail = redactor.finish();
    if !tail.is_empty() {
        sequence += 1;
        tx.send(RuntimeEvent::OutputDelta {
            stream_id: r.turn_id.clone(),
            sequence,
            delta: String::from_utf8_lossy(&tail).into_owned(),
        })
        .await
        .map_err(|_| failure("Runtime receiver closed"))?;
    }
    if *cancelled.borrow() {
        return Ok(RuntimeTurnOutcome::Cancelled);
    }
    if outcome != RuntimeTurnOutcome::Cancelled {
        s.check_logs(offsets).await?;
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests;
