use super::{
    configure_pi_launch, extract_usage, map_answer_to_pi_value, read_role, write_role, PiLlmConfig,
    PiRoleConfig, DIALOG_METHODS, EXT_NAMESPACE, PI_ROLE_FILE,
};
use platform_agent_support::{
    process::{
        create_private_dir, isolated_command, private_tempdir, probe_work_deadline,
        ControlledChild, ProcessGroup,
    },
    redact::{read_stderr, StreamingRedactor},
    trace::TurnTraceCapture,
    RuntimeHostError,
};
use platform_contracts_agent::{
    decode_worker_response, RuntimeError, RuntimeEvent, RuntimeFailure, WorkerRequest,
    WorkerResponse,
};
use platform_contracts_agent::{
    RuntimeInteractionOption, RuntimeStepKind, RuntimeToolActivityPhase, RuntimeToolActivityStatus,
    RuntimeTurnOutcome, RuntimeUsage,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::{timeout, Duration};
use uuid::Uuid;

const CONFIG_ENV: &str = "XGOVERNOR_PI_WORKER_CONFIG";
const MODEL_CONTROL_PORT: &str = "XGOVERNOR_PI_MODEL_CONTROL_PORT";
const MODEL_CONTROL_TOKEN: &str = "XGOVERNOR_PI_MODEL_CONTROL_TOKEN";
const PROCESS_DIRECTORY: &str = ".pi-process";
const RPC_RESPONSE_TIMEOUT: Duration = Duration::from_secs(15);
const NO_DISCOVERY_FLAGS: [&str; 5] = [
    "--no-extensions",
    "--no-skills",
    "--no-prompt-templates",
    "--no-themes",
    "--no-context-files",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PiWorkerConfig {
    pub runtime_id: String,
    #[serde(default)]
    pub limits: Option<platform_deployment::limits::AgentLimits>,
    pub executable: PathBuf,
    pub extension_dir: PathBuf,
    pub node_bin: Option<PathBuf>,
    pub session_dir: PathBuf,
    pub resume_session_file: Option<PathBuf>,
    pub bridge_url: String,
    pub bridge_token: String,
    pub workspace_root: String,
    pub llm: Option<PiLlmConfig>,
}

impl PiWorkerConfig {
    fn stderr_secrets(&self) -> Vec<String> {
        let mut secrets = vec![self.bridge_token.clone()];
        if let Some(key) = self.llm.as_ref().and_then(|config| config.api_key.as_ref()) {
            secrets.push(key.clone());
        }
        secrets
    }
}

struct ActiveTurn {
    turn_id: String,
    aborted: bool,
    max_turns: bool,
    pending_interactions: HashMap<String, String>,
    output_sequence: u64,
    output: [StreamingRedactor; 2],
    trace: TurnTraceCapture,
    usage: RuntimeUsage,
    usage_observed: bool,
    usage_incomplete: bool,
    model_error: Option<String>,
    model_output_limited: bool,
}

impl ActiveTurn {
    fn next_sequence(&mut self) -> u64 {
        let value = self.output_sequence;
        self.output_sequence += 1;
        value
    }
}

struct NativePi {
    runtime_id: String,
    credentials: Arc<WorkerCredentials>,
    stdin: Mutex<ChildStdin>,
    child: Mutex<ControlledChild>,
    stderr: Mutex<Option<tokio::task::JoinHandle<()>>>,
    active_turn: Mutex<Option<ActiveTurn>>,
    pending_responses: Mutex<HashMap<String, oneshot::Sender<Value>>>,
    model_control: Mutex<TcpStream>,
    responses: mpsc::UnboundedSender<WorkerResponse>,
    session_dir: PathBuf,
}

const REDACTION_MARKER: &str = "[redacted]";
const CREDENTIAL_CONFIGURATION_ERROR: &str =
    "Pi worker credentials require at least eight characters and cannot be substrings of the mask";

struct WorkerCredentials {
    literal: Vec<String>,
    rendered: Vec<String>,
}

impl WorkerCredentials {
    fn matchable(value: &str) -> bool {
        value.chars().count() >= 8
    }

    fn validate(literal: &[String]) -> Result<(), &'static str> {
        if literal
            .iter()
            .any(|value| Self::matchable(value) && REDACTION_MARKER.contains(value))
        {
            return Err(CREDENTIAL_CONFIGURATION_ERROR);
        }
        Ok(())
    }

    fn new(mut literal: Vec<String>) -> Result<Self, &'static str> {
        Self::validate(&literal)?;
        literal.retain(|value| Self::matchable(value));
        // Some diagnostics already contain JSON or Debug formatted strings.
        let rendered = literal
            .iter()
            .flat_map(|value| {
                [
                    serde_json::to_string(value).expect("credential serializes"),
                    format!("{value:?}"),
                ]
                .into_iter()
                .map(|quoted| quoted[1..quoted.len() - 1].to_owned())
            })
            .collect();
        Ok(Self { literal, rendered })
    }

    fn redactor(&self) -> StreamingRedactor {
        let secrets: Vec<_> = self.literal.iter().map(String::as_str).collect();
        StreamingRedactor::new(&secrets)
    }

    fn redact(&self, text: &str) -> String {
        let secrets: Vec<_> = self
            .literal
            .iter()
            .chain(&self.rendered)
            .map(String::as_str)
            .collect();
        let mut redactor = StreamingRedactor::new(&secrets);
        let mut redacted = redactor.push(text.as_bytes());
        redacted.extend(redactor.finish());
        String::from_utf8_lossy(&redacted).into_owned()
    }

    fn redact_value(&self, value: &mut Value) {
        match value {
            Value::String(text) => *text = self.redact(text),
            Value::Array(items) => items.iter_mut().for_each(|item| self.redact_value(item)),
            Value::Object(fields) => {
                *fields = std::mem::take(fields)
                    .into_iter()
                    .map(|(key, mut value)| {
                        self.redact_value(&mut value);
                        (self.redact(&key), value)
                    })
                    .collect();
            }
            Value::Number(_) | Value::Bool(_) => {
                if self.literal.contains(&value.to_string()) {
                    *value = Value::String(REDACTION_MARKER.into());
                }
            }
            Value::Null => {}
        }
    }

    fn response_line(&self, response: WorkerResponse) -> Result<String, String> {
        let invalid = |_| "Pi worker response conflicts with credential redaction".to_string();
        let mut value = serde_json::to_value(response).map_err(invalid)?;
        self.redact_value(&mut value);
        let line = value.to_string();
        // A credential that overlaps a reserved field can invalidate the wire shape.
        let decoded = decode_worker_response(&line).map_err(invalid)?;
        if serde_json::to_value(decoded).map_err(invalid)? != value {
            return Err("Pi worker response conflicts with credential redaction".into());
        }
        Ok(line + "\n")
    }
}

#[test]
fn response_redaction_handles_booleans_and_reserved_collisions() {
    let credentials = WorkerCredentials {
        literal: vec!["true".into(), "ready".into()],
        rendered: Vec::new(),
    };
    let mut payload = json!({"probe":true});
    credentials.redact_value(&mut payload);
    assert_eq!(payload, json!({"probe":"[redacted]"}));
    assert!(credentials.response_line(WorkerResponse::Ready).is_err());
}

#[tokio::test]
async fn worker_accepts_short_credentials_and_rejects_marker_substrings() {
    use std::os::unix::fs::PermissionsExt;

    let directory = tempfile::tempdir().unwrap();
    let mut config = PiWorkerConfig {
        limits: Default::default(),
        runtime_id: String::new(),
        executable: PathBuf::new(),
        extension_dir: PathBuf::new(),
        node_bin: None,
        session_dir: directory.path().into(),
        resume_session_file: None,
        bridge_url: String::new(),
        bridge_token: String::new(),
        workspace_root: String::new(),
        llm: None,
    };
    for secret in ["redacted", "[redacted", "redacted]", "[redacted]"] {
        config.bridge_token = secret.into();
        assert!(WorkerCredentials::new(config.stderr_secrets()).is_err());
        assert!(matches!(
            spawn_worker_process(&PathBuf::new(), &config, None).await,
            Err(RuntimeHostError::InvalidRequest { message }) if message == CREDENTIAL_CONFIGURATION_ERROR
        ));
    }
    assert!(!directory.path().join(PROCESS_DIRECTORY).exists());
    let credentials =
        WorkerCredentials::new(["EMPTY", "ready", "12345678"].map(String::from).to_vec()).unwrap();
    assert_eq!(credentials.redact("EMPTY 12345678"), "EMPTY [redacted]");
    assert!(credentials.response_line(WorkerResponse::Ready).is_ok());
    config.bridge_token = "EMPTY".into();
    let executable = directory.path().join("fake-worker");
    let script = "#!/bin/sh\nprintf '%s\\n' '{\"kind\":\"ready\"}'\n";
    std::fs::write(&executable, script).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let (mut child, _, _) = spawn_worker_process(&executable, &config, None)
        .await
        .unwrap();
    assert!(child.wait().await.unwrap().success());
}

pub(crate) async fn spawn_worker_process(
    worker_executable: &PathBuf,
    config: &PiWorkerConfig,
    probe_deadline: Option<std::time::Instant>,
) -> Result<(ControlledChild, ChildStdin, BufReader<ChildStdout>), RuntimeHostError> {
    WorkerCredentials::validate(&config.stderr_secrets()).map_err(|message| {
        RuntimeHostError::InvalidRequest {
            message: message.into(),
        }
    })?;
    let config_json =
        serde_json::to_string(config).map_err(|error| RuntimeHostError::Internal {
            message: format!("failed to serialize Pi worker config: {error}"),
        })?;
    let process_dir = config.session_dir.join(PROCESS_DIRECTORY);
    create_private_process_dir(&process_dir)
        .await
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!("could not prepare private Pi process directory: {error}"),
        })?;
    let mut command =
        isolated_pi_command(worker_executable, &process_dir, config.node_bin.as_deref()).map_err(
            |error| RuntimeHostError::Unavailable {
                message: error.to_string(),
            },
        )?;
    command
        .arg("--pi-worker")
        .env(CONFIG_ENV, config_json)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // The worker owns the group so cancellation also reaches native Pi.
    let mut child = ControlledChild::spawn(&mut command, ProcessGroup::Own).map_err(|error| {
        RuntimeHostError::Unavailable {
            message: format!(
                "failed to spawn Pi worker '{}': {error}",
                worker_executable.display()
            ),
        }
    })?;
    let stdin = child.stdin.take().expect("Pi worker stdin was piped");
    let stdout = child.stdout.take().expect("Pi worker stdout was piped");
    let stderr = child.stderr.take().expect("Pi worker stderr was piped");
    let mut secrets = config.stderr_secrets();
    secrets.retain(|value| WorkerCredentials::matchable(value));
    tokio::spawn(async move {
        let secrets = secrets.iter().map(String::as_str).collect::<Vec<_>>();
        if let Ok(output) = read_stderr(stderr, &secrets).await {
            if !output.is_empty() {
                tracing::debug!(%output, "Pi worker stderr");
            }
        }
    });
    let mut stdout = BufReader::new(stdout);
    let mut ready = String::new();
    let timeout_at = probe_deadline.map_or_else(
        || std::time::Instant::now() + Duration::from_secs(20),
        probe_work_deadline,
    );
    let readiness = tokio::time::timeout_at(timeout_at.into(), stdout.read_line(&mut ready)).await;
    if let Some(deadline) = probe_deadline {
        if !matches!(readiness, Ok(Ok(_)))
            || !matches!(
                platform_contracts_agent::decode_worker_response(&ready),
                Ok(WorkerResponse::Ready)
            )
        {
            child
                .reap_probe(deadline)
                .await
                .map_err(RuntimeHostError::from)?;
        }
    }
    readiness
        .map_err(|_| RuntimeHostError::Unavailable {
            message: "Pi worker readiness timed out".into(),
        })?
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!("failed to read Pi worker readiness: {error}"),
        })?;
    match platform_contracts_agent::decode_worker_response(&ready) {
        Ok(WorkerResponse::Ready) => Ok((child, stdin, stdout)),
        Ok(WorkerResponse::Error { error }) => Err(RuntimeHostError::Unavailable {
            message: format!("Pi worker startup failed: {error:?}"),
        }),
        Ok(other) => Err(RuntimeHostError::Unavailable {
            message: format!("Pi worker sent unexpected readiness response: {other:?}"),
        }),
        Err(error) => Err(RuntimeHostError::Unavailable {
            message: format!("invalid Pi worker readiness response: {error}"),
        }),
    }
}

pub async fn run_worker_from_env() -> Result<(), String> {
    let raw = std::env::var(CONFIG_ENV).map_err(|error| error.to_string())?;
    let config: PiWorkerConfig = serde_json::from_str(&raw).map_err(|error| error.to_string())?;
    let (response_tx, response_rx) = mpsc::unbounded_channel();
    let token = Uuid::new_v4().to_string();
    let mut secrets = config.stderr_secrets();
    secrets.push(token.clone());
    let credentials = Arc::new(WorkerCredentials::new(secrets).map_err(str::to_owned)?);
    let mut writer = tokio::spawn(write_responses(response_rx, credentials.clone()));
    let native = match spawn_native_pi(&config, response_tx.clone(), credentials, &token).await {
        Ok(native) => native,
        Err(message) => {
            let _ = response_tx.send(WorkerResponse::Error {
                error: RuntimeError::WorkerUnavailable {
                    message,
                    retryable: true,
                },
            });
            drop(response_tx);
            return writer.await.map_err(|error| error.to_string())?;
        }
    };
    let stdout = native
        .child
        .lock()
        .await
        .stdout
        .take()
        .ok_or_else(|| "Pi stdout was not piped".to_string())?;
    let reader_native = Arc::clone(&native);
    let reader = tokio::spawn(async move { read_native_events(reader_native, stdout).await });
    // Spawn success is not readiness: the native process may fail during
    // initialization. A local RPC response validates startup without a model call.
    let initialization = async {
        write_native_for_response(
            &native,
            json!({"type":"get_state","id":format!("startup-{}",Uuid::new_v4())}),
        )
        .await?;
        if let Some(config) = &config.llm {
            configure_instance_llm(&native, config).await?;
        }
        Ok::<(), String>(())
    }
    .await;
    if let Err(message) = initialization {
        let _ = response_tx.send(WorkerResponse::Error {
            error: RuntimeError::WorkerUnavailable {
                message,
                retryable: true,
            },
        });
        {
            let mut child = native.child.lock().await;
            child.terminate().await;
        }
        let _ = reader.await;
        drop(native);
        drop(response_tx);
        return writer.await.map_err(|error| error.to_string())?;
    }
    let _ = response_tx.send(WorkerResponse::Ready);

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let writer_exit = loop {
        let line = tokio::select! {
            result = &mut writer => break Some(result),
            line = lines.next_line() => line,
        };
        let Ok(Some(line)) = line else { break None };
        let request = match serde_json::from_str(&line) {
            Ok(request) => request,
            Err(_) => {
                let _ = response_tx.send(WorkerResponse::Error {
                    error: RuntimeError::InvalidRequest {
                        code: "invalid_worker_request".into(),
                        message: "invalid Pi worker request".into(),
                    },
                });
                continue;
            }
        };
        let shutdown = matches!(request, WorkerRequest::Shutdown);
        if let Err(error) = handle_worker_request(&native, request).await {
            emit_error(&native, error);
        }
        if shutdown {
            break None;
        }
    };

    native.active_turn.lock().await.take();
    {
        let mut child = native.child.lock().await;
        child.terminate().await;
    }
    let _ = reader.await;
    drop(native);
    drop(response_tx);
    match writer_exit {
        Some(result) => result,
        None => writer.await,
    }
    .map_err(|error| error.to_string())?
}

async fn write_responses(
    mut responses: mpsc::UnboundedReceiver<WorkerResponse>,
    credentials: Arc<WorkerCredentials>,
) -> Result<(), String> {
    let mut stdout = tokio::io::stdout();
    while let Some(response) = responses.recv().await {
        let line = credentials.response_line(response)?;
        stdout
            .write_all(line.as_bytes())
            .await
            .map_err(|error| error.to_string())?;
        stdout.flush().await.map_err(|error| error.to_string())?;
    }
    Ok(())
}

async fn create_private_process_dir(path: &Path) -> std::io::Result<()> {
    match create_private_dir(path).await {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    let metadata = tokio::fs::symlink_metadata(path).await?;
    let private = metadata.is_dir();
    #[cfg(unix)]
    let private = {
        use std::os::unix::fs::PermissionsExt as _;
        private && metadata.permissions().mode() & 0o077 == 0
    };
    if !private {
        return Err(std::io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(crate) fn isolated_pi_command(
    executable: &Path,
    directory: &Path,
    node_bin: Option<&Path>,
) -> std::io::Result<Command> {
    let path = std::env::join_paths(node_bin.into_iter().chain([
        Path::new("/usr/local/bin"),
        Path::new("/usr/bin"),
        Path::new("/bin"),
    ]))
    .map_err(std::io::Error::other)?;
    let mut command = isolated_command(executable, directory, path);
    command
        .env("HOME", directory)
        .env("XDG_CONFIG_HOME", directory)
        .env("XDG_CACHE_HOME", directory)
        .env("XDG_DATA_HOME", directory)
        .env("XDG_STATE_HOME", directory)
        .env("PI_OFFLINE", "1");
    Ok(command)
}

#[cfg(test)]
#[tokio::test]
async fn isolated_launcher_finds_the_pinned_user_node() {
    use std::os::unix::fs::PermissionsExt;

    let user_bin = tempfile::tempdir().unwrap();
    let node = user_bin.path().join("node");
    std::fs::write(&node, "#!/bin/sh\nprintf '%s' pinned-node\n").unwrap();
    std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o700)).unwrap();
    let home = tempfile::tempdir().unwrap();
    let mut command = isolated_pi_command(
        Path::new("/usr/bin/env"),
        home.path(),
        Some(user_bin.path()),
    )
    .unwrap();
    command.arg("node").stdout(Stdio::piped());
    let mut child = ControlledChild::spawn(&mut command, ProcessGroup::Own).unwrap();
    let mut output = Vec::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_end(&mut output)
        .await
        .unwrap();
    assert!(child.wait().await.unwrap().success());
    assert_eq!(output, b"pinned-node");
}

async fn spawn_native_pi(
    config: &PiWorkerConfig,
    responses: mpsc::UnboundedSender<WorkerResponse>,
    credentials: Arc<WorkerCredentials>,
    token: &str,
) -> Result<Arc<NativePi>, String> {
    read_role(&config.session_dir)
        .await
        .map_err(|error| error.to_string())?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(|_| "could not open Pi model control channel".to_string())?;
    let address = listener
        .local_addr()
        .map_err(|_| "could not determine Pi model control address".to_string())?;
    let mut command = isolated_pi_command(
        &config.executable,
        &config.session_dir.join(PROCESS_DIRECTORY),
        config.node_bin.as_deref(),
    )
    .map_err(|error| error.to_string())?;
    command
        .args(NO_DISCOVERY_FLAGS)
        .arg("--mode")
        .arg("rpc")
        .arg("-e")
        .arg(config.extension_dir.join("index.ts"))
        .arg("--session-dir")
        .arg(&config.session_dir)
        .env(MODEL_CONTROL_PORT, address.port().to_string())
        .env(MODEL_CONTROL_TOKEN, token)
        .env("XGOVERNOR_BRIDGE_URL", &config.bridge_url)
        .env("XGOVERNOR_BRIDGE_TOKEN", &config.bridge_token)
        .env("XGOVERNOR_WORKSPACE_ROOT", &config.workspace_root)
        .env(
            "XGOVERNOR_PI_ROLE_FILE",
            config.session_dir.join(PI_ROLE_FILE),
        );
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(session_file) = &config.resume_session_file {
        command.arg("--session").arg(session_file);
    }
    configure_pi_launch(
        &mut command,
        &config.session_dir,
        config.llm.as_ref(),
        true,
        config.limits,
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut child =
        ControlledChild::spawn(&mut command, ProcessGroup::Inherited).map_err(|error| {
            format!(
                "failed to spawn Pi executable '{}': {error}",
                config.executable.display()
            )
        })?;
    // Tokio closes the child's owned stdin when wait starts. The protocol
    // needs the pipe after control authentication wins the race.
    let stdin = child.stdin.take().expect("Pi stdin was piped");
    let stderr = child.stderr.take().expect("Pi stderr was piped");
    let stderr_credentials = credentials.clone();
    let stderr = tokio::spawn(async move {
        let secrets: Vec<_> = stderr_credentials
            .literal
            .iter()
            .map(String::as_str)
            .collect();
        if let Ok(output) = read_stderr(stderr, &secrets).await {
            if !output.is_empty() {
                // This worker's stderr is itself piped to the supervisor.
                let _ = tokio::io::stderr().write_all(output.as_bytes()).await;
            }
        }
    });
    let connect_control = timeout(RPC_RESPONSE_TIMEOUT, async {
        loop {
            let (mut stream, _) = listener.accept().await.ok()?;
            let mut received = [0; 36];
            let matched = timeout(Duration::from_millis(500), stream.read_exact(&mut received))
                .await
                .is_ok_and(|result| result.is_ok())
                && received.as_slice() == token.as_bytes();
            if matched {
                return Some(stream);
            }
        }
    });
    let model_control = tokio::select! {
        stream = connect_control => stream
            .ok()
            .flatten()
            .ok_or_else(|| "Pi extension did not establish its model control channel".to_string())?,
        _ = child.wait() => return Err("Pi exited before establishing its model control channel".into()),
    };
    Ok(Arc::new(NativePi {
        runtime_id: config.runtime_id.clone(),
        credentials,
        stdin: Mutex::new(stdin),
        child: Mutex::new(child),
        stderr: Mutex::new(Some(stderr)),
        active_turn: Mutex::new(None),
        pending_responses: Mutex::new(HashMap::new()),
        model_control: Mutex::new(model_control),
        responses,
        session_dir: config.session_dir.clone(),
    }))
}

async fn handle_worker_request(
    native: &Arc<NativePi>,
    request: WorkerRequest,
) -> Result<(), RuntimeError> {
    let request_runtime_id = match &request {
        WorkerRequest::SubmitTurn(request) => Some(request.runtime_id.as_str()),
        WorkerRequest::AnswerInteraction(request) => Some(request.runtime_id.as_str()),
        WorkerRequest::Cancel(request) => Some(request.runtime_id.as_str()),
        WorkerRequest::LoadState(_) | WorkerRequest::Shutdown => None,
    };
    if request_runtime_id.is_some_and(|runtime_id| runtime_id != native.runtime_id) {
        return Err(RuntimeError::InvalidRequest {
            code: "runtime_mismatch".into(),
            message: format!(
                "request runtime '{}' does not match Pi worker runtime '{}'",
                request_runtime_id.unwrap_or_default(),
                native.runtime_id
            ),
        });
    }

    match request {
        WorkerRequest::SubmitTurn(request) => {
            if let Some(value) = request.ext.get(EXT_NAMESPACE) {
                super::reject_launch_overrides(value).map_err(super::RuntimeError::from)?;
            }
            let context_path = native.session_dir.join("xgovernor-turn.json");
            let pending = context_path.with_extension("pending");
            tokio::fs::write(
                &pending,
                serde_json::to_vec(&serde_json::json!({"turn_id":request.turn_id})).unwrap(),
            )
            .await
            .map_err(|e| RuntimeError::WorkerUnavailable {
                message: e.to_string(),
                retryable: true,
            })?;
            tokio::fs::rename(&pending, &context_path)
                .await
                .map_err(|e| RuntimeError::WorkerUnavailable {
                    message: e.to_string(),
                    retryable: true,
                })?;
            if let Some(value) = request.ext.get(EXT_NAMESPACE) {
                let next: PiRoleConfig = serde_json::from_value(value.clone()).map_err(|e| {
                    RuntimeError::InvalidRequest {
                        code: "pi_role_configuration".into(),
                        message: e.to_string(),
                    }
                })?;
                next.validate().map_err(|e| RuntimeError::InvalidRequest {
                    code: "pi_role_configuration".into(),
                    message: e.to_string(),
                })?;
                let mut role = read_role(&native.session_dir).await.map_err(|e| {
                    RuntimeError::WorkerUnavailable {
                        message: e.to_string(),
                        retryable: true,
                    }
                })?;
                role.merge(next);
                write_role(&native.session_dir, &role).await.map_err(|e| {
                    RuntimeError::WorkerUnavailable {
                        message: e.to_string(),
                        retryable: true,
                    }
                })?;
            }
            let mut active = native.active_turn.lock().await;
            if let Some(existing) = active.as_ref() {
                Err(RuntimeError::Conflict {
                    code: "active_turn".into(),
                    message: format!("Pi worker already has active turn '{}'", existing.turn_id),
                })
            } else {
                *active = Some(ActiveTurn {
                    turn_id: request.turn_id.clone(),
                    aborted: false,
                    max_turns: false,
                    pending_interactions: HashMap::new(),
                    output_sequence: 0,
                    trace: TurnTraceCapture::default(),
                    output: [native.credentials.redactor(), native.credentials.redactor()],
                    usage: RuntimeUsage::default(),
                    usage_observed: false,
                    usage_incomplete: false,
                    model_error: None,
                    model_output_limited: false,
                });
                drop(active);
                write_native(
                    native,
                    &json!({"type": "prompt", "id": request.turn_id, "message": request.text}),
                )
                .await
                .map_err(worker_unavailable)
            }
        }
        WorkerRequest::AnswerInteraction(request) => {
            let method = {
                let mut active = native.active_turn.lock().await;
                let turn = active.as_mut().ok_or_else(|| RuntimeError::Conflict {
                    code: "no_active_turn".into(),
                    message: "Pi worker has no active turn".into(),
                });
                match turn {
                    Ok(turn) if turn.turn_id == request.turn_id => turn
                        .pending_interactions
                        .remove(&request.interaction_id)
                        .ok_or_else(|| RuntimeError::Conflict {
                            code: "interaction_not_pending".into(),
                            message: format!(
                                "interaction '{}' is not pending",
                                request.interaction_id
                            ),
                        }),
                    Ok(_) => Err(RuntimeError::Conflict {
                        code: "turn_mismatch".into(),
                        message: format!("turn '{}' is not active", request.turn_id),
                    }),
                    Err(error) => Err(error),
                }
            }?;
            let value = map_answer_to_pi_value(&method, &request.answer).map_err(|error| {
                RuntimeError::InvalidRequest {
                    code: "invalid_interaction_answer".into(),
                    message: error.to_string(),
                }
            })?;
            write_native(
                native,
                &json!({"type": "extension_ui_response", "id": request.interaction_id, "value": value}),
            )
            .await
            .map_err(worker_unavailable)
        }
        WorkerRequest::Cancel(request) => {
            let should_abort = {
                let mut active = native.active_turn.lock().await;
                match active.as_mut() {
                    Some(turn)
                        if request
                            .turn_id
                            .as_deref()
                            .is_none_or(|turn_id| turn_id == turn.turn_id) =>
                    {
                        turn.aborted = true;
                        true
                    }
                    _ => false,
                }
            };
            if should_abort {
                write_native(native, &json!({"type": "abort"}))
                    .await
                    .map_err(worker_unavailable)
            } else {
                Ok(())
            }
        }
        WorkerRequest::LoadState(_) => Err(RuntimeError::UnsupportedCapability {
            capability: "state_export".into(),
        }),
        WorkerRequest::Shutdown => Ok(()),
    }
}

fn worker_unavailable(error: std::io::Error) -> RuntimeError {
    RuntimeError::WorkerUnavailable {
        message: format!("Pi native RPC write failed: {error}"),
        retryable: true,
    }
}

fn emit_error(native: &NativePi, error: RuntimeError) {
    let _ = native.responses.send(WorkerResponse::Error { error });
}

async fn write_native(native: &NativePi, command: &Value) -> std::io::Result<()> {
    let mut line = serde_json::to_string(command).expect("Pi command must serialize");
    line.push('\n');
    let mut stdin = native.stdin.lock().await;
    stdin.write_all(line.as_bytes()).await?;
    stdin.flush().await
}

async fn write_native_for_response(native: &NativePi, command: Value) -> Result<Value, String> {
    let id = command
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| "correlated Pi command is missing an id".to_string())?
        .to_string();
    let (tx, rx) = oneshot::channel();
    native.pending_responses.lock().await.insert(id.clone(), tx);
    if let Err(error) = write_native(native, &command).await {
        native.pending_responses.lock().await.remove(&id);
        return Err(format!(
            "failed to write correlated Pi RPC command: {error}"
        ));
    }
    let response = timeout(RPC_RESPONSE_TIMEOUT, rx)
        .await
        .map_err(|_| "timed out waiting for Pi RPC response".to_string())?
        .map_err(|_| "Pi exited before replying to RPC command".to_string())?;
    if !response
        .get("success")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let message = response["error"]
            .as_str()
            .unwrap_or("Pi rejected model configuration");
        return Err(message.into());
    }
    Ok(response)
}

async fn configure_instance_llm(native: &NativePi, config: &PiLlmConfig) -> Result<(), String> {
    let mut frame = serde_json::to_vec(config).expect("PiLlmConfig always serializes");
    frame.push(b'\n');
    timeout(RPC_RESPONSE_TIMEOUT, async {
        let mut socket = native.model_control.lock().await;
        socket.write_all(&frame).await?;
        socket.read_u8().await
    })
    .await
    .map_err(|_| "Pi model control deadline elapsed".to_string())?
    .map_err(|_| "Pi model control channel closed".to_string())
    .and_then(|status| {
        if status == 1 {
            Ok(())
        } else {
            Err("Pi extension rejected the resolved model".to_string())
        }
    })?;
    write_native_for_response(
        native,
        json!({
            "id": format!("xgovernor-set-model-{}", Uuid::new_v4()),
            "type": "set_model",
            "provider": config.provider,
            "modelId": config.model,
        }),
    )
    .await?;
    super::persist_llm_config(&native.session_dir, config)
        .await
        .map_err(|error| error.to_string())
}

async fn read_native_events(native: Arc<NativePi>, stdout: ChildStdout) {
    let mut lines = BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(message) = serde_json::from_str::<Value>(&line) {
            handle_native_message(&native, message).await;
        }
    }
    if let Some(mut stderr) = native.stderr.lock().await.take() {
        if timeout(Duration::from_secs(1), &mut stderr).await.is_err() {
            stderr.abort();
        }
    }
    native.pending_responses.lock().await.clear();
    if native.active_turn.lock().await.take().is_some() {
        emit_error(
            &native,
            RuntimeError::WorkerUnavailable {
                message: "Pi process exited before the turn reached a terminal state".into(),
                retryable: true,
            },
        );
    }
}

async fn handle_native_message(native: &NativePi, message: Value) {
    match message.get("type").and_then(Value::as_str).unwrap_or("") {
        "response" => handle_response(native, &message).await,
        "message_update" => handle_message_update(native, &message).await,
        "message_end" => handle_message_end(native, &message).await,
        "tool_execution_start" => handle_tool_start(native, &message).await,
        "tool_execution_end" => handle_tool_end(native, &message).await,
        "extension_ui_request" => handle_interaction(native, &message).await,
        "extension_error" => {
            // Native Pi may keep its RPC process alive without agent_settled
            // after an extension fails. Surface the error on the worker
            // protocol; the supervisor retires this worker before forwarding
            // the failed terminal, preventing late events from reaching a
            // subsequent turn.
            native.active_turn.lock().await.take();
            native.pending_responses.lock().await.clear();
            // Startup has no registered supervisor instance yet, so also stop
            // the native child here rather than leaving it alive on Ready failure.
            let _ = native.child.lock().await.start_kill();
            emit_error(
                native,
                RuntimeError::WorkerUnavailable {
                    message: format!(
                        "Pi extension '{}' failed during '{}': {}",
                        message
                            .get("extensionPath")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown"),
                        message
                            .get("event")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown"),
                        message
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown extension error")
                    ),
                    retryable: true,
                },
            );
        }
        "agent_settled" => handle_settled(native, &message).await,
        _ => {}
    }
}

fn emit_event(native: &NativePi, event: RuntimeEvent) {
    let _ = native.responses.send(WorkerResponse::Event { event });
}

fn emit_text(native: &NativePi, turn: &mut ActiveTurn, thought: bool, bytes: Vec<u8>) {
    if !bytes.is_empty() {
        emit_event(
            native,
            RuntimeEvent::OutputDelta {
                stream_id: if thought { "thinking" } else { "assistant" }.into(),
                sequence: turn.next_sequence(),
                delta: String::from_utf8_lossy(&bytes).into_owned(),
            },
        );
    }
}

async fn handle_response(native: &NativePi, message: &Value) {
    if let Some(id) = message.get("id").and_then(Value::as_str) {
        if let Some(waiter) = native.pending_responses.lock().await.remove(id) {
            let _ = waiter.send(message.clone());
            return;
        }
    }
    if message.get("command").and_then(Value::as_str) == Some("prompt")
        && !message
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(true)
        && native.active_turn.lock().await.take().is_some()
    {
        emit_event(
            native,
            RuntimeEvent::Failed {
                error: RuntimeFailure {
                    code: "pi_prompt_rejected".into(),
                    message: message
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("Pi rejected the prompt command")
                        .into(),
                    retryable: false,
                    details: message.clone(),
                },
                usage: RuntimeUsage::default(),
                trace: None,
            },
        );
    }
}

// Count only finalized responses emitted while this submitted turn is active.
// Restored session history and agent_end snapshots are deliberately not scanned:
// they can contain responses already charged by an earlier turn or checkpoint.
async fn handle_message_end(native: &NativePi, event: &Value) {
    let Some(message) = event.get("message") else {
        return;
    };
    if message.get("role").and_then(Value::as_str) != Some("assistant") {
        return;
    }
    let mut active = native.active_turn.lock().await;
    let Some(turn) = active.as_mut() else { return };
    if turn.max_turns {
        return;
    }
    let reason = message.get("stopReason").and_then(Value::as_str);
    turn.model_output_limited = reason == Some("length");
    turn.model_error = if reason == Some("error") {
        Some(
            message
                .get("errorMessage")
                .and_then(Value::as_str)
                .unwrap_or("Pi model response failed")
                .to_owned(),
        )
    } else {
        None
    };
    let Some(usage) = extract_usage(message) else {
        turn.usage_incomplete = true;
        return;
    };
    turn.usage_observed = true;
    turn.usage.input_tokens = turn.usage.input_tokens.saturating_add(usage.input_tokens);
    turn.usage.output_tokens = turn.usage.output_tokens.saturating_add(usage.output_tokens);
    turn.usage.total_tokens = turn.usage.total_tokens.saturating_add(usage.total_tokens);
}

async fn handle_message_update(native: &NativePi, message: &Value) {
    let Some(event) = message.get("assistantMessageEvent") else {
        return;
    };
    let kind = event.get("type").and_then(Value::as_str).unwrap_or("");
    let Some(delta) = event.get("delta").and_then(Value::as_str) else {
        return;
    };
    if !matches!(kind, "text_delta" | "thinking_delta") {
        return;
    }
    let mut active = native.active_turn.lock().await;
    let Some(turn) = active.as_mut() else { return };
    let thought = kind == "thinking_delta";
    turn.trace.text(
        if thought {
            RuntimeStepKind::Thought
        } else {
            RuntimeStepKind::Reply
        },
        delta,
    );
    let bytes = turn.output[usize::from(thought)].push(delta.as_bytes());
    emit_text(native, turn, thought, bytes);
}

async fn handle_tool_start(native: &NativePi, message: &Value) {
    let Some(activity_id) = message.get("toolCallId").and_then(Value::as_str) else {
        return;
    };
    let mut active = native.active_turn.lock().await;
    let Some(turn) = active.as_mut() else { return };
    let name = message["toolName"].as_str();
    let args = tool_excerpt(message, "args");
    turn.trace.start_tool(activity_id, name, args);
    emit_event(
        native,
        RuntimeEvent::ToolActivity {
            activity_id: activity_id.into(),
            phase: RuntimeToolActivityPhase::Begin,
            name: message
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .into(),
            status: RuntimeToolActivityStatus::Running,
            summary: message.get("args").map(Value::to_string),
            ext: Default::default(),
        },
    );
}

async fn handle_tool_end(native: &NativePi, message: &Value) {
    let Some(activity_id) = message.get("toolCallId").and_then(Value::as_str) else {
        return;
    };
    let mut active = native.active_turn.lock().await;
    let Some(turn) = active.as_mut() else { return };
    let name = message["toolName"].as_str();
    let status = message["isError"].as_bool().map(|is_error| {
        if is_error {
            RuntimeToolActivityStatus::Failed
        } else {
            RuntimeToolActivityStatus::Succeeded
        }
    });
    turn.trace.finish_tool(
        activity_id,
        name,
        status,
        tool_excerpt(message, "args"),
        tool_excerpt(message, "result"),
    );
    emit_event(
        native,
        RuntimeEvent::ToolActivity {
            activity_id: activity_id.into(),
            phase: RuntimeToolActivityPhase::End,
            name: message
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .into(),
            status: if message
                .get("isError")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                RuntimeToolActivityStatus::Failed
            } else {
                RuntimeToolActivityStatus::Succeeded
            },
            summary: message.get("result").map(Value::to_string),
            ext: Default::default(),
        },
    );
}

fn tool_excerpt(message: &Value, field: &str) -> Option<String> {
    message
        .get(field)
        .filter(|value| !value.is_null())
        .map(Value::to_string)
}

async fn handle_interaction(native: &NativePi, message: &Value) {
    if message["method"] == "notify" {
        if let Some(notice) = message["message"]
            .as_str()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
        {
            if notice["type"] == "xgovernor_max_turns" {
                if let Some(turn) = native.active_turn.lock().await.as_mut() {
                    if notice["turn_id"].as_str() == Some(&turn.turn_id) {
                        turn.max_turns = true;
                    }
                }
                return;
            }
        }
    }
    let Some(id) = message.get("id").and_then(Value::as_str) else {
        return;
    };
    let Some(method) = message.get("method").and_then(Value::as_str) else {
        return;
    };
    let params = message.get("params").cloned().unwrap_or(Value::Null);
    if !DIALOG_METHODS.contains(&method) {
        emit_event(
            native,
            RuntimeEvent::Extension {
                namespace: "pi.ui".into(),
                payload: json!({"method": method, "params": params}),
            },
        );
        return;
    }
    let mut active = native.active_turn.lock().await;
    let Some(turn) = active.as_mut() else { return };
    turn.pending_interactions
        .insert(id.to_string(), method.to_string());
    let options = params
        .get("options")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .enumerate()
                .filter_map(|(index, option)| match option {
                    Value::String(text) => Some(RuntimeInteractionOption {
                        id: text.clone(),
                        label: text.clone(),
                        description: None,
                        value: option.clone(),
                    }),
                    Value::Object(_) => Some(RuntimeInteractionOption {
                        id: option
                            .get("id")
                            .or_else(|| option.get("value"))
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| index.to_string()),
                        label: option
                            .get("label")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .into(),
                        description: None,
                        value: option.clone(),
                    }),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    emit_event(
        native,
        RuntimeEvent::InteractionRequested {
            interaction_id: id.into(),
            interaction_kind: method.into(),
            prompt: params
                .get("message")
                .or_else(|| params.get("prompt"))
                .and_then(Value::as_str)
                .unwrap_or(method)
                .into(),
            options,
            ext: Default::default(),
        },
    );
}

async fn handle_settled(native: &NativePi, message: &Value) {
    let Some(mut turn) = native.active_turn.lock().await.take() else {
        return;
    };
    for thought in [false, true] {
        let bytes = turn.output[usize::from(thought)].finish();
        emit_text(native, &mut turn, thought, bytes);
    }
    let usage = turn.usage;
    let model_error = turn.model_error.map(Value::String);
    let error = message
        .get("error")
        .filter(|value| !value.is_null())
        .cloned()
        .or(model_error)
        .filter(|_| !turn.aborted && !turn.max_turns);
    let complete = turn.usage_observed && !turn.usage_incomplete;
    let mut event = if error.is_some() || !complete {
        let (code, reason) = match (turn.aborted, error.as_ref()) {
            (true, _) => (
                "cancelled",
                "Pi turn cancelled before reporting final usage".into(),
            ),
            (_, Some(error)) => (
                "pi_agent_error",
                error
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| error.to_string()),
            ),
            _ => (
                "pi_usage_incomplete",
                "Pi did not report complete turn usage".into(),
            ),
        };
        let mut details = error.unwrap_or(Value::Null);
        if !complete {
            details = json!({"usage_complete": false});
            if turn.usage_observed {
                details["observed_usage"] = json!(usage);
            }
        }
        RuntimeEvent::Failed {
            error: RuntimeFailure {
                code: code.into(),
                message: reason,
                retryable: false,
                details,
            },
            usage,
            trace: None,
        }
    } else {
        RuntimeEvent::Completed {
            outcome: if turn.aborted {
                RuntimeTurnOutcome::Cancelled
            } else if turn.max_turns {
                RuntimeTurnOutcome::MaxTurns
            } else if turn.model_output_limited {
                RuntimeTurnOutcome::ModelOutputLimit
            } else {
                RuntimeTurnOutcome::Complete
            },
            usage,
            trace: None,
        }
    };
    event.set_trace(turn.trace.finish(true));
    emit_event(native, event);
}

/// Use the same Pi provider implementation as real turns, without loading
/// workspace resources, bridge tools or creating business conversation history.
pub(crate) async fn probe_llm(
    executable: &Path,
    extension_dir: &Path,
    node_bin: Option<&Path>,
    config: &PiLlmConfig,
    deadline: std::time::Instant,
) -> Result<(), RuntimeError> {
    let setup_error = |_| RuntimeError::InvalidRequest {
        code: "llm_config".into(),
        message: "Failed to start isolated Pi model probe".into(),
    };
    let dir = private_tempdir("pi-probe-", None).map_err(setup_error)?;
    let mut command = isolated_pi_command(executable, dir.path(), node_bin).map_err(setup_error)?;
    command
        .args(["--mode", "rpc", "--no-session", "--no-tools"])
        .args(NO_DISCOVERY_FLAGS)
        .arg("-e")
        .arg(extension_dir.join("probe.ts"))
        .env("XGOVERNOR_PI_PROBE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    configure_pi_launch(&mut command, dir.path(), Some(config), false, None)
        .await
        .map_err(super::RuntimeError::from)?;
    let mut input = config.clone();
    input.api_key = None;
    let input_path = dir.path().join("model.json");
    super::private_write(
        &input_path,
        &serde_json::to_vec(&input).expect("Pi model config serializes"),
    )
    .await
    .map_err(super::RuntimeError::from)?;
    command.env("XGOVERNOR_PI_LLM_CONFIG", input_path);
    let mut child = ControlledChild::spawn(&mut command, ProcessGroup::Own).map_err(setup_error)?;
    let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let probe = async {
        while let Some(line) = lines.next_line().await.map_err(setup_error)? {
            let Ok(mut value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if value["type"] == "extension_ui_request" && value["method"] == "notify" {
                value = serde_json::from_str(value["message"].as_str().unwrap_or(""))
                    .unwrap_or(Value::Null);
            }
            if value["type"] != "xgovernor_probe" {
                continue;
            }
            if value["success"] == true {
                return Ok(());
            }
            // Only our fixed error vocabulary crosses the process boundary.
            let (code, message) = match value["code"].as_str() {
                Some("llm_auth") => ("llm_auth", "Model authentication failed"),
                Some("llm_model") => ("llm_model", "Model not found or unavailable"),
                Some("llm_timeout") => ("llm_timeout", "Model request timed out"),
                Some("llm_connection") => ("llm_connection", "Model endpoint connection failed"),
                Some("llm_rate_limit") => ("llm_rate_limit", "Model endpoint rate limited"),
                Some("llm_unavailable") => ("llm_unavailable", "Model endpoint unavailable"),
                Some("llm_config") => ("llm_config", "Invalid model protocol or capabilities"),
                _ => ("llm_provider", "Model provider request failed"),
            };
            return Err(RuntimeError::InvalidRequest {
                code: code.into(),
                message: message.into(),
            });
        }
        Err(RuntimeError::InvalidRequest {
            code: "llm_config".into(),
            message: "Pi exited without a model probe result".into(),
        })
    };
    platform_agent_support::process::run_probe(
        &mut child,
        deadline,
        async |_| probe.await,
        ControlledChild::reap_probe,
    )
    .await?
    .unwrap_or_else(|_| {
        Err(RuntimeError::InvalidRequest {
            code: "llm_timeout".into(),
            message: "Pi model probe timed out".into(),
        })
    })
}
