use super::{
    configure_pi_launch, extract_usage, map_answer_to_pi_value, read_role, write_role, PiLlmConfig,
    PiRoleConfig, DIALOG_METHODS, EXT_NAMESPACE, PI_ROLE_FILE,
};
use platform_agent_support::RuntimeHostError;
use platform_contracts_agent::{
    encode_worker_response, RuntimeError, RuntimeEvent, RuntimeFailure, WorkerRequest,
    WorkerResponse,
};
use platform_contracts_agent::{
    RuntimeInteractionOption, RuntimeToolActivityPhase, RuntimeToolActivityStatus,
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
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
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

struct ActiveTurn {
    turn_id: String,
    aborted: bool,
    pending_interactions: HashMap<String, String>,
    output_sequence: u64,
    usage: RuntimeUsage,
    model_error: Option<String>,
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
    stdin: Mutex<ChildStdin>,
    child: Mutex<Child>,
    active_turn: Mutex<Option<ActiveTurn>>,
    pending_responses: Mutex<HashMap<String, oneshot::Sender<Value>>>,
    model_control: Mutex<TcpStream>,
    responses: mpsc::UnboundedSender<WorkerResponse>,
    session_dir: PathBuf,
}

pub(crate) async fn spawn_worker_process(
    worker_executable: &PathBuf,
    config: &PiWorkerConfig,
) -> Result<(Child, ChildStdin, BufReader<ChildStdout>), RuntimeHostError> {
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
    let mut command = Command::new(worker_executable);
    isolate_pi_process(&mut command, &process_dir, config.node_bin.as_deref()).map_err(
        |error| RuntimeHostError::Unavailable {
            message: error.to_string(),
        },
    )?;
    command
        .arg("--pi-worker")
        .env(CONFIG_ENV, config_json)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    // The worker owns a nested `pi --mode rpc` child. Put the worker in its
    // own process group so a forced cancel can kill the whole tree (worker +
    // pi + the in-flight LLM socket) instead of orphaning pi when the worker
    // itself is SIGKILLed. The native pi inherits the group.
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command
        .spawn()
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!(
                "failed to spawn Pi worker '{}': {error}",
                worker_executable.display()
            ),
        })?;
    let stdin = child.stdin.take().expect("Pi worker stdin was piped");
    let stdout = child.stdout.take().expect("Pi worker stdout was piped");
    let mut stdout = BufReader::new(stdout);
    let mut ready = String::new();
    timeout(Duration::from_secs(20), stdout.read_line(&mut ready))
        .await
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
    let writer = tokio::spawn(write_responses(response_rx));
    let native = match spawn_native_pi(&config, response_tx.clone()).await {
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
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
        let _ = reader.await;
        drop(native);
        drop(response_tx);
        return writer.await.map_err(|error| error.to_string())?;
    }
    let _ = response_tx.send(WorkerResponse::Ready);

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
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
            break;
        }
    }

    native.active_turn.lock().await.take();
    {
        let mut child = native.child.lock().await;
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
    let _ = reader.await;
    drop(native);
    drop(response_tx);
    writer.await.map_err(|error| error.to_string())?
}

async fn write_responses(
    mut responses: mpsc::UnboundedReceiver<WorkerResponse>,
) -> Result<(), String> {
    let mut stdout = tokio::io::stdout();
    while let Some(response) = responses.recv().await {
        let line = encode_worker_response(&response).map_err(|error| error.to_string())?;
        stdout
            .write_all(line.as_bytes())
            .await
            .map_err(|error| error.to_string())?;
        stdout.flush().await.map_err(|error| error.to_string())?;
    }
    Ok(())
}

async fn create_private_process_dir(path: &Path) -> std::io::Result<()> {
    let mut builder = tokio::fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    match builder.create(path).await {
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

fn isolate_pi_process(
    command: &mut Command,
    directory: &Path,
    node_bin: Option<&Path>,
) -> std::io::Result<()> {
    let path = std::env::join_paths(node_bin.into_iter().chain([
        Path::new("/usr/local/bin"),
        Path::new("/usr/bin"),
        Path::new("/bin"),
    ]))
    .map_err(std::io::Error::other)?;
    command
        .env_clear()
        .current_dir(directory)
        .env("PATH", path)
        .env("HOME", directory)
        .env("XDG_CONFIG_HOME", directory)
        .env("XDG_CACHE_HOME", directory)
        .env("XDG_DATA_HOME", directory)
        .env("XDG_STATE_HOME", directory)
        .env("PI_OFFLINE", "1");
    Ok(())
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
    let mut command = Command::new("/usr/bin/env");
    command.arg("node");
    isolate_pi_process(&mut command, home.path(), Some(user_bin.path())).unwrap();
    let output = command.output().await.unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"pinned-node");
}

async fn spawn_native_pi(
    config: &PiWorkerConfig,
    responses: mpsc::UnboundedSender<WorkerResponse>,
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
    let token = Uuid::new_v4().to_string();
    let mut command = Command::new(&config.executable);
    isolate_pi_process(
        &mut command,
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
        .env(MODEL_CONTROL_TOKEN, &token)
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
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if let Some(session_file) = &config.resume_session_file {
        command.arg("--session").arg(session_file);
    }
    configure_pi_launch(&mut command, &config.session_dir, config.llm.as_ref(), true)
        .await
        .map_err(|error| error.to_string())?;
    let mut child = command.spawn().map_err(|error| {
        format!(
            "failed to spawn Pi executable '{}': {error}",
            config.executable.display()
        )
    })?;
    // Tokio closes the child's owned stdin when wait starts. The protocol
    // needs the pipe after control authentication wins the race.
    let stdin = child.stdin.take().expect("Pi stdin was piped");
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
        stdin: Mutex::new(stdin),
        child: Mutex::new(child),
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
                    pending_interactions: HashMap::new(),
                    output_sequence: 0,
                    usage: RuntimeUsage::default(),
                    model_error: None,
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
        return Err(response
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("Pi rejected model configuration")
            .to_string());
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
    turn.model_error = if message.get("stopReason").and_then(Value::as_str) == Some("error") {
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
    let usage = extract_usage(message);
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
    let sequence = turn.next_sequence();
    emit_event(
        native,
        RuntimeEvent::OutputDelta {
            stream_id: if kind == "thinking_delta" {
                "thinking"
            } else {
                "assistant"
            }
            .into(),
            sequence,
            delta: delta.into(),
        },
    );
}

async fn handle_tool_start(native: &NativePi, message: &Value) {
    let Some(activity_id) = message.get("toolCallId").and_then(Value::as_str) else {
        return;
    };
    if native.active_turn.lock().await.is_none() {
        return;
    }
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
    if native.active_turn.lock().await.is_none() {
        return;
    }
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

async fn handle_interaction(native: &NativePi, message: &Value) {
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
    let Some(turn) = native.active_turn.lock().await.take() else {
        return;
    };
    let usage = turn.usage;
    let model_error = turn.model_error.map(Value::String);
    if let Some(error) = message
        .get("error")
        .filter(|value| !value.is_null())
        .or(model_error.as_ref())
        .filter(|_| !turn.aborted)
    {
        emit_event(
            native,
            RuntimeEvent::Failed {
                error: RuntimeFailure {
                    code: "pi_agent_error".into(),
                    message: error
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| error.to_string()),
                    retryable: false,
                    details: error.clone(),
                },
                usage,
            },
        );
    } else {
        emit_event(
            native,
            RuntimeEvent::Completed {
                outcome: if turn.aborted {
                    RuntimeTurnOutcome::Cancelled
                } else {
                    RuntimeTurnOutcome::Complete
                },
                usage,
            },
        );
    }
}

/// Use the same Pi provider implementation as real turns, without loading
/// workspace resources, bridge tools or creating business conversation history.
pub(crate) async fn probe_llm(
    executable: &Path,
    extension_dir: &Path,
    node_bin: Option<&Path>,
    config: &PiLlmConfig,
) -> Result<(), RuntimeError> {
    let setup_error = |_| RuntimeError::InvalidRequest {
        code: "llm_config".into(),
        message: "Failed to start isolated Pi model probe".into(),
    };
    let dir = tempfile::tempdir().map_err(setup_error)?;
    let mut command = Command::new(executable);
    isolate_pi_process(&mut command, dir.path(), node_bin).map_err(setup_error)?;
    command
        .args(["--mode", "rpc", "--no-session", "--no-tools"])
        .args(NO_DISCOVERY_FLAGS)
        .arg("-e")
        .arg(extension_dir.join("probe.ts"))
        .env("XGOVERNOR_PI_PROBE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    configure_pi_launch(&mut command, dir.path(), Some(config), false)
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
    let mut child = command.spawn().map_err(setup_error)?;
    let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let result = timeout(Duration::from_secs(60), async {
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
    })
    .await
    .unwrap_or_else(|_| {
        Err(RuntimeError::InvalidRequest {
            code: "llm_timeout".into(),
            message: "Pi model probe timed out".into(),
        })
    });
    let _ = child.kill().await;
    let _ = child.wait().await;
    result
}
