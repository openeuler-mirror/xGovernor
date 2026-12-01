//Only for testing purposes
#[path = "../version.rs"]
mod version;

use std::io::{self, BufRead, BufReader, Write};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

const CANCEL_WINDOW_MS: u64 = 600;

fn emit(value: serde_json::Value) {
    let mut line = value.to_string();
    line.push('\n');
    let mut stdout = io::stdout();
    let _ = stdout.write_all(line.as_bytes());
    let _ = stdout.flush();
}

/// Test-only introspection hook: if this process was launched with
/// `--session-dir <dir>` (as `xgovernor-runtime-pi`'s `PiRuntime::start`
/// always passes it — `platform/docs/pi_session_restore_plan.md` §1.1/decision 1),
/// record the full argv this process actually received into
/// `<dir>/fake_pi_launch_args.json` so contract tests can assert on exactly
/// what `start()` spawned without racing on shared process-global state
/// (each `runtime_id` gets its own session dir, so this is inherently
/// per-instance and safe under `cargo test`'s parallel test execution).
fn record_launch_args_if_session_dir_present() {
    let args: Vec<String> = std::env::args().collect();
    let session_dir = args
        .iter()
        .position(|arg| arg == "--session-dir")
        .and_then(|index| args.get(index + 1));
    if let Some(session_dir) = session_dir {
        let log_path = std::path::Path::new(session_dir).join("fake_pi_launch_args.json");
        let _ = std::fs::write(log_path, serde_json::to_string(&args).unwrap_or_default());
        let context = serde_json::json!({
            "cwd": std::env::current_dir().ok(),
            "home": std::env::var_os("HOME").map(|value| value.to_string_lossy().into_owned()),
            "service_token": std::env::var_os("XGOVERNOR_BEARER_TOKEN").is_some(),
        });
        let context_path = std::path::Path::new(session_dir).join("fake_pi_launch_context.json");
        let _ = std::fs::write(context_path, context.to_string());
    }
}

fn record_command(command: &serde_json::Value) {
    let args: Vec<String> = std::env::args().collect();
    let Some(session_dir) = args
        .iter()
        .position(|arg| arg == "--session-dir")
        .and_then(|index| args.get(index + 1))
    else {
        return;
    };
    // Keep this out of `session_dir` itself. The product picks the most recently
    // modified `*.jsonl` directly inside that directory (`session_file.rs::
    // latest_complete_turn_file`) and expects each one to be a pi session file —
    // writing our own log in there makes this log the newest `.jsonl` and the
    // restore reads it as a session, which it is not. One level up keeps it on
    // the same temp tree while staying out of the scanned directory.
    let root = std::path::Path::new(session_dir)
        .parent()
        .unwrap_or_else(|| std::path::Path::new(session_dir));
    let path = root.join("fake_pi_commands.ndjson");
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(file, "{command}");
    }
}

fn start_model_control() {
    let port: u16 = std::env::var("XGOVERNOR_PI_MODEL_CONTROL_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let token = std::env::var("XGOVERNOR_PI_MODEL_CONTROL_TOKEN").unwrap();
    let mut stream = std::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).unwrap();
    stream.write_all(token.as_bytes()).unwrap();
    thread::spawn(move || {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut frame = String::new();
        while reader.read_line(&mut frame).unwrap_or_default() > 0 {
            let model: serde_json::Value = serde_json::from_str(&frame).unwrap();
            record_command(&serde_json::json!({
                "type": "register_model",
                "provider": model["provider"],
                "model": model["model"],
                "baseUrl": model["apiBase"],
                "hasKey": model["apiKey"].is_string(),
                "pid": std::process::id(),
            }));
            stream.write_all(&[1]).unwrap();
            frame.clear();
        }
    });
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("{}", version::SUPPORTED_VERSION);
        return;
    }
    if std::env::var_os("XGOVERNOR_PI_PROBE").is_some() {
        let path = std::env::var_os("XGOVERNOR_PI_LLM_CONFIG").unwrap();
        let config: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(config["model"].is_string());
        assert!(config["apiKey"].is_null());
        assert!(std::env::var_os("XGOVERNOR_PI_MODEL_API_KEY").is_some());
        emit(serde_json::json!({"type":"xgovernor_probe","success":true}));
        return;
    }
    record_launch_args_if_session_dir_present();
    start_model_control();

    let (tx, rx) = mpsc::channel::<serde_json::Value>();
    thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<serde_json::Value>(&line) {
                Ok(value) => {
                    if tx.send(value).is_err() {
                        break;
                    }
                }
                Err(_) => continue,
            }
        }
    });

    // Only one command is ever actively driven at a time (this fake has no
    // concept of concurrent turns), so a single shared receiver handed down
    // into whichever scenario is currently running is safe: nothing else
    // consumes from it while a scenario function is blocked in its own
    // `recv_timeout` loop.
    while let Ok(command) = rx.recv() {
        record_command(&command);
        match command.get("type").and_then(|v| v.as_str()).unwrap_or("") {
            "prompt" => handle_prompt(&command, &rx),
            "get_state" => emit(serde_json::json!({
                "type":"response","command":"get_state","id":command.get("id"),"success":true,
                "data":{"isStreaming":false,"pendingMessageCount":0}
            })),
            "set_model" => emit(serde_json::json!({
                "type": "response",
                "command": "set_model",
                "id": command.get("id"),
                "success": true,
                "data": {
                    "provider": command.get("provider"),
                    "id": command.get("modelId")
                }
            })),
            // A stray `abort`/`extension_ui_response` with no scenario
            // currently waiting on it (e.g. arrived after settle) — nothing
            // to do.
            _ => {}
        }
    }
}

fn handle_prompt(command: &serde_json::Value, rx: &mpsc::Receiver<serde_json::Value>) {
    let id = command
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("turn")
        .to_string();
    let message = command
        .get("message")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    emit(serde_json::json!({
        "type": "response",
        "command": "prompt",
        "id": id,
        "success": true
    }));

    if message == "trigger-model-error" {
        emit(
            serde_json::json!({"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"synthetic upstream error"}}),
        );
        emit(serde_json::json!({"type":"agent_settled"}));
        return;
    }

    if message == "trigger-worker-crash" {
        std::process::exit(23);
    }

    if message == "trigger-extension-error" {
        // Pi can report an extension failure without agent_settled and keep
        // its RPC process alive. The adapter must not wait forever for EOF.
        emit(serde_json::json!({
            "type": "extension_error",
            "extensionPath": "synthetic-extension",
            "event": "before_agent_start",
            "error": "synthetic extension failure"
        }));
        return;
    }

    if message == "trigger-multiple-responses" {
        for _ in 0..2 {
            emit(serde_json::json!({
                "type": "message_end",
                "message": {"role": "assistant", "usage": {
                    "input": 10, "output": 3, "cacheRead": 20, "cacheWrite": 4, "totalTokens": 37
                }}
            }));
            emit(serde_json::json!({"type": "agent_end"}));
        }
        emit(serde_json::json!({"type": "agent_settled"}));
        return;
    }

    if message == "trigger-hung-turn" {
        run_hung_scenario();
    } else if message == "trigger-interaction" {
        run_interaction_scenario(&id, rx);
    } else {
        run_cancellable_scenario(&message, rx);
    }
}

/// Models a half-dead upstream LLM: the prompt was accepted, the process is
/// healthy, but the model stream never produces another event and the `abort`
/// command is ignored. Only killing the worker tree can end this turn.
fn run_hung_scenario() {
    emit(serde_json::json!({
        "type": "message_update",
        "assistantMessageEvent": {"type": "text_delta", "delta": "waiting for a dead upstream"}
    }));
    loop {
        thread::sleep(Duration::from_secs(60));
    }
}

fn run_interaction_scenario(id: &str, rx: &mpsc::Receiver<serde_json::Value>) {
    let interaction_id = format!("{id}-confirm");
    emit(serde_json::json!({
        "type": "extension_ui_request",
        "id": interaction_id,
        "method": "confirm",
        "params": {"message": "proceed?"}
    }));

    let deadline = Instant::now() + Duration::from_millis(2_000);
    let mut answer_value = serde_json::Value::Null;
    let mut received = false;
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(20)) {
            Ok(value) => {
                let is_match = value.get("type").and_then(|v| v.as_str())
                    == Some("extension_ui_response")
                    && value.get("id").and_then(|v| v.as_str()) == Some(interaction_id.as_str());
                if is_match {
                    answer_value = value
                        .get("value")
                        .cloned()
                        .unwrap_or(serde_json::Value::Null);
                    received = true;
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }

    let text = if received {
        format!("confirmed: {answer_value}")
    } else {
        "confirmed: <no answer received>".to_string()
    };
    emit(serde_json::json!({
        "type": "message_update",
        "assistantMessageEvent": {"type": "text_delta", "delta": text}
    }));
    emit(serde_json::json!({
        "type": "message_end",
        "message": {"role": "assistant", "usage": {"input": 1, "output": 1, "totalTokens": 2}}
    }));
    emit(serde_json::json!({"type": "agent_settled"}));
}

fn run_cancellable_scenario(message: &str, rx: &mpsc::Receiver<serde_json::Value>) {
    emit(serde_json::json!({
        "type": "message_update",
        "assistantMessageEvent": {"type": "text_delta", "delta": format!("echo: {message}")}
    }));

    let activity_id = "call-1";
    emit(serde_json::json!({
        "type": "tool_execution_start",
        "toolCallId": activity_id,
        "toolName": "noop",
        "args": {"message": message, "options": {"enabled": true, "limit": 3}}
    }));

    let deadline = Instant::now() + Duration::from_millis(CANCEL_WINDOW_MS);
    let mut aborted = false;
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(20)) {
            Ok(value) => {
                if value.get("type").and_then(|v| v.as_str()) == Some("abort") {
                    aborted = true;
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }

    emit(serde_json::json!({
        "type": "tool_execution_end",
        "toolCallId": activity_id,
        "toolName": "noop",
        "result": {"ok": true},
        "isError": false
    }));

    if !aborted {
        emit(serde_json::json!({
            "type": "message_update",
            "assistantMessageEvent": {"type": "text_delta", "delta": " done"}
        }));
    }

    emit(serde_json::json!({
        "type": "message_end",
        "message": {"role": "assistant", "usage": {"input": 1, "output": 1, "totalTokens": 2}}
    }));
    emit(serde_json::json!({"type": "agent_settled"}));
}
