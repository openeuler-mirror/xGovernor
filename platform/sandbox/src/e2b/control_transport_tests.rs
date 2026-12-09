//! Exercise detached start/cleanup against a loopback envd transport with real processes.
use super::backend::{E2bBackendState, E2bLifecycle};
use super::exec::{start_process, E2bExec, E2bStartProcess};
use crate::execution::OPERATION_CONTEXT;
use base64::Engine;
use platform_contracts_operation::{
    capability::{exec::ExecRequest, OperationExec},
    BackendPath, ExecutionState, OperationContext, OperationError,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

fn frame(value: Value) -> Vec<u8> {
    let body = serde_json::to_vec(&value).unwrap();
    let mut output = vec![0];
    output.extend((body.len() as u32).to_be_bytes());
    output.extend(body);
    output
}
fn data_frame(stream: &str, bytes: &[u8]) -> Vec<u8> {
    frame(
        json!({"event":{"data":{(stream):base64::engine::general_purpose::STANDARD.encode(bytes)}}}),
    )
}
pub(super) async fn request(socket: &mut TcpStream) -> Option<(String, Value)> {
    let mut bytes = Vec::new();
    let (end, length) = loop {
        let mut chunk = [0; 1024];
        let count = socket.read(&mut chunk).await.unwrap();
        if count == 0 {
            return None;
        }
        bytes.extend(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|value| value == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&bytes[..end]);
            let length = header
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length: ")
                        .and_then(|value| value.parse::<usize>().ok())
                })
                .unwrap_or_default();
            break (end + 4, length);
        }
    };
    while bytes.len() < end + length {
        let mut chunk = [0; 1024];
        let count = socket.read(&mut chunk).await.unwrap();
        if count == 0 {
            return None;
        }
        bytes.extend(&chunk[..count]);
    }
    let header = String::from_utf8_lossy(&bytes[..end]);
    let path = header
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_string();
    if header.starts_with("GET ") {
        return Some((format!("GET {path}"), Value::Null));
    }
    if header.starts_with("DELETE ") {
        return Some((format!("DELETE {path}"), Value::Null));
    }
    let body = &bytes[end..end + length];
    let body = if path.ends_with("/Start") || path.ends_with("/Connect") {
        &body[5..]
    } else {
        body
    };
    Some((path, serde_json::from_slice(body).unwrap()))
}
#[derive(Clone)]
pub(super) enum StreamTail {
    Reclaim {
        written: Arc<Notify>,
        closed: Arc<Notify>,
        allow_delete: Arc<std::sync::atomic::AtomicBool>,
    },
    Close,
    Download(Arc<Notify>),
    Lease(Arc<AtomicUsize>),
    GuardEnd {
        end: Value,
        connects: Arc<AtomicUsize>,
    },
    Reattach {
        first_connect_misses: bool,
        lost_output: bool,
        connects: Arc<AtomicUsize>,
    },
    Broken(tokio::sync::mpsc::UnboundedSender<String>),
    RetryStop(Arc<AtomicUsize>),
    EndStream(tokio::sync::mpsc::UnboundedSender<String>),
    DelayReceipt {
        written: Arc<Notify>,
        release: Arc<Notify>,
    },
    Hold {
        written: Arc<Notify>,
        release: Arc<Notify>,
    },
}
pub(super) async fn endpoint(
    tail: StreamTail,
) -> (
    Arc<E2bBackendState>,
    Arc<Notify>,
    tokio::sync::mpsc::UnboundedReceiver<i32>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let started = Arc::new(Notify::new());
    let (finished, exits) = tokio::sync::mpsc::unbounded_channel();
    let processes = Arc::new(Mutex::new(HashMap::<String, u32>::new()));
    let receipts = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let receipt_ready = Arc::new(Notify::new());
    let short_lease = matches!(tail, StreamTail::Lease(_));
    let lease_until = Arc::new(Mutex::new(Instant::now() + Duration::from_secs(1)));
    let worker = tokio::spawn({
        let started = started.clone();
        async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let processes = processes.clone();
                let started = started.clone();
                let finished = finished.clone();
                let tail = tail.clone();
                let receipts = receipts.clone();
                let receipt_ready = receipt_ready.clone();
                let lease_until = lease_until.clone();
                tokio::spawn(async move {
                    let Some((path, body)) = request(&mut socket).await else {
                        return;
                    };
                    if let StreamTail::Download(release) = &tail {
                        if path.starts_with("GET /files?") {
                            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\npart").await.unwrap();
                            release.notified().await;
                            socket.write_all(b"tail").await.unwrap();
                            return;
                        }
                        if path == "/filesystem.Filesystem/Stat" {
                            let body = br#"{"entry":{"type":"FILE_TYPE_FILE","size":8}}"#;
                            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
                            socket.write_all(body).await.unwrap();
                            return;
                        }
                    }
                    if path == "GET /sandboxes/owned" {
                        let body = br#"{"state":"running"}"#;
                        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
                        socket.write_all(body).await.unwrap();
                        return;
                    }
                    if short_lease && Instant::now() >= *lease_until.lock().unwrap() {
                        socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                        return;
                    }
                    if path == "/sandboxes/owned/timeout" {
                        if let StreamTail::Lease(count) = &tail {
                            assert_eq!(body["timeout"], 1);
                            *lease_until.lock().unwrap() = Instant::now() + Duration::from_secs(1);
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                        socket
                            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                            .await
                            .unwrap();
                        return;
                    }
                    if path == "/sandboxes/owned/snapshots" {
                        assert_eq!(body["memory"], true);
                        let StreamTail::Lease(renewals) = &tail else {
                            panic!("unexpected snapshot");
                        };
                        let before = renewals.load(Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(1200)).await;
                        let renewed = renewals.load(Ordering::SeqCst) >= before + 2
                            && *lease_until.lock().unwrap() > Instant::now();
                        let (status, response) = if renewed {
                            ("201 Created", r#"{"snapshotID":"saved"}"#)
                        } else {
                            ("404 Not Found", "")
                        };
                        socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).as_bytes()).await.unwrap();
                        return;
                    }
                    if path == "DELETE /sandboxes/owned" {
                        let StreamTail::Reclaim { allow_delete, .. } = &tail else {
                            panic!("unexpected delete")
                        };
                        let status = if allow_delete.load(std::sync::atomic::Ordering::SeqCst) {
                            "204 No Content"
                        } else {
                            "403 Forbidden"
                        };
                        socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
                        return;
                    }
                    if path.ends_with("/Connect") {
                        if let StreamTail::GuardEnd { connects, .. } = &tail {
                            connects.fetch_add(1, Ordering::SeqCst);
                        }
                        if let StreamTail::Reattach {
                            first_connect_misses,
                            connects,
                            ..
                        } = &tail
                        {
                            let count = connects.fetch_add(1, Ordering::SeqCst);
                            if !first_connect_misses || count > 0 {
                                let tag = body["process"]["tag"].as_str().unwrap();
                                let bytes = loop {
                                    let ready = receipt_ready.notified();
                                    if let Some(bytes) = receipts.lock().unwrap().remove(tag) {
                                        break bytes;
                                    }
                                    ready.await;
                                };
                                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/connect+json\r\nConnection: close\r\n\r\n").await.unwrap();
                                socket.write_all(&bytes).await.unwrap();
                                return;
                            }
                        }
                        socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                        return;
                    }
                    if path.ends_with("/SendSignal") {
                        let tag = body["process"]["tag"].as_str().unwrap();
                        assert!(
                            !matches!(tail, StreamTail::Reattach { .. }),
                            "stream interruption sent a stop signal"
                        );
                        if let StreamTail::Broken(signals) | StreamTail::EndStream(signals) = &tail
                        {
                            let _ = signals.send(tag.to_owned());
                        }
                        if let StreamTail::RetryStop(attempts) = &tail {
                            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                                return;
                            }
                        }
                        let pid = processes.lock().unwrap().get(tag).copied();
                        let Some(pid) = pid else {
                            socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                            return;
                        };
                        assert_eq!(body["signal"], "SIGNAL_SIGTERM");
                        unsafe {
                            libc::kill(pid as i32, libc::SIGTERM);
                        }
                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
                        return;
                    }
                    assert!(path.ends_with("/Start"));
                    started.notify_one();
                    // Cancellation must tolerate a Start which has not returned a PID yet.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let tag = body["tag"].as_str().unwrap().to_owned();
                    let args: Vec<_> = body["process"]["args"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|value| value.as_str().unwrap())
                        .collect();
                    let mut child =
                        tokio::process::Command::new(body["process"]["cmd"].as_str().unwrap())
                            .args(&args)
                            .envs(
                                body["process"]["envs"]
                                    .as_object()
                                    .unwrap()
                                    .iter()
                                    .map(|(k, v)| (k, v.as_str().unwrap())),
                            )
                            .stdout(std::process::Stdio::piped())
                            .stderr(std::process::Stdio::piped())
                            .kill_on_drop(true)
                            .spawn()
                            .unwrap();
                    let pid = child.id().unwrap();
                    processes.lock().unwrap().insert(tag.clone(), pid);
                    let mut stdout = child.stdout.take().unwrap();
                    let mut stderr = child.stderr.take().unwrap();
                    let mut prefix = vec![0; args[3].len() / 2];
                    stdout.read_exact(&mut prefix).await.unwrap();
                    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/connect+json\r\nConnection: close\r\n\r\n").await.unwrap();
                    socket
                        .write_all(&frame(json!({"event":{"start":{"pid":pid}}})))
                        .await
                        .unwrap();
                    let encoded = base64::engine::general_purpose::STANDARD.encode(prefix);
                    socket
                        .write_all(&frame(json!({"event":{"data":{"stdout":encoded}}})))
                        .await
                        .unwrap();
                    if matches!(tail, StreamTail::Broken(_) | StreamTail::EndStream(_)) {
                        let mut line = String::new();
                        BufReader::new(&mut stdout)
                            .read_line(&mut line)
                            .await
                            .unwrap();
                        let pids: Vec<u32> = line
                            .split_whitespace()
                            .map(|pid| pid.parse().unwrap())
                            .collect();
                        assert_eq!(pids.len(), 2);
                        let alive = |pid| std::path::Path::new(&format!("/proc/{pid}")).exists();
                        assert!(pids.iter().all(alive));
                        if matches!(tail, StreamTail::EndStream(_)) {
                            let mut data = frame(
                                json!({"event":{"data":{"stdout":"cGFydGlhbA==","stderr":"ZXJyb3I="}}}),
                            );
                            data.extend_from_slice(b"\x02\x00\x00\x00\x02{}");
                            socket.write_all(&data).await.unwrap();
                        } else {
                            socket.shutdown().await.unwrap();
                        }
                        let status = child.wait().await.unwrap();
                        assert!(pids.iter().all(|pid| !alive(pid)));
                        let _ = finished.send(status.code().unwrap_or(-1));
                        processes.lock().unwrap().remove(&tag);
                        return;
                    }
                    if matches!(tail, StreamTail::Reattach { .. }) {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        socket.shutdown().await.unwrap();
                    }
                    if matches!(tail, StreamTail::Lease(_)) {
                        let mut out = [0; 8192];
                        let mut err = [0; 8192];
                        let (mut out_eof, mut err_eof) = (false, false);
                        while !(out_eof && err_eof) {
                            let frame = tokio::select! {
                                count = stdout.read(&mut out), if !out_eof => {
                                    let count = count.unwrap();
                                    out_eof = count == 0;
                                    data_frame("stdout", &out[..count])
                                }
                                count = stderr.read(&mut err), if !err_eof => {
                                    let count = count.unwrap();
                                    err_eof = count == 0;
                                    data_frame("stderr", &err[..count])
                                }
                            };
                            socket.write_all(&frame).await.unwrap();
                        }
                        let code = child.wait().await.unwrap().code().unwrap_or(-1);
                        processes.lock().unwrap().remove(&tag);
                        socket
                            .write_all(&frame(json!({"event":{"end":{"exitCode":code}}})))
                            .await
                            .unwrap();
                        return;
                    }
                    let mut bytes = Vec::new();
                    let mut errors = Vec::new();
                    let (status, _, _) = tokio::join!(
                        child.wait(),
                        stdout.read_to_end(&mut bytes),
                        stderr.read_to_end(&mut errors)
                    );
                    processes.lock().unwrap().remove(&tag);
                    let code = status.unwrap().code().unwrap_or(-1);
                    let _ = finished.send(code);
                    if matches!(tail, StreamTail::GuardEnd { .. }) {
                        // The fixture reports a guard exit without forwarding its receipt.
                        bytes.truncate(bytes.iter().position(|&byte| byte == 1).unwrap());
                    }
                    let mut data = frame(
                        json!({"event":{"data":{"stdout":base64::engine::general_purpose::STANDARD.encode(bytes)}}}),
                    );
                    data.extend(frame(json!({"event":{"data":{"stderr":base64::engine::general_purpose::STANDARD.encode(errors)}}})));
                    let end = match &tail {
                        StreamTail::GuardEnd { end, .. } => frame(json!({"event":{"end":end}})),
                        _ => frame(json!({"event":{"end":{"exitCode":code}}})),
                    };
                    if let StreamTail::Reattach { lost_output, .. } = tail {
                        if lost_output {
                            data = end;
                        } else {
                            data.extend(end);
                        }
                        receipts.lock().unwrap().insert(tag, data);
                        receipt_ready.notify_waiters();
                        return;
                    }
                    socket.write_all(&data).await.unwrap();
                    if let StreamTail::Reclaim {
                        written, closed, ..
                    } = &tail
                    {
                        written.notify_one();
                        assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
                        closed.notify_one();
                        return;
                    }
                    if let StreamTail::DelayReceipt { written, release } = &tail {
                        written.notify_one();
                        release.notified().await;
                    }
                    socket.write_all(&end).await.unwrap();
                    if let StreamTail::Hold { written, release } = tail {
                        written.notify_one();
                        release.notified().await;
                        drop(socket);
                    }
                });
            }
        }
    });
    let http = reqwest::Client::builder()
        .no_proxy()
        .resolve("49983-owned.e2b.test", address)
        .build()
        .unwrap();
    let state = Arc::new_cyclic(|weak| E2bBackendState {
        backend_id: "owned".into(),
        api_base: format!("http://{address}"),
        api_key: "test".into(),
        sandbox_id: "owned".into(),
        sandbox_domain: "e2b.test".into(),
        envd_access_token: None,
        envd_port: 49983,
        envd_scheme: "http".into(),
        workspace_root: BackendPath("/tmp".into()),
        home_dir: None,
        temp_root: BackendPath("/tmp".into()),
        default_shell: None,
        username: None,
        envd_file_upload_multipart: false,
        http,
        lifecycle: Mutex::new(E2bLifecycle::default()),
        execution: Default::default(),
        timeout_secs: if short_lease { 1 } else { 3600 },
        activity_refresh_throttle: Duration::from_secs(60),
        last_refresh: tokio::sync::Mutex::new(Some(Instant::now())),
        lease_changed: Default::default(),
        lease_failure: Default::default(),
        self_weak: weak.clone(),
    });
    (state, started, exits, worker)
}
fn operation() -> OperationContext {
    OperationContext {
        turn_id: "turn".into(),
        operation_id: "operation".into(),
    }
}
fn command() -> E2bStartProcess {
    E2bStartProcess {
        cmd: "sleep".into(),
        args: vec!["3".into()],
        env: HashMap::new(),
        cwd: None,
        execution_timeout_ms: None,
    }
}
#[tokio::test]
async fn aborted_caller_and_pending_start_are_drained_before_next_turn() {
    let (state, started, _, endpoint) = endpoint(StreamTail::Close).await;
    state.execution.begin_turn("turn").unwrap();
    let caller = tokio::spawn({
        let state = state.clone();
        async move {
            OPERATION_CONTEXT
                .scope(operation(), start_process(&state, command()))
                .await
        }
    });
    started.notified().await;
    caller.abort();
    state.execution.drain("turn", false).await.unwrap();
    state.execution.drain("turn", true).await.unwrap();
    state.execution.begin_turn("next").unwrap();
    endpoint.abort();
}
#[tokio::test]
async fn dropping_unlimited_unscoped_exec_reaps_remote_process() {
    let (state, started, mut exits, endpoint) = endpoint(StreamTail::Close).await;
    let caller = tokio::spawn(async move {
        E2bExec::new(state)
            .exec(ExecRequest {
                command: "sleep".into(),
                args: vec!["30".into()],
                ..Default::default()
            })
            .await
    });
    started.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    let exit = tokio::time::timeout(Duration::from_secs(5), exits.recv())
        .await
        .unwrap();
    assert_eq!(exit, Some(0));
    endpoint.abort();
}

#[tokio::test]
async fn broken_remote_stream_keeps_the_original_tag_fenced_after_cancellation() {
    for connect_end in [false, true] {
        let (signals, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let tail = if connect_end {
            StreamTail::EndStream(signals)
        } else {
            StreamTail::Broken(signals)
        };
        let (state, started, mut exits, endpoint) = endpoint(tail).await;
        state.execution.begin_turn("turn").unwrap();
        let caller = tokio::spawn({
            let state = state.clone();
            async move {
                let tree = E2bStartProcess {
                    cmd: "sh".into(),
                    args: vec!["-c".into(), "sleep 30 & echo $$ $!; wait".into()],
                    ..command()
                };
                OPERATION_CONTEXT
                    .scope(operation(), start_process(&state, tree))
                    .await
            }
        });
        started.notified().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(550), observed.recv())
                .await
                .is_err()
        );
        assert!(!caller.is_finished());
        state.execution.block_turn("turn");
        let tag = observed.recv().await.unwrap();
        assert_eq!(exits.recv().await, Some(0));
        tokio::time::pause();
        tokio::time::advance(crate::exec_control::CLEANUP_WAIT).await;
        let error = caller.await.unwrap().unwrap_err().into_operation_error();
        assert!(error
            .to_string()
            .contains(&format!("cleanup unconfirmed ({tag})")));
        if connect_end {
            assert!(
                matches!(error, platform_contracts_operation::OperationError::ExecutionInterrupted { stdout, stderr, .. }
                if stdout == b"partial" && stderr == b"error")
            );
        }
        assert_eq!(state.execution.unconfirmed_tags(), vec![tag]);
        assert!(state.execution.begin_turn("next").is_err());
        state.confirm_deleted().unwrap();
        tokio::time::resume();
        endpoint.abort();
    }
}

#[tokio::test]
async fn cancelled_command_retries_the_stop_and_returns_its_signal_exit() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let (state, started, _, endpoint) = endpoint(StreamTail::RetryStop(attempts.clone())).await;
    state.execution.begin_turn("turn").unwrap();
    let caller = tokio::spawn({
        let state = state.clone();
        async move {
            OPERATION_CONTEXT
                .scope(
                    operation(),
                    start_process(
                        &state,
                        E2bStartProcess {
                            cmd: "sh".into(),
                            args: vec![
                                "-c".into(),
                                "trap '' TERM; printf before; printf err >&2; sleep 30".into(),
                            ],
                            ..command()
                        },
                    ),
                )
                .await
        }
    });
    started.notified().await;
    // The first failed delivery gives the command time to install its handler.
    state.execution.block_turn("turn");
    let error = caller.await.unwrap().unwrap_err().into_operation_error();
    assert!(
        matches!(error, platform_contracts_operation::OperationError::ExecutionInterrupted {
            stdout, stderr, message, exit_code: Some(137), timed_out: Some(false), ..
        } if stdout == b"before" && stderr == b"err" && message.contains("stopped by its supervisor"))
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    state.execution.begin_turn("next").unwrap();
    endpoint.abort();
}

#[tokio::test]
async fn e2b_rejections_before_launch_leave_the_turn_available() {
    let (state, _, _, endpoint) = endpoint(StreamTail::Close).await;
    let exec = E2bExec::new(state.clone());
    let request = ExecRequest {
        command: "/nonexistent/xgovernor-test-command".into(),
        ..Default::default()
    };
    let stale = OPERATION_CONTEXT
        .scope(operation(), exec.exec(request.clone()))
        .await;
    let unlaunched = exec.exec(request.clone()).await;
    endpoint.abort();
    let _ = endpoint.await;
    let disconnected = exec.exec(request).await;
    for result in [stale, unlaunched, disconnected] {
        assert!(matches!(
            result,
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            })
        ));
    }
    assert!(state.execution.unconfirmed_tags().is_empty());
    state.execution.begin_turn("next").unwrap();
    state.execution.drain("next", true).await.unwrap();
}

#[tokio::test]
async fn only_command_receives_the_requested_environment_and_directory() {
    let (state, _, _, endpoint) = endpoint(StreamTail::Close).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("subprocess.py"),
        "raise RuntimeError('unexpected guard import')",
    )
    .unwrap();
    let path = root.path().to_str().unwrap();
    let result = E2bExec::new(state)
        .exec(ExecRequest {
            command: "sh".into(),
            args: vec![
                "-c".into(),
                r#"test "$PWD" = "$PYTHONPATH" && test "${#FIRST}" = 131065 && test "${#SECOND}" = 100000"#.into(),
            ],
            cwd: Some(BackendPath(path.into())),
            env: Some(vec![("PYTHONPATH".into(), path.into()), ("FIRST".into(), "x".repeat(131_065)), ("SECOND".into(), "y".repeat(100_000))]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, Some(0));
    endpoint.abort();
}

#[tokio::test]
async fn end_receipt_keeps_output_and_releases_turn_while_http_remains_open() {
    let written = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (state, _, _, endpoint) = endpoint(StreamTail::Hold {
        written: written.clone(),
        release: release.clone(),
    })
    .await;
    state.execution.begin_turn("turn").unwrap();
    let command = E2bStartProcess {
        cmd: "sh".into(),
        args: vec!["-c".into(), "printf receipt; exit 7".into()],
        ..command()
    };
    let caller = tokio::spawn({
        let state = state.clone();
        async move {
            OPERATION_CONTEXT
                .scope(operation(), start_process(&state, command))
                .await
        }
    });
    written.notified().await;
    state.execution.block_turn("turn");
    let receipt = tokio::time::timeout(Duration::from_secs(3), caller)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receipt.exit_code, Some(7));
    assert_eq!(receipt.stdout, b"receipt");
    state.execution.drain("turn", true).await.unwrap();
    state.execution.begin_turn("next").unwrap();
    release.notify_one();
    endpoint.abort();
}

#[tokio::test]
async fn abnormal_guard_end_returns_partial_output_and_fences_the_instance() {
    for (end, diagnostic) in [
        (json!({"exitCode":7}), "guard_exit_code=7"),
        (
            json!({"status":"signal: killed"}),
            "envd process signal: killed",
        ),
    ] {
        let connects = Arc::new(AtomicUsize::new(0));
        let (state, _, _, endpoint) = endpoint(StreamTail::GuardEnd {
            end,
            connects: connects.clone(),
        })
        .await;
        let exec = E2bExec::new(state.clone());
        let request = ExecRequest {
            command: "printf partial; printf warning >&2".into(),
            shell: Some("sh".into()),
            ..Default::default()
        };
        let result = tokio::time::timeout(Duration::from_secs(3), exec.exec(request))
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(platform_contracts_operation::OperationError::ExecutionInterrupted {
                message, stdout, stderr, exit_code: None, ..
            }) if message.contains(diagnostic) && stdout == b"partial" && stderr == b"warning"
        ));
        assert_eq!(connects.load(Ordering::SeqCst), 0);
        assert_eq!(state.execution.unconfirmed_tags().len(), 1);
        assert!(state.execution.begin_turn("next").is_err());
        endpoint.abort();
    }
}

#[tokio::test]
async fn late_receipt_releases_the_same_flight_after_cleanup_wait() {
    let written = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (state, _, _, endpoint) = endpoint(StreamTail::DelayReceipt {
        written: written.clone(),
        release: release.clone(),
    })
    .await;
    state.execution.begin_turn("turn").unwrap();
    let caller = tokio::spawn({
        let state = state.clone();
        async move {
            let request = E2bStartProcess {
                cmd: "printf".into(),
                args: vec!["partial".into()],
                ..command()
            };
            OPERATION_CONTEXT
                .scope(operation(), start_process(&state, request))
                .await
        }
    });
    written.notified().await;
    state.execution.block_turn("turn");
    assert!(state
        .execution
        .drain_within("turn", true, Duration::from_millis(20))
        .await
        .is_err());
    assert!(!caller.is_finished());
    assert!(state.execution.begin_turn("next").is_err());
    tokio::time::pause();
    tokio::time::advance(crate::exec_control::CLEANUP_WAIT).await;
    let error = caller.await.unwrap().unwrap_err().into_operation_error();
    assert!(
        matches!(error, platform_contracts_operation::OperationError::ExecutionInterrupted { stdout, message, .. }
        if stdout == b"partial" && message.contains("exit_code=0, timed_out=false"))
    );
    assert_eq!(state.execution.unconfirmed_tags().len(), 1);
    release.notify_one();
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.execution.begin_turn("next").is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(state.execution.unconfirmed_tags().is_empty());
    endpoint.abort();
}

#[tokio::test]
async fn many_small_environment_entries_fit_in_guarded_start() {
    let (state, _, _, endpoint) = endpoint(StreamTail::Close).await;
    let count = 16_384;
    let env = (0..count)
        .map(|i| (format!("SMALL_{i}"), i.to_string()))
        .collect();
    let result = start_process(&state, E2bStartProcess {
        cmd: "python3".into(),
        args: vec!["-c".into(), format!("import os; assert all(os.environ['SMALL_'+str(i)] == str(i) for i in range({count}))")],
        env, ..command()
    }).await.unwrap();
    assert_eq!(result.exit_code, Some(0));
    endpoint.abort();
}

#[tokio::test]
async fn escape_heavy_environment_fits_the_native_argument_budget() {
    let (state, _, _, endpoint) = endpoint(StreamTail::Close).await;
    // More than half ARG_MAX in raw values: escaping each byte for JSON
    // would exceed the kernel budget before the guard could start.
    let budget = unsafe { libc::sysconf(libc::_SC_ARG_MAX) };
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    assert!(budget > 0 && page > 0);
    let value = "\n\"\\".repeat(page as usize / 3);
    let count = budget as usize / (2 * value.len()) + 1;
    let env: HashMap<_, _> = (0..count)
        .map(|i| (format!("ESC_{i}"), value.clone()))
        .collect();
    let script = format!("import os; assert all(os.environ['ESC_'+str(i)] == (chr(10)+chr(34)+chr(92))*{} for i in range({count}))", page / 3);
    let argv = vec!["-c".to_string(), script];
    assert!(tokio::process::Command::new("python3")
        .args(&argv)
        .envs(&env)
        .status()
        .await
        .unwrap()
        .success());
    let result = start_process(
        &state,
        E2bStartProcess {
            cmd: "python3".into(),
            args: argv,
            env,
            ..command()
        },
    )
    .await
    .unwrap();
    assert_eq!(result.exit_code, Some(0));
    endpoint.abort();
}

#[tokio::test]
async fn disconnected_start_reattaches_to_the_original_tag() {
    for (first_connect_misses, lost_output) in [(false, false), (true, false), (true, true)] {
        let connects = Arc::new(AtomicUsize::new(0));
        let (state, _, _, endpoint) = endpoint(StreamTail::Reattach {
            first_connect_misses,
            lost_output,
            connects: connects.clone(),
        })
        .await;
        let script = "sleep 0.2; printf resumed; exit 124";
        let result = E2bExec::new(state.clone())
            .exec(ExecRequest {
                command: script.into(),
                shell: Some("sh".into()),
                timeout_ms: Some(5000),
                ..Default::default()
            })
            .await;
        if lost_output {
            assert!(
                matches!(result, Err(platform_contracts_operation::OperationError::ExecutionInterrupted { message, .. })
                if message.contains("guard_exit_code=0") && message.contains("output and receipt interrupted"))
            );
        } else {
            let output = result.unwrap();
            assert_eq!(output.exit_code, Some(124));
            assert!(!output.timed_out);
            assert_eq!(output.stdout, b"resumed");
        }
        assert_eq!(
            connects.load(Ordering::SeqCst),
            if first_connect_misses { 2 } else { 1 }
        );
        state.execution.begin_turn("next").unwrap();
        endpoint.abort();
    }
}

#[tokio::test]
async fn unlimited_quiet_and_noisy_commands_renew_the_original_lease() {
    let renewals = Arc::new(AtomicUsize::new(0));
    let (state, _, _, endpoint) = endpoint(StreamTail::Lease(renewals.clone())).await;
    let exec = E2bExec::new(state);
    for (body, size) in [
        ("sleep 1.2; printf end", 3),
        (
            "for i in 1 2 3 4 5 6; do head -c 262144 /dev/zero; sleep 0.2; done; printf end",
            6 * 262144 + 3,
        ),
    ] {
        let before = renewals.load(Ordering::SeqCst);
        let output = exec
            .exec(ExecRequest {
                command: body.into(),
                shell: Some("sh".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(output.exit_code, Some(0));
        assert_eq!(output.stdout.len(), size);
        assert!(output.stdout.ends_with(b"end"));
        assert!(renewals.load(Ordering::SeqCst) > before + 1);
    }
    endpoint.abort();
}

#[tokio::test]
async fn turn_waiting_for_a_model_keeps_its_sandbox_past_the_original_lease() {
    use platform_contracts_operation::OperationExecutionControl;
    let renewals = Arc::new(AtomicUsize::new(0));
    let (state, _, _, endpoint) = endpoint(StreamTail::Lease(renewals.clone())).await;
    let backend = super::backend::E2bOperationBackend::new(state.clone());
    backend.begin_turn("turn").await.unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let output = OPERATION_CONTEXT
        .scope(
            operation(),
            start_process(
                &state,
                E2bStartProcess {
                    cmd: "printf".into(),
                    args: vec!["workspace intact".into()],
                    ..command()
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(output.stdout, b"workspace intact");
    assert!(renewals.load(Ordering::SeqCst) >= 2);
    backend.finish_turn("turn").await.unwrap();
    let settled = renewals.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(renewals.load(Ordering::SeqCst), settled);
    endpoint.abort();
}

#[tokio::test]
async fn exported_file_yields_bytes_before_the_response_finishes() {
    use platform_contracts_operation::{capability::export::ExportFileRequest, OperationBackend};
    let release = Arc::new(Notify::new());
    let (state, _, _, endpoint) = endpoint(StreamTail::Download(release.clone())).await;
    let backend = super::backend::E2bOperationBackend::new(state);
    let handle = backend
        .export()
        .export_file(ExportFileRequest {
            path: BackendPath("/workspace/archive.tar".into()),
            preferred_name: None,
        })
        .await
        .unwrap();
    assert_eq!(handle.metadata().size_bytes, Some(8));
    let mut reader = tokio::time::timeout(Duration::from_secs(2), handle.open_read())
        .await
        .unwrap()
        .unwrap();
    let mut bytes = [0; 4];
    reader.read_exact(&mut bytes).await.unwrap();
    assert_eq!(&bytes, b"part");
    release.notify_one();
    let mut tail = Vec::new();
    reader.read_to_end(&mut tail).await.unwrap();
    assert_eq!(tail, b"tail");
    endpoint.abort();
}
