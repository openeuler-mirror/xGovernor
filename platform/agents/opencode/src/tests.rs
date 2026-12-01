use super::*;
use futures_util::FutureExt;
use platform_contracts_agent::{LlmApi, ModelCredential, ResolvedModel};
use platform_contracts_operation::capability::filesystem::ReadBytesRequest;
use platform_contracts_sandbox::*;
use platform_sandbox::{e2b::E2bProvider, OperationAttach};
use tokio::io::{AsyncBufReadExt, BufReader};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn fake_opencode(path: &Path, script: &str) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::write(path, format!("#!/bin/sh\nset -eu\n{script}"))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn killed_worker_loses_its_listener_and_cold_reap_removes_its_private_directory() -> TestResult
{
    use std::os::unix::fs::symlink;
    const FIXTURE: &str = "XG_TEST_OPENCODE_WORKER";
    if let Some(dir) = std::env::var_os(FIXTURE) {
        let run = Path::new(&dir);
        let root = checked(private_runtime_directory(Some(run)).await)?;
        let mut command = private_opencode_command(&run.join("opencode"), root.path());
        let mut child = ControlledChild::spawn(command.arg("serve"), ProcessGroup::Own)?;
        let port = BufReader::new(child.stdout.take().unwrap())
            .lines()
            .next_line()
            .await?
            .unwrap();
        println!("PORT={port}");
        child.wait().await?;
        return Ok(());
    }
    let run = tempfile::tempdir()?;
    fake_opencode(
        &run.path().join("opencode"),
        r#"exec python3 -I -B -u -c '
import socket, time
sock = socket.socket()
sock.bind(("127.0.0.1", 0))
sock.listen()
print(sock.getsockname()[1])
time.sleep(60)
'"#,
    )?;
    let protected = tempfile::tempdir()?;
    symlink(protected.path(), run.path().join("opencode-ABC123"))?;
    let mut worker = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "tests::killed_worker_loses_its_listener_and_cold_reap_removes_its_private_directory",
            "--nocapture",
        ])
        .env(FIXTURE, run.path())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(worker.stdout.take().unwrap()).lines();
    let port = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(line) = lines.next_line().await? {
            if let Some(port) = line.strip_prefix("PORT=") {
                return Ok(port.parse::<u16>().unwrap());
            }
        }
        Err(std::io::Error::other("worker exited before serve started"))
    })
    .await??;
    let address = ("127.0.0.1", port);
    tokio::net::TcpStream::connect(address).await?;
    worker.kill().await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::net::TcpStream::connect(address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(OpenCodeRuntime::reap_run_directory(run.path())?, 1);
    assert_eq!(OpenCodeRuntime::reap_run_directory(run.path())?, 0);
    assert!(protected.path().is_dir());
    assert!(run.path().join("opencode-ABC123").is_symlink());
    Ok(())
}

#[tokio::test]
async fn version_probe_and_serve_use_the_same_private_directories() -> TestResult {
    let fixture = tempfile::tempdir()?;
    let executable = fixture.path().join("opencode");
    let account_home = fixture.path().join("account-home");
    std::fs::create_dir(&account_home)?;
    fake_opencode(
        &executable,
        &format!(
            r#"
HOME=${{HOME:-${{0%/*}}/account-home}}
touch "$HOME/touched"
printf '%s\n' "$PWD" "$HOME" "$XDG_CONFIG_HOME" "$XDG_DATA_HOME" \
    "$XDG_CACHE_HOME" "$XDG_STATE_HOME" "$TMPDIR" > "$HOME/env-${{1}}"
if [ "$1" = --version ]; then
    printf 'opencode v{MIN_OPENCODE_VERSION}\n'
fi
"#,
        ),
    )?;
    let root = checked(private_runtime_directory(None).await)?;
    let deadline = || Instant::now() + Duration::from_secs(10);
    checked(read_opencode_version(&executable, root.path(), "", deadline()).await)?;
    assert_eq!(std::fs::read_dir(&account_home)?.count(), 0);
    let mut command = private_opencode_command(&executable, root.path());
    let mut child = ControlledChild::spawn(command.arg("serve"), ProcessGroup::Own)?;
    assert!(child.wait().await?.success());
    let home = root.path().join("home");
    let probe_environment = std::fs::read_to_string(home.join("env---version"))?;
    assert_eq!(
        probe_environment,
        std::fs::read_to_string(home.join("env-serve"))?
    );
    let expected = [
        "workspace",
        "home",
        "xdg-config",
        "data",
        "cache",
        "state",
        "tmp",
    ]
    .map(|name| root.path().join(name));
    assert_eq!(
        probe_environment
            .lines()
            .map(PathBuf::from)
            .collect::<Vec<_>>(),
        expected
    );

    // A regular file makes the passwd-home stand-in unusable even as root.
    std::fs::remove_dir(&account_home)?;
    std::fs::write(&account_home, b"unusable as a directory")?;
    checked(read_opencode_version(&executable, root.path(), "", deadline()).await)?;
    Ok(())
}

#[tokio::test]
async fn version_probe_redacts_process_failure() -> TestResult {
    let root = checked(private_runtime_directory(None).await)?;
    let executable = root.path().join("opencode");
    fake_opencode(
        &executable,
        r#"
printf '%03000d\n' 0 >&2
printf 'HOME=/private\n\033EROFS: cannot create logs\a\nkey: fixture-secret\n' >&2
exit 23
"#,
    )?;
    let RuntimeError::WorkerUnavailable { message, .. } = read_opencode_version(
        &executable,
        root.path(),
        "fixture-secret",
        Instant::now() + Duration::from_secs(10),
    )
    .await
    .unwrap_err() else {
        panic!("expected a version probe process failure");
    };
    assert!(message.contains("exit status: 23") && message.contains("EROFS: cannot create logs"));
    assert!(message.contains("[redacted]"));
    assert!(!message.contains("fixture-secret") && !message.contains("HOME="));
    assert!(!message.chars().any(char::is_control));
    assert!(!message.contains("00000000"));

    Ok(())
}

#[tokio::test]
async fn probe_bridge_uses_the_upstream_terminal_frame_and_one_tool_free_request() -> TestResult {
    use axum::{
        body::Body, extract::State, http::StatusCode, response::IntoResponse, routing::post, Json,
        Router,
    };
    use std::sync::atomic::AtomicUsize;

    let mut cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../support/tests/fixtures/model_probe_cases.json"
    ))?;
    cases.push(json!({"name":"rate limit","status":429,"body":""}));
    for case in cases {
        let status = StatusCode::from_u16(case["status"].as_u64().unwrap() as u16)?;
        let response_body = case["body"].as_str().unwrap().to_owned();
        let content_type = case["content_type"]
            .as_str()
            .unwrap_or("text/plain")
            .to_owned();
        let requests = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route("/chat/completions", post(
            move |State(requests): State<Arc<AtomicUsize>>, Json(body): Json<Value>| async move {
                assert!(body.get("tools").is_none());
                assert!(body.get("tool_choice").is_none());
                requests.fetch_add(1, Ordering::Relaxed);
                // Even if the connection remains open, the finish frame settles the probe.
                let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(response_body)])
                    .chain(futures_util::stream::pending());
                (status, [("content-type", content_type)], Body::from_stream(stream)).into_response()
            }
        )).with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let bridge = Bridge::with_backend(
            None,
            "model-secret".into(),
            format!("http://{}", listener.local_addr()?),
            "control-secret".into(),
        );
        let provider = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        *bridge.turn.write().await = Some("probe".into());
        let (url, task) = bridge.listen().await?;
        let client = opencode_control_client()?;
        let first = if status.is_success() {
            StatusCode::OK
        } else {
            StatusCode::BAD_GATEWAY
        };
        for expected in [first, StatusCode::CONFLICT] {
            let response = client
                .post(format!("{url}/model/chat/completions"))
                .bearer_auth(&bridge.token)
                .json(&json!({"tools":[{"function":{"name":"xg_exec"}}],"tool_choice":"auto"}))
                .send()
                .await?;
            assert_eq!(response.status(), expected);
        }
        let result = tokio::time::timeout(Duration::from_secs(5), bridge.wait_probe()).await?;
        match status {
            StatusCode::OK => assert!(matches!(result, ModelProbeResult::Verified)),
            StatusCode::UNAUTHORIZED => assert!(matches!(
                result,
                ModelProbeResult::Rejected {
                    kind: ProbeRejection::Authentication,
                    ..
                }
            )),
            _ => assert!(matches!(
                result,
                ModelProbeResult::Transient {
                    kind: ProbeTransient::RateLimited,
                    ..
                }
            )),
        }
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        task.abort();
        provider.abort();
    }
    Ok(())
}

#[tokio::test]
async fn control_requests_use_fresh_connections_at_the_idle_close_boundary() -> TestResult {
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let accepted = Arc::new(AtomicUsize::new(0));
    let connections = accepted.clone();
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            connections.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                loop {
                    let headers = async {
                        loop {
                            line.clear();
                            if socket.read_line(&mut line).await? == 0 {
                                return Ok::<_, std::io::Error>(false);
                            }
                            if line == "\r\n" {
                                return Ok(true);
                            }
                        }
                    };
                    if !matches!(
                        tokio::time::timeout(Duration::from_secs(1), headers).await,
                        Ok(Ok(true))
                    ) {
                        break;
                    }
                    socket
                        .get_mut()
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                        .await?;
                }
                socket.get_mut().shutdown().await
            });
        }
    });

    let api = Api {
        client: opencode_control_client()?,
        url: format!("http://{address}"),
        password: "control-password".into(),
    };
    let delays_ms = [0, 950, 995, 1_000, 1_005, 1_050];
    for delay in delays_ms {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        checked(api.get("/api/info").await)?;
    }
    server.abort();
    assert_eq!(accepted.load(Ordering::Relaxed), delays_ms.len());
    Ok(())
}

#[tokio::test]
async fn event_stream_failure_keeps_transport_cause_without_request_url() -> TestResult {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await?);
        }
        socket.write_all(b"HTTP/1.1 200 OK\r\n").await?;
        socket.shutdown().await
    });
    let error = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()?
        .get(format!("http://{address}/api/event?token=private-value"))
        .basic_auth("opencode", Some("private-password"))
        .send()
        .await
        .unwrap_err();
    server.await??;

    let RuntimeError::WorkerUnavailable { message, .. } =
        event_stream_failure("open failed", error)
    else {
        panic!("expected a transport error");
    };
    assert!(
        message.contains("connection closed before message completed"),
        "{message}"
    );
    assert!(!message.contains("http://"));
    assert!(!message.contains("private-"));
    Ok(())
}

#[test]
fn cleanup_failure_message_keeps_category_and_redacts_before_truncating() {
    let cleanup = OperationError::Transport {
        message: format!(
            "supervisor timeout credential-placeholder {}",
            "界".repeat(900)
        ),
    };
    let message = cleanup_failure_message(&cleanup, None, &["credential-placeholder"]);
    assert!(message
        .starts_with("Sandbox cleanup failed: transport error: supervisor timeout [redacted]"));
    assert!(!message.contains("credential-placeholder"));
    assert!(message.len() <= 2048 && message.ends_with('…'));
}

fn checked<T>(r: Result<T, RuntimeError>) -> Result<T, Box<dyn std::error::Error>> {
    r.map_err(|e| format!("{e:?}").into())
}

fn request(id: &str, state: Option<RuntimeStateSnapshot>) -> RuntimeStartRequest {
    RuntimeStartRequest {
        runtime_id: id.into(),
        conversation_id: id.into(),
        sender_id: "operator".into(),
        workspace: RuntimeWorkspace {
            workspace_id: id.into(),
            root: "/home/user/workspace".into(),
            access: RuntimeWorkspaceAccess::ReadWrite,
            revision: None,
            metadata: Value::Null,
        },
        state,
        model: Some(ResolvedModel {
            profile: "test".into(),
            revision: 1,
            provider: "openai-compatible".into(),
            model: std::env::var("DEEPSEEK_LLM_MODEL").unwrap(),
            api: LlmApi::OpenaiCompletions,
            api_base: std::env::var("XGOVERNOR_LLM_API_BASE").unwrap(),
            capabilities: None,
            credential: ModelCredential::new(std::env::var("MODEL_API_KEY").unwrap().into_bytes()),
        }),
        binding: Default::default(),
        ext: Default::default(),
    }
}

#[tokio::test]
#[ignore = "requires OpenCode 2.3.0, E2B and the configured real model"]
async fn e2b_tools_credentials_and_parallel_restore() -> TestResult {
    let provider = E2bProvider::new();
    let owner = format!("opencode-test-{}", uuid::Uuid::new_v4());
    let source=provider.create(ProviderCreateRequest { backend_id:BackendId("e2b".into()), owner_ref:owner.clone(),reason:ProviderLifecycleReason::Acquire, resource_limits:Default::default(),provider_options:json!({"timeout_secs":600,"allow_internet_access":false,"metadata":{"probe_owner":owner}}),correlation:Value::Null }).await?;
    println!("created {}", source.instance_id.0);
    let runtime = OpenCodeRuntime::new(std::env::var("OPENCODE_EXECUTABLE").unwrap());
    let mut instances = vec![source.clone()];
    let mut checkpoint = None;
    let result=std::panic::AssertUnwindSafe(async {
        let backend=provider.attach(&source).await?;
        checked(runtime.start(request("source",None),RuntimeExecutionContext{operation_backend:backend.clone()}).await)?;
        println!("controlled runtime ready: {MIN_OPENCODE_VERSION}");
        let s=checked(runtime.session("source").await)?;
        // This marker exists only in the adapter's host directory.
        let marker=s.root.path().join("host-only.txt");
        tokio::fs::write(&marker,"host-private-marker").await?;
        let text=format!("Use each of these six tools exactly once in this order: write path probe.txt content before; read path probe.txt; edit path probe.txt oldString before newString after; glob pattern probe.txt; grep pattern after path .; shell command `printf sandbox-ok; test ! -e {}; test -z \"$MODEL_API_KEY$E2B_API_KEY$XG_OPERATION_TOKEN$OPENCODE_PASSWORD\"` . No other tools. Then reply routing-done.",marker.display());
        let mut rx=checked(runtime.submit_turn(RuntimeTurnRequest {runtime_id:"source".into(),turn_id:"source-turn".into(),text,entry:Default::default(),model:None,binding:Default::default(),reasoning_effort:None,ext:Default::default()}).await)?;
        let mut seen=BTreeSet::new();let mut log=String::new();let mut complete=false;
        while let Some(event)=rx.recv().await {
            log.push_str(&serde_json::to_string(&event)?);
            match event {
                RuntimeEvent::ToolActivity{name,status:platform_contracts_agent::RuntimeToolActivityStatus::Succeeded,..}=>{seen.insert(name);},
                RuntimeEvent::Completed{outcome:RuntimeTurnOutcome::Complete,usage}=>{assert!(usage.total_tokens>0);complete=true;},
                RuntimeEvent::Failed{error,..}=>{
                    return Err(format!("turn failed: {}",error.message).into());
                },
                _=>{}
            }
        }
        assert!(complete);
        assert_eq!(seen,TOOLS.iter().map(|s|s.to_string()).collect());
        assert_eq!(backend.files().read_bytes(ReadBytesRequest{path:platform_contracts_operation::BackendPath("/home/user/workspace/probe.txt".into())}).await?,b"after");
        assert_eq!(tokio::fs::read_to_string(&marker).await?,"host-private-marker");
        let state=checked(runtime.export_state("source").await)?;
        let encoded=serde_json::to_string(&state)?;
        assert!(encoded.contains("sandbox-ok"));
        assert!(encoded.contains("exit=Some(0) timeout=false"));
        for secret in [std::env::var("MODEL_API_KEY")?,std::env::var("E2B_API_KEY")?,s.bridge.token.clone(),s.api.password.clone()] {
            assert!(!encoded.contains(&secret));assert!(!log.contains(&secret));
        }
        // Requests cannot borrow a current binding from another session or replay a retired turn/token.
        let (url,probe_task)=s.bridge.listen().await?;
        for (token,session,turn) in [(s.bridge.token.as_str(),s.bridge.session.read().await.clone(),"source-turn"),(s.bridge.token.as_str(),"other-branch".into(),"next-turn"),("retired-token",s.bridge.session.read().await.clone(),"next-turn")] {
            *s.bridge.turn.write().await=Some("next-turn".into());
            let response=reqwest::Client::new().post(format!("{url}/tool")).bearer_auth(token).json(&json!({"session":session,"turn":turn,"operation":"replay","tool":"shell","args":{"command":"touch forbidden"}})).send().await?;
            assert_eq!(response.status(),reqwest::StatusCode::UNAUTHORIZED);
        }
        *s.bridge.turn.write().await=None;probe_task.abort();
        println!("PASS six tools through E2B; credentials absent; retired and cross-branch calls rejected");
        let snap=provider.checkpoint(ProviderCheckpointRequest{backend_id:BackendId("e2b".into()),instance_id:source.instance_id.clone(),reason:ProviderLifecycleReason::UserRequested,correlation:Value::Null}).await?;
        checkpoint=Some(snap.clone());
        let load=|| provider.load(ProviderLoadRequest {backend_id:BackendId("e2b".into()),owner_ref:owner.clone(),source:ProviderLoadSource::Snapshot(snap.snapshot_id.clone()),reason:ProviderLifecycleReason::Restore,resource_limits:Default::default(),provider_options:json!({"timeout_secs":300,"allow_internet_access":false}),correlation:Value::Null});
        let (a,b)=tokio::join!(load(),load());
        for item in [a,b] {instances.push(item?);}
        let a=provider.attach(&instances[1]).await?;let b=provider.attach(&instances[2]).await?;
        let (ra,rb)=tokio::join!(runtime.start(request("a",Some(state.clone())),RuntimeExecutionContext{operation_backend:a}),runtime.start(request("b",Some(state.clone())),RuntimeExecutionContext{operation_backend:b}));checked(ra)?;checked(rb)?;
        let (a,b)=tokio::join!(runtime.export_state("a"),runtime.export_state("b"));let a=checked(a)?;let b=checked(b)?;
        assert_eq!(a.state["export"]["messages"],state.state["export"]["messages"]);
        assert_eq!(b.state["export"]["messages"],state.state["export"]["messages"]);
        let ca=checked(runtime.continuation("a").await)?;let cb=checked(runtime.continuation("b").await)?;
        assert_ne!(ca.session_id,cb.session_id);assert_ne!(ca.url,cb.url);assert_ne!(ca.password,cb.password);
        assert_ne!(instances[1].instance_id,instances[2].instance_id);
        println!("PASS same nonempty snapshot restored concurrently with independent server, session and sandbox identities");
        Ok::<(),Box<dyn std::error::Error>>(())
    }).catch_unwind().await;
    let result: TestResult =
        result.unwrap_or_else(|_| Err("end-to-end property assertion failed".into()));
    let mut clean = true;
    for id in ["source", "a", "b"] {
        if runtime.check_alive(id).await.unwrap_or(false) {
            if runtime.stop(id).await.is_err() {
                clean = false;
            }
        }
    }
    for instance in instances {
        if provider
            .reclaim_orphan_sandbox(Value::Null, &instance.instance_id.0)
            .await
            .is_err()
        {
            clean = false;
        } else {
            println!("deleted {}", instance.instance_id.0);
        }
    }
    if let Some(snap) = checkpoint {
        if provider
            .delete(ProviderDeleteRequest {
                backend_id: BackendId("e2b".into()),
                instance_id: None,
                snapshot_id: Some(snap.snapshot_id),
                reason: ProviderLifecycleReason::ErrorCleanup,
                correlation: Value::Null,
            })
            .await
            .is_err()
        {
            clean = false;
        }
    }
    assert!(clean, "cleanup incomplete");
    result
}

#[tokio::test]
async fn operation_binding_rejects_stale_and_cross_session_requests() {
    let dir = tempfile::tempdir().unwrap();
    let backend =
        platform_sandbox::local::local_backend(dir.path().into(), None, None, None).unwrap();
    let bridge = Bridge::new(
        backend,
        "secret".into(),
        "http://localhost".into(),
        "control-password".into(),
    );
    *bridge.session.write().await = "branch-a".into();
    *bridge.turn.write().await = Some("current".into());
    let (url, task) = bridge.listen().await.unwrap();
    let client = reqwest::Client::new();
    for (token, session, turn) in [
        (bridge.token.as_str(), "branch-a", "retired"),
        (bridge.token.as_str(), "branch-b", "current"),
        ("old-token", "branch-a", "current"),
    ] {
        let response=client.post(format!("{url}/tool")).bearer_auth(token).json(&json!({"session":session,"turn":turn,"operation":"attempt","tool":"write","args":{"path":"forbidden","content":"changed"}})).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    }
    assert!(!dir.path().join("forbidden").exists());
    task.abort();
}

async fn controlled_session() -> TestResultSession {
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    let runtime = OpenCodeRuntime::new(std::env::var("OPENCODE_EXECUTABLE")?);
    checked(
        runtime
            .start(
                request("boundary", None),
                RuntimeExecutionContext {
                    operation_backend: backend,
                },
            )
            .await,
    )?;
    let session = checked(runtime.session("boundary").await)?;
    Ok((runtime, session, dir))
}
type TestResultSession =
    Result<(OpenCodeRuntime, Arc<Session>, tempfile::TempDir), Box<dyn std::error::Error>>;

#[tokio::test]
#[ignore = "requires OpenCode 2.3.0 and the configured real model"]
async fn controlled_active_plugins_and_model_tools() -> TestResult {
    let (runtime, s, _dir) = controlled_session().await?;
    let inventory = checked(s.api.get("/api/plugin").await)?;
    checked(validate_plugins(&inventory))?;
    println!("active plugin inventory: {inventory}");
    let mut unexpected = inventory.clone();
    unexpected["data"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"opencode.browser","state":{"status":"active"}}));
    assert!(validate_plugins(&unexpected).is_err());
    let mut rx = checked(
        runtime
            .submit_turn(RuntimeTurnRequest {
                runtime_id: "boundary".into(),
                turn_id: "catalog".into(),
                text: "Reply boundary-ok without using tools.".into(),
                entry: Default::default(),
                model: None,
                binding: Default::default(),
                reasoning_effort: None,
                ext: Default::default(),
            })
            .await,
    )?;
    let mut complete = false;
    while let Some(event) = rx.recv().await {
        if let RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::Complete,
            ..
        } = event
        {
            complete = true;
        }
        if let RuntimeEvent::Failed { error, .. } = event {
            return Err(error.message.into());
        }
    }
    assert!(complete);
    let names: BTreeSet<_> = s.bridge.model_tools.lock().await.iter().cloned().collect();
    assert_eq!(names, TOOLS.iter().map(|s| s.to_string()).collect());
    println!("actual model request tools: {names:?}; credential boundary passed");
    checked(runtime.stop("boundary").await)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires OpenCode 2.3.0"]
async fn controlled_pty_is_unreachable_and_paths_are_private() -> TestResult {
    let (runtime, s, _dir) = controlled_session().await?;
    let info = checked(s.api.get("/api/info").await)?;
    checked(s.validate_info(&info).await)?;
    checked(validate_plugins(&checked(s.api.get("/api/plugin").await)?))?;
    assert_eq!(info["capabilities"]["persistentPty"], true);
    let response = s
        .api
        .client
        .get(format!("{}/api/info", s.api.url))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    checked(s.check_logs(&mut LogOffsets::new()).await)?;
    println!("authenticated loopback info: {info}; unauthenticated=401; private data/tmp and startup logs checked");
    checked(runtime.stop("boundary").await)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires OpenCode 2.3.0 and the configured real model"]
async fn turn_step_limit_completes_with_usage() -> TestResult {
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    let runtime = OpenCodeRuntime::new(std::env::var("OPENCODE_EXECUTABLE")?);
    let mut start = request("bounded", None);
    start
        .ext
        .insert("opencode".into(), json!({"steps":2,"output_tokens":2048}));
    checked(
        runtime
            .start(
                start,
                RuntimeExecutionContext {
                    operation_backend: backend,
                },
            )
            .await,
    )?;
    let result = async {
        let session = checked(runtime.session("bounded").await)?;
        let mut rx = checked(runtime.submit_turn(RuntimeTurnRequest {
            runtime_id: "bounded".into(), turn_id: "bounded-turn".into(),
            text: "Use shell to run `printf step` exactly once per model step. Repeat 100 times, making a separate tool call each time and waiting for its result. Start with the first shell call now. Do not read files or inspect the environment.".into(),
            entry: Default::default(), model: None, binding: Default::default(), reasoning_effort: None, ext: Default::default(),
        }).await)?;
        let mut terminal = None;
        let mut tools = 0;
        while let Some(event) = rx.recv().await {
            match event {
                RuntimeEvent::Completed { outcome, usage } => terminal = Some((outcome, usage)),
                RuntimeEvent::Failed { error, .. } => return Err(error.message.into()),
                RuntimeEvent::ToolActivity { phase: platform_contracts_agent::RuntimeToolActivityPhase::Begin, .. } => tools += 1,
                _ => {}
            }
        }
        let (outcome, usage) = terminal.ok_or("missing terminal event")?;
        assert_eq!(outcome, RuntimeTurnOutcome::MaxTurns);
        assert_eq!(tools, 1, "only the first step may run tools");
        assert_eq!(session.bridge.model_requests.load(Ordering::Acquire), 2);
        assert!(usage.total_tokens > 0);
        let state = checked(runtime.export_state("bounded").await)?;
        let assistants: Vec<_> = state.state["export"]["messages"].as_array().unwrap().iter().filter(|m| m["type"] == "assistant").collect();
        assert_eq!(assistants.len(), 2);
        assert!(assistants.iter().all(|m| m["tokens"]["output"].as_u64().unwrap() + m["tokens"]["reasoning"].as_u64().unwrap() <= 2048));
        println!("PASS steps=2 output_tokens=2048 tools={tools} model_requests=2 outcome={outcome:?} usage={usage:?}");
        Ok(())
    }.await;
    checked(runtime.stop("bounded").await)?;
    result
}

#[tokio::test]
async fn disconnected_model_consumer_keeps_provider_usage() -> TestResult {
    use axum::{routing::post, Router};
    use std::future::IntoFuture;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(axum::serve(listener, Router::new().route("/chat/completions", post(|| async {
        let stream = futures_util::stream::unfold(0, |step| async move {
            match step {
                0 => Some((Ok::<_, std::io::Error>("data: {\"choices\":[]}\n\n"), 1)),
                1 => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Some((Ok("data: {\"usage\":{\"prompt_tokens\":71,\"completion_tokens\":9,\"total_tokens\":80}}\n\ndata: [DONE]\n\n"), 2))
                },
                _ => None,
            }
        });
        axum::body::Body::from_stream(stream)
    }))).into_future());
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    let bridge = Bridge::new(backend, "secret".into(), base, "control".into());
    *bridge.turn.write().await = Some("turn".into());
    let (url, task) = bridge.listen().await?;
    let response = reqwest::Client::new()
        .post(format!("{url}/model/chat/completions"))
        .bearer_auth(&bridge.token)
        .json(&json!({"stream":true}))
        .send()
        .await?;
    drop(response);
    let _settled = bridge.model_activity.write().await;
    assert_eq!(bridge.usage.lock().await.total_tokens, 80);
    server.abort();
    task.abort();
    Ok(())
}

#[tokio::test]
async fn unbudgeted_turn_timeout_reports_deadline_failure() -> TestResult {
    use axum::{routing::get, routing::post, Router};

    let root = checked(private_runtime_directory(None).await)?;
    let backend = platform_sandbox::local::local_backend(root.path().into(), None, None, None)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let app = Router::new()
        .route("/api/event", get(std::future::pending::<String>))
        .route(
            "/api/session/{id}/interrupt",
            post(|| async { axum::Json(json!({})) }),
        );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let bridge = Bridge::new(backend, "secret".into(), url.clone(), "control".into());
    *bridge.session.write().await = "native".into();
    let mut command = private_opencode_command(Path::new("/usr/bin/sleep"), root.path());
    let child = ControlledChild::spawn(command.arg("60"), ProcessGroup::Own)?;
    let session = Session {
        child: Mutex::new(child),
        _background: Background(vec![server]),
        output_leaked: Arc::new(false.into()),
        root,
        api: Api {
            client: opencode_control_client()?,
            url,
            password: "control".into(),
        },
        bridge,
        gate: Arc::new(Mutex::new(LogOffsets::new())),
        cancel: watch::channel(false).0,
        model: Value::Null,
        poisoned: false.into(),
        cancellation: Mutex::new(()),
        turn_timeout: Some(Duration::from_millis(100)),
        version: MIN_OPENCODE_VERSION.into(),
    };
    let log = session.root.path().join("data/large.log");
    std::fs::write(&log, vec![b'x'; 9 * 1024 * 1024])?;
    let mut offsets = LogOffsets::new();
    checked(session.check_logs(&mut offsets).await)?;
    assert_eq!(offsets[&log].2, 9 * 1024 * 1024);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&log)?
        .write_all(b"ordinary appended text")?;
    checked(session.check_logs(&mut offsets).await)?;
    assert_eq!(
        offsets[&log].2,
        9 * 1024 * 1024 + b"ordinary appended text".len() as u64
    );
    assert!(
        matches!(session.restore(json!({"opencode_version":"2.4.0"})).await,
            Err(RuntimeError::InvalidRequest { message, .. }) if message.contains("newer installed version")
        )
    );
    let runtime = OpenCodeRuntime::new("/unused");
    runtime
        .sessions
        .write()
        .await
        .insert("test".into(), Arc::new(session));
    let mut events = checked(
        runtime
            .submit_turn(RuntimeTurnRequest {
                runtime_id: "test".into(),
                turn_id: "turn".into(),
                text: "test".into(),
                entry: Default::default(),
                model: None,
                binding: Default::default(),
                reasoning_effort: None,
                ext: Default::default(),
            })
            .await,
    )?;
    let terminal = tokio::time::timeout(Duration::from_secs(3), events.recv()).await?;
    assert!(matches!(
        terminal,
        Some(RuntimeEvent::Failed { error, .. }) if error.code == "deadline_exceeded"
    ));
    checked(runtime.stop("test").await)?;
    Ok(())
}

#[tokio::test]
async fn a_completed_turn_keeps_its_outcome_without_usage_and_a_cancelled_export_releases_the_gate(
) -> TestResult {
    complete_turn_with_model_output_limit(false).await
}

#[tokio::test]
async fn observed_opencode_outcome_survives_sandbox_cleanup_failure() -> TestResult {
    complete_turn_with_model_output_limit(true).await
}

async fn complete_turn_with_model_output_limit(fail_cleanup: bool) -> TestResult {
    use platform_contracts_operation::capability::{
        OperationExec, OperationExport, OperationFileSystem, OperationPathResolver, OperationSearch,
    };
    use platform_contracts_operation::{
        OperationBackend, OperationBackendCapabilities, OperationExecutionControl,
    };

    struct UnconfirmedCleanup(Arc<dyn OperationBackend>);
    #[async_trait::async_trait]
    impl OperationExecutionControl for UnconfirmedCleanup {
        async fn begin_turn(&self, id: &str) -> Result<(), OperationError> {
            self.0.begin_turn(id).await
        }
        fn block_turn(&self, id: &str) -> Result<(), OperationError> {
            self.0.block_turn(id)
        }
        async fn cancel_turn(&self, id: &str) -> Result<(), OperationError> {
            self.0.cancel_turn(id).await
        }
        async fn finish_turn(&self, _: &str) -> Result<(), OperationError> {
            Err(OperationError::Transport {
                message: "exit receipt pending: control".into(),
            })
        }
    }
    #[async_trait::async_trait]
    impl OperationBackend for UnconfirmedCleanup {
        fn backend_id(&self) -> &str {
            self.0.backend_id()
        }
        fn capabilities(&self) -> OperationBackendCapabilities {
            self.0.capabilities()
        }
        fn paths(&self) -> &dyn OperationPathResolver {
            self.0.paths()
        }
        fn files(&self) -> &dyn OperationFileSystem {
            self.0.files()
        }
        fn search(&self) -> &dyn OperationSearch {
            self.0.search()
        }
        fn exec(&self) -> &dyn OperationExec {
            self.0.exec()
        }
        fn export(&self) -> &dyn OperationExport {
            self.0.export()
        }
        fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
            Some(self)
        }
        async fn shutdown(&self) -> Result<(), OperationError> {
            self.0.shutdown().await
        }
    }

    use axum::{
        routing::{get, post},
        Router,
    };
    let root = checked(private_runtime_directory(None).await)?;
    let backend = platform_sandbox::local::local_backend(root.path().into(), None, None, None)?;
    let backend = if fail_cleanup {
        Arc::new(UnconfirmedCleanup(backend))
    } else {
        backend
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let bridge = Bridge::new(backend, "secret".into(), url.clone(), "control".into());
    *bridge.session.write().await = "native".into();
    let export_started = Arc::new(tokio::sync::Notify::new());
    let app = Router::new()
        .route("/api/event", get(|| async {
            concat!("data: ", r#"{"type":"session.execution.failed","data":{"sessionID":"native","error":"text generation ended"}}"#, "\n\n")
        }))
        .route("/api/session/native/prompt", post({
            let bridge = bridge.clone();
            move || async move {
                bridge.usage_complete.store(false, Ordering::Release);
                bridge.model_requests.store(1, Ordering::Release);
                bridge.model_stop.store(3, Ordering::Release);
                axum::Json(json!({}))
            }
        }))
        .route("/api/experimental/session/native/export", get({
            let export_started = export_started.clone();
            move || async move {
                export_started.notify_one();
                std::future::pending::<String>().await
            }
        }));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let mut command = private_opencode_command(Path::new("/usr/bin/sleep"), root.path());
    let runtime = OpenCodeRuntime::new("/unused");
    let session = Arc::new(Session {
        child: Mutex::new(ControlledChild::spawn(
            command.arg("60"),
            ProcessGroup::Own,
        )?),
        _background: Background(vec![server]),
        output_leaked: Arc::new(false.into()),
        root,
        api: Api {
            client: opencode_control_client()?,
            url,
            password: "control".into(),
        },
        bridge,
        gate: Arc::new(Mutex::new(LogOffsets::new())),
        cancel: watch::channel(false).0,
        model: Value::Null,
        poisoned: false.into(),
        cancellation: Mutex::new(()),
        turn_timeout: None,
        version: MIN_OPENCODE_VERSION.into(),
    });
    runtime
        .sessions
        .write()
        .await
        .insert("test".into(), session.clone());
    let mut events = checked(
        runtime
            .submit_turn(RuntimeTurnRequest {
                runtime_id: "test".into(),
                turn_id: "turn".into(),
                text: "test".into(),
                entry: Default::default(),
                model: None,
                binding: Default::default(),
                reasoning_effort: None,
                ext: Default::default(),
            })
            .await,
    )?;
    if fail_cleanup {
        let Some(RuntimeEvent::Failed { error, .. }) = events.recv().await else {
            panic!("expected an unresolved cleanup receipt");
        };
        assert_eq!(error.code, "operation_result_unknown");
        assert_eq!(
            error.details["observed_outcome"],
            json!(RuntimeTurnOutcome::ModelOutputLimit)
        );
        assert_eq!(error.details["usage_complete"], false);
        assert!(error.message.contains("exit receipt pending: [redacted]"));
        checked(runtime.stop("test").await)?;
        return Ok(());
    }

    let observation = events.recv().await;
    assert!(
        matches!(&observation, Some(RuntimeEvent::Extension { payload, .. })
        if payload["status"] == "incomplete"),
        "{observation:?}"
    );
    assert!(matches!(
        events.recv().await,
        Some(RuntimeEvent::Completed {
            outcome: RuntimeTurnOutcome::ModelOutputLimit,
            ..
        })
    ));
    assert!(!session.poisoned.load(Ordering::Acquire));

    let export = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.export_state("test").await }
    });
    tokio::time::timeout(Duration::from_secs(3), export_started.notified()).await?;
    checked(
        runtime
            .cancel(RuntimeCancelRequest {
                runtime_id: "test".into(),
                turn_id: None,
            })
            .await,
    )?;
    assert!(export.await?.is_err());
    assert!(session.gate.try_lock().is_ok());
    assert!(session.bridge.activity.try_write().is_ok());
    checked(runtime.stop("test").await)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires OpenCode 2.3.0 and the configured real model; runs for three minutes"]
async fn turn_time_budget_keeps_candidate_state_and_usage() -> TestResult {
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    let runtime = OpenCodeRuntime::new(std::env::var("OPENCODE_EXECUTABLE")?);
    let mut start = request("timed", None);
    start
        .ext
        .insert("opencode".into(), json!({"turn_timeout_s":180}));
    checked(
        runtime
            .start(
                start,
                RuntimeExecutionContext {
                    operation_backend: backend,
                },
            )
            .await,
    )?;
    let started = std::time::Instant::now();
    let result = async {
        let mut rx = checked(runtime.submit_turn(RuntimeTurnRequest {
            runtime_id: "timed".into(), turn_id: "timed-turn".into(),
            text: format!("Use shell with workdir {0} to execute `printf timeout-kept > {0}/candidate.txt; sleep 110` with timeout 120000. Repeat this five times, making separate tool calls and waiting for each result. Do not do any other work or stop early.", dir.path().display()),
            entry: Default::default(), model: None, binding: Default::default(), reasoning_effort: None, ext: Default::default(),
        }).await)?;
        let mut terminal = None;
        while let Some(event) = rx.recv().await {
            if event.is_terminal() { terminal = Some(event); }
        }
        let terminal = terminal.ok_or("missing terminal")?;
        let session = checked(runtime.session("timed").await)?;
        println!("elapsed={:?} model_requests={} candidate_exists={} terminal={terminal:?}", started.elapsed(), session.bridge.model_requests.load(Ordering::Acquire), dir.path().join("candidate.txt").exists());
        assert!(started.elapsed() >= Duration::from_secs(180));
        assert!(started.elapsed() < Duration::from_secs(310));
        match terminal {
            RuntimeEvent::Failed { error, usage } => {
                assert_eq!(error.code, "deadline_exceeded");
                assert!(usage.total_tokens > 0);
            },
            other => panic!("expected deadline failure, got {other:?}"),
        }
        assert!(checked(runtime.check_alive("timed").await)?);
        let state = checked(runtime.export_state("timed").await)?;
        println!("candidate history={}", state.state["export"]["messages"]);
        assert_eq!(tokio::fs::read_to_string(dir.path().join("candidate.txt")).await?, "timeout-kept");
        assert!(!state.state["export"]["messages"].as_array().unwrap().is_empty());
        assert!(!session.poisoned.load(Ordering::Acquire));
        println!("PASS Failed/deadline_exceeded; actual usage, candidate.txt and exported history retained; session usable");
        Ok(())
    }.await;
    checked(runtime.stop("timed").await)?;
    result
}

#[tokio::test]
#[ignore = "requires OpenCode 2.3.0 and the configured real model"]
async fn restored_session_waits_for_plugin_activation_before_turn() -> TestResult {
    let (runtime, source, _dir) = controlled_session().await?;
    let snapshot = checked(runtime.export_state("boundary").await)?;
    checked(runtime.stop("boundary").await)?;
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    // Hold setup after its handshake to expose the inventory publication race deterministically.
    let delayed = PLUGIN.replace("await call(\"/ready\", { tools: (await ctx.tool.list()).map((tool) => tool.id) });", "await call(\"/ready\", { tools: (await ctx.tool.list()).map((tool) => tool.id) }); await new Promise(resolve => setTimeout(resolve, 500));");
    assert_ne!(delayed, PLUGIN);
    let request = request("restored", Some(snapshot));
    let snapshot =
        verify_snapshot(&request, request.state.as_ref().unwrap()).map_err(|e| format!("{e:?}"))?;
    let prepared = checked(OpenCodeStart::prepare(
        &request,
        Some(snapshot),
        AgentLimits::default(),
    ))?;
    let restored = checked(
        runtime
            .launch_prepared(prepared, Some(backend), &delayed, None)
            .await,
    )?;
    assert_ne!(source.api.url, restored.api.url);
    checked(validate_plugins(&checked(
        restored.api.get("/api/plugin").await,
    )?))?;
    runtime
        .sessions
        .write()
        .await
        .insert("restored".into(), restored.clone());
    let result = async {
        let mut events = checked(runtime.submit_turn(RuntimeTurnRequest {
            runtime_id: "restored".into(), turn_id: "restored-turn".into(),
            text: format!("Use shell with workdir {} to run `printf restored-ok`, then reply done. No other tools.",dir.path().display()),
            entry: Default::default(), model: None, binding: Default::default(), reasoning_effort: None, ext: Default::default(),
        }).await)?;
        let mut tool = false; let mut completed = false;
        while let Some(event) = events.recv().await {
            match event {
                RuntimeEvent::ToolActivity { status: platform_contracts_agent::RuntimeToolActivityStatus::Succeeded, .. } => tool = true,
                RuntimeEvent::Completed { outcome: RuntimeTurnOutcome::Complete, usage } => { assert!(usage.total_tokens > 0); println!("restored usage={usage:?}"); completed = true; },
                RuntimeEvent::Failed { error, .. } => return Err(error.message.into()),
                _ => {},
            }
        }
        assert!(tool && completed);
        let state = checked(runtime.export_state("restored").await)?;
        assert!(serde_json::to_string(&state)?.contains("restored-ok"));
        println!("PASS snapshot -> restored active plugins -> redirected shell -> completed turn -> export; setup handshake preceded inventory by 500 ms");
        Ok(())
    }.await;
    checked(runtime.stop("restored").await)?;
    result
}

#[tokio::test]
async fn model_token_allowance_blocks_the_next_provider_request() {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::AtomicUsize;

    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let token_limit = 1024;
    let first = json!({"messages":[{"role":"user","content":"ready"}],"max_tokens":4096});
    let expected_output = token_limit - serde_json::to_vec(&first).unwrap().len() as u64 - 256;
    let provider = Router::new().route(
        "/chat/completions",
        post(move |Json(value): Json<Value>| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::Relaxed);
                assert_eq!(value["max_tokens"], expected_output);
                Json(json!({"usage":{"prompt_tokens":250,"completion_tokens":50,"total_tokens":300}}))
            }
        }),
    );
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", upstream.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(upstream, provider).await });
    let directory = tempfile::tempdir().unwrap();
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None).unwrap();
    let bridge = Bridge::new(backend, "test-key".into(), base, "test-password".into());
    *bridge.turn.write().await = Some("active".into());
    *bridge.token_budget.lock().await = Some(token_limit);
    let (url, proxy) = bridge.listen().await.unwrap();
    let client = reqwest::Client::new();
    let send = |body: Value| {
        client
            .post(format!("{url}/model/chat/completions"))
            .bearer_auth(&bridge.token)
            .json(&body)
            .send()
    };
    let response = send(first).await.unwrap();
    assert!(response.status().is_success());
    response.bytes().await.unwrap();
    let response = send(json!({"messages":[{"role":"user","content":"x".repeat(500)}]}))
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    assert!(bridge.token_cutoff.load(Ordering::Acquire));
    assert_eq!(bridge.usage.lock().await.total_tokens, 300);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    proxy.abort();
    server.abort();
}

#[tokio::test]
async fn cancelling_a_turn_interrupts_provider_rate_limit_backoff() -> TestResult {
    use axum::{http::StatusCode, routing::post, Router};
    let provider = Router::new().route(
        "/chat/completions",
        post(|| async { (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")]) }),
    );
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", upstream.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(upstream, provider).await });
    let directory = tempfile::tempdir()?;
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None)?;
    let bridge = Bridge::with_limits(
        Some(backend),
        "test-key".into(),
        base,
        "test-password".into(),
        AgentLimits {
            transient_retries: Some(1),
            ..Default::default()
        },
    );
    *bridge.turn.write().await = Some("active".into());
    let (url, proxy) = bridge.listen().await?;
    let request = tokio::spawn(
        reqwest::Client::new()
            .post(format!("{url}/model/chat/completions"))
            .bearer_auth(&bridge.token)
            .json(&json!({}))
            .send(),
    );
    tokio::time::timeout(Duration::from_secs(5), bridge.rate_limit_backoff.notified()).await?;
    *bridge.turn.write().await = None;
    let response = tokio::time::timeout(Duration::from_secs(5), request).await???;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(bridge.usage_complete.load(Ordering::Acquire));
    proxy.abort();
    server.abort();
    Ok(())
}

#[tokio::test]
async fn model_post_is_not_replayed_when_an_idle_connection_closes() -> TestResult {
    use axum::{body::Bytes, extract::State, http::HeaderMap};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_post(socket: &mut BufReader<tokio::net::TcpStream>) -> std::io::Result<()> {
        let mut line = String::new();
        socket.read_line(&mut line).await?;
        assert_eq!(line, "POST /chat/completions HTTP/1.1\r\n");
        let mut length = None;
        loop {
            line.clear();
            assert_ne!(socket.read_line(&mut line).await?, 0);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = Some(value.trim().parse().unwrap());
            }
        }
        socket.read_exact(&mut vec![0; length.unwrap()]).await?;
        Ok(())
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        let mut socket = BufReader::new(listener.accept().await?.0);
        read_post(&mut socket).await?;
        let usage = br#"{"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}"#;
        socket
            .get_mut()
            .write_all(
                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", usage.len()).as_bytes(),
            )
            .await?;
        socket.get_mut().write_all(usage).await?;
        // Read the next POST near the idle-close boundary, then close before headers.
        tokio::time::timeout(Duration::from_secs(2), read_post(&mut socket))
            .await
            .unwrap()?;
        drop(socket);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
        Ok::<_, std::io::Error>(())
    });

    let directory = tempfile::tempdir()?;
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None)?;
    let bridge = Bridge::new(backend, "test-key".into(), base, "test-password".into());
    *bridge.turn.write().await = Some("active".into());
    let mut headers = HeaderMap::new();
    headers.insert("authorization", format!("Bearer {}", bridge.token).parse()?);
    let body = Bytes::from_static(br#"{"messages":[{"role":"user","content":"ready"}]}"#);
    let response = crate::bridge::model(State(bridge.clone()), headers.clone(), body.clone()).await;
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    axum::body::to_bytes(response.into_body(), 1024).await?;
    tokio::time::sleep(Duration::from_millis(950)).await;
    let failed = crate::bridge::model(State(bridge.clone()), headers, body).await;
    assert_eq!(failed.status(), axum::http::StatusCode::BAD_GATEWAY);
    assert!(!bridge.usage_complete.load(Ordering::Acquire));
    server.await??;
    Ok(())
}

#[tokio::test]
async fn dropping_model_request_before_headers_fences_turn_balance() {
    use axum::{body::Bytes, extract::State, http::HeaderMap, routing::post, Router};
    use tokio::sync::Notify;

    let received = Arc::new(Notify::new());
    let provider = Router::new().route(
        "/chat/completions",
        post({
            let received = received.clone();
            move || {
                let received = received.clone();
                async move {
                    received.notify_one();
                    std::future::pending::<axum::http::StatusCode>().await
                }
            }
        }),
    );
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", upstream.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(upstream, provider).await });
    let directory = tempfile::tempdir().unwrap();
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None).unwrap();
    let bridge = Bridge::new(backend, "test-key".into(), base, "test-password".into());
    *bridge.turn.write().await = Some("active".into());
    *bridge.token_budget.lock().await = Some(1024);
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        format!("Bearer {}", bridge.token).parse().unwrap(),
    );
    let body = Bytes::from_static(br#"{"messages":[{"role":"user","content":"ready"}]}"#);

    let request = tokio::spawn(crate::bridge::model(
        State(bridge.clone()),
        headers.clone(),
        body.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), received.notified())
        .await
        .unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert!(!bridge.usage_complete.load(Ordering::Acquire));
    let next = crate::bridge::model(State(bridge.clone()), headers, body).await;
    assert_eq!(next.status(), axum::http::StatusCode::CONFLICT);
    assert_eq!(bridge.model_requests.load(Ordering::Acquire), 1);
    assert_eq!(bridge.usage.lock().await.total_tokens, 0);
    server.abort();
}

#[test]
fn reads_the_opencode_schema_one_checkpoint() -> TestResult {
    let snapshot: RuntimeStateSnapshot = serde_json::from_str(
        r#"{
        "runtime_kind":"opencode","schema_version":1,"state":{
            "model":{"provider":"openai","model":"solver","api_base":"https://example.invalid/v1"},
            "export":{"info":{"id":"source","location":{"directory":"/workspace"}},"messages":[]}
        }
    }"#,
    )?;
    checked(snapshot.validate("opencode", 1))?;
    assert_eq!(snapshot.state["model"]["model"], "solver");
    assert_eq!(snapshot.state["export"]["messages"], json!([]));
    Ok(())
}

#[test]
fn native_context_window_follows_the_model_profile() {
    for configured in [None, Some(128_000)] {
        let config = controlled_config("solver", "", "", AgentLimits::default(), configured);
        assert_eq!(
            config["providers"]["xgovernor"]["models"]["solver"]["limit"]["context"].as_u64(),
            configured.map(u64::from)
        );
    }
}

#[tokio::test]
async fn model_limits_are_optional_and_budget_still_tightens_output() -> TestResult {
    use axum::{routing::post, Json, Router};
    let (received, mut requests) = mpsc::unbounded_channel();
    let provider = Router::new().route(
        "/chat/completions",
        post(move |Json(body): Json<Value>| {
            let received = received.clone();
            async move {
                received.send(body).unwrap();
                Json(json!({"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}))
            }
        }),
    );
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", upstream.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(upstream, provider).await });
    let directory = tempfile::tempdir()?;
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None)?;
    let client = reqwest::Client::new();
    let input = json!({"max_tokens": 2048, "max_completion_tokens": 4096});
    let small_budget = 256 + serde_json::to_vec(&input)?.len() as u64 + 32;
    for (limits, budget, calls, expected) in [
        (AgentLimits::default(), None, 105, None),
        (
            AgentLimits {
                output_tokens: Some(128),
                steps: Some(1),
                ..Default::default()
            },
            None,
            1,
            Some(128),
        ),
        (
            AgentLimits {
                output_tokens: Some(128),
                ..Default::default()
            },
            Some(small_budget),
            1,
            Some(32),
        ),
    ] {
        let bridge = Bridge::with_limits(
            Some(backend.clone()),
            "test-key".into(),
            base.clone(),
            "test-password".into(),
            limits,
        );
        *bridge.turn.write().await = Some("active".into());
        *bridge.token_budget.lock().await = budget;
        let (url, proxy) = bridge.listen().await?;
        let send = || {
            client
                .post(format!("{url}/model/chat/completions"))
                .bearer_auth(&bridge.token)
                .json(&input)
                .send()
        };
        for _ in 0..calls {
            send().await?.error_for_status()?.bytes().await?;
            let request = requests.recv().await.expect("provider request");
            assert_eq!(request["max_tokens"].as_u64(), expected);
            assert!(request.get("max_completion_tokens").is_none());
        }
        if limits.steps.is_some() {
            assert!(!bridge.step_limit_exceeded());
            assert_eq!(send().await?.status(), reqwest::StatusCode::CONFLICT);
            assert!(bridge.step_limit_exceeded());
        }
        proxy.abort();
    }
    server.abort();
    Ok(())
}

#[tokio::test]
async fn tools_return_complete_output_by_default_and_mark_explicit_pages() -> TestResult {
    let directory = tempfile::tempdir()?;
    let content = "first line\n".repeat(2_200) + "last line";
    std::fs::write(directory.path().join("input"), &content)?;
    std::fs::create_dir(directory.path().join("entries"))?;
    for entry in 0..1_020 {
        std::fs::write(
            directory.path().join(format!("entries/item-{entry:04}")),
            "match-all",
        )?;
    }
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None)?;
    for limits in [
        AgentLimits::default(),
        AgentLimits {
            read_lines: Some(2_000),
            search_entries: Some(1_000),
            tool_output_bytes: Some(128 * 1024),
            ..Default::default()
        },
    ] {
        let bridge = Bridge::with_limits(
            Some(backend.clone()),
            "test-key".into(),
            "http://127.0.0.1".into(),
            "test-password".into(),
            limits,
        );
        *bridge.session.write().await = "branch".into();
        *bridge.turn.write().await = Some("active".into());
        backend.begin_turn("active").await?;
        let (url, task) = bridge.listen().await?;
        let client = reqwest::Client::new();
        let tool = |name, args| {
            client.post(format!("{url}/tool"))
            .bearer_auth(&bridge.token)
            .json(&json!({"session":"branch","turn":"active","operation":uuid::Uuid::new_v4(),"tool":name,"args":args}))
            .send()
        };
        let read: Value = tool("read", json!({"path":"input"})).await?.json().await?;
        let search: Value = tool("grep", json!({"pattern":"match-all", "path":"entries"}))
            .await?
            .json()
            .await?;
        let directory: Value = tool("read", json!({"path":"entries"}))
            .await?
            .json()
            .await?;
        let emit = r#"python3 -c 'print("x"*1100000); print("last-output")'"#;
        let command =
            if limits.read_lines.is_none() && std::env::var_os("XG_VALIDATE_LONG_TOOL").is_some() {
                format!("sleep 125; {emit}")
            } else {
                emit.to_owned()
            };
        let shell: Value = tool("shell", json!({"command":command,"timeout":0}))
            .await?
            .json()
            .await?;
        if limits.read_lines.is_none() {
            assert!(read["output"]
                .as_str()
                .unwrap()
                .ends_with("2201: last line"));
            assert!(search["output"].as_str().unwrap().contains("item-1019"));
            assert!(directory["output"].as_str().unwrap().contains("item-1019"));
            assert!(shell["output"].as_str().unwrap().ends_with("last-output\n"));
        } else {
            assert!(read["output"]
                .as_str()
                .unwrap()
                .contains("read_lines=2000; actual=2201"));
            assert!(search["output"]
                .as_str()
                .unwrap()
                .contains("search_entries=1000; actual=1020"));
            let next: Value = tool("read", json!({"path":"input", "offset":2001}))
                .await?
                .json()
                .await?;
            assert!(next["output"]
                .as_str()
                .unwrap()
                .ends_with("2201: last line"));
            assert!(shell["output"]
                .as_str()
                .unwrap()
                .contains("tool_output_bytes=131072; actual=1100040; retained=[0,131072)"));
        }
        backend.finish_turn("active").await?;
        task.abort();
    }
    Ok(())
}

#[tokio::test]
async fn consumes_long_process_lines_without_treating_length_as_a_leak() -> TestResult {
    use tokio::io::AsyncWriteExt;
    let (mut writer, reader) = tokio::io::duplex(8192);
    let (send, mut receive) = mpsc::channel(1);
    let leaked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let task = capture_output(reader, vec!["fixture-secret".into()], leaked.clone(), send);
    writer.write_all(&vec![b'x'; 96 * 1024]).await?;
    writer
        .write_all(b"\nserver listening on http://127.0.0.1:12345\n")
        .await?;
    assert_eq!(
        receive.recv().await.as_deref(),
        Some("http://127.0.0.1:12345")
    );
    assert!(!leaked.load(Ordering::Acquire));
    writer.write_all(b"fixture-").await?;
    writer.write_all(b"secret\n").await?;
    writer.shutdown().await?;
    task.await?;
    assert!(leaked.load(Ordering::Acquire));
    Ok(())
}

#[tokio::test]
async fn a_slow_model_consumer_receives_the_rest_of_the_response() -> TestResult {
    use axum::{
        body::{to_bytes, Body, Bytes},
        extract::State,
        http::HeaderMap,
        routing::post,
        Router,
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let router = Router::new().route(
        "/chat/completions",
        post(|| async {
            let final_frame = format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({
                    "padding": "y".repeat(9 * 1024 * 1024),
                    "choices": [{"finish_reason": "length"}],
                    "usage": {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5},
                })
            );
            let blocks = (0..40)
                .map(|_| format!("data: {{\"padding\":\"{}\"}}\n\n", "x".repeat(128 * 1024)))
                .chain(std::iter::once(final_frame));
            Body::from_stream(futures_util::stream::iter(
                blocks.map(Ok::<_, std::io::Error>),
            ))
        }),
    );
    let provider = tokio::spawn(async move { axum::serve(listener, router).await });
    let directory = tempfile::tempdir()?;
    let backend =
        platform_sandbox::local::local_backend(directory.path().into(), None, None, None)?;
    let bridge = Bridge::new(backend, "test-key".into(), url, "test-password".into());
    *bridge.turn.write().await = Some("active".into());
    let mut headers = HeaderMap::new();
    headers.insert("authorization", format!("Bearer {}", bridge.token).parse()?);
    let response = crate::bridge::model(
        State(bridge.clone()),
        headers,
        Bytes::from_static(br#"{"stream":true}"#),
    )
    .await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    assert!(body.ends_with(b"data: [DONE]\n\n"));
    assert!(body.len() > 40 * 128 * 1024 + 9 * 1024 * 1024);
    assert!(bridge.model_output_limited());
    assert_eq!(bridge.usage.lock().await.total_tokens, 5);
    provider.abort();
    Ok(())
}
