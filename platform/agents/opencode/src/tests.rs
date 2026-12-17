use super::*;
use futures_util::FutureExt;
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

#[test]
fn session_model_is_pinned_per_runtime_and_optional_for_legacy_runs() {
    let plain = OpenCodeRuntime::new("opencode");
    let payload = |runtime: &OpenCodeRuntime| runtime.session_payload("workspace".into());
    assert!(payload(&plain).get("model").is_none());
    let first = plain
        .clone()
        .with_model("one", "family/alpha", Some("high"));
    let second = plain.with_model("two", "beta", None);
    assert_eq!(
        payload(&first)["model"],
        json!({"providerID":"one","id":"family/alpha","variant":"high"})
    );
    assert_eq!(
        first.model.as_ref().unwrap().config_name(),
        "one/family/alpha#high"
    );
    assert_eq!(
        payload(&second)["model"],
        json!({"providerID":"two","id":"beta"})
    );
    assert_eq!(second.model.as_ref().unwrap().config_name(), "two/beta");
}

#[tokio::test]
async fn imports_login_or_resolved_config_key_into_private_home() -> TestResult {
    let account = tempfile::tempdir()?;
    let data_dir = xg_go_data_dir(None, Some(account.path())).unwrap();
    let executable = account.path().join("opencode");
    fake_opencode(
        &executable,
        r#"exec python3 -I -B -c '
import json, os, sys
from pathlib import Path

account = Path(sys.argv[1])
args = sys.argv[2:]
source = (account / "source").read_text()
if args == ["api", "GET", "/api/config", "--standalone"]:
    key = {
        "login": "unused-config-key",
        "file": (account / "secret").read_text(),
        "env": os.environ["PATH"],
        "missing": "",
        "search": "file-key",
        "disabled-search": "file-key",
        "missing-integration": "file-key",
        "standalone-not-ready": "file-key",
        "credential-in-stderr": "file-key",
    }[source]
    info = {
        "model": {"providerID": "test", "model": "model"},
        "providers": {"test": {"settings": {"apiKey": key}},
                      "other": {"settings": {"apiKey": "selected-key"}}},
    }
    if source == "disabled-search":
        info["websearch"] = False
    print(json.dumps([{"path": str(account / "opencode.json"), "info": info}]))
elif args == ["auth", "list", "--format", "json", "--standalone"]:
    connection = {"type": "credential", "method": "key", "id": "cred_search"}
    print(json.dumps([{"id": "tavily", "connections": [connection]}]
                     if source in ("search", "disabled-search") else []))
elif args == ["auth", "export", "other", "--standalone"]:
    print("[]")
elif args == ["auth", "export", "test", "--standalone"]:
    errors = {
        "missing-integration": "Integration not found: test",
        "standalone-not-ready": "Standalone server exited before reporting readiness",
        "credential-in-stderr": (account / "secret").read_text(),
    }
    if source in errors:
        print(errors[source], "login-key", sep="\n", file=sys.stderr)
        sys.exit(1)
    login = {"id": "cred_account", "integrationID": "test", "label": "account",
             "active": True, "value": {"type": "key", "key": "login-key"}}
    print(json.dumps([login] if source == "login" else []))
elif args == ["auth", "export", "tavily", "--standalone"]:
    print(json.dumps([{"id": "cred_search", "integrationID": "tavily", "label": "search",
                       "active": True, "value": {"type": "key", "key": "search-key"}}]))
elif args == ["auth", "import", "--standalone"]:
    (Path.home() / "imported.json").write_text(sys.stdin.read())
else:
    sys.exit(1)
' "${0%/*}" "$@"
"#,
    )?;
    std::fs::write(account.path().join("secret"), "file-key")?;
    let roles = BTreeSet::new();
    for (source, expected, expected_search) in [
        ("login", "login-key".to_owned(), None),
        ("file", "file-key".to_owned(), None),
        ("env", std::env::var("PATH")?, None),
        ("search", "file-key".to_owned(), Some("tavily")),
        ("disabled-search", "file-key".to_owned(), None),
    ] {
        std::fs::write(account.path().join("source"), source)?;
        let root = checked(private_runtime_directory(None).await)?;
        let (config, provider, search) = checked(
            import_credentials(&executable, root.path(), &data_dir, true, None, &roles).await,
        )?;
        assert_eq!(config, Some(account.path().join("opencode.json")));
        assert_eq!(provider, "test");
        let data: Value =
            serde_json::from_slice(&std::fs::read(root.path().join("home/imported.json"))?)?;
        assert_eq!(data[0]["integrationID"], "test");
        assert_eq!(data[0]["value"]["key"], expected);
        assert_eq!(search, expected_search);
        if let Some(search) = search {
            assert_eq!(data[1]["integrationID"], search);
            assert_eq!(data[1]["value"]["key"], "search-key");
        } else {
            assert_eq!(data.as_array().unwrap().len(), 1);
        }
    }
    let root = checked(private_runtime_directory(None).await)?;
    let (_, selected, _) = checked(
        import_credentials(
            &executable,
            root.path(),
            &data_dir,
            false,
            Some("other"),
            &roles,
        )
        .await,
    )?;
    assert_eq!(selected, "other");
    let imported: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("home/imported.json"))?)?;
    assert_eq!(imported.as_array().unwrap().len(), 1);
    assert_eq!(imported[0]["integrationID"], "other");
    assert_eq!(imported[0]["value"]["key"], "selected-key");
    std::fs::write(account.path().join("source"), "missing")?;
    let root = checked(private_runtime_directory(None).await)?;
    let RuntimeError::InvalidRequest { message, .. } =
        import_credentials(&executable, root.path(), &data_dir, false, None, &roles)
            .await
            .unwrap_err()
    else {
        panic!("missing credentials should fail admission");
    };
    assert!(message.contains("provider test") && message.contains("/connect"));
    assert!(!root.path().join("home/imported.json").exists());
    for (source, diagnostic) in [
        ("missing-integration", "Integration not found: test"),
        (
            "standalone-not-ready",
            "Standalone server exited before reporting readiness",
        ),
        ("credential-in-stderr", "[redacted]"),
    ] {
        std::fs::write(account.path().join("source"), source)?;
        let error = import_credentials(&executable, root.path(), &data_dir, false, None, &roles)
            .await
            .unwrap_err();
        let RuntimeError::WorkerUnavailable { message, .. } = error else {
            panic!("failed credential export must fail admission");
        };
        assert_eq!(
            message,
            format!("Cannot read OpenCode credentials for provider test: {diagnostic}")
        );
    }
    Ok(())
}

#[tokio::test]
async fn serializes_user_opencode_reads_in_the_same_xdg_data_home() -> TestResult {
    let account = tempfile::tempdir()?;
    let xdg = account.path().join("custom-data");
    let first_home = account.path().join("first-home");
    let second_home = account.path().join("second-home");
    let first_data = xg_go_data_dir(Some(&xdg), Some(&first_home)).unwrap();
    let second_data = xg_go_data_dir(Some(&xdg), Some(&second_home)).unwrap();
    assert_eq!(first_data, xdg.join("xg-go"));
    assert_eq!(second_data, first_data);
    let executable = account.path().join("opencode");
    fake_opencode(
        &executable,
        r#"
case "$*" in
    'auth import --standalone')
        cat >/dev/null
        exit
        ;;
esac
account="${0%/*}"
python3 -IB - "$account/custom-data/xg-go/opencode/auth.lock" <<'PY'
import fcntl
import sys

with open(sys.argv[1], "rb") as lock:
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(0)
sys.exit("OpenCode state is unlocked")
PY
mkdir "$account/reading"
trap 'rmdir "$account/reading"' EXIT
sleep 0.1
case "$*" in
    'api GET /api/config --standalone')
        printf '%s\n' '[{"path":"global.jsonc","info":{"model":{"providerID":"test"},"providers":{"test":{"settings":{"apiKey":"test-key"}}}}}]'
        ;;
    'auth export test --standalone') printf '[]\n' ;;
    *) exit 1 ;;
esac
"#,
    )?;
    let first = checked(private_runtime_directory(None).await)?;
    let second = checked(private_runtime_directory(None).await)?;
    let roles = BTreeSet::new();
    let (first, second) = tokio::join!(
        import_credentials(&executable, first.path(), &first_data, false, None, &roles),
        import_credentials(
            &executable,
            second.path(),
            &second_data,
            false,
            None,
            &roles
        ),
    );
    checked(first)?;
    checked(second)?;
    Ok(())
}

#[test]
fn reports_interaction_type_and_safe_tool_or_permission_name() {
    for (event, expected) in [
        (
            json!({"type":"permission.asked","data":{"action":"external_directory","resources":["private/path"]}}),
            "OpenCode asked for permission: external_directory (permission.asked)",
        ),
        (
            json!({"type":"form.created","data":{"form":{"metadata":{"kind":"websearch.provider"},"fields":["private value"]}}}),
            "OpenCode opened a form: websearch.provider (form.created)",
        ),
        (
            json!({"type":"question.asked","data":{"questions":["private question"]}}),
            "OpenCode asked a question: question (question.asked)",
        ),
    ] {
        let Some(RuntimeError::WorkerUnavailable { message, .. }) = interaction_error(&event)
        else {
            panic!("interaction must fail the turn");
        };
        assert_eq!(message, expected);
    }
    assert!(interaction_error(&json!({"type":"session.tool.called"})).is_none());
}

#[test]
fn webfetch_stays_available_when_websearch_has_no_connection() {
    let config = controlled_config(
        "model",
        "opencode.provider.model",
        "bridge.js",
        &["webfetch"],
        None,
    );
    assert!(config["plugins"]
        .as_array()
        .unwrap()
        .contains(&json!("opencode.tool.webfetch")));
    assert!(config["plugins"]
        .as_array()
        .unwrap()
        .contains(&json!("-opencode.tool.websearch")));
    let connected = controlled_config(
        "model",
        "opencode.provider.model",
        "bridge.js",
        WEB_TOOLS,
        Some("tavily"),
    );
    assert_eq!(connected["websearch"]["provider"], "tavily");
    assert!(connected["plugins"]
        .as_array()
        .unwrap()
        .contains(&json!("opencode.tool.websearch")));
}

#[test]
fn turn_usage_counts_all_native_tokens_for_new_assistant_messages() {
    let history = json!({"id":"history","type":"assistant","tokens":{"input":100}});
    let after = [
        history.clone(),
        json!({"id":"tool","type":"assistant","tokens":{
            "input":10,"output":2,"reasoning":3,"cache":{"read":20,"write":4}
        }}),
        json!({"id":"reply","type":"assistant","tokens":{
            "input":5,"output":6,"reasoning":0,"cache":{"read":40,"write":0}
        }}),
    ];
    assert_eq!(
        turn_usage(&[history], &after),
        (
            RuntimeUsage {
                input_tokens: 15,
                output_tokens: 8,
                total_tokens: 90
            },
            true
        ),
    );
}

#[test]
fn turn_trace_uses_only_new_assistant_parts_and_native_tool_times() {
    let history =
        json!({"id":"old","type":"assistant","content":[{"type":"text","text":"history"}]});
    let after = [
        history.clone(),
        json!({"id":"prompt","type":"user","content":[{"type":"text","text":"question"}]}),
        json!({"id":"new","type":"assistant","content":[
            {"type":"tool","name":"read","time":{"created":90,"ran":100,"completed":108},
             "state":{"status":"completed","input":{"path":"README.md"},
                      "content":[{"type":"text","text":"file excerpt"}]}},
            {"type":"text","text":"Done"}
        ]}),
    ];
    let trace = turn_trace(&[history], &after, &[]);
    assert_eq!(trace.coverage, RuntimeTraceCoverage::Partial);
    assert_eq!(trace.steps.len(), 2);
    let tool = &trace.steps[0];
    assert_eq!(tool.seq, 1);
    assert_eq!(tool.tool.as_deref(), Some("read"));
    assert_eq!(
        tool.args_excerpt.as_deref(),
        Some(r#"{"path":"README.md"}"#)
    );
    assert_eq!(tool.output_excerpt.as_deref(), Some("file excerpt"));
    assert_eq!(
        (tool.at, tool.duration_ms, tool.timing_source),
        (Some(100), Some(8), Some(RuntimeStepTiming::Agent))
    );
    assert_eq!(trace.steps[1].text_excerpt.as_deref(), Some("Done"));
    assert!(trace.steps[1].at.is_none());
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
        model: None,
        binding: Default::default(),
        ext: Default::default(),
    }
}

#[tokio::test]
#[ignore = "requires OpenCode 2.2.6+, E2B and the configured real model"]
async fn e2b_tools_credentials_and_parallel_restore() -> TestResult {
    let provider = E2bProvider::new();
    let owner = format!("opencode-test-{}", uuid::Uuid::new_v4());
    let source=provider.create(ProviderCreateRequest { backend_id:BackendId("e2b".into()), owner_ref:owner.clone(),reason:ProviderLifecycleReason::Acquire, resource_limits:Default::default(),provider_options:json!({"timeout_secs":600,"allow_internet_access":false,"metadata":{"probe_owner":owner}}),correlation:Value::Null }).await?;
    println!("created {}", source.instance_id.0);
    let runtime = OpenCodeRuntime::new(std::env::var("OPENCODE_EXECUTABLE").unwrap());
    let mut instances = vec![source.clone()];
    let mut checkpoint = None;
    let context = |operation_backend| RuntimeExecutionContext {
        operation_backend,
        network_policy: AgentNetworkPolicy::Offline,
    };
    let result=std::panic::AssertUnwindSafe(async {
        let backend=provider.attach(&source).await?;
        checked(runtime.start(request("source", None), context(backend.clone())).await)?;
        println!("controlled runtime ready: {MIN_OPENCODE_VERSION}");
        let s=checked(runtime.session("source").await)?;
        // This marker exists only in the adapter's host directory.
        let marker=s.root.path().join("host-only.txt");
        tokio::fs::write(&marker,"host-private-marker").await?;
        let text=format!("Use each of these six tools exactly once in this order: write path probe.txt content before; read path probe.txt; edit path probe.txt oldString before newString after; glob pattern probe.txt; grep pattern after path .; shell command `printf sandbox-ok; test ! -e {}; test -z \"$E2B_API_KEY$XG_OPERATION_TOKEN$OPENCODE_PASSWORD\"` . No other tools. Then reply routing-done.",marker.display());
        let mut rx=checked(runtime.submit_turn(RuntimeTurnRequest {runtime_id:"source".into(),turn_id:"source-turn".into(),text,entry:Default::default(),model:None,binding:Default::default(),reasoning_effort:None,ext:Default::default()}).await)?;
        let mut seen=BTreeSet::new();let mut log=String::new();let mut complete=false;
        while let Some(event)=rx.recv().await {
            log.push_str(&serde_json::to_string(&event)?);
            match event {
                RuntimeEvent::ToolActivity{name,status:platform_contracts_agent::RuntimeToolActivityStatus::Succeeded,..}=>{seen.insert(name);},
                RuntimeEvent::Completed{outcome:RuntimeTurnOutcome::Complete,usage,..}=>{assert!(usage.total_tokens>0);complete=true;},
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
        for secret in [std::env::var("E2B_API_KEY")?,s.bridge.token.clone(),s.api.password.clone()] {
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
        let (ra, rb) = tokio::join!(
            runtime.start(request("a", Some(state.clone())), context(a)),
            runtime.start(request("b", Some(state.clone())), context(b)),
        );
        checked(ra)?;
        checked(rb)?;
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
        "control-password".into(),
        AgentLimits::default(),
        &[],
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

#[tokio::test]
#[ignore = "requires OpenCode 2.2.6+ and a configured login"]
async fn online_exposes_native_web_tools() -> TestResult {
    check_web_tools(AgentNetworkPolicy::AllowInternet).await
}

#[tokio::test]
#[ignore = "requires OpenCode 2.2.6+ and a configured login"]
async fn offline_hides_native_web_tools() -> TestResult {
    check_web_tools(AgentNetworkPolicy::Offline).await
}

async fn check_web_tools(policy: AgentNetworkPolicy) -> TestResult {
    let (runtime, session, _dir) = controlled_session(policy).await?;
    let allow_web = policy == AgentNetworkPolicy::AllowInternet;
    let result = async {
        let inventory = checked(session.api.get("/api/plugin").await)?;
        for tool in ["websearch", "webfetch"] {
            let id = format!("opencode.tool.{tool}");
            assert_eq!(
                inventory["data"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| { entry["id"] == id && entry["state"]["status"] == "active" }),
                if tool == "webfetch" {
                    allow_web
                } else {
                    session.bridge.web_tools.contains(&tool)
                },
                "{tool} activation",
            );
        }
        assert!(session.bridge.ready.load(Ordering::Acquire));
        Ok(())
    }
    .await;
    checked(runtime.stop("boundary").await)?;
    result
}

async fn controlled_session(policy: AgentNetworkPolicy) -> TestResultSession {
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    let runtime = OpenCodeRuntime::new(std::env::var("OPENCODE_EXECUTABLE")?);
    checked(
        runtime
            .start(
                request("boundary", None),
                RuntimeExecutionContext {
                    operation_backend: backend,
                    network_policy: policy,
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
#[ignore = "requires OpenCode 2.2.6+ and the configured real model"]
async fn controlled_active_plugins() -> TestResult {
    let (runtime, s, _dir) = controlled_session(AgentNetworkPolicy::Offline).await?;
    let inventory = checked(s.api.get("/api/plugin").await)?;
    assert!(checked(plugins_ready(&inventory, &s.provider_plugin, &[]))?);
    println!("active plugin inventory: {inventory}");
    let mut unexpected = inventory.clone();
    unexpected["data"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"opencode.browser","state":{"status":"active"}}));
    assert!(plugins_ready(&unexpected, &s.provider_plugin, &[]).is_err());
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
    checked(runtime.stop("boundary").await)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires OpenCode 2.2.6+"]
async fn controlled_pty_is_unreachable_and_paths_are_private() -> TestResult {
    let (runtime, s, _dir) = controlled_session(AgentNetworkPolicy::Offline).await?;
    let info = checked(s.api.get("/api/info").await)?;
    checked(s.validate_info(&info).await)?;
    assert!(checked(plugins_ready(
        &checked(s.api.get("/api/plugin").await)?,
        &s.provider_plugin,
        &[],
    ))?);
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
async fn turn_timeout_reports_deadline_failure() -> TestResult {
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
    let bridge = Bridge::new(backend, "control".into(), AgentLimits::default(), &[]);
    *bridge.session.write().await = "native".into();
    let mut command = private_opencode_command(Path::new("sleep"), root.path());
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
        provider_plugin: "opencode.provider.fixture".into(),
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
    complete_turn_with_partial_usage(false).await
}

#[tokio::test]
async fn observed_opencode_outcome_survives_sandbox_cleanup_failure() -> TestResult {
    complete_turn_with_partial_usage(true).await
}

async fn complete_turn_with_partial_usage(fail_cleanup: bool) -> TestResult {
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
    let bridge = Bridge::new(backend, "control".into(), AgentLimits::default(), &[]);
    *bridge.session.write().await = "native".into();
    let export_started = Arc::new(tokio::sync::Notify::new());
    let app = Router::new()
        .route("/api/event", get(|| async {
            concat!("data: ", r#"{"type":"session.execution.succeeded","data":{"sessionID":"native"}}"#, "\n\n")
        }))
        .route("/api/session/native/prompt", post(|| async { axum::Json(json!({})) }))
        .route("/api/experimental/session/native/export", get({
            let export_started = export_started.clone();
            let exports = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            move || {
                let export_started = export_started.clone();
                let index = exports.fetch_add(1, Ordering::Relaxed);
                async move {
                    let mut messages = vec![json!({
                        "type":"assistant", "id":"imported", "tokens":{"input":100,"output":200}
                    })];
                    if index == 1 {
                        messages.extend([
                            json!({"type":"assistant","id":"current","tokens":{"input":4,"output":2,"reasoning":3}}),
                            json!({"type":"assistant","id":"incomplete"}),
                        ]);
                    }
                    if index > 1 {
                        export_started.notify_one();
                        std::future::pending::<()>().await;
                    }
                    axum::Json(json!({"data":{"messages":messages}}))
                }
            }
        }));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let mut command = private_opencode_command(Path::new("sleep"), root.path());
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
        provider_plugin: "opencode.provider.fixture".into(),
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
            json!(RuntimeTurnOutcome::Complete)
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
            outcome: RuntimeTurnOutcome::Complete,
            usage: RuntimeUsage {
                input_tokens: 4,
                output_tokens: 2,
                total_tokens: 9
            },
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
#[ignore = "requires OpenCode 2.2.6+ and the configured real model; runs for three minutes"]
async fn turn_timeout_keeps_candidate_state_and_usage() -> TestResult {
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
                    network_policy: AgentNetworkPolicy::Offline,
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
        println!("elapsed={:?} candidate_exists={} terminal={terminal:?}", started.elapsed(), dir.path().join("candidate.txt").exists());
        assert!(started.elapsed() >= Duration::from_secs(180));
        assert!(started.elapsed() < Duration::from_secs(310));
        match terminal {
            RuntimeEvent::Failed { error, usage, .. } => {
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
#[ignore = "requires OpenCode 2.2.6+ and the configured real model"]
async fn restored_session_waits_for_plugin_activation_before_turn() -> TestResult {
    let (runtime, source, _dir) = controlled_session(AgentNetworkPolicy::Offline).await?;
    let snapshot = checked(runtime.export_state("boundary").await)?;
    checked(runtime.stop("boundary").await)?;
    let dir = tempfile::tempdir()?;
    let backend = platform_sandbox::local::local_backend(dir.path().into(), None, None, None)?;
    // Hold setup after its handshake to expose the inventory publication race deterministically.
    let delayed = PLUGIN.replace("await call(\"/ready\", { tools: (await ctx.tool.list()).map((tool) => tool.id) });", "await call(\"/ready\", { tools: (await ctx.tool.list()).map((tool) => tool.id) }); await new Promise(resolve => setTimeout(resolve, 500));");
    assert_ne!(delayed, PLUGIN);
    let request = request("restored", Some(snapshot));
    let snapshot =
        verify_snapshot(request.state.as_ref().unwrap()).map_err(|e| format!("{e:?}"))?;
    let prepared = checked(OpenCodeStart::prepare(
        &request,
        Some(snapshot),
        AgentLimits::default(),
    ))?;
    let restored = checked(
        runtime
            .launch_prepared(prepared, backend, &delayed, AgentNetworkPolicy::Offline)
            .await,
    )?;
    assert_ne!(source.api.url, restored.api.url);
    assert!(checked(plugins_ready(
        &checked(restored.api.get("/api/plugin").await)?,
        &restored.provider_plugin,
        &[],
    ))?);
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
                RuntimeEvent::Completed { outcome: RuntimeTurnOutcome::Complete, usage, .. } => { assert!(usage.total_tokens > 0); println!("restored usage={usage:?}"); completed = true; },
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

#[test]
fn reads_the_opencode_checkpoint_without_deployment_model() -> TestResult {
    let snapshot: RuntimeStateSnapshot = serde_json::from_str(
        r#"{
        "runtime_kind":"opencode","schema_version":2,"state":{
            "opencode_version":"2.3.0",
            "export":{"info":{"id":"source","location":{"directory":"/workspace"}},"messages":[]}
        }
    }"#,
    )?;
    checked(verify_snapshot(&snapshot))?;
    assert_eq!(snapshot.state["export"]["messages"], json!([]));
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
        let bridge = Bridge::new(backend.clone(), "test-password".into(), limits, &[]);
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
