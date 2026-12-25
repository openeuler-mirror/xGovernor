use async_trait::async_trait;
use platform_agent_acp::{schema::*, Client, Limits, Operation, Operations, Permissions};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Host {
    reject: Option<ToolKind>,
    kinds: Mutex<Vec<ToolKind>>,
    files: Mutex<Vec<&'static str>>,
    terminals: Mutex<Vec<Value>>,
    writes: Option<Arc<tokio::sync::Barrier>>,
    fail_first_wait: bool,
    lifecycle: Mutex<Vec<&'static str>>,
}

#[async_trait]
impl Permissions for Host {
    async fn decide(
        &self,
        request: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse, Error> {
        let kind = request
            .tool_call
            .fields
            .kind
            .expect("permission has a kind");
        self.kinds.lock().unwrap().push(kind);
        let choice = if self.reject == Some(kind) {
            PermissionOptionKind::RejectOnce
        } else {
            PermissionOptionKind::AllowOnce
        };
        let option = request
            .options
            .into_iter()
            .find(|option| option.kind == choice)
            .unwrap();
        Ok(RequestPermissionResponse::new(
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option.option_id)),
        ))
    }
}

#[async_trait]
impl Operations for Host {
    async fn operate(&self, operation: Operation) -> Result<Value, Error> {
        Ok(match operation {
            Operation::ReadFile(r) => {
                self.files.lock().unwrap().push("read");
                let text = std::fs::read_to_string(r.path).unwrap();
                let content = text
                    .split_inclusive('\n')
                    .skip(r.line.unwrap_or(1) as usize - 1)
                    .take(r.limit.map_or(usize::MAX, |limit| limit as usize))
                    .collect::<String>();
                json!({"content":content})
            }
            Operation::WriteFile(r) => {
                if let Some(writes) = &self.writes {
                    writes.wait().await;
                }
                self.files.lock().unwrap().push("write");
                std::fs::write(r.path, r.content).unwrap();
                json!({})
            }
            Operation::CreateTerminal(r) => {
                let out = Command::new(r.command)
                    .args(r.args)
                    .current_dir(r.cwd.unwrap())
                    .output()
                    .await
                    .unwrap();
                let mut terminals = self.terminals.lock().unwrap();
                let id = terminals.len().to_string();
                terminals.push(json!({
                    "exitCode":out.status.code(),
                    "output":String::from_utf8_lossy(&[out.stdout, out.stderr].concat()),
                    "truncated":false
                }));
                json!({"terminalId":id})
            }
            Operation::WaitForExit(r) => {
                let mut lifecycle = self.lifecycle.lock().unwrap();
                lifecycle.push("wait");
                if self.fail_first_wait && lifecycle.len() == 1 {
                    return Err(Error::internal_error());
                }
                json!({"exitCode": self.terminals.lock().unwrap()[index(&r.terminal_id)]["exitCode"]})
            }
            Operation::TerminalOutput(r) => {
                self.terminals.lock().unwrap()[index(&r.terminal_id)].clone()
            }
            Operation::KillTerminal(_) => {
                self.lifecycle.lock().unwrap().push("kill");
                json!({})
            }
            Operation::ReleaseTerminal(_) => {
                self.lifecycle.lock().unwrap().push("release");
                json!({})
            }
        })
    }
}

fn index(id: &TerminalId) -> usize {
    id.0.parse().unwrap()
}

struct Fixture {
    root: TempDir,
    _model: Child,
    source: PathBuf,
}

impl Fixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("alpha.txt"), "source marker\n").unwrap();
        let mut model = Command::new("python3")
            .args(["-c", include_str!("model.py")])
            .arg(root.path())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let port = BufReader::new(model.stdout.take().unwrap())
            .lines()
            .next_line()
            .await
            .unwrap()
            .unwrap();
        let config = json!({
            "update":"disable", "model":"fixture/fixture-model",
            "providers": {"fixture":{
                "name":"Fixture", "package":"aisdk:@ai-sdk/openai-compatible",
                "settings":{"apiKey":"fixture-key", "baseURL":format!("http://127.0.0.1:{port}/v1")},
                "models":{"fixture-model":{
                    "name":"Fixture Model",
                    "capabilities":{"tools":true, "input":["text"], "output":["text"]},
                    "cost":{"input":0,"output":0}, "limit":{"context":100000,"output":10000}
                }}
            }}
        });
        std::fs::write(root.path().join("opencode.json"), config.to_string()).unwrap();
        Self {
            root,
            _model: model,
            source,
        }
    }

    fn command(&self, store: &str, cwd: &Path) -> Command {
        let root = self.root.path();
        let tmp = root.join(format!("tmp-{store}"));
        std::fs::create_dir_all(&tmp).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_xg-opencode-acp"));
        command
            .current_dir(cwd)
            .env("TMPDIR", tmp)
            .env("HOME", root)
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join(store))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("OPENCODE_CONFIG", root.join("opencode.json"))
            .env("OPENCODE_FLAGS", "-all");
        command
    }

    async fn client(&self, store: &str, cwd: &Path, host: Arc<Host>) -> Client {
        Self::connect(&mut self.command(store, cwd), host).await
    }

    async fn connect(command: &mut Command, host: Arc<Host>) -> Client {
        let mut client = Client::spawn(
            command,
            Limits {
                request_timeout: Some(Duration::from_secs(45)),
                ..Limits::default()
            },
            &["fixture-key"],
            host.clone(),
            host,
        )
        .unwrap();
        client
            .initialize(
                ClientCapabilities::new()
                    .fs(FileSystemCapabilities::new()
                        .read_text_file(true)
                        .write_text_file(true))
                    .terminal(true),
            )
            .await
            .unwrap();
        client
    }
}

async fn new_session(client: &mut Client, cwd: &Path) -> SessionId {
    client
        .new_session(NewSessionRequest::new(cwd))
        .await
        .unwrap()
        .session_id
}

async fn prompt(client: &mut Client, session: &SessionId, text: &str) -> (StopReason, String) {
    let mut output = String::new();
    let result = client
        .prompt(
            PromptRequest::new(session.clone(), vec![text.into()]),
            &CancellationToken::new(),
            |notice| {
                if let SessionUpdate::AgentMessageChunk(chunk) = notice.update {
                    if let ContentBlock::Text(text) = chunk.content {
                        output.push_str(&text.text);
                    }
                }
            },
        )
        .await
        .unwrap();
    (result.stop_reason, output)
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn delegates_workspace_tools_after_classified_permissions() {
    let fixture = Fixture::new().await;
    let host = Arc::new(Host::default());
    let mut client = fixture.client("data", &fixture.source, host.clone()).await;
    let session = new_session(&mut client, &fixture.source).await;
    let (reason, output) = prompt(&mut client, &session, "bridge").await;
    assert_eq!(reason, StopReason::EndTurn);
    assert!(output.contains("fixture-ok"), "{output}");
    assert_eq!(
        *host.kinds.lock().unwrap(),
        [
            ToolKind::Read,
            ToolKind::Edit,
            ToolKind::Edit,
            ToolKind::Search,
            ToolKind::Search,
            ToolKind::Execute,
        ]
    );
    assert_eq!(
        *host.files.lock().unwrap(),
        ["read", "write", "read", "write"]
    );
    assert!(host
        .terminals
        .lock()
        .unwrap()
        .iter()
        .any(|t| t["output"] == "bridge-shell"));
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn write_only_session_creates_and_replaces_non_utf8_files() {
    let fixture = Fixture::new().await;
    let existing = fixture.source.join("alpha.txt");
    std::fs::write(&existing, [0xff, 0xfe, 0x00]).unwrap();
    let host = Arc::new(Host {
        reject: Some(ToolKind::Read),
        ..Host::default()
    });
    let mut client = fixture.client("data", &fixture.source, host.clone()).await;
    let session = new_session(&mut client, &fixture.source).await;
    let (_, output) = prompt(&mut client, &session, "write only").await;
    assert!(output.contains("fixture-ok"), "{output}");
    assert_eq!(
        *host.kinds.lock().unwrap(),
        [ToolKind::Edit, ToolKind::Edit]
    );
    assert_eq!(*host.files.lock().unwrap(), ["write", "write"]);
    assert_eq!(
        std::fs::read(fixture.source.join("created.txt")).unwrap(),
        b"created"
    );
    assert_eq!(std::fs::read(existing).unwrap(), b"replaced");
}

async fn git(cwd: &Path, args: &[&str]) {
    let output = Command::new("git")
        .current_dir(cwd)
        .args(args)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn standalone_imports_resume_in_independent_worktrees() {
    let fixture = Fixture::new().await;
    git(&fixture.source, &["init", "-q"]).await;
    git(&fixture.source, &["add", "alpha.txt"]).await;
    git(
        &fixture.source,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "fixture",
        ],
    )
    .await;
    let host = Arc::new(Host {
        reject: Some(ToolKind::Edit),
        ..Host::default()
    });
    let mut client = fixture
        .client("source-data", &fixture.source, host.clone())
        .await;
    let session = new_session(&mut client, &fixture.source).await;
    assert_eq!(
        prompt(&mut client, &session, "reject write").await.0,
        StopReason::Cancelled
    );
    assert_eq!(*host.files.lock().unwrap(), ["read"]);
    assert_eq!(
        std::fs::read_to_string(fixture.source.join("alpha.txt")).unwrap(),
        "source marker\n"
    );
    let exported = fixture
        .command("source-data", &fixture.source)
        .args(["export", session.0.as_ref()])
        .output()
        .await
        .unwrap();
    assert!(
        exported.status.success(),
        "{}",
        String::from_utf8_lossy(&exported.stderr)
    );
    let transcript = fixture.root.path().join("session.json");
    std::fs::write(&transcript, exported.stdout).unwrap();
    let writes = Arc::new(tokio::sync::Barrier::new(2));
    let resume = async |name: &str| {
        let cwd = fixture.root.path().join(name);
        git(
            &fixture.source,
            &["worktree", "add", "--detach", cwd.to_str().unwrap()],
        )
        .await;
        let imported = fixture
            .command(name, &cwd)
            .arg("import")
            .arg(&transcript)
            .arg(&cwd)
            .output()
            .await
            .unwrap();
        assert!(
            imported.status.success(),
            "{}",
            String::from_utf8_lossy(&imported.stderr)
        );
        let id = String::from_utf8(imported.stdout).unwrap();
        let imported_session = SessionId::new(id.trim().to_owned());
        std::fs::write(cwd.join("alpha.txt"), "\u{feff}source marker\n").unwrap();
        let host = Arc::new(Host {
            writes: Some(writes.clone()),
            ..Host::default()
        });
        let mut branch = fixture.client(name, &cwd, host).await;
        branch
            .load_session(
                LoadSessionRequest::new(imported_session.clone(), &cwd),
                |_| {},
            )
            .await
            .unwrap();
        let (reason, output) =
            prompt(&mut branch, &imported_session, &format!("branch {name}")).await;
        assert_eq!(reason, StopReason::EndTurn);
        assert!(output.contains("fixture-ok"), "{output}");
    };
    tokio::join!(resume("A"), resume("B"));
    for (directory, expected) in [
        ("source", "source marker\n"),
        ("A", "\u{feff}A"),
        ("B", "\u{feff}B"),
    ] {
        assert_eq!(
            std::fs::read_to_string(fixture.root.path().join(directory).join("alpha.txt")).unwrap(),
            expected
        );
    }
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn remote_sessions_keep_the_same_prefix_across_private_directories() {
    let fixture = Fixture::new().await;
    for store in ["first", "second"] {
        let local = fixture.root.path().join(format!("private-{store}"));
        std::fs::create_dir(&local).unwrap();
        let mut command = fixture.command(store, &local);
        command.env("XG_OPENCODE_REMOTE_ROOT", &fixture.source);
        let host = Arc::new(Host::default());
        let mut client = Fixture::connect(&mut command, host.clone()).await;
        let session = new_session(&mut client, &fixture.source).await;
        let (reason, output) = prompt(&mut client, &session, "remote").await;
        assert_eq!(reason, StopReason::EndTurn);
        assert!(output.contains("fixture-ok"), "{output}");
        assert_eq!(*host.files.lock().unwrap(), ["read"]);
    }
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn parallel_edits_preserve_crlf_and_reject_conflicts() {
    let fixture = Fixture::new().await;
    let path = fixture.source.join("alpha.txt");
    std::fs::write(&path, "start\r\none\r\ntwo\r\nthree\r\nfour\r\n").unwrap();
    let host = Arc::new(Host::default());
    let mut client = fixture.client("data", &fixture.source, host.clone()).await;
    let session = new_session(&mut client, &fixture.source).await;
    let (_, output) = prompt(&mut client, &session, "parallel edits").await;
    assert!(output.contains("fixture-ok"), "{output}");
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "start\r\nONE\r\nTWO\r\nTHREE\r\nextra\r\nFOUR\r\n"
    );
    let (_, output) = prompt(&mut client, &session, "conflict").await;
    assert!(output.contains("fixture-ok"), "{output}");
    assert_eq!(
        *host.files.lock().unwrap(),
        ["read", "write", "read", "write", "read", "write", "read", "write", "read"]
    );
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn directory_and_search_pages_respect_entry_limits() {
    let fixture = Fixture::new().await;
    std::fs::write(fixture.source.join("alpha.txt"), "match-one\nmatch-two\n").unwrap();
    std::fs::write(fixture.source.join("beta.txt"), "").unwrap();
    let mut command = fixture.command("data", &fixture.source);
    command.env("XGOVERNOR_AGENT_SEARCH_ENTRIES", "1");
    let mut client = Fixture::connect(&mut command, Arc::new(Host::default())).await;
    let session = new_session(&mut client, &fixture.source).await;
    let (_, output) = prompt(&mut client, &session, "limited").await;
    assert!(output.contains("fixture-ok"), "{output}");
}

#[tokio::test]
#[ignore = "requires a local OpenCode executable and Python 3"]
async fn failed_terminal_wait_stops_confirms_and_releases() {
    let fixture = Fixture::new().await;
    let host = Arc::new(Host {
        fail_first_wait: true,
        ..Host::default()
    });
    let mut client = fixture.client("data", &fixture.source, host.clone()).await;
    let session = new_session(&mut client, &fixture.source).await;
    let (_, output) = prompt(&mut client, &session, "failed wait").await;
    assert!(output.contains("fixture-ok"), "{output}");
    assert_eq!(
        *host.lifecycle.lock().unwrap(),
        ["wait", "kill", "wait", "release"]
    );
}

#[test]
#[ignore = "requires Node.js 22 or later"]
fn plugin_orders_requests_across_abort_and_disconnect() {
    let root = tempfile::tempdir().unwrap();
    let status = std::process::Command::new("node")
        .arg("tests/bridge.mjs")
        .env("XG_OPENCODE_ACP_SOCKET", root.path().join("bridge.sock"))
        .status()
        .unwrap();
    assert!(status.success());
}
