use serde_json::{json, Value};
use std::{io::Write, os::unix::fs::OpenOptionsExt, path::Path, process::Command};

#[test]
fn worktree_submodule_confirmation_binds_the_command_and_records_omissions() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let repo = root.join("repo");
    let module = root.join("module");
    let git = |repo: &Path, args: &[&str]| {
        let output = Command::new("git")
            .current_dir(repo)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "protocol.file.allow=always",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    for path in [&repo, &module] {
        fs::create_dir(path).unwrap();
        git(path, &["init", "-q"]);
        fs::write(path.join("file.txt"), "fixture").unwrap();
        git(path, &["add", "file.txt"]);
        git(path, &["commit", "-qm", "base"]);
    }
    git(
        &repo,
        &[
            "submodule",
            "add",
            "-q",
            module.to_str().unwrap(),
            "vendor/module",
        ],
    );
    git(&repo, &["commit", "-qm", "register module"]);
    git(&repo, &["submodule", "deinit", "-f", "--", "vendor/module"]);
    fs::create_dir_all(root.join("algorithms/mcts")).unwrap();
    fs::write(root.join("algorithms/mcts/__main__.py"), "").unwrap();
    fs::write(root.join("opencode"), "#!/bin/sh\necho 'opencode v2.3.0'\n").unwrap();
    fs::set_permissions(root.join("opencode"), fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        root.join("config.json"),
        json!({
            "runs_dir": "runs", "algorithms_dir": "algorithms", "agent": "opencode",
            "backends": [{"kind": "worktree", "driver": "own", "worktree":{"isolation":"none"}}]
        })
        .to_string(),
    )
    .unwrap();
    let path = std::env::join_paths(
        std::iter::once(root.to_path_buf())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    use std::{
        io::{BufRead, BufReader},
        process::Stdio,
    };
    let mut mcp = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .current_dir(&repo)
        .env("PATH", path)
        .env_remove("XG_GO_MCP_URL")
        .arg("--config")
        .arg(root.join("config.json"))
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(mcp.stdout.take().unwrap()).lines();
    let mut run = |goal: &str, key: &str| -> Value {
        writeln!(
            mcp.stdin.as_mut().unwrap(),
            "{}",
            json!({
                "jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":"xg_go_command","arguments":{"command":goal,"start_key":key}}
            })
        )
        .unwrap();
        let response: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
        let result = &response["result"];
        if result["isError"] == true {
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
        } else {
            result["structuredContent"]["result"].clone()
        }
    };
    let preview = run("repair", "missing");
    assert_eq!(preview["status"], "confirmation_required");
    assert_eq!(
        preview["uninitialized_submodules"],
        json!(["vendor/module"])
    );
    let token = preview["confirm_token"].as_str().unwrap();
    assert_eq!(
        run(&format!("different goal --confirm {token}"), "missing")["code"],
        "workspace_approval_mismatch"
    );
    let confirmed = format!("repair --confirm {token}");
    let accepted = run(&confirmed, "missing");
    assert_eq!(accepted["status"], "accepted");
    assert_eq!(run(&confirmed, "missing")["run_id"], accepted["run_id"]);
    let events: String = rusqlite::Connection::open(root.join("runs/runs.sqlite"))
        .unwrap()
        .query_row(
            "SELECT event FROM events WHERE run_id=?1 ORDER BY sequence LIMIT 1",
            [accepted["run_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert!(events.contains("vendor/module"));
    git(&repo, &["submodule", "update", "--init"]);
    assert_eq!(run("repair", "initialized")["status"], "accepted");
    assert!(mcp.wait().unwrap().success());
}

#[test]
fn workspace_confirmation_expires_when_contents_change() {
    check_stale_confirmation(|root, _| {
        std::fs::write(root.join("repo/source.txt"), "changed\n").unwrap();
    });
}

fn check_stale_confirmation(change: impl FnOnce(&Path, &mut Value)) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let repository = root.join("repo");
    assert!(Command::new("git")
        .arg("init")
        .arg(&repository)
        .output()
        .unwrap()
        .status
        .success());
    std::fs::write(repository.join("source.txt"), "original\n").unwrap();
    std::fs::create_dir_all(root.join("algorithms/mcts")).unwrap();
    std::fs::write(root.join("algorithms/mcts/__main__.py"), "").unwrap();
    for (name, value) in [
        ("approval.key", &[42; 32][..]),
        ("e2b.key", b"synthetic-e2b-key"),
    ] {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(root.join(name))
            .unwrap()
            .write_all(value)
            .unwrap();
    }
    let opencode = root.join("opencode");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o700)
        .open(&opencode)
        .unwrap()
        .write_all(b"#!/bin/sh\necho 'opencode v2.3.0'\n")
        .unwrap();
    let mut config = json!({
        "runs_dir": "runs", "algorithms_dir": "algorithms", "agent":"opencode",
        "python_executable":std::env::var("XGOVERNOR_TEST_PYTHON").unwrap_or_else(|_| {
            String::from_utf8(Command::new("python3").args(["-c","import sys; print(sys.executable)"])
                .output().unwrap().stdout).unwrap().trim().to_owned()
        }),
        "workspace_approval_key_ref": format!("file:{}", root.join("approval.key").display()),
        "backends":[{"kind":"e2b","driver":"own","e2b":{
            "api_url":"https://api.example.invalid","domain":"example.invalid","envd_scheme":"https",
            "credential_ref":format!("file:{}", root.join("e2b.key").display()),"timeout_secs":30
        }}]
    });
    let request = json!({
        "start_key":"workspace", "goal":"test local source", "content":"",
        "code_source":{"kind":"local_repository","path":repository},
        "config":{
            "network_policy":"offline",
            "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false}
        }
    });
    std::fs::write(root.join("request.json"), request.to_string()).unwrap();
    let search_path = std::env::join_paths(
        std::iter::once(root.to_path_buf())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let run = |config: &Value, args: &[&str], path: &std::ffi::OsStr| {
        std::fs::write(root.join("config.json"), config.to_string()).unwrap();
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .current_dir(root)
            .env("PATH", path)
            .env_remove("XG_GO_WORKSPACE_ROOTS")
            .args([
                "--config",
                "config.json",
                "run",
                "--request",
                "request.json",
            ])
            .args(args)
            .output()
            .unwrap()
    };

    let rejected = run(&config, &["--agent", "xiaoo"], root.as_os_str());
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("xiaoO was not found on PATH"));

    let preview = run(&config, &[], &search_path);
    assert!(
        preview.status.success(),
        "{}",
        String::from_utf8_lossy(&preview.stderr)
    );
    let preview: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(preview["status"], "confirmation_required");
    let confirmation = preview["confirm_token"].as_str().unwrap();

    change(root, &mut config);
    let stale = run(
        &config,
        &["-a", "mcts", "--confirm", confirmation],
        &search_path,
    );
    assert!(!stale.status.success());
    let error: Value = serde_json::from_slice(&stale.stderr).unwrap();
    assert_eq!(error["code"], "workspace_approval_mismatch");
    let db = rusqlite::Connection::open(root.join("runs/runs.sqlite")).unwrap();
    let count: u32 = db
        .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn run_rejects_conflicting_or_uninstalled_algorithm_before_acceptance() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    std::fs::write(
        root.join("config.json"),
        r#"{"runs_dir":"runs","algorithms_dir":"algorithms"}"#,
    )
    .unwrap();
    let mut request = json!({
        "start_key":"selection", "goal":"test selection", "content":"",
        "code_source":{"kind":"local_repository","path":"."},
        "config":{
            "network_policy":"offline",
            "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
            "algorithm":{"namespace":"mcts","version":"1","schema":"v1","parameters":{}}
        }
    });
    let run = |request: &Value| {
        std::fs::write(root.join("request.json"), request.to_string()).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .current_dir(root)
            .args([
                "--config",
                "config.json",
                "run",
                "--request",
                "request.json",
                "-a",
                "missing",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        serde_json::from_slice::<Value>(&output.stderr).unwrap()
    };

    assert_eq!(
        run(&request)["message"],
        "algorithm conflicts with config.algorithm.namespace"
    );
    request["config"]
        .as_object_mut()
        .unwrap()
        .remove("algorithm");
    request["algorithm"] = json!("mcts");
    assert_eq!(run(&request)["code"], "invalid_request");
    request["algorithm"] = json!("missing");
    assert_eq!(
        run(&request)["message"],
        "algorithm \"missing\" is not installed"
    );
    let db = rusqlite::Connection::open(root.join("runs/runs.sqlite")).unwrap();
    let count: u32 = db
        .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn cli_and_stdio_normalize_the_same_start_requests() {
    use orchestration_contract::run::{ResultRequest, RunStatus};
    use orchestration_run_manager::{config::SolverAgentKind, RunManager};
    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        process::Stdio,
        time::{Duration, Instant},
    };

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let repo = root.join("repo");
    fs::create_dir(&repo).unwrap();
    for args in [
        &["init", "-q"][..],
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
            "commit",
            "--allow-empty",
            "-qm",
            "base",
        ][..],
    ] {
        assert!(Command::new("git")
            .current_dir(&repo)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    fs::create_dir_all(root.join("algorithms/mcts")).unwrap();
    fs::write(
        root.join("algorithms/mcts/__main__.py"),
        r#"
import json

def send(**fields):
    print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)

init = json.loads(input())
send(id=init["id"], result=dict(api_version="mcts.rpc.v1", plugin_version="1",
    required_host_capabilities=[], optional_host_capabilities=[]))
start = json.loads(input())
params = start["params"]
send(id=start["id"], result=dict(run_id=params["run_id"], status="accepted"))
send(method="plugin.completed", params=dict(run_id=params["run_id"], plugin_id=params["plugin_id"],
    sequence=1, result=dict(status="completed", summary="done", stop_reason="completed")))
"#,
    )
    .unwrap();
    let agent = root.join("opencode");
    fs::write(&agent, "#!/bin/sh\necho 'opencode v2.3.0'\n").unwrap();
    fs::set_permissions(agent, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        root.join("config.json"),
        json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms", "agent":"xiaoo",
            "backends":[{"kind":"worktree","driver":"own","worktree":{"isolation":"none"}}],
        })
        .to_string(),
    )
    .unwrap();
    let path = std::env::join_paths(
        std::iter::once(root.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_xg-go"));
        command
            .current_dir(&root)
            .env("PATH", &path)
            .env("HOME", &root)
            .env_remove("XG_GO_MCP_URL")
            .args(["--config", "config.json", "--json"]);
        command
    };
    let goal = "repair the fixture";
    let cli = command()
        .args([
            "run",
            "--agent",
            "opencode",
            "--detach",
            "--preset",
            "Low",
            "--repo",
            repo.to_str().unwrap(),
            "--param",
            "branching=1",
            "--",
            goal,
        ])
        .output()
        .unwrap();
    assert!(
        cli.status.success(),
        "{}",
        String::from_utf8_lossy(&cli.stderr)
    );
    let warning = String::from_utf8(cli.stderr).unwrap();
    assert!(warning.contains("worktree.isolation") && warning.contains("host files"));
    let cli: Value = serde_json::from_slice(&cli.stdout).unwrap();
    assert!(cli.get("warning").is_none());

    let mut stdio = command()
        .args(["mcp", "--agent", "opencode"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        stdio.stdin.take().unwrap(),
        "{}",
        json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"xg_go_command","arguments":{
                "start_key":"stdio-parity", "command":format!("--algorithm mcts {goal}"), "content":"",
                "code_source":{"kind":"local_repository","path":repo},
                "config":{},
                "algorithm_parameters":{"preset":"Low","branching":1}
            }}
        })
    )
    .unwrap();
    let output = stdio.wait_with_output().unwrap();
    assert!(output.status.success());
    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(response["result"]["isError"], false, "{response}");
    let mcp = &response["result"]["structuredContent"]["result"];
    assert_eq!(cli["status"], "accepted");
    assert_eq!(mcp["status"], "accepted");
    let text = response["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(mcp["warning"], warning.trim());
    assert!(text.contains(warning.trim()));

    let manager = RunManager::open_read_only(&root.join("runs")).unwrap();
    let observed = |receipt: &Value| {
        let id = receipt["run_id"].as_str().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let result = manager
                .result_run(ResultRequest { run_id: id.into() })
                .unwrap();
            if !matches!(
                result.run.status,
                RunStatus::Accepted | RunStatus::Running | RunStatus::Cancelling
            ) {
                break;
            }
            assert!(Instant::now() < deadline, "run {id} did not settle");
            std::thread::sleep(Duration::from_millis(20));
        }
        let state: Value = serde_json::from_slice(
            &fs::read(root.join("runs").join(id).join("state.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(state["worktree_isolation"], "none");
        let request = manager.request(id).unwrap();
        assert_eq!(
            manager.solver_agent(id).unwrap(),
            Some(SolverAgentKind::Opencode)
        );
        assert_eq!(request.goal, goal);
        assert_eq!(request.config.algorithm.parameters["branching"], 1);
        assert_eq!(request.config.algorithm.parameters["max_iters"], 2);
        request.config.algorithm
    };
    assert_ne!(cli["run_id"], mcp["run_id"]);
    assert_eq!(observed(&cli), observed(mcp));
}
