use serde_json::{json, Value};
use std::{io::Write, os::unix::fs::OpenOptionsExt, path::Path, process::Command};

#[test]
fn workspace_confirmation_expires_when_contents_change() {
    check_stale_confirmation(|root, _| {
        std::fs::write(root.join("repo/source.txt"), "changed\n").unwrap();
    });
}

#[test]
fn workspace_confirmation_expires_when_backend_changes() {
    check_stale_confirmation(|_, config| {
        config["backends"][0]["e2b"]["domain"] = json!("other.invalid");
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
        "runs_dir": "runs", "algorithms_dir": "algorithms",
        "workspace_approval_key_ref": format!("file:{}", root.join("approval.key").display()),
        "models":{"solver":{"provider":"test","model":"test","api_base":"https://example.invalid","credential_ref":"env:MODEL"}},
        "backends":[{"kind":"e2b","driver":"own","e2b":{
            "api_url":"https://api.example.invalid","domain":"example.invalid","envd_scheme":"https",
            "credential_ref":format!("file:{}", root.join("e2b.key").display()),"timeout_secs":30,"opencode_executable":opencode
        }}]
    });
    let request = json!({
        "start_key":"workspace", "goal":"test local source", "content":"",
        "code_source":{"kind":"local_repository","path":repository},
        "config":{
            "budget":{"max_tokens":1,"max_time_ms":1000},"network_policy":"offline",
            "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false}
        },
        "approval":{"budget":{"max_tokens":1,"max_time_ms":1000}}
    });
    std::fs::write(root.join("request.json"), request.to_string()).unwrap();
    let run = |config: &Value, args: &[&str]| {
        std::fs::write(root.join("config.json"), config.to_string()).unwrap();
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .current_dir(root)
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

    let mut missing = config.clone();
    missing["backends"][0]["e2b"]["opencode_executable"] = json!(root.join("missing-opencode"));
    let rejected = run(&missing, &[]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("command -v opencode"));

    let preview = run(&config, &[]);
    assert!(
        preview.status.success(),
        "{}",
        String::from_utf8_lossy(&preview.stderr)
    );
    let preview: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(preview["status"], "workspace_confirmation_required");
    let confirmation = preview["workspace_approval"]["manifest_ref"]
        .as_str()
        .unwrap();

    change(root, &mut config);
    let stale = run(
        &config,
        &["-a", "mcts", "--confirm-workspace", confirmation],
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
        r#"{"runs_dir":"runs","algorithms_dir":"algorithms","models":{}}"#,
    )
    .unwrap();
    let mut request = json!({
        "start_key":"selection", "goal":"test selection", "content":"",
        "code_source":{"kind":"snapshot","state_id":"test"},
        "config":{
            "budget":{"max_tokens":1,"max_time_ms":1000},"network_policy":"offline",
            "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
            "algorithm":{"namespace":"mcts","version":"1","schema":"v1","parameters":{}}
        },
        "approval":{"budget":{"max_tokens":1,"max_time_ms":1000}}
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
