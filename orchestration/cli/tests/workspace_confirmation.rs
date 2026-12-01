use serde_json::{json, Value};
use std::{path::Path, process::Command};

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
    let mut config = json!({
        "runs_dir": "runs", "algorithms_dir": "unused",
        "models":{"solver":{"provider":"test","model":"test","api_base":"https://example.invalid","credential_ref":"env:MODEL"}},
        "backends":[{"kind":"e2b","driver":"own","e2b":{
            "api_url":"https://api.example.invalid","domain":"example.invalid","envd_scheme":"https",
            "credential_ref":"env:E2B_API_KEY","timeout_secs":30
        }}]
    });
    let request = json!({
        "start_key":"workspace", "goal":"test local source", "content":"",
        "code_source":{"kind":"local_repository","path":repository},
        "config":{
            "budget":{"max_tokens":1,"max_time_ms":1000},"network_policy":"offline",
            "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
            "algorithm":{"namespace":"mcts","version":"1","schema":"v1","parameters":{}}
        },
        "approval":{"budget":{"max_tokens":1,"max_time_ms":1000}}
    });
    std::fs::write(root.join("request.json"), request.to_string()).unwrap();
    let run = |config: &Value, args: &[&str]| {
        std::fs::write(root.join("config.json"), config.to_string()).unwrap();
        Command::new(env!("CARGO_BIN_EXE_mcts"))
            .current_dir(root)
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
    let stale = run(&config, &["--confirm-workspace", confirmation]);
    assert!(!stale.status.success());
    let error: Value = serde_json::from_slice(&stale.stderr).unwrap();
    assert_eq!(error["code"], "workspace_approval_mismatch");
    let db = rusqlite::Connection::open(root.join("runs/runs.sqlite")).unwrap();
    let count: u32 = db
        .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
}
