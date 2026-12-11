use serde_json::{json, Value};
use std::process::Command;

#[test]
fn status_rejects_the_removed_from_flag() {
    let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .args(["status", "run", "--from", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument '--from'"));
}

#[test]
fn queries_read_committed_records_during_worker_write_without_backend_assembly() {
    let root = tempfile::tempdir().unwrap();
    let runs = root.path().join("runs");
    orchestration_run_manager::RunManager::open(&runs, vec![]).unwrap();
    let db = rusqlite::Connection::open(runs.join("runs.sqlite")).unwrap();
    let record = json!({
        "request": {"start_key":"key","goal":"goal","content":"", "code_source":{"kind":"snapshot","state_id":"state"},
            "config":{"network_policy":"offline","backend":{"selection":"auto"},
                "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
                "algorithm":{"namespace":"mcts","version":"1","schema":"v1","parameters":{}}},
            "approval":{}},
        "summary":{"run_id":"run","status":"completed","summary":"done","backend":"e2b","cleanup":"complete"},
        "owner":null,"accepted_ms":0,"started_ms":null,"usage":{"tokens":0,"cost_microunits":0},"result":null
    });
    db.execute(
        "INSERT INTO runs VALUES('run','key',?1)",
        [record.to_string()],
    )
    .unwrap();
    let mut second = record;
    second["summary"]["run_id"] = json!("z-new");
    second["summary"]["source_session"] = json!({"session_id": "scope"});
    db.execute(
        "INSERT INTO runs VALUES('z-new','second',?1)",
        [second.to_string()],
    )
    .unwrap();
    let config = root.path().join("config.json");
    std::fs::write(
        &config,
        json!({"runs_dir":runs,"algorithms_dir":"missing",
        "backends":[{"kind":"e2b","driver":"unavailable"}]})
        .to_string(),
    )
    .unwrap();
    db.execute_batch("BEGIN IMMEDIATE; UPDATE runs SET start_key='uncommitted' WHERE id='run';")
        .unwrap();
    for args in [vec!["status", "run"], vec!["result", "run"], vec!["list"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .arg("--json")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            value.get("run").unwrap_or(&value["runs"][0])["status"],
            "completed"
        );
    }
    let ids = |options: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .arg("list")
            .args(options)
            .output()
            .unwrap()
    };
    let recent = ids(&["--ids"]);
    assert!(recent.status.success(), "{:?}", recent.stderr);
    assert_eq!(recent.stdout, b"z-new\nrun\n");
    assert_eq!(ids(&["--limit", "1", "--ids"]).stdout, b"z-new\n");
    assert_eq!(
        ids(&["--ids", "--source-session-id", "scope"]).stdout,
        b"z-new\n"
    );
    assert!(!ids(&["--ids", "--cursor", "run"]).status.success());
    assert!(
        !runs.join("run/state.json").exists(),
        "queries must not write projections"
    );
    db.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn algorithms_list_and_plugin_skills_use_the_same_installed_names() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config.json");
    let package = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    std::fs::write(
        &config,
        json!({"runs_dir":"runs","algorithms_dir":"algorithms",
               "package_directory":package})
        .to_string(),
    )
    .unwrap();
    let command = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .env("HOME", root.path())
            .current_dir(root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    };
    let add = |name: &str| {
        let directory = root.path().join("algorithms").join(name);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("__main__.py"), "").unwrap();
    };
    for name in ["mcts", "Uppercase", "xg-go", "-prefix", "with_underscore"] {
        add(name);
    }
    let listed = command(&["algorithms"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&listed.stdout).unwrap(),
        json!(["mcts"])
    );
    assert_eq!(
        String::from_utf8_lossy(&listed.stderr)
            .matches("Skipping algorithm")
            .count(),
        4
    );

    add("alternate");
    let listed = command(&["algorithms"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&listed.stdout).unwrap(),
        json!(["alternate", "mcts"])
    );
    let mut reference = None;
    for target in ["opencode", "xiaoo", "dsh"] {
        command(&["install", "--target", target, "--config-dir", target]);
        let skill_root = if target == "xiaoo" { ".xiaoo" } else { target };
        let skill =
            std::fs::read_to_string(root.path().join(skill_root).join("skills/xg-go/SKILL.md"))
                .unwrap();
        assert!(skill.contains("alternate, mcts") && skill.contains("蒙特卡洛树搜索"));
        assert!(!skill.contains("Uppercase"));
        assert_eq!(reference.get_or_insert_with(|| skill.clone()), &skill);
    }
}

#[test]
fn absent_database_is_an_empty_read_only_store() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    std::fs::write(
        root.join("config.json"),
        r#"{"runs_dir":"runs","algorithms_dir":"algorithms"}"#,
    )
    .unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .args(["--config", "config.json"])
            .args(args)
            .current_dir(root)
            .output()
            .unwrap()
    };
    let page = run(&["list"]);
    assert!(page.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&page.stdout).unwrap(),
        json!({"runs":[],"next_cursor":null})
    );
    for command in ["status", "result"] {
        let error = run(&[command, "missing"]);
        assert!(!error.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&error.stderr).unwrap()["message"],
            "run was not found"
        );
    }
    for limit in ["0", "1001"] {
        let error = run(&["list", "--limit", limit]);
        assert!(!error.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&error.stderr).unwrap()["message"],
            "limit must be between 1 and 1000"
        );
    }
    assert!(!root.join("runs").exists());
    std::fs::create_dir(root.join("runs")).unwrap();
    std::fs::write(root.join("runs/runs.sqlite"), "damaged").unwrap();
    assert!(!run(&["list"]).status.success());
}

#[test]
fn rejects_removed_models_configuration() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config.json");
    std::fs::write(
        &config,
        r#"{"runs_dir":"runs","algorithms_dir":"algorithms","models":{}}"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .arg("--config")
        .arg(&config)
        .arg("list")
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unknown field `models`"));
}
