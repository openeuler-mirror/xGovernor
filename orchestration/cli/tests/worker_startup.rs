use std::{fs, os::unix::fs::PermissionsExt, process::Command};

use serde_json::{json, Value};

#[test]
fn run_rejects_an_empty_model_credential_before_acceptance() -> orchestration_run_manager::Result<()>
{
    let root = tempfile::tempdir()?;
    let alg = root.path().join("algorithms/mcts");
    fs::create_dir_all(&alg)?;
    fs::write(
        alg.join("__main__.py"),
        "raise AssertionError('algorithm launched')",
    )?;
    let credential = root.path().join("solver.key");
    fs::write(&credential, "")?;
    fs::set_permissions(&credential, fs::Permissions::from_mode(0o600))?;
    let opencode = root.path().join("opencode");
    fs::write(&opencode, "#!/bin/sh\necho 'opencode v2.3.0'\n")?;
    fs::set_permissions(&opencode, fs::Permissions::from_mode(0o700))?;
    let configuration = root.path().join("config.json");
    fs::write(
        &configuration,
        json!({
            "runs_dir": "runs", "algorithms_dir": "algorithms",
            "models": {"solver": {"provider": "test", "model": "test",
                "api_base": "https://example.invalid", "credential_ref": format!("file:{}", credential.display())}},
            "backends": [{"kind": "e2b", "driver": "own", "e2b": {
                "api_url": "https://api.example.invalid", "domain": "example.invalid", "envd_scheme": "https",
                "credential_ref": "env:E2B_API_KEY", "timeout_secs": 30, "opencode_executable": opencode
            }}]
        }).to_string(),
    )?;
    let budget = json!({"max_tokens": 1000, "max_time_ms": 30000});
    let request = root.path().join("request.json");
    fs::write(
        &request,
        json!({
            "start_key": "credential", "goal": "example", "content": "",
            "code_source": {"kind": "snapshot", "state_id": "example"},
            "config": {"budget": budget, "network_policy": "offline", "requirements": {
                "capabilities": [], "isolation": "none", "joint_snapshots": false, "independent_branches": false
            }},
            "approval": {"budget": budget}
        }).to_string(),
    )?;
    let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .arg("--config")
        .arg(configuration)
        .current_dir(root.path())
        .env("XGOVERNOR_DATA_DIR", root.path().join("platform"))
        .args(["run", "--request", "request.json"])
        .output()?;
    assert!(!output.status.success());
    let error: Value = serde_json::from_slice(&output.stderr)?;
    assert_eq!(error["code"], "backend_unavailable");
    assert!(error["message"]
        .as_str()
        .unwrap()
        .contains("credential file is empty"));
    let db = rusqlite::Connection::open(root.path().join("runs/runs.sqlite"))?;
    assert_eq!(
        db.query_row("SELECT count(*) FROM runs", [], |row| row.get::<_, u64>(0))?,
        0
    );
    Ok(())
}
