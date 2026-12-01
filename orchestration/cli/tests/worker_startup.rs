use std::{
    fs,
    os::unix::fs::PermissionsExt,
    process::Command,
    time::{Duration, Instant},
};

use serde_json::{json, Value};

#[test]
fn worker_reports_empty_credential_as_a_clean_initialization_failure(
) -> orchestration_run_manager::Result<()> {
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
    let call = |args: &[&str]| -> orchestration_run_manager::Result<Value> {
        let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&configuration)
            .current_dir(root.path())
            .env("XGOVERNOR_DATA_DIR", root.path().join("platform"))
            .args(args)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(serde_json::from_slice(&output.stdout)?)
    };
    let accepted = call(&["run", "--request", "request.json"])?;
    let id = accepted["run_id"].as_str().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        let status = call(&["status", id])?;
        if status["run"]["status"] == "failed" {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not report failure: {status}"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    let result = call(&["result", id])?;
    let message =
        "backend initialization failed: configured model credential: credential file is empty";
    assert_eq!(status["run"]["summary"], message);
    assert_eq!(result["failure"]["message"], message);
    assert_eq!(result["run"]["cleanup"], "complete");
    assert!(!root
        .path()
        .join("runs")
        .join(id)
        .join("execution.json")
        .exists());
    Ok(())
}
