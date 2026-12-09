use orchestration_contract::{
    event::{EventPayload, EventSource},
    execution::{BackendCapabilities, Isolation, NetworkPolicy},
    run::*,
};
use orchestration_run_manager::{config::BackendRegistration, Result, RunManager};
use serde_json::json;
use std::{fs, process::Command};

#[test]
fn stdio_runs_are_cancelled_when_their_connection_exits() -> Result<()> {
    let output = Command::new("python3")
        .args([
            "-c",
            include_str!("mcp_owner_exit.py"),
            env!("CARGO_BIN_EXE_xg-go"),
            concat!(env!("CARGO_MANIFEST_DIR"), "/../plugins/xiaoo/install.py"),
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../platform/tests/compat/tests/fixtures/native.py"
            ),
        ])
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[test]
fn detaching_from_the_terminal_keeps_observed_run_history() -> Result<()> {
    let root = tempfile::tempdir()?;
    let runs = root.path().join("runs");
    let config = root.path().join("config.json");
    fs::write(
        &config,
        json!({
            "runs_dir": runs, "algorithms_dir": "algorithms", "models": {},
        })
        .to_string(),
    )?;
    let manager = RunManager::open(
        &runs,
        vec![BackendRegistration {
            kind: BackendKind::E2b,
            capabilities: BackendCapabilities {
                capabilities: Default::default(),
                isolation: Isolation::None,
                network_policies: [NetworkPolicy::Offline].into(),
                joint_snapshots: false,
                independent_branches: false,
                can_reset_history: false,
            },
        }],
    )?;
    let run = manager.start_run(serde_json::from_value(json!({
        "start_key":"follow","goal":"observe the task","content":"",
        "code_source":{"kind":"snapshot","state_id":"root"},
        "config":{"network_policy":"offline","backend":{"selection":"auto"},
            "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
            "algorithm":{"namespace":"mcts","version":"1","schema":"v1","parameters":{}}},
        "approval":{},
    }))?)?.run_id;
    manager.claim(&run)?;
    manager.record_event(
        &run,
        EventSource {
            source: "algorithm".into(),
            source_sequence: 1,
        },
        EventPayload::Node {
            node_id: "candidate".into(),
            role: "solver".into(),
            parents: vec![],
            status: "running".into(),
        },
    )?;
    let output = Command::new("python3")
        .args([
            "-c",
            include_str!("follow_terminal.py"),
            env!("CARGO_BIN_EXE_xg-go"),
        ])
        .arg(config)
        .arg(&run)
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let response = manager.status_run(StatusRequest {
        run_id: run,
        after_sequence: 0,
        limit: 10,
    })?;
    assert_eq!(response.run.status, RunStatus::Running);
    Ok(())
}
