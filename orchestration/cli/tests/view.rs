use std::{fs, os::unix::fs::PermissionsExt, process::Command};

use serde_json::json;

#[test]
fn viewer_receives_a_clean_environment() -> orchestration_run_manager::Result<()> {
    let root = tempfile::tempdir()?;
    let launcher = root.path().join("viewer");
    fs::write(
        &launcher,
        b"#!/bin/sh\nprintf '%s\\n' \"${VIEW_CALLER_SECRET-unset}\" \"$PATH\"\n",
    )?;
    fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700))?;
    let configuration = root.path().join("config.json");
    fs::write(
        &configuration,
        serde_json::to_vec(&json!({
            "runs_dir": "runs", "algorithms_dir": "unused", "models": {},
            "python_executable": launcher,
        }))?,
    )?;

    let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .arg("--config")
        .arg(configuration)
        .arg("view")
        .env("VIEW_CALLER_SECRET", "not-for-the-viewer")
        .env("PATH", "/caller/path")
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"unset\n/usr/local/bin:/usr/bin:/bin\n");
    Ok(())
}
