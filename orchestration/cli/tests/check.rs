use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn check_probes_only_the_default_local_path_without_creating_runs() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let config = root.join("config.json");
    let opencode = root.join("opencode");
    fs::write(&opencode, "#!/bin/sh\necho 'opencode v1.0.0'\n").unwrap();
    fs::set_permissions(&opencode, fs::Permissions::from_mode(0o755)).unwrap();
    let mut settings = json!({
        "runs_dir":"runs", "algorithms_dir":"algorithms", "agent":"opencode",
        "python_executable":"./missing-python",
        "backends":[{"kind":"worktree","driver":"own"},{"kind":"e2b","driver":"own",
            "e2b":{"api_url":"https://example.org","domain":"example.org",
                "envd_scheme":"https","timeout_secs":60,"credential_ref":"env:UNSET_E2B_KEY"}}]
    });
    for worktree in [true, false] {
        fs::write(&config, settings.to_string()).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .arg("check")
            .env("PATH", format!("{}:/usr/bin:/bin", root.display()))
            .env_remove("UNSET_E2B_KEY")
            .output()
            .unwrap();
        assert!(!output.status.success());
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(
            errors.contains("missing-python") && errors.contains("OpenCode"),
            "{errors}"
        );
        assert_eq!(errors.contains("workspace_approval_key_ref"), !worktree);
        assert!(!root.join("runs").exists());
        settings["backends"].as_array_mut().unwrap().remove(0);
    }
}
