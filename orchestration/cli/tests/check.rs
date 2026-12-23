use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn check_accepts_docker_alone_without_creating_provider_state() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let opencode = root.join("opencode");
    fs::write(&opencode, "#!/bin/sh\necho 'opencode v2.4.0'\n").unwrap();
    fs::set_permissions(&opencode, fs::Permissions::from_mode(0o755)).unwrap();
    fs::create_dir_all(root.join("algorithms/external")).unwrap();
    fs::write(root.join("algorithms/external/__main__.py"), "").unwrap();
    let config = root.join("config.json");
    for (docker, valid) in [
        (json!({"image":"fixture"}), true),
        (json!({"image":"-invalid"}), false),
        (json!({"image":"fixture","socket":"docker.sock"}), false),
        (json!(null), false),
    ] {
        fs::write(
            &config,
            json!({
                "agent":"opencode", "runs_dir":"runs", "algorithms_dir":"algorithms",
                "algorithm":"external", "python_executable":"/bin/echo",
                "backends":[{"kind":"docker","driver":"own","docker":docker}]
            })
            .to_string(),
        )
        .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&config)
            .arg("check")
            .env("PATH", format!("{}:/usr/bin:/bin", root.display()))
            .env("HOME", root)
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            valid,
            "{docker}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!root.join("runs").exists());
    }
}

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
        "backends":[{"kind":"worktree","driver":"own","worktree":{"isolation":"none"}},{"kind":"e2b","driver":"own",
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

#[test]
fn worktree_configuration_enforces_platform_defaults_and_scope() {
    use orchestration_run_manager::config::{Configuration, WorktreeIsolation};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let load = |backend| {
        fs::write(
            &path,
            json!({
                "runs_dir":"runs","algorithms_dir":"algorithms","backends":[backend]
            })
            .to_string(),
        )
        .unwrap();
        Configuration::load(&path)
    };
    let mut backend = json!({"kind":"worktree","driver":"own"});
    let default = if cfg!(target_os = "linux") {
        WorktreeIsolation::Bwrap
    } else {
        WorktreeIsolation::None
    };
    assert_eq!(
        load(backend.clone()).unwrap().backends[0].worktree_isolation(),
        Some(default)
    );
    backend["worktree"] = json!({});
    assert_eq!(
        load(backend.clone()).unwrap().backends[0].worktree_isolation(),
        Some(default)
    );
    backend["worktree"] = json!({"isolation":"bwrap"});
    assert_eq!(load(backend.clone()).is_ok(), cfg!(target_os = "linux"));
    for settings in [
        json!({"isolation":"auto"}),
        json!({"isolation":"none","read_only_paths":["/opt"]}),
    ] {
        backend["worktree"] = settings;
        assert!(load(backend.clone()).is_err());
    }
    backend["worktree"] = json!({"isolation":"none"});
    assert_eq!(
        load(backend.clone()).unwrap().backends[0].worktree_isolation(),
        Some(WorktreeIsolation::None)
    );
    backend["kind"] = json!("docker");
    assert!(load(backend).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn check_rejects_default_worktree_mount_conflicts_before_launch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    fs::write(
        &path,
        json!({
            "runs_dir":"runs","algorithms_dir":"algorithms",
            "backends":[{"kind":"worktree","driver":"own"}],
            "workspace_approval_key_ref":"file:/bin/sh"
        })
        .to_string(),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .arg("--config")
        .arg(path)
        .arg("check")
        .env("PATH", dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("worktree Python:"),
        "{errors}"
    );
    assert!(errors.contains("protected worktree mount"), "{errors}");
    assert!(!dir.path().join("runs").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn check_rejects_invalid_inputs_and_reap_ignores_them() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let path = root.join("config/config.json");
    let key = root.join("keys/token");
    for sub in [
        "config/sub",
        "keys/sub",
        ".ssh",
        ".config/xg-go",
        "settings/xg-go",
        "settings/xiaoo",
        "settings/opencode",
        "data/opencode/sub",
        "data/xg-go",
    ] {
        fs::create_dir_all(root.join(sub)).unwrap();
    }
    fs::write(&key, "private").unwrap();
    let write = |policy| {
        fs::write(
            &path,
            json!({
                "runs_dir":"../runs", "algorithms_dir":"../algorithms",
                "backends":[{"kind":"worktree","driver":"own","worktree":policy}],
                "workspace_approval_key_ref":format!("file:{}", key.display())
            })
            .to_string(),
        )
        .unwrap();
    };
    let invoke = |action: &str| {
        Command::new(env!("CARGO_BIN_EXE_xg-go"))
            .arg("--config")
            .arg(&path)
            .arg(action)
            .env("HOME", root)
            .env("XDG_CONFIG_HOME", root.join("settings"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("PATH", root)
            .output()
            .unwrap()
    };
    for input in [
        root.join("config/sub"),
        root.join("keys/sub"),
        root.join("missing"),
        "relative".into(),
        "~/.ssh".into(),
        "~/.config/xg-go".into(),
        root.join("settings/xg-go"),
        root.join("settings/xiaoo"),
        root.join("settings/opencode"),
        root.join("data/opencode/sub"),
        root.join("data/xg-go"),
    ] {
        write(json!({"read_only_paths":[input]}));
        let output = invoke("check");
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(
            errors.contains("read_only_paths") || errors.contains("protected worktree mount"),
            "{errors}"
        );
        assert!(!root.join("runs").exists());
    }
    write(json!({"isolation":"none"}));
    let duplicate = fs::read_to_string(&path)
        .unwrap()
        .replacen('{', r#"{"runs_dir":"other","#, 1);
    fs::write(&path, duplicate).unwrap();
    assert!(!invoke("reap").status.success());
    for paths in [json!(["/"]), json!(false)] {
        write(json!({"isolation":"none","read_only_paths":paths}));
        assert!(!invoke("check").status.success());
        let output = invoke("reap");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
