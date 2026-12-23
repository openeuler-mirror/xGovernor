use std::path::Path;
use std::process::Command;

use orchestration_contract::run::BackendKind;
use orchestration_run_manager::{config::Configuration, entry, Result};

const WORKER_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

fn python(
    path: &Path,
    mode: &str,
    algorithms: &[String],
    search_path: impl AsRef<std::ffi::OsStr>,
    errors: &mut Vec<String>,
) {
    let mut command = Command::new(path);
    command.env_clear().env("PATH", search_path);
    let probe = include_str!("../distribution/preflight.py");
    match command
        .args(["-IB", "-c", probe, mode])
        .args(algorithms)
        .output()
    {
        Ok(out) if !out.stdout.is_empty() => {
            let text = String::from_utf8_lossy(&out.stdout);
            if out.status.success() {
                print!("{text}");
            } else {
                errors.push(text.trim().to_owned());
            }
        }
        _ => errors.push(format!(
            "Check {mode} Python at {}. Restore a working interpreter.",
            path.display()
        )),
    }
}

fn git(path: &std::ffi::OsStr) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let git = std::env::split_paths(path)
        .map(|dir| dir.join("git"))
        .find(|p| {
            p.metadata()
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
        .ok_or("git not found")?;
    let git = std::path::absolute(git)?;
    let output = Command::new(&git)
        .env_clear()
        .env("PATH", path)
        .arg("--version")
        .output()?;
    let text = std::str::from_utf8(&output.stdout)?.trim();
    let version = text.strip_prefix("git version ").unwrap_or_default();
    let mut parts = version.split('.');
    if !output.status.success()
        || text.contains('\n')
        || !(0..2).all(|_| parts.next().is_some_and(|p| p.parse::<u32>().is_ok()))
    {
        return Err(format!("cannot determine Git version from {}", git.display()).into());
    }
    println!("{text} ({})", git.display());
    Ok(())
}

fn check_algorithms(config: &Configuration, errors: &mut Vec<String>) -> Vec<String> {
    use orchestration_contract::CATALOG;
    let default = config.default_algorithm();
    println!("Default algorithm: {default}");
    let mut names =
        orchestration_run_manager::config::installed_algorithms(config).unwrap_or_else(|e| {
            errors.push(format!("Cannot list installed algorithms: {e}"));
            Vec::new()
        });
    names.push(default.into());
    if config
        .package_directory
        .as_ref()
        .is_some_and(|dir| dir.join("distribution.json").is_file())
    {
        names.extend(CATALOG.algorithms.keys().cloned());
    }
    names.sort();
    names.dedup();
    let mut managed = Vec::new();
    for name in names {
        if !config.algorithm_entry(&name).is_ok_and(|p| p.is_file()) {
            errors.push(format!("{name}: missing or invalid algorithm entry"));
        }
        if CATALOG.algorithms.contains_key(&name) {
            if let Err(e) = entry::command::Command::parse("check", false)
                .and_then(|command| command.request(config, Some(&name)))
            {
                errors.push(format!("{name}: {e}"));
            }
            managed.push(name);
        } else {
            println!("{name}: external plugin, entry check only");
        }
    }
    managed
}

pub async fn run(path: &Path) -> Result<()> {
    let mut errors = Vec::new();
    match Configuration::load(path) {
        Err(e) => errors.push(format!(
            "Cannot load {}: {e}. Check the configuration or pass --config.",
            path.display()
        )),
        Ok(config) => {
            let managed = check_algorithms(&config, &mut errors);
            python(
                &config.python_executable,
                "runtime",
                &managed,
                WORKER_PATH,
                &mut errors,
            );
            match entry::default_local_backend(&config) {
                Ok(b) if b.driver == "own" => match (b.kind, &b.e2b, &b.docker) {
                    (BackendKind::Worktree, None, None) => {
                        let mode = b.worktree_isolation().expect("worktree backend");
                        let (interpreter, search_path) = mode.python_environment();
                        python(
                            Path::new(interpreter),
                            "worktree",
                            &[],
                            search_path,
                            &mut errors,
                        );
                        if let Err(e) = config.check_worktree(b) {
                            errors.push(e.to_string());
                        }
                    }
                    (BackendKind::E2b, Some(e2b), None) if e2b.timeout_secs > 0 => {
                        errors.extend(entry::upload_errors(&config, e2b));
                        if let Err(e) = git("/usr/bin:/bin".as_ref()) {
                            errors
                                .push(format!("Install Git in /usr/bin:/bin for E2B uploads: {e}"));
                        }
                    }
                    _ => errors.push("Check the local worktree or E2B backend settings.".into()),
                },
                _ => errors.push("Configure one own backend per kind for local runs.".into()),
            }
            match entry::check_solver(&config).await {
                Ok(kind) => println!("{} executable check passed.", kind.label()),
                Err(e) => errors.push(format!(
                    "Agent: {e} Check the installation or select another agent."
                )),
            }
        }
    }
    if let Err(e) = git(&std::env::var_os("PATH").unwrap_or_default()) {
        errors.push(format!(
            "Install or update Git on PATH for local repositories: {e}"
        ));
    }
    for error in &errors {
        eprintln!("{error}");
    }
    let mut service = Command::new("systemctl");
    let available = service.args(["--user", "show-environment"]).output();
    if !available.is_ok_and(|o| o.status.success()) {
        eprintln!("Warning: viewer service unavailable. Start it with xg-go view.");
    } else if Command::new("journalctl")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("Warning: install journalctl to locate the viewer address.");
    }
    let data = std::env::var_os("XDG_DATA_HOME")
        .map(std::path::PathBuf::from)
        .or_else(|| std::env::home_dir().map(|home| home.join(".local/share")));
    if data.is_some_and(|d| !d.join("bash-completion/completions/xg-go").is_file()) {
        eprintln!("Warning: Bash completion missing. Use xg-go help.");
    }
    if !errors.is_empty() {
        return Err("Fix the reported dependencies and run xg-go check again.".into());
    }
    Ok(())
}

#[test]
fn checks_the_default_and_installed_plugins_independently() -> Result<()> {
    let root = tempfile::tempdir()?;
    for name in ["bon", "external"] {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir)?;
        std::fs::write(dir.join("__main__.py"), "raise SystemExit(1)")?;
    }
    let config = serde_json::from_value(serde_json::json!({
        "runs_dir":"runs", "algorithms_dir":root.path(), "algorithm":"missing",
        "algorithm_parameters":{"bon":{"n":0}, "external":{"custom":42}}
    }))?;
    let mut errors = vec![];
    assert_eq!(check_algorithms(&config, &mut errors), ["bon"]);
    assert_eq!(errors.len(), 2);
    assert!(errors.iter().any(|e| e.starts_with("bon:")));
    assert!(errors.iter().any(|e| e.starts_with("missing:")));
    Ok(())
}

#[test]
fn discovery_failure_still_checks_the_default_algorithm() -> Result<()> {
    let root = tempfile::tempdir()?;
    let resources = root.path().join("common/resources");
    std::fs::create_dir_all(&resources)?;
    std::fs::write(resources.join("catalog.json"), "{}")?;
    std::fs::create_dir(root.path().join("bon"))?;
    std::fs::write(root.path().join("bon/__main__.py"), "")?;
    let config = serde_json::from_value(serde_json::json!({
        "runs_dir":"runs", "algorithms_dir":root.path(), "algorithm":"bon",
        "python_executable":root.path().join("missing-python")
    }))?;
    let mut errors = Vec::new();
    assert_eq!(check_algorithms(&config, &mut errors), ["bon"]);
    assert_eq!(errors.len(), 2);
    assert!(errors.iter().any(|e| e.starts_with("bon:")));
    Ok(())
}
