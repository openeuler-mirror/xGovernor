use std::path::Path;
use std::process::Command;

use orchestration_contract::run::BackendKind;
use orchestration_run_manager::{config::Configuration, entry, Result};

const WORKER_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

fn python(
    path: &Path,
    mode: &str,
    search_path: impl AsRef<std::ffi::OsStr>,
    errors: &mut Vec<String>,
) {
    let mut command = Command::new(path);
    command.env_clear().env("PATH", search_path);
    let probe = include_str!("../distribution/preflight.py");
    match command.args(["-IB", "-c", probe, mode]).output() {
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

pub async fn run(path: &Path) -> Result<()> {
    let mut errors = Vec::new();
    match Configuration::load(path) {
        Err(e) => errors.push(format!(
            "Cannot load {}: {e}. Check the configuration or pass --config.",
            path.display()
        )),
        Ok(config) => {
            if !config.algorithm_entry("mcts")?.is_file() {
                errors.push("Missing MCTS entry. Check algorithms_dir or reinstall xg-go.".into());
            }
            python(
                &config.python_executable,
                "runtime",
                WORKER_PATH,
                &mut errors,
            );
            match entry::default_local_backend(&config) {
                Ok(b) if b.driver == "own" => match (b.kind, &b.e2b, &b.docker) {
                    (BackendKind::Worktree, None, None) => {
                        let mode = b.worktree_isolation().expect("worktree backend");
                        let (interpreter, search_path) = mode.python_environment();
                        python(Path::new(interpreter), "worktree", search_path, &mut errors);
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
