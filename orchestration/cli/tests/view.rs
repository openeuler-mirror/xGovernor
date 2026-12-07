use std::{fs, path::PathBuf, process::Command};

use serde_json::json;

#[test]
fn viewer_uses_installed_module_from_an_isolated_directory() -> orchestration_run_manager::Result<()>
{
    let root = tempfile::tempdir()?;
    let virtualenv = root.path().join("venv");
    assert!(Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&virtualenv)
        .status()?
        .success());
    let python = virtualenv.join("bin/python3");
    let site = Command::new(&python)
        .args([
            "-I",
            "-c",
            "import sysconfig; print(sysconfig.get_path('purelib'))",
        ])
        .output()?;
    assert!(site.status.success());
    let site = PathBuf::from(std::str::from_utf8(&site.stdout)?.trim());
    fs::write(
        site.join("xgovernor_viewer.py"),
        "import json, os, sys\nprint(os.getcwd(), sys.flags.isolated, os.getenv('VIEW_CALLER_SECRET', 'unset'), os.environ['PATH'], json.dumps(sys.argv[1:]), sep='\\n')\n",
    )?;
    let caller = root.path().join("caller");
    fs::create_dir(&caller)?;
    fs::write(
        caller.join("xgovernor_viewer.py"),
        "raise RuntimeError('loaded from the calling repository')\n",
    )?;
    let configuration = root.path().join("config.json");
    fs::write(
        &configuration,
        serde_json::to_vec(&json!({
            "runs_dir": "runs", "algorithms_dir": "unused", "models": {},
            "python_executable": python,
        }))?,
    )?;

    let output = Command::new(env!("CARGO_BIN_EXE_xg-go"))
        .arg("--config")
        .arg(configuration)
        .arg("view")
        .args([
            "--runs-dir",
            "records",
            "--port",
            "38766",
            "--listen",
            "0.0.0.0",
            "--token-file",
            "access-token",
            "--public-host",
            "viewer.example",
            "--show-share-link",
        ])
        .current_dir(&caller)
        .env("VIEW_CALLER_SECRET", "not-for-the-viewer")
        .env("PATH", "/caller/path")
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let arguments = output
        .stdout
        .strip_prefix(b"/\n1\nunset\n/usr/local/bin:/usr/bin:/bin\n")
        .expect("viewer runs in an isolated environment");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(arguments)?,
        json!([
            "serve",
            "--runs-dir",
            caller.join("records"),
            "--port",
            "38766",
            "--listen",
            "0.0.0.0",
            "--token-file",
            caller.join("access-token"),
            "--public-host",
            "viewer.example",
            "--show-share-link",
        ])
    );
    Ok(())
}
