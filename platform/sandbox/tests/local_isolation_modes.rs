//! Behavior tests for the portable local isolation modes.
//!
//! `workspace` is the opt-in "modify only inside the tool workspace" mode: the
//! provider resolves it to seatbelt/bubblewrap, confines file/search APIs to
//! the workspace, pins exec cwd, and redirects temp state into a per-session
//! directory under the workspace. Omitting `isolation` (or selecting
//! `unrestricted`) must preserve the historical cross-workspace behavior.

use platform_contracts_operation::capability::{
    exec::ExecRequest,
    filesystem::{WriteBytesRequest, WriteMode},
};
use platform_contracts_operation::{BackendPath, OperationBackend, OperationError};
use platform_sandbox::local::local_backend_with_isolation;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().expect("tempdir");
    let workspace = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    std::fs::create_dir_all(workspace.as_path()).unwrap();
    std::fs::create_dir_all(outside.as_path()).unwrap();
    let workspace = std::fs::canonicalize(workspace.as_path()).unwrap();
    let outside = std::fs::canonicalize(outside.as_path()).unwrap();
    (temp, workspace, outside)
}

fn unrestricted_backend(
    workspace: &Path,
    isolation: Option<serde_json::Value>,
) -> Arc<dyn OperationBackend> {
    local_backend_with_isolation(
        workspace.to_path_buf(),
        None,
        None,
        Some("/bin/sh".to_string()),
        isolation,
    )
    .expect("unrestricted backend")
}

fn exec_sh(
    backend: &dyn OperationBackend,
    cwd: &Path,
    command: &str,
) -> Result<platform_contracts_operation::capability::exec::ExecResult, OperationError> {
    let runtime = runtime();
    runtime.block_on(backend.exec().exec(ExecRequest {
        command: command.to_string(),
        args: Vec::new(),
        shell: Some("/bin/sh".to_string()),
        cwd: Some(BackendPath(cwd.to_string_lossy().into_owned())),
        timeout_ms: Some(10_000),
        env: None,
        extra: None,
    }))
}

#[test]
fn unrestricted_mode_preserves_cross_workspace_access() {
    let (_temp, workspace, outside) = fixture();
    let backend =
        unrestricted_backend(workspace.as_path(), Some(json!({ "kind": "unrestricted" })));

    let target = outside.join("unrestricted.txt");
    runtime()
        .block_on(backend.files().write_bytes(WriteBytesRequest {
            path: BackendPath(target.to_string_lossy().into_owned()),
            content: b"outside".to_vec(),
            mode: WriteMode::AtomicOverwrite,
        }))
        .expect("unrestricted write outside workspace");
    assert_eq!(std::fs::read(target.as_path()).unwrap(), b"outside");

    let result = exec_sh(backend.as_ref(), outside.as_path(), "true")
        .expect("unrestricted exec outside cwd");
    assert_eq!(result.exit_code, Some(0));
}
