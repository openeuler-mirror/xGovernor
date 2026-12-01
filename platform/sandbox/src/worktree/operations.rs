use std::{
    fs::{File, OpenOptions},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use platform_contracts_operation::{
    capability::{
        exec::{ExecRequest, ExecResult},
        path::{ResolveBase, ResolvePathRequest},
        OperationExec, OperationExport, OperationFileSystem, OperationPathResolver,
        OperationSearch,
    },
    BackendPath, OperationBackend, OperationBackendCapabilities, OperationError,
    OperationExecutionControl, OperationPermissionControl,
};
use tokio::sync::Notify;

use super::{io, WorktreeDeployment, KIND};
use crate::execution::OPERATION_CONTEXT;

pub(super) const SYSTEM_MOUNTS: &[&str] =
    &["/bin", "/etc", "/lib", "/lib64", "/opt", "/sbin", "/usr"];

const MOUNTED_HOME: &str = "/home/xgovernor-worktree";
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Default)]
struct State {
    turn: Option<String>,
    blocked: bool,
    current: Option<PathBuf>,
    cleanup_error: Option<String>,
    closed: bool,
}

#[derive(Default)]
struct Control {
    state: Mutex<State>,
    changed: Notify,
}

pub(super) struct WorktreeOperations {
    local: Arc<dyn OperationBackend>,
    executor: Arc<dyn OperationBackend>,
    state: Arc<Control>,
    scratch: PathBuf,
    logical_root: Option<PathBuf>,
    deployment: WorktreeDeployment,
}

impl WorktreeOperations {
    pub(super) fn new(
        local: Arc<dyn OperationBackend>,
        executor: Arc<dyn OperationBackend>,
        scratch: PathBuf,
        logical_root: Option<PathBuf>,
        deployment: WorktreeDeployment,
    ) -> Self {
        Self {
            local,
            executor,
            state: Arc::new(Control::default()),
            scratch,
            logical_root,
            deployment,
        }
    }

    fn mounted(&self) -> bool {
        self.logical_root.is_some() && self.deployment.container_isolated
    }

    fn translate(&self, path: &str) -> String {
        if self.mounted() {
            if let Ok(rel) = Path::new(path).strip_prefix(MOUNTED_HOME) {
                return self
                    .scratch
                    .join("home")
                    .join(rel)
                    .to_string_lossy()
                    .into_owned();
            }
        }
        self.logical_root
            .as_ref()
            .and_then(|root| Path::new(path).strip_prefix(root).ok())
            .map(|relative| {
                Path::new(&self.workspace_root().0)
                    .join(relative)
                    .to_string_lossy()
                    .into_owned()
            })
            .unwrap_or_else(|| path.into())
    }

    async fn settle(&self) -> Result<(), OperationError> {
        tokio::time::timeout(CLEANUP_TIMEOUT, async {
            loop {
                let changed = self.state.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let state = self.state.state.lock().unwrap();
                    if let Some(error) = &state.cleanup_error {
                        return Err(execution_error(format!(
                            "worktree command cleanup is unconfirmed: {error}"
                        )));
                    }
                    if state.current.is_none() {
                        return Ok(());
                    }
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| execution_error("worktree command cleanup did not finish"))?
    }

    fn stop(state: &mut State) -> Result<(), OperationError> {
        state.blocked = true;
        if let Some(marker) = &state.current {
            File::create(marker).map_err(execution_error)?;
        }
        Ok(())
    }
}

pub(super) fn branch_lease(scratch: &Path) -> super::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(scratch.join("execution.lock"))
        .map_err(io)?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        Ok(file)
    } else {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::WouldBlock {
            Err(super::conflict("worktree has an active command"))
        } else {
            Err(io(error))
        }
    }
}

fn execution_error(message: impl std::fmt::Display) -> OperationError {
    OperationError::ExecutionFailed {
        message: message.to_string(),
    }
}

#[async_trait]
impl OperationPathResolver for WorktreeOperations {
    fn workspace_root(&self) -> &BackendPath {
        self.local.paths().workspace_root()
    }

    fn home_dir(&self) -> Option<&BackendPath> {
        self.local.paths().home_dir()
    }

    async fn resolve_path(
        &self,
        mut request: ResolvePathRequest,
    ) -> Result<BackendPath, OperationError> {
        request.raw_path = self.translate(&request.raw_path);
        if let ResolveBase::Explicit(path) = &mut request.base {
            path.0 = self.translate(&path.0);
        }
        self.local.paths().resolve_path(request).await
    }
}

#[async_trait]
impl OperationExec for WorktreeOperations {
    fn default_shell(&self) -> Option<&str> {
        Some("/bin/bash")
    }

    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        let context = OPERATION_CONTEXT
            .try_with(|context| context.turn_id.clone())
            .ok();
        let token = uuid::Uuid::new_v4().to_string();
        let marker = self.scratch.join(format!("{token}.cancel"));
        let receipt = self.scratch.join(format!("{token}.receipt"));
        let home = self.scratch.join("home");
        let temp = self.scratch.join("tmp");
        let mut env = std::collections::BTreeMap::from([
            (
                "PATH".to_owned(),
                std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into()),
            ),
            ("HOME".to_owned(), home.to_string_lossy().into_owned()),
            ("TMPDIR".to_owned(), temp.to_string_lossy().into_owned()),
        ]);
        if self.mounted() {
            env.insert("HOME".into(), MOUNTED_HOME.into());
        }
        env.extend(request.env.unwrap_or_default());
        let cwd = request
            .cwd
            .map(|path| BackendPath(self.translate(&path.0)))
            .unwrap_or_else(|| self.workspace_root().clone());
        let command = match request.shell {
            Some(shell) if request.args.is_empty() => vec![shell, "-c".into(), request.command],
            Some(_) => return Err(execution_error("shell execution does not support args")),
            None => std::iter::once(request.command)
                .chain(request.args)
                .collect(),
        };
        let mut args = vec![
            "-I".into(),
            "-c".into(),
            include_str!("guard.py").into(),
            self.scratch
                .join("execution.lock")
                .to_string_lossy()
                .into_owned(),
            marker.to_string_lossy().into_owned(),
            receipt.to_string_lossy().into_owned(),
            request.timeout_ms.unwrap_or(0).to_string(),
            serde_json::to_string(&env).map_err(execution_error)?,
        ];
        if let Some(root) = self
            .logical_root
            .as_ref()
            .filter(|_| self.deployment.container_isolated)
        {
            let relative = Path::new(&cwd.0)
                .strip_prefix(&self.workspace_root().0)
                .map_err(|_| {
                    execution_error("worktree command cwd must be inside the workspace")
                })?;
            args.extend([
                "bwrap".into(),
                "--unshare-user".into(),
                "--unshare-pid".into(),
                "--die-with-parent".into(),
                "--dev".into(),
                "/dev".into(),
                "--tmpfs".into(),
                "/tmp".into(),
            ]);
            // A private procfs mount is unavailable under some container
            // profiles. Leave host process metadata outside the command view.
            if self.deployment.network_isolated {
                args.push("--unshare-net".into());
            }
            for &system in SYSTEM_MOUNTS {
                args.extend(["--ro-bind-try".into(), system.into(), system.into()]);
            }
            for target in [
                root.to_string_lossy().into_owned(),
                self.workspace_root().0.clone(),
            ] {
                args.extend(["--bind".into(), self.workspace_root().0.clone(), target]);
            }
            args.extend([
                "--bind".into(),
                home.to_string_lossy().into_owned(),
                MOUNTED_HOME.into(),
                // Exports reopen this path on the host after the command exits.
                "--bind".into(),
                temp.to_string_lossy().into_owned(),
                temp.to_string_lossy().into_owned(),
                "--chdir".into(),
                root.join(relative).to_string_lossy().into_owned(),
                "--".into(),
            ]);
        }
        args.extend(command);
        {
            let mut state = self.state.state.lock().unwrap();
            if state.closed
                || state.cleanup_error.is_some()
                || state.blocked
                || state.turn != context
                || state.current.is_some()
            {
                return Err(execution_error(
                    "worktree command is outside an open turn or another command is active",
                ));
            }
            state.current = Some(marker.clone());
        }
        let control = self.state.clone();
        let executor = self.executor.clone();
        // Keep supervising after a caller drops its tool future.
        tokio::spawn(async move {
            let result = executor
                .exec()
                .exec(ExecRequest {
                    command: "python3".into(),
                    args,
                    cwd: Some(cwd),
                    ..Default::default()
                })
                .await;
            let result = result.and_then(|mut result| {
                let bytes = std::fs::read(&receipt).map_err(|error| {
                    execution_error(format!(
                        "worktree supervisor exited without cleanup proof: {error}: {}",
                        String::from_utf8_lossy(&result.stderr)
                    ))
                })?;
                let (code, timed_out) = serde_json::from_slice(&bytes).map_err(execution_error)?;
                result.exit_code = code;
                result.timed_out = timed_out;
                Ok(result)
            });
            {
                let mut state = control.state.lock().unwrap();
                let _ = std::fs::remove_file(marker);
                let _ = std::fs::remove_file(receipt);
                state.current = None;
                // The local executor rejects invalid working directories
                // before spawning the supervisor. Only ambiguous execution
                // failures can leave descendants without a cleanup receipt.
                if let Err(
                    error @ (OperationError::ExecutionFailed { .. }
                    | OperationError::ExecutionInterrupted { .. }
                    | OperationError::Transport { .. }),
                ) = &result
                {
                    state.cleanup_error = Some(error.to_string());
                }
            }
            control.changed.notify_waiters();
            result
        })
        .await
        .map_err(execution_error)?
    }
}

#[async_trait]
impl OperationExecutionControl for WorktreeOperations {
    async fn begin_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        let mut state = self.state.state.lock().unwrap();
        if state.closed
            || state.cleanup_error.is_some()
            || state.current.is_some()
            || state.turn.is_some()
        {
            return Err(execution_error("worktree is unavailable for a new turn"));
        }
        state.turn = Some(turn_id.into());
        state.blocked = false;
        Ok(())
    }

    fn block_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        let mut state = self.state.state.lock().unwrap();
        match state.turn.as_deref() {
            Some(active) if active == turn_id => Self::stop(&mut state),
            None => Ok(()),
            Some(_) => Err(execution_error("worktree turn does not match")),
        }
    }

    async fn cancel_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.block_turn(turn_id)?;
        self.settle().await
    }

    async fn finish_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.cancel_turn(turn_id).await?;
        let mut state = self.state.state.lock().unwrap();
        if state.turn.as_deref() == Some(turn_id) {
            state.turn = None;
            state.blocked = false;
        }
        Ok(())
    }
}

#[async_trait]
impl OperationBackend for WorktreeOperations {
    fn backend_id(&self) -> &str {
        KIND
    }
    fn capabilities(&self) -> OperationBackendCapabilities {
        self.local.capabilities()
    }
    fn paths(&self) -> &dyn OperationPathResolver {
        self
    }
    fn files(&self) -> &dyn OperationFileSystem {
        self.local.files()
    }
    fn search(&self) -> &dyn OperationSearch {
        self.local.search()
    }
    fn exec(&self) -> &dyn OperationExec {
        self
    }
    fn export(&self) -> &dyn OperationExport {
        self.local.export()
    }
    fn permission_control(&self) -> Option<&dyn OperationPermissionControl> {
        if self.mounted() {
            None
        } else {
            self.local.permission_control()
        }
    }
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }

    async fn shutdown(&self) -> Result<(), OperationError> {
        {
            let mut state = self.state.state.lock().unwrap();
            state.closed = true;
            Self::stop(&mut state)?;
        }
        self.settle().await?;
        self.local.shutdown().await
    }
}
