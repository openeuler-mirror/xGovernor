use std::{
    fs::{File, OpenOptions},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use platform_contracts_operation::{
    capability::{
        exec::{ExecRequest, ExecResult},
        export::ExportFileRequest,
        filesystem::{ReadBytesRequest, TempPathRequest, WriteBytesOutcome, WriteBytesRequest},
        path::{ResolveBase, ResolvePathRequest},
        search::{GlobRequest, GrepRequest, GrepResult},
        OperationExec, OperationExport, OperationFileSystem, OperationPathResolver,
        OperationSearch,
    },
    BackendPath, ExecutionState, ExportedFileHandle, ExportedFileMeta, ExportedFileReader,
    OperationBackend, OperationBackendCapabilities, OperationError, OperationExecutionControl,
    PathStat, SharedExportedFileHandle,
};
use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, RwLockReadGuard};

use super::{io, isolation, KIND};
use crate::exec_control::{
    classify_before_dispatch, not_started, not_started_with_stderr, CommandControl,
};
use crate::execution::OPERATION_CONTEXT;

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(8);

pub(super) struct WorktreeOperations {
    local: Arc<crate::local::LocalOperationBackend>,
    control: Arc<CommandControl>,
    access: Arc<RwLock<()>>,
    root: PathBuf,
    scratch: PathBuf,
    bwrap: Option<Arc<isolation::Bwrap>>,
}

impl WorktreeOperations {
    pub(super) fn new(
        workspace: PathBuf,
        scratch: PathBuf,
        bwrap: Option<Arc<isolation::Bwrap>>,
    ) -> super::Result<Self> {
        let home = match &bwrap {
            Some(plan) => plan.host_home.clone(),
            None => std::env::home_dir(),
        };
        let local = crate::local::build_local_backend(
            workspace,
            home,
            None,
            Some("/bin/bash".into()),
            None,
        )
        .map_err(super::failure)?;
        Ok(Self {
            root: PathBuf::from(&local.paths().workspace_root().0),
            local,
            control: Default::default(),
            access: Default::default(),
            scratch,
            bwrap,
        })
    }

    // Queue only local tools. Take the nonblocking process lock before path
    // validation and release it before waking the next local waiter.
    async fn read_lease(&self) -> Result<(HostLease, RwLockReadGuard<'_, ()>), OperationError> {
        let guard = self.control.wait_for_access(self.access.read()).await?;
        let lease = lock_branch(&self.scratch, libc::LOCK_SH).map_err(execution_error)?;
        Ok((lease, guard))
    }

    async fn write_lease(
        &self,
        mode: libc::c_int,
    ) -> Result<(HostLease, OwnedRwLockWriteGuard<()>), OperationError> {
        let guard = self
            .control
            .wait_for_access(self.access.clone().write_owned())
            .await?;
        let lease = lock_branch(&self.scratch, mode).map_err(execution_error)?;
        Ok((lease, guard))
    }

    pub(super) fn checkpoint_lease(&self) -> super::Result<HostLease> {
        // A queued tool may already own the next slot but not yet its flock.
        let _idle = self
            .access
            .try_write()
            .map_err(|_| super::conflict("worktree is busy"))?;
        branch_lease(&self.scratch)
    }

    fn checked_path(root: &Path, path: &Path) -> Result<PathBuf, OperationError> {
        let path = crate::local::normalize_absolute_host_path(&root.join(path))?;
        let denied = || OperationError::PermissionDenied {
            path: path.display().to_string(),
        };
        if !path.starts_with(root) {
            return Err(denied());
        }
        for ancestor in path.ancestors() {
            match std::fs::canonicalize(ancestor) {
                Ok(resolved) if resolved.starts_with(root) => return Ok(path),
                Ok(_) => return Err(denied()),
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound && !ancestor.is_symlink() => {}
                Err(error) => return Err(crate::local::io_error_for_path(ancestor, error)),
            }
        }
        Err(denied())
    }

    fn path(&self, path: &BackendPath) -> Result<BackendPath, OperationError> {
        Self::checked_path(&self.root, Path::new(&path.0))
            .map(|path| BackendPath(path.to_string_lossy().into_owned()))
    }
}

// A concurrent fork can retain a descriptor until exec, even with CLOEXEC.
// Release host-only locks explicitly. Command locks pass to the supervisor
// and must remain locked when the parent closes its copy.
pub(super) struct HostLease {
    file: File,
    handed_off: bool,
}

impl Drop for HostLease {
    fn drop(&mut self) {
        if !self.handed_off {
            let _ = self.file.unlock();
        }
    }
}

pub(super) fn branch_lease(scratch: &Path) -> super::Result<HostLease> {
    lock_branch(scratch, libc::LOCK_EX)
}

#[test]
fn host_lease_ends_even_with_a_forked_copy_of_the_descriptor() {
    let scratch = tempfile::tempdir().unwrap();
    let lease = branch_lease(scratch.path()).unwrap();
    let inherited = lease.file.try_clone().unwrap();
    assert!(branch_lease(scratch.path()).is_err());
    drop(lease);
    let next = branch_lease(scratch.path()).unwrap();
    drop(inherited);
    assert!(branch_lease(scratch.path()).is_err());
    drop(next);
}

fn lock_branch(scratch: &Path, mode: libc::c_int) -> super::Result<HostLease> {
    let file = OpenOptions::new()
        .custom_flags(libc::O_NOFOLLOW)
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(scratch.join("execution.lock"))
        .map_err(io)?;
    if unsafe { libc::flock(file.as_raw_fd(), mode | libc::LOCK_NB) } == 0 {
        Ok(HostLease {
            file,
            handed_off: false,
        })
    } else {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::WouldBlock {
            Err(super::conflict("worktree is busy"))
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
        let _lease = self.read_lease().await?;
        if let ResolveBase::Explicit(path) = &mut request.base {
            *path = self.path(path)?;
        }
        self.path(&self.local.paths().resolve_path(request).await?)
    }
}

#[async_trait]
impl OperationExec for WorktreeOperations {
    fn default_shell(&self) -> Option<&str> {
        Some("/bin/bash")
    }

    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        let context = OPERATION_CONTEXT.try_with(Clone::clone).ok();
        let token = uuid::Uuid::new_v4().to_string();
        let marker = self.scratch.join(format!("{token}.cancel"));
        let receipt = self.scratch.join(format!("{token}.receipt"));
        let cwd = request.cwd.unwrap_or_else(|| self.workspace_root().clone());
        let command = match request.shell {
            Some(shell) if request.args.is_empty() => vec![shell, "-c".into(), request.command],
            Some(_) => return Err(not_started("shell execution does not support args")),
            None => std::iter::once(request.command)
                .chain(request.args)
                .collect(),
        };
        let isolated = self.bwrap.is_some();
        let access = self
            .write_lease(if isolated {
                libc::LOCK_EX
            } else {
                libc::LOCK_SH
            })
            .await
            .map_err(not_started)?;
        let cwd = self.path(&cwd).map_err(classify_before_dispatch)?;
        let mut args = vec!["-I".into()];
        if isolated {
            args.push("-S".into());
        }
        args.extend([
            "-c".into(),
            #[cfg(not(target_os = "macos"))]
            concat!(
                include_str!("../docker/image/command_tree.py"),
                "\n",
                include_str!("guard.py")
            )
            .into(),
            #[cfg(target_os = "macos")]
            include_str!("launch_macos.py").into(),
            #[cfg(target_os = "macos")]
            include_str!("guard_macos.py").into(),
            #[cfg(target_os = "macos")]
            std::process::id().to_string(),
            if isolated {
                access.0.file.as_raw_fd().to_string()
            } else {
                self.scratch
                    .join("execution.lock")
                    .to_string_lossy()
                    .into_owned()
            },
            marker.to_string_lossy().into_owned(),
            receipt.to_string_lossy().into_owned(),
            request.timeout_ms.unwrap_or(0).to_string(),
            crate::process_group::TERMINATION_GRACE
                .as_millis()
                .to_string(),
        ]);
        let (python, env) = if let Some(bwrap) = &self.bwrap {
            args.push(isolation::BWRAP.into());
            args.extend(
                bwrap
                    .arguments(
                        &self.root,
                        &self.scratch,
                        Path::new(&cwd.0),
                        request.env.unwrap_or_default(),
                    )
                    .map_err(not_started)?,
            );
            (
                isolation::PYTHON,
                std::collections::BTreeMap::from([(
                    "PATH".to_string(),
                    isolation::HOST_PATH.to_string(),
                )]),
            )
        } else {
            let temp = self.scratch.join("tmp");
            let mut env = std::collections::BTreeMap::from([
                (
                    "PATH".to_owned(),
                    std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into()),
                ),
                ("TMPDIR".to_owned(), temp.to_string_lossy().into_owned()),
            ]);
            if let Some(home) = std::env::home_dir() {
                env.insert("HOME".into(), home.to_string_lossy().into_owned());
            }
            env.extend(request.env.unwrap_or_default());
            ("python3", env)
        };
        args.extend(command);
        let env = serde_json::to_vec(&env).map_err(not_started)?;
        let mut helper = self
            .local
            .prepare_command(&ExecRequest {
                command: python.into(),
                args,
                cwd: Some(cwd.clone()),
                ..Default::default()
            })
            .map_err(classify_before_dispatch)?;
        if isolated {
            helper.env_clear().env("PATH", isolation::HOST_PATH);
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(target_os = "linux")]
        options.custom_flags(libc::O_PATH | libc::O_DIRECTORY);
        let directory = options.open(&cwd.0).map_err(not_started)?;
        helper.current_dir(&self.root);
        // Pass the exclusive lock through exec so the validated private /tmp
        // cannot change before bwrap mounts it. Popen closes it in the child.
        let (lease, guard) = access;
        let mut inherited = isolated.then_some(lease);
        let lock_fd = inherited.as_ref().map(|lock| lock.file.as_raw_fd());
        // SAFETY: inherited keeps lock_fd open through spawn. The closure
        // owns directory and only uses async-signal-safe calls.
        unsafe {
            helper.pre_exec(move || {
                if let Some(fd) = lock_fd {
                    if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                if libc::fchdir(directory.as_raw_fd()) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        helper.stdin(std::process::Stdio::piped());
        let control = self.control.clone();
        let flight = control.register_operation(context)?;
        crate::execution::supervise(move |stopped| async move {
            // The caller can disappear before the supervisor has reaped the child.
            let mut guard = Some(guard);
            let mut child = match helper.spawn() {
                Ok(child) => child,
                Err(error) => {
                    drop(inherited);
                    control.complete_with(&flight, true, || drop(guard.take()));
                    return Err(not_started(error));
                }
            };
            drop(helper);
            if let Some(lease) = &mut inherited {
                lease.handed_off = true;
            }
            let mut stdin = child.stdin.take().expect("piped worktree input");
            let result = async {
                let feed = async move {
                    stdin.write_all(&env).await?;
                    stdin.shutdown().await
                };
                let output = async {
                    let (output, _) = tokio::join!(child.wait_with_output(), feed);
                    output
                };
                tokio::pin!(output);
                let result = tokio::select! {
                    biased;
                    result = &mut output => result,
                    _ = async {
                        tokio::select! {
                            _ = stopped => flight.request_stop(),
                            _ = flight.stopped() => {},
                        }
                    } => {
                        if let Err(error) = File::create(&marker) {
                            tracing::warn!(%error, "could not mark worktree command for cancellation");
                        }
                        output.await
                    }
                };
                match result {
                    Ok(output) => read_command_receipt(&receipt, output),
                    Err(error) => Err(OperationError::ExecutionInterrupted {
                        message: format!("worktree cleanup unconfirmed: {error}"),
                        stdout: Vec::new(),
                        stderr: Vec::new(),
                        state: platform_contracts_operation::ExecutionState::RunningOrCompleted,
                        exit_code: None,
                        timed_out: None,
                    }),
                }
            }.await;
            let _ = std::fs::remove_file(marker);
            let _ = std::fs::remove_file(receipt);
            let settled = result.is_ok()
                || matches!(
                    result,
                    Err(OperationError::ExecutionInterrupted {
                        state: ExecutionState::NotStarted,
                        ..
                    })
                );
            if let Some(mut lease) = inherited {
                // After confirmed exit, unlock even if another fork retained a copy.
                lease.handed_off = !settled;
            }
            control.complete_with(&flight, settled, || drop(guard.take()));
            result
        })
        .await
        .map_err(execution_error)?
    }
}

fn read_command_receipt(
    path: &Path,
    output: std::process::Output,
) -> Result<ExecResult, OperationError> {
    let receipt = std::fs::read(path).and_then(|bytes| {
        serde_json::from_slice::<(Option<i32>, bool)>(&bytes).map_err(std::io::Error::from)
    });
    match receipt {
        Ok((None, false)) if output.stdout.is_empty() => Err(not_started_with_stderr(
            "worktree command rejected before launch",
            output.stderr,
        )),
        Ok((exit_code, timed_out)) => Ok(ExecResult {
            stdout: output.stdout,
            stderr: output.stderr,
            exit_code: exit_code.map(crate::process_group::shell_exit_code),
            timed_out,
        }),
        Err(error) => Err(OperationError::ExecutionInterrupted {
            message: format!("worktree cleanup unconfirmed: {error}"),
            stdout: output.stdout,
            stderr: output.stderr,
            state: platform_contracts_operation::ExecutionState::RunningOrCompleted,
            exit_code: None,
            timed_out: None,
        }),
    }
}

#[async_trait]
impl OperationExecutionControl for WorktreeOperations {
    async fn begin_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.control.begin_turn(turn_id)
    }

    fn block_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.control.block_turn(turn_id);
        Ok(())
    }

    async fn cancel_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.control
            .drain_within(turn_id, false, CLEANUP_TIMEOUT)
            .await
    }

    async fn finish_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.control
            .drain_within(turn_id, true, CLEANUP_TIMEOUT)
            .await
    }
}

#[async_trait]
impl OperationFileSystem for WorktreeOperations {
    fn max_file_bytes(&self) -> Option<usize> {
        self.local.files().max_file_bytes()
    }

    async fn stat(&self, path: &BackendPath) -> Result<PathStat, OperationError> {
        let _lease = self.read_lease().await?;
        self.local.files().stat(&self.path(path)?).await
    }

    async fn read_bytes(&self, mut request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        let _lease = self.read_lease().await?;
        request.path = self.path(&request.path)?;
        self.local.files().read_bytes(request).await
    }

    async fn write_bytes(
        &self,
        mut request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        let _lease = self.write_lease(libc::LOCK_EX).await?;
        request.path = self.path(&request.path)?;
        self.local.files().write_bytes(request).await
    }

    async fn create_dir_all(&self, path: &BackendPath) -> Result<(), OperationError> {
        let _lease = self.write_lease(libc::LOCK_EX).await?;
        self.local.files().create_dir_all(&self.path(path)?).await
    }

    async fn temp_path(&self, mut request: TempPathRequest) -> Result<BackendPath, OperationError> {
        let _lease = self.write_lease(libc::LOCK_EX).await?;
        if [&request.prefix, &request.suffix]
            .into_iter()
            .flatten()
            .any(|part| part.contains('/'))
        {
            return Err(OperationError::InvalidPath {
                message: "temporary entry must be a single file name".into(),
            });
        }
        request.preferred_parent = Some(
            self.path(
                request
                    .preferred_parent
                    .as_ref()
                    .unwrap_or_else(|| self.workspace_root()),
            )?,
        );
        self.local.files().temp_path(request).await
    }
}

#[async_trait]
impl OperationSearch for WorktreeOperations {
    async fn glob(&self, mut request: GlobRequest) -> Result<Vec<BackendPath>, OperationError> {
        let _lease = self.read_lease().await?;
        request.base_dir = Some(
            self.path(
                request
                    .base_dir
                    .as_ref()
                    .unwrap_or_else(|| self.workspace_root()),
            )?,
        );
        self.local.search_operations().glob_with(
            request,
            &|path| Self::checked_path(&self.root, path).is_ok(),
            false,
        )
    }

    async fn grep(&self, mut request: GrepRequest) -> Result<GrepResult, OperationError> {
        let _lease = self.read_lease().await?;
        request.base_dir = self.path(&request.base_dir)?;
        self.local.search_operations().grep_with(
            request,
            &|path| Self::checked_path(&self.root, path).is_ok(),
            false,
        )
    }
}

#[async_trait]
impl OperationExport for WorktreeOperations {
    async fn export_file(
        &self,
        mut request: ExportFileRequest,
    ) -> Result<SharedExportedFileHandle, OperationError> {
        // Only the shared flock follows the exported handle. Its owner may
        // issue a conflicting command before dropping the last reader.
        let lease = self.read_lease().await?;
        request.path = self.path(&request.path)?;
        let path = PathBuf::from(&request.path.0);
        let handle = self.local.export().export_file(request).await?;
        let (lease, _guard) = lease;
        Ok(Arc::new(WorktreeExport {
            control: self.control.clone(),
            root: self.root.clone(),
            path,
            metadata: handle.metadata().clone(),
            lease: Arc::new(lease),
        }))
    }
}

struct WorktreeExport {
    control: Arc<CommandControl>,
    root: PathBuf,
    path: PathBuf,
    metadata: ExportedFileMeta,
    lease: Arc<HostLease>,
}

#[async_trait]
impl ExportedFileHandle for WorktreeExport {
    fn metadata(&self) -> &ExportedFileMeta {
        &self.metadata
    }

    async fn open_read(&self) -> Result<ExportedFileReader, OperationError> {
        self.control.check_context()?;
        let path = WorktreeOperations::checked_path(&self.root, &self.path)?;
        // Open synchronously under the lease, even if the caller cancels.
        let file =
            File::open(&path).map_err(|error| crate::local::io_error_for_path(&path, error))?;
        Ok(Box::new(WorktreeReader {
            file: tokio::fs::File::from_std(file),
            _lease: self.lease.clone(),
        }))
    }
}

// Callers may drop the export handle before consuming the stream.
struct WorktreeReader {
    file: tokio::fs::File,
    _lease: Arc<HostLease>,
}

impl AsyncRead for WorktreeReader {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().file).poll_read(cx, buf)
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
        self
    }
    fn search(&self) -> &dyn OperationSearch {
        self
    }
    fn exec(&self) -> &dyn OperationExec {
        self
    }
    fn export(&self) -> &dyn OperationExport {
        self
    }
    fn execution_control(&self) -> Option<&dyn OperationExecutionControl> {
        Some(self)
    }

    async fn shutdown(&self) -> Result<(), OperationError> {
        self.control.shutdown_commands_within(CLEANUP_TIMEOUT).await
    }
}

#[cfg(test)]
mod receipt_tests {
    use super::*;

    #[tokio::test]
    async fn unknown_cleanup_fences_direct_workspace_access() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("target");
        let backend = WorktreeOperations::new(root.clone(), root.clone(), None).unwrap();
        let source = root.join("export");
        std::fs::write(&source, b"source").unwrap();
        let handle = backend
            .export()
            .export_file(ExportFileRequest {
                path: BackendPath(source.display().to_string()),
                preferred_name: None,
            })
            .await
            .unwrap();
        handle.open_read().await.unwrap();
        backend.begin_turn("owner").await.unwrap();
        let flight = backend
            .control
            .register_operation(Some(platform_contracts_operation::OperationContext {
                turn_id: "owner".into(),
                operation_id: "command".into(),
            }))
            .unwrap();
        backend.block_turn("owner").unwrap();
        assert!(backend
            .files()
            .write_bytes(WriteBytesRequest {
                path: BackendPath(path.display().to_string()),
                content: vec![1],
                mode: platform_contracts_operation::capability::filesystem::WriteMode::Create,
            })
            .await
            .is_err());
        assert!(!path.exists());
        backend.control.complete(&flight, false);
        let path_arg = BackendPath(path.display().to_string());
        let write = backend
            .files()
            .write_bytes(WriteBytesRequest {
                path: path_arg.clone(),
                content: vec![1],
                mode: platform_contracts_operation::capability::filesystem::WriteMode::Create,
            })
            .await;
        let search = backend
            .search()
            .glob(GlobRequest {
                pattern: "*".into(),
                base_dir: None,
                limit: None,
            })
            .await;
        let export = backend
            .export()
            .export_file(ExportFileRequest {
                path: path_arg,
                preferred_name: None,
            })
            .await;
        for error in [
            write.err(),
            search.err(),
            export.err(),
            handle.open_read().await.err(),
        ] {
            assert!(error
                .unwrap()
                .to_string()
                .contains("command cleanup unconfirmed"));
        }
        assert!(!path.exists());
    }
}
