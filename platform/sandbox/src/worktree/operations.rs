use std::{
    fs::{File, OpenOptions},
    os::fd::AsRawFd,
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
use tokio::io::AsyncWriteExt;

use super::{io, KIND};
use crate::exec_control::{
    classify_before_dispatch, not_started, not_started_with_stderr, CommandControl,
};
use crate::execution::OPERATION_CONTEXT;

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(8);

pub(super) struct WorktreeOperations {
    local: Arc<crate::local::LocalOperationBackend>,
    control: Arc<CommandControl>,
    root: PathBuf,
    scratch: PathBuf,
}

impl WorktreeOperations {
    pub(super) fn new(workspace: PathBuf, scratch: PathBuf) -> super::Result<Self> {
        let local = crate::local::build_local_backend(
            workspace,
            std::env::home_dir(),
            None,
            Some("/bin/bash".into()),
            None,
        )
        .map_err(super::failure)?;
        Ok(Self {
            root: PathBuf::from(&local.paths().workspace_root().0),
            local,
            control: Default::default(),
            scratch,
        })
    }

    fn checked_path(&self, path: &Path) -> Result<PathBuf, OperationError> {
        let path = crate::local::normalize_absolute_host_path(&self.root.join(path))?;
        let denied = || OperationError::PermissionDenied {
            path: path.display().to_string(),
        };
        if !path.starts_with(&self.root) {
            return Err(denied());
        }
        for ancestor in path.ancestors() {
            match std::fs::canonicalize(ancestor) {
                Ok(resolved) if resolved.starts_with(&self.root) => return Ok(path),
                Ok(_) => return Err(denied()),
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound && !ancestor.is_symlink() => {}
                Err(error) => return Err(crate::local::io_error_for_path(ancestor, error)),
            }
        }
        Err(denied())
    }

    fn path(&self, path: &BackendPath) -> Result<BackendPath, OperationError> {
        self.checked_path(Path::new(&path.0))
            .map(|path| BackendPath(path.to_string_lossy().into_owned()))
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
        self.control.check_context()?;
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
        let cwd = request.cwd.unwrap_or_else(|| self.workspace_root().clone());
        let command = match request.shell {
            Some(shell) if request.args.is_empty() => vec![shell, "-c".into(), request.command],
            Some(_) => return Err(not_started("shell execution does not support args")),
            None => std::iter::once(request.command)
                .chain(request.args)
                .collect(),
        };
        let mut args = vec![
            "-I".into(),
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
            self.scratch
                .join("execution.lock")
                .to_string_lossy()
                .into_owned(),
            marker.to_string_lossy().into_owned(),
            receipt.to_string_lossy().into_owned(),
            request.timeout_ms.unwrap_or(0).to_string(),
            crate::process_group::TERMINATION_GRACE
                .as_millis()
                .to_string(),
        ];
        args.extend(command);
        let env = serde_json::to_vec(&env).map_err(not_started)?;
        let mut helper = self
            .local
            .prepare_command(&ExecRequest {
                command: "python3".into(),
                args,
                cwd: Some(self.path(&cwd).map_err(classify_before_dispatch)?),
                ..Default::default()
            })
            .map_err(classify_before_dispatch)?;
        helper.stdin(std::process::Stdio::piped());
        let control = self.control.clone();
        let flight = control.register_exclusive(context)?;
        crate::execution::supervise(move |stopped| async move {
            let mut child = match helper.spawn() {
                Ok(child) => child,
                Err(error) => {
                    control.complete(&flight, true);
                    return Err(not_started(error));
                }
            };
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
            control.complete(&flight, settled);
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
        self.control.check_context()?;
        self.local.files().stat(&self.path(path)?).await
    }

    async fn read_bytes(&self, mut request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        self.control.check_context()?;
        request.path = self.path(&request.path)?;
        self.local.files().read_bytes(request).await
    }

    async fn write_bytes(
        &self,
        mut request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        self.control.check_context()?;
        request.path = self.path(&request.path)?;
        self.local.files().write_bytes(request).await
    }

    async fn create_dir_all(&self, path: &BackendPath) -> Result<(), OperationError> {
        self.control.check_context()?;
        self.local.files().create_dir_all(&self.path(path)?).await
    }

    async fn temp_path(&self, mut request: TempPathRequest) -> Result<BackendPath, OperationError> {
        self.control.check_context()?;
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
        self.control.check_context()?;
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
            &|path| self.checked_path(path).is_ok(),
            false,
        )
    }

    async fn grep(&self, mut request: GrepRequest) -> Result<GrepResult, OperationError> {
        self.control.check_context()?;
        request.base_dir = self.path(&request.base_dir)?;
        self.local.search_operations().grep_with(
            request,
            &|path| self.checked_path(path).is_ok(),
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
        self.control.check_context()?;
        request.path = self.path(&request.path)?;
        let handle = self.local.export().export_file(request).await?;
        Ok(Arc::new(WorktreeExport {
            control: self.control.clone(),
            handle,
        }))
    }
}

struct WorktreeExport {
    control: Arc<CommandControl>,
    handle: SharedExportedFileHandle,
}

#[async_trait]
impl ExportedFileHandle for WorktreeExport {
    fn metadata(&self) -> &ExportedFileMeta {
        self.handle.metadata()
    }

    async fn open_read(&self) -> Result<ExportedFileReader, OperationError> {
        self.control.check_context()?;
        self.handle.open_read().await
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
    use std::os::unix::process::ExitStatusExt;

    #[tokio::test]
    async fn concurrent_worktree_command_is_rejected_without_adding_a_flight() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let backend = WorktreeOperations::new(root.clone(), root).unwrap();
        let running = backend.control.register_exclusive(None).unwrap();

        let error = OperationBackend::exec(&backend)
            .exec(ExecRequest {
                command: "false".into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(error, OperationError::ExecutionInterrupted {
            state: ExecutionState::NotStarted, message, ..
        } if message == "another worktree command is active"));

        backend.control.complete(&running, true);
        backend.begin_turn("next").await.unwrap();
        backend.finish_turn("next").await.unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn worktree_guard_reports_lock_rejection_and_releases_its_flight() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let backend = WorktreeOperations::new(root.clone(), root.clone()).unwrap();
        let lease = branch_lease(&root).unwrap();

        let error = OperationBackend::exec(&backend)
            .exec(ExecRequest {
                command: "false".into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            }
        ));

        drop(lease);
        let error = OperationBackend::exec(&backend)
            .exec(ExecRequest {
                command: root.join("missing-command").to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(error, OperationError::ExecutionInterrupted {
            state: ExecutionState::NotStarted, stderr, ..
        } if !stderr.is_empty()));
        backend.begin_turn("next").await.unwrap();
        backend.finish_turn("next").await.unwrap();
    }

    #[tokio::test]
    async fn unknown_cleanup_fences_direct_workspace_access() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("target");
        let backend = WorktreeOperations::new(root.clone(), root.clone()).unwrap();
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
            .register_exclusive(Some(platform_contracts_operation::OperationContext {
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

    #[test]
    fn missing_and_invalid_receipts_keep_both_output_streams() {
        let dir = tempfile::tempdir().unwrap();
        let receipt = dir.path().join("receipt");
        for content in [None, Some(&b"["[..])] {
            if let Some(content) = content {
                std::fs::write(&receipt, content).unwrap();
            }
            let error = read_command_receipt(
                &receipt,
                std::process::Output {
                    status: std::process::ExitStatus::from_raw(0),
                    stdout: b"partial".to_vec(),
                    stderr: b"diagnostic".to_vec(),
                },
            )
            .unwrap_err();
            assert!(matches!(error, OperationError::ExecutionInterrupted {
                state: platform_contracts_operation::ExecutionState::RunningOrCompleted,
        exit_code: None,
        timed_out: None,
                stdout, stderr, ..
            } if stdout == b"partial" && stderr == b"diagnostic"));
        }
    }
}
