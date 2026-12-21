use super::HELPER_PROTOCOL;
use super::{args, control::Control, DockerConfig};
use crate::exec_control::{not_started, not_started_with_stderr};
use crate::execution::OPERATION_CONTEXT;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use platform_contracts_operation::{
    capability::{exec::*, export::*, filesystem::*, path::*, search::*},
    *,
};
use serde_json::{json, Value};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf};

#[derive(Clone)]
pub(super) struct DockerBackend {
    config: Arc<DockerConfig>,
    container: String,
    workspace: BackendPath,
    home: BackendPath,
    control: Arc<Control>,
    expires_at_ms: Option<u64>,
}
fn failure(message: impl ToString) -> OperationError {
    OperationError::Transport {
        message: message.to_string(),
    }
}
impl DockerBackend {
    pub(super) fn new(
        config: Arc<DockerConfig>,
        container: String,
        workspace: String,
        expires_at_ms: Option<u64>,
        control: Arc<Control>,
    ) -> Self {
        Self {
            config,
            container,
            control,
            expires_at_ms,
            workspace: BackendPath(workspace),
            home: BackendPath("/home/agent".into()),
        }
    }
    async fn call(&self, request: Value) -> Result<Value, OperationError> {
        let epoch = self.control.generation.load(Ordering::SeqCst);
        let context = OPERATION_CONTEXT.try_with(Clone::clone).ok();
        let framed = matches!(request["op"].as_str(), Some("exec" | "grep"));
        let writes = matches!(
            request["op"].as_str(),
            Some("exec" | "write" | "mkdir" | "temp")
        );
        let backend = self.clone();
        crate::execution::supervise(move |stop| async move {
            backend
                .call_owned(request, epoch, context, framed, writes, stop)
                .await
        })
        .await
        .map_err(failure)?
    }

    async fn call_owned(
        &self,
        mut request: Value,
        epoch: u64,
        context: Option<OperationContext>,
        framed: bool,
        writes: bool,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<Value, OperationError> {
        let _guard = self.control.gate.lock().await;
        if self
            .expires_at_ms
            .is_some_and(|expiry| super::now_ms() >= expiry)
        {
            return Err(not_started("Docker environment has expired"));
        }
        if (framed || !writes)
            && stop.try_recv() != Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        {
            return Err(not_started("Docker command cancelled before dispatch"));
        }
        let changed = self.control.watch_generation(epoch).map_err(not_started)?;
        tokio::pin!(changed);
        if let Some(context) = context {
            let turn = self.control.turn.lock().unwrap();
            if !turn
                .as_ref()
                .is_some_and(|(id, cancelled)| id == &context.turn_id && !cancelled)
            {
                return Err(not_started("stale or cancelled tool context"));
            }
            request["operation_id"] = json!(context.operation_id);
            request["turn_id"] = json!(context.turn_id);
        }
        if self.control.state().map_err(not_started)? != "ready" {
            return Err(not_started(
                "container unavailable: cleanup or resource protection pending",
            ));
        }
        request["limits"] = json!(self.config.limits);
        request["limits"]["output_bytes"] = json!(self.config.output_limit());
        request["limits"]["file_bytes"] = json!(self.config.file_limit());
        request["limits"]["search_entries"] = json!(self.config.limits.search_entries);
        request["protocol"] = json!(HELPER_PROTOCOL);
        request["termination_grace_ms"] =
            json!(crate::process_group::TERMINATION_GRACE.as_millis() as u64);
        let input = Some(serde_json::to_vec(&request).map_err(not_started)?);
        if writes {
            self.control.set("executing").map_err(not_started)?;
        }
        let argv = self.helper_args();
        let output = if framed {
            let stopped = async {
                tokio::select! { _ = &mut stop => {}, _ = &mut changed => {} }
            };
            self.config
                .run_with_stop(&argv, input, None, true, stopped)
                .await
                .map_err(failure)
        } else {
            tokio::select! {
                output = self.config.run(&argv, input, None) => output.map_err(failure),
                _ = &mut changed => Err(failure("container operation cancelled")),
                _ = &mut stop, if !writes => Err(failure("read-only Docker operation cancelled")),
            }
        };
        let response = output.and_then(|output| {
            if !output.status.success() {
                return Err(failure(String::from_utf8_lossy(&output.stderr)));
            }
            serde_json::from_slice::<Value>(&output.stdout).map_err(failure)
        });
        let response = match response {
            Ok(response) => response,
            Err(error) if !writes => return Err(error),
            Err(error) => {
                self.mark_cleanup()?;
                return Err(interrupted(error.to_string(), vec![], vec![]));
            }
        };
        let value = &response["value"];
        if let Some(reason) = value["cleanup_error"].as_str() {
            if writes {
                self.mark_cleanup()?;
            }
            return Err(interrupted(
                reason.into(),
                output_bytes(value, "stdout")?,
                output_bytes(value, "stderr")?,
            ));
        }
        if self.control.state().map_err(failure)? == "executing" {
            self.control.set("ready").map_err(failure)?;
        }
        if response["ok"] == true {
            return Ok(response["value"].clone());
        }
        let path = request["path"].as_str().unwrap_or("").to_string();
        Err(match response["code"].as_str() {
            Some("not_found") => OperationError::NotFound { path },
            Some("already_exists") => OperationError::AlreadyExists { path },
            Some("permission_denied") => OperationError::PermissionDenied { path },
            Some("not_directory") => OperationError::NotDirectory { path },
            Some("not_file") => OperationError::NotFile { path },
            _ => OperationError::ExecutionFailed {
                message: response["message"]
                    .as_str()
                    .unwrap_or("invalid helper response")
                    .into(),
            },
        })
    }
    fn mark_cleanup(&self) -> Result<(), OperationError> {
        if self.control.state().map_err(failure)? == "executing" {
            self.control.set("cleanup").map_err(failure)?;
        }
        Ok(())
    }

    fn helper_args(&self) -> Vec<String> {
        args(&[
            "exec",
            "-i",
            "--user",
            &self.config.tool_user,
            &self.container,
            "/usr/local/bin/python3",
            "-I",
            "/usr/local/lib/xgovernor/helper.py",
        ])
    }

    pub(super) async fn health(&self) -> Result<(), OperationError> {
        let hello = self.call(json!({"op":"hello"})).await?;
        if hello["protocol"] != HELPER_PROTOCOL
            || hello["exec_stdin"] != true
            || hello["uid"] != self.config.tool_uid()
        {
            return Err(failure("incompatible Docker helper; the container must run it as the configured tool user; rebuild the tool image or reinstall the bootstrap package"));
        }
        let stat = self.stat(&self.workspace).await?;
        if stat.exists && stat.kind == Some(PathKind::Directory) {
            Ok(())
        } else {
            Err(failure("Docker workspace missing"))
        }
    }
}
fn interrupted(message: String, stdout: Vec<u8>, stderr: Vec<u8>) -> OperationError {
    OperationError::ExecutionInterrupted {
        message,
        stdout,
        stderr,
        state: ExecutionState::RunningOrCompleted,
        exit_code: None,
        timed_out: None,
    }
}

fn output_bytes(value: &Value, stream: &str) -> Result<Vec<u8>, OperationError> {
    STANDARD
        .decode(
            value[stream]
                .as_str()
                .ok_or_else(|| failure(format!("missing {stream}")))?,
        )
        .map_err(failure)
}

#[async_trait]
impl OperationBackend for DockerBackend {
    fn backend_id(&self) -> &str {
        "docker"
    }
    fn capabilities(&self) -> OperationBackendCapabilities {
        OperationBackendCapabilities {
            supports_atomic_write: true,
            supports_grep: true,
            supports_export_file: true,
            supports_lsp: false,
        }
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
        self.control.set("closing").map_err(failure)?;
        self.control.invalidate();
        Ok(())
    }
}
#[async_trait]
impl OperationExecutionControl for DockerBackend {
    async fn begin_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        let _guard = self.control.gate.lock().await;
        if self.control.state().map_err(failure)? != "ready" {
            return Err(failure("Docker cleanup or resource protection pending"));
        }
        *self.control.turn.lock().unwrap() = Some((turn_id.into(), false));
        Ok(())
    }
    fn block_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        let mut turn = self.control.turn.lock().unwrap();
        if let Some((id, cancelled)) = turn.as_mut() {
            if id == turn_id {
                *cancelled = true;
                self.control.invalidate();
            }
        }
        Ok(())
    }
    async fn cancel_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        self.block_turn(turn_id)?;
        self.finish_turn(turn_id).await
    }
    async fn finish_turn(&self, turn_id: &str) -> Result<(), OperationError> {
        if !self
            .control
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|(id, _)| id == turn_id)
        {
            return Ok(());
        }
        let _guard =
            tokio::time::timeout(crate::exec_control::CLEANUP_WAIT, self.control.gate.lock())
                .await
                .map_err(|_| failure("Docker command cleanup unconfirmed"))?;
        if matches!(
            self.control.state().map_err(failure)?.as_str(),
            "executing" | "cleanup"
        ) {
            return Err(failure("Docker command cleanup unconfirmed"));
        }
        let mut turn = self.control.turn.lock().unwrap();
        if turn.as_ref().is_some_and(|(id, _)| id == turn_id) {
            *turn = None;
        }
        Ok(())
    }
}
#[async_trait]
impl OperationExec for DockerBackend {
    fn default_shell(&self) -> Option<&str> {
        Some("/bin/bash")
    }
    async fn exec(&self, request: ExecRequest) -> Result<ExecResult, OperationError> {
        let timeout = request
            .timeout_ms
            .filter(|ms| *ms != 0)
            .or(self.config.limits.timeout_ms);
        if timeout.is_some_and(|timeout| {
            self.config
                .limits
                .max_timeout_ms
                .is_some_and(|max| timeout > max)
        }) || request.command.is_empty()
            || request.extra.is_some()
        {
            return Err(OperationError::Unsupported {
                message: "invalid timeout, empty command or unsupported exec extra".into(),
            });
        }
        let timeout =
            platform_deployment::limits::min_limit(timeout, self.config.limits.max_timeout_ms);
        if request.shell.is_some() && !request.args.is_empty() {
            return Err(not_started("shell execution does not support args"));
        }
        let env: std::collections::BTreeMap<_, _> =
            request.env.unwrap_or_default().into_iter().collect();
        let value = self.call(json!({"op":"exec", "command":request.command,"args":request.args,"shell":request.shell,
            "cwd":request.cwd.unwrap_or_else(|| self.workspace.clone()).0,"env":env,"timeout_ms":timeout})).await?;
        let stdout = output_bytes(&value, "stdout")?;
        let stderr = output_bytes(&value, "stderr")?;
        let exit_code = value["exit_code"]
            .as_i64()
            .and_then(|code| i32::try_from(code).ok());
        let Some(exit_code) = exit_code else {
            if value.get("exit_code").is_some_and(Value::is_null)
                && value["timed_out"] == false
                && stdout.is_empty()
            {
                return Err(not_started_with_stderr(
                    "Docker command rejected before launch",
                    stderr,
                ));
            }
            return Err(interrupted(
                "Docker helper did not report a command exit code".into(),
                stdout,
                stderr,
            ));
        };
        Ok(ExecResult {
            stdout,
            stderr,
            exit_code: Some(crate::process_group::shell_exit_code(exit_code)),
            timed_out: value["timed_out"]
                .as_bool()
                .ok_or_else(|| failure("missing timeout result"))?,
        })
    }
}
#[async_trait]
impl OperationPathResolver for DockerBackend {
    fn workspace_root(&self) -> &BackendPath {
        &self.workspace
    }
    fn home_dir(&self) -> Option<&BackendPath> {
        Some(&self.home)
    }
    async fn resolve_path(
        &self,
        request: ResolvePathRequest,
    ) -> Result<BackendPath, OperationError> {
        let base = match request.base {
            ResolveBase::WorkspaceRoot => self.workspace.0.clone(),
            ResolveBase::HomeDir => self.home.0.clone(),
            ResolveBase::Explicit(path) => path.0,
        };
        let value = self
            .call(json!({"op":"resolve","base":base,"path":request.raw_path}))
            .await?;
        Ok(BackendPath(
            value
                .as_str()
                .ok_or_else(|| failure("invalid path result"))?
                .into(),
        ))
    }
}
#[async_trait]
impl OperationFileSystem for DockerBackend {
    fn max_file_bytes(&self) -> Option<usize> {
        self.config.file_limit()
    }

    async fn stat(&self, path: &BackendPath) -> Result<PathStat, OperationError> {
        let value = self.call(json!({"op":"stat","path":path.0})).await?;
        Ok(PathStat {
            exists: value["exists"].as_bool().unwrap_or(false),
            kind: match value["kind"].as_str() {
                Some("file") => Some(PathKind::File),
                Some("directory") => Some(PathKind::Directory),
                Some("symlink") => Some(PathKind::Symlink),
                Some(_) => Some(PathKind::Other),
                None => None,
            },
            size_bytes: value["size"].as_u64(),
            modified_at: None,
        })
    }
    async fn read_bytes(&self, request: ReadBytesRequest) -> Result<Vec<u8>, OperationError> {
        let value = self
            .call(json!({"op":"read","path":request.path.0}))
            .await?;
        STANDARD
            .decode(
                value
                    .as_str()
                    .ok_or_else(|| failure("invalid read result"))?,
            )
            .map_err(failure)
    }
    async fn write_bytes(
        &self,
        request: WriteBytesRequest,
    ) -> Result<WriteBytesOutcome, OperationError> {
        let mode = match request.mode {
            WriteMode::Create => "create",
            WriteMode::Overwrite => "overwrite",
            WriteMode::AtomicOverwrite => "atomic",
        };
        let value = self.call(json!({"op":"write","path":request.path.0,"content":STANDARD.encode(request.content),"mode":mode})).await?;
        Ok(WriteBytesOutcome {
            path: request.path,
            created: value["created"]
                .as_bool()
                .ok_or_else(|| failure("invalid write result"))?,
        })
    }
    async fn create_dir_all(&self, path: &BackendPath) -> Result<(), OperationError> {
        self.call(json!({"op":"mkdir","path":path.0})).await?;
        Ok(())
    }
    async fn temp_path(&self, request: TempPathRequest) -> Result<BackendPath, OperationError> {
        let kind = match request.kind {
            TempPathKind::File => "file",
            TempPathKind::Directory => "directory",
        };
        let value = self.call(json!({"op":"temp","kind":kind,"parent":request.preferred_parent.map(|p|p.0),"prefix":request.prefix,"suffix":request.suffix})).await?;
        Ok(BackendPath(
            value
                .as_str()
                .ok_or_else(|| failure("invalid temp result"))?
                .into(),
        ))
    }
}
#[async_trait]
impl OperationSearch for DockerBackend {
    async fn glob(&self, request: GlobRequest) -> Result<Vec<BackendPath>, OperationError> {
        let value = self.call(json!({"op":"glob","pattern":request.pattern,"base":request.base_dir.unwrap_or_else(||self.workspace.clone()).0,"limit":request.limit})).await?;
        let paths = search_entries(value)?;
        Ok(paths.into_iter().map(BackendPath).collect())
    }
    async fn grep(&self, request: GrepRequest) -> Result<GrepResult, OperationError> {
        let mode = match request.mode {
            GrepMode::FilesWithMatches => "files",
            GrepMode::Content => "content",
            GrepMode::Count => "count",
        };
        let value = self.call(json!({"op":"grep","query":request.query,"base":request.base_dir.0,"include":request.include,"mode":mode,"limit":request.head_limit})).await?;
        Ok(GrepResult {
            entries: search_entries(value)?,
        })
    }
}
fn search_entries(mut response: Value) -> Result<Vec<String>, OperationError> {
    if response["truncated"] == true {
        return Err(OperationError::SearchTruncated {
            message: response["message"]
                .as_str()
                .unwrap_or("Docker search results were truncated")
                .into(),
        });
    }
    serde_json::from_value(response["entries"].take()).map_err(failure)
}

struct FileExport {
    meta: ExportedFileMeta,
    backend: DockerBackend,
    path: BackendPath,
    generation: u64,
}

struct DockerExportReader {
    stdout: tokio::process::ChildStdout,
    completion: Option<tokio::task::JoinHandle<io::Result<()>>>,
}

impl Drop for DockerExportReader {
    fn drop(&mut self) {
        if let Some(completion) = &self.completion {
            completion.abort();
        }
    }
}

impl AsyncRead for DockerExportReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        match Pin::new(&mut self.stdout).poll_read(cx, buf) {
            Poll::Ready(Ok(())) if before == buf.filled().len() => match self.completion.as_mut() {
                Some(completion) => {
                    let result = std::task::ready!(Pin::new(completion).poll(cx));
                    self.completion = None;
                    Poll::Ready(result.map_err(io::Error::other).and_then(|result| result))
                }
                None => Poll::Ready(Ok(())),
            },
            result => result,
        }
    }
}

#[async_trait]
impl ExportedFileHandle for FileExport {
    fn metadata(&self) -> &ExportedFileMeta {
        &self.meta
    }

    async fn open_read(&self) -> Result<ExportedFileReader, OperationError> {
        let control = self.backend.control.clone();
        let generation = self.generation;
        let gate = control.gate.clone().lock_owned().await;
        if self.generation != control.generation.load(Ordering::SeqCst)
            || control.state().map_err(failure)? != "ready"
        {
            return Err(failure("Docker export belongs to an unavailable container"));
        }
        let mut child = self
            .backend
            .config
            .command(&self.backend.helper_args())
            .spawn()
            .map_err(failure)?;
        let request = serde_json::to_vec(
            &json!({"op":"export", "protocol":HELPER_PROTOCOL, "path":self.path.0}),
        )
        .map_err(failure)?;
        child
            .stdin
            .take()
            .expect("piped input")
            .write_all(&request)
            .await
            .map_err(failure)?;
        let stdout = child.stdout.take().expect("piped output");
        let mut stderr = child.stderr.take().expect("piped diagnostics");
        let completion = tokio::spawn(async move {
            let _gate = gate;
            let mut diagnostics = Vec::new();
            let retired = control
                .watch_generation(generation)
                .map_err(io::Error::other)?;
            let (status, _) = tokio::select! {
                biased;
                result = async { tokio::try_join!(child.wait(), stderr.read_to_end(&mut diagnostics)) } => result?,
                _ = retired => return Err(io::Error::other("Docker export generation retired")),
            };
            if !status.success() {
                return Err(io::Error::other(format!(
                    "Docker export failed: {}",
                    String::from_utf8_lossy(&diagnostics).trim()
                )));
            }
            Ok(())
        });
        Ok(Box::new(DockerExportReader {
            stdout,
            completion: Some(completion),
        }))
    }
}

#[async_trait]
impl OperationExport for DockerBackend {
    async fn export_file(
        &self,
        request: ExportFileRequest,
    ) -> Result<SharedExportedFileHandle, OperationError> {
        let generation = self.control.generation.load(Ordering::SeqCst);
        let stat = self.stat(&request.path).await?;
        if !stat.exists {
            return Err(OperationError::NotFound {
                path: request.path.0,
            });
        }
        if stat.kind != Some(PathKind::File) {
            return Err(OperationError::NotFile {
                path: request.path.0,
            });
        }
        Ok(Arc::new(FileExport {
            meta: ExportedFileMeta {
                file_name: request
                    .preferred_name
                    .unwrap_or_else(|| request.path.0.rsplit('/').next().unwrap_or("file").into()),
                size_bytes: stat.size_bytes,
                media_type: None,
            },
            backend: self.clone(),
            path: request.path,
            generation,
        }))
    }
}
