use super::*;
use crate::{Operation, Operations};
use platform_agent_support::{tool_output, with_operation_context};
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    BackendPath, ExecutionState, OperationBackend, OperationContext, OperationError,
};
use serde_json::json;
use tokio::{sync::watch, task::JoinHandle};

#[derive(Clone, Copy, Default)]
pub struct ToolLimits {
    pub terminal: TerminalLimits,
    pub read_lines: Option<usize>,
    pub tool_output_bytes: Option<usize>,
}

#[derive(Clone, Copy, Default)]
pub struct TerminalLimits {
    pub timeout_ms: Option<u64>,
    pub output: (&'static str, Option<usize>),
}

impl TerminalLimits {
    pub async fn execute(
        self,
        backend: &dyn OperationBackend,
        mut request: ExecRequest,
        requested_bytes: Option<u64>,
    ) -> Result<Value, platform_contracts_operation::OperationError> {
        request.timeout_ms = self.timeout_ms;
        let result = backend.exec().exec(request).await?;
        Ok(self.output(
            result.stdout,
            result.stderr,
            requested_bytes,
            false,
            json!({"exitCode":result.exit_code,"timedOut":result.timed_out}),
        ))
    }

    fn output(
        &self,
        mut bytes: Vec<u8>,
        stderr: Vec<u8>,
        requested_bytes: Option<u64>,
        interrupted: bool,
        status: Value,
    ) -> Value {
        bytes.extend(stderr);
        let (mut output, mut truncated) = tool_output::bytes(
            String::from_utf8_lossy(&bytes).into_owned(),
            self.output.1,
            self.output.0,
            true,
        );
        // The ACP byte budget also covers the deployment's truncation marker.
        if let Some(limit) = requested_bytes.and_then(|n| usize::try_from(n).ok()) {
            let mut start = output.len().saturating_sub(limit);
            while !output.is_char_boundary(start) {
                start += 1;
            }
            output.drain(..start);
            truncated |= start != 0;
        }
        json!({"output":output,"truncated":truncated || interrupted,"exitStatus":status})
    }
}

pub(super) struct AcpOperations {
    pub limits: ToolLimits,
    pub backend: Arc<dyn OperationBackend>,
    pub permissions: Arc<AcpPermissions>,
}

type Receipt = watch::Receiver<Option<Result<Value, Error>>>;

pub(super) struct Terminal {
    result: Receipt,
    task: JoinHandle<()>,
}

impl ActiveTurn {
    pub(super) fn block(&self, backend: &dyn OperationBackend) -> Result<(), OperationError> {
        let blocked = backend.block_turn(&self.id);
        self.cancel.cancel();
        blocked
    }

    // Concurrent cleanup requests and the final turn event share one confirmation.
    pub(super) async fn drain(&self, backend: &dyn OperationBackend) -> bool {
        *self
            .drained
            .get_or_init(|| async {
                if backend.execution_control().is_none() {
                    return self
                        .terminals
                        .lock()
                        .await
                        .values()
                        .all(|t| t.result.borrow().is_some());
                }
                backend.cancel_turn(&self.id).await.is_ok()
            })
            .await
    }

    async fn receipt(&self, id: &TerminalId) -> Result<Receipt, Error> {
        self.terminals
            .lock()
            .await
            .get(id)
            .map(|terminal| terminal.result.clone())
            .ok_or_else(Error::invalid_params)
    }

    async fn confirm_stop(&self, backend: &dyn OperationBackend) -> Result<(), Error> {
        // Only the turn-wide drain can confirm cleanup without an exit receipt.
        if !self.cancel.is_cancelled() {
            let _ = self.block(backend);
        }
        if !self.drain(backend).await {
            return Err(unknown());
        }
        Ok(())
    }

    async fn terminal_result(
        &self,
        backend: &dyn OperationBackend,
        limits: TerminalLimits,
        requested_bytes: Option<u64>,
        result: Result<Value, OperationError>,
    ) -> Result<Value, Error> {
        match result {
            Ok(output) => Ok(output),
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::RunningOrCompleted,
                stdout,
                stderr,
                exit_code,
                timed_out,
                ..
            }) => {
                self.confirm_stop(backend).await?;
                Ok(limits.output(
                    stdout,
                    stderr,
                    requested_bytes,
                    true,
                    json!({"exitCode":exit_code,"timedOut":timed_out}),
                ))
            }
            Err(OperationError::Transport { .. }) => {
                self.confirm_stop(backend).await?;
                Err(Error::internal_error())
            }
            Err(OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            }) if self.cancel.is_cancelled() => {
                Ok(json!({"output":"","truncated":false,"exitStatus":{"exitCode":null}}))
            }
            Err(_) => Err(Error::internal_error()),
        }
    }

    async fn stop(&self, backend: &dyn OperationBackend, id: &TerminalId) -> Result<(), Error> {
        let mut receipt = self.receipt(id).await?;
        if receipt.borrow().is_none() || self.cancel.is_cancelled() {
            self.confirm_stop(backend).await?;
        }
        receipt
            .wait_for(Option::is_some)
            .await
            .map_err(|_| unknown())?;
        Ok(())
    }
}

fn unknown() -> Error {
    Error::new(-32603, "Terminal cleanup unconfirmed")
}

impl Drop for Terminal {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl AcpOperations {
    pub fn cwd(&self) -> &Path {
        Path::new(&self.backend.paths().workspace_root().0)
    }
}

#[async_trait]
impl Operations for AcpOperations {
    async fn operate(&self, operation: Operation) -> Result<Value, Error> {
        let session = match &operation {
            Operation::ReadFile(r) => &r.session_id,
            Operation::WriteFile(r) => &r.session_id,
            Operation::CreateTerminal(r) => &r.session_id,
            Operation::WaitForExit(r) => &r.session_id,
            Operation::TerminalOutput(r) => &r.session_id,
            Operation::KillTerminal(r) => &r.session_id,
            Operation::ReleaseTerminal(r) => &r.session_id,
        };
        let turn = self
            .permissions
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .filter(|turn| &turn.session == session)
            .cloned()
            .ok_or_else(Error::invalid_params)?;
        if turn.cancel.is_cancelled()
            && matches!(
                operation,
                Operation::ReadFile(_) | Operation::WriteFile(_) | Operation::CreateTerminal(_)
            )
        {
            return Err(Error::invalid_params());
        }
        let context = OperationContext {
            turn_id: turn.id.clone(),
            operation_id: uuid::Uuid::new_v4().to_string(),
        };
        match operation {
            Operation::ReadFile(request) => {
                let bytes = with_operation_context(
                    context,
                    self.backend.files().read_bytes(ReadBytesRequest {
                        path: BackendPath(request.path.to_string_lossy().into_owned()),
                    }),
                )
                .await
                .map_err(|_| Error::internal_error())?;
                let text = String::from_utf8(bytes).map_err(|_| Error::invalid_params())?;
                let offset = request.line.unwrap_or(1).saturating_sub(1) as usize;
                let requested = request.limit.map(|n| n as usize);
                let bytes = self.limits.tool_output_bytes;
                let content = if request.line.is_none() && requested.is_none() {
                    if bytes.is_some_and(|limit| text.len() > limit) {
                        return Err(Error::new(-32602, "Full file exceeds tool_output_bytes"));
                    }
                    if self
                        .limits
                        .read_lines
                        .is_some_and(|limit| text.lines().nth(limit).is_some())
                    {
                        return Err(Error::new(-32602, "Full file exceeds read_lines"));
                    }
                    text
                } else if let Some(lines) = self.limits.read_lines {
                    tool_output::text_lines(&text, offset, requested, Some(lines), bytes)
                } else {
                    let page = text.split_inclusive('\n').skip(offset);
                    let page = page.take(requested.unwrap_or(usize::MAX)).collect();
                    tool_output::bytes(page, bytes, "tool_output_bytes", false).0
                };
                Ok(json!({"content":content}))
            }
            Operation::WriteFile(request) => {
                with_operation_context(
                    context,
                    self.backend.files().write_bytes(WriteBytesRequest {
                        path: BackendPath(request.path.to_string_lossy().into_owned()),
                        content: request.content.into_bytes(),
                        mode: WriteMode::AtomicOverwrite,
                    }),
                )
                .await
                .map_err(|_| Error::internal_error())?;
                Ok(json!({}))
            }
            Operation::CreateTerminal(request) => {
                let id = TerminalId::new(context.operation_id.clone());
                let backend = self.backend.clone();
                let (sender, result) = watch::channel(None);
                let limits = self.limits.terminal;
                let exec = ExecRequest {
                    command: request.command,
                    args: request.args,
                    cwd: request
                        .cwd
                        .map(|path| BackendPath(path.to_string_lossy().into_owned())),
                    env: Some(request.env.into_iter().map(|v| (v.name, v.value)).collect()),
                    ..Default::default()
                };
                let mut terminals = turn.terminals.lock().await;
                if turn.cancel.is_cancelled() {
                    return Err(Error::invalid_params());
                }
                let active = Arc::downgrade(&turn);
                let task = tokio::spawn(with_operation_context(context, async move {
                    let result = limits
                        .execute(backend.as_ref(), exec, request.output_byte_limit)
                        .await;
                    let Some(turn) = active.upgrade() else { return };
                    let result = turn
                        .terminal_result(
                            backend.as_ref(),
                            limits,
                            request.output_byte_limit,
                            result,
                        )
                        .await;
                    sender.send_replace(Some(result));
                }));
                terminals.insert(id.clone(), Terminal { result, task });
                Ok(json!({"terminalId":id}))
            }
            Operation::TerminalOutput(request) => {
                let result = turn.receipt(&request.terminal_id).await?;
                let output = result.borrow().clone();
                output.unwrap_or_else(|| Ok(json!({"output":"","truncated":false})))
            }
            Operation::WaitForExit(request) => {
                let mut result = turn.receipt(&request.terminal_id).await?;
                let result = result
                    .wait_for(Option::is_some)
                    .await
                    .map_err(|_| Error::internal_error())?;
                result
                    .clone()
                    .unwrap()
                    .map(|result| result["exitStatus"].clone())
            }
            Operation::KillTerminal(request) => {
                turn.stop(self.backend.as_ref(), &request.terminal_id)
                    .await?;
                Ok(json!({}))
            }
            Operation::ReleaseTerminal(request) => {
                turn.stop(self.backend.as_ref(), &request.terminal_id)
                    .await?;
                turn.terminals.lock().await.remove(&request.terminal_id);
                Ok(json!({}))
            }
        }
    }
}
