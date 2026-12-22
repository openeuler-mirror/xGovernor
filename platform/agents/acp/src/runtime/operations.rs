use super::*;
use crate::{Operation, Operations};
use platform_agent_support::{tool_output, with_operation_context};
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    BackendPath, OperationBackend, OperationContext,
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
        let mut bytes = result.stdout;
        bytes.extend(result.stderr);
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
        Ok(json!({"output":output,"truncated":truncated,
            "exitStatus":{"exitCode":result.exit_code,"timedOut":result.timed_out}}))
    }
}

pub(super) struct AcpOperations {
    pub limits: ToolLimits,
    pub backend: Arc<dyn OperationBackend>,
    pub permissions: Arc<AcpPermissions>,
    pub terminals: Mutex<HashMap<TerminalId, Terminal>>,
}

pub(super) struct Terminal {
    result: watch::Receiver<Option<Result<Value, Error>>>,
    task: JoinHandle<()>,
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
        let turn_id = self
            .permissions
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .filter(|turn| &turn.session == session && !turn.cancel.is_cancelled())
            .map(|turn| turn.id.clone())
            .ok_or_else(Error::invalid_params)?;
        let context = OperationContext {
            turn_id,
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
                let content = if let Some(lines) = self.limits.read_lines {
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
                let task = tokio::spawn(with_operation_context(context, async move {
                    let result = limits
                        .execute(backend.as_ref(), exec, request.output_byte_limit)
                        .await
                        .map_err(|_| Error::internal_error());
                    sender.send_replace(Some(result));
                }));
                self.terminals
                    .lock()
                    .await
                    .insert(id.clone(), Terminal { result, task });
                Ok(json!({"terminalId":id}))
            }
            Operation::TerminalOutput(request) => {
                let terminals = self.terminals.lock().await;
                let terminal = terminals
                    .get(&request.terminal_id)
                    .ok_or_else(Error::invalid_params)?;
                let output = terminal.result.borrow().clone();
                output.unwrap_or_else(|| Ok(json!({"output":"","truncated":false})))
            }
            Operation::WaitForExit(request) => {
                let mut result = self
                    .terminals
                    .lock()
                    .await
                    .get(&request.terminal_id)
                    .ok_or_else(Error::invalid_params)?
                    .result
                    .clone();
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
                let terminals = self.terminals.lock().await;
                terminals
                    .get(&request.terminal_id)
                    .ok_or_else(Error::invalid_params)?
                    .task
                    .abort();
                Ok(json!({}))
            }
            Operation::ReleaseTerminal(request) => {
                self.terminals.lock().await.remove(&request.terminal_id);
                Ok(json!({}))
            }
        }
    }
}
