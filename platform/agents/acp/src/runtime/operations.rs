use super::*;
use crate::{Operation, Operations};
use platform_agent_support::with_operation_context;
use platform_contracts_operation::{
    capability::{
        exec::ExecRequest,
        filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    },
    BackendPath, OperationBackend, OperationContext,
};
use serde_json::json;
use tokio::{sync::watch, task::JoinHandle};

pub(super) struct AcpOperations {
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
                let content: String = text
                    .split_inclusive('\n')
                    .skip(request.line.unwrap_or(1).saturating_sub(1) as usize)
                    .take(request.limit.map_or(usize::MAX, |limit| limit as usize))
                    .collect();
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
                let task = tokio::spawn(with_operation_context(context, async move {
                    let result = backend.exec().exec(ExecRequest {
                        command: request.command, args: request.args,
                        cwd: request.cwd.map(|path| BackendPath(path.to_string_lossy().into_owned())),
                        env: Some(request.env.into_iter().map(|variable| (variable.name, variable.value)).collect()),
                        ..Default::default()
                    }).await.map(|output| {
                        let mut bytes = output.stdout;
                        bytes.extend(output.stderr);
                        let overflow = request.output_byte_limit.map_or(0, |limit|
                            bytes.len().saturating_sub(usize::try_from(limit).unwrap_or(usize::MAX)));
                        json!({"output":String::from_utf8_lossy(&bytes[overflow..]),"truncated":overflow != 0,
                               "exitStatus":{"exitCode":output.exit_code}})
                    }).map_err(|_| Error::internal_error());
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
