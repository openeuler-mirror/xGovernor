use platform_agent_support::{with_operation_context, OperationExecutionExt};
use platform_contracts_operation::{
    capability::exec::ExecRequest, ExecutionState, OperationBackend, OperationContext,
    OperationError,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    path::{Component, Path},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::{
    sync::{watch, OnceCell},
    task::JoinSet,
};

const FILE_LIMIT: usize = 1024 * 1024;
const MAX_TERMINALS: usize = 32;

#[derive(Clone, Copy)]
pub enum CallbackError {
    Denied,
    Unknown,
}

impl CallbackError {
    pub fn response(self) -> Value {
        match self {
            Self::Denied => json!({"code":-32000,"message":"workspace operation rejected"}),
            Self::Unknown => json!({"code":-32603,"message":"workspace operation result unknown"}),
        }
    }
}

type Callback = Result<Value, CallbackError>;

#[derive(Clone)]
struct TerminalOutput {
    output: String,
    truncated: bool,
    exit_code: Option<i32>,
}

type Terminal = watch::Receiver<Option<Result<TerminalOutput, CallbackError>>>;

pub struct TurnOperations {
    pub backend: Arc<dyn OperationBackend>,
    pub turn_id: String,
    pub coding: bool,
    pub stopping: AtomicBool,
    pub terminal_interrupted: AtomicBool,
    pub cancel_prompt: tokio_util::sync::CancellationToken,
    pub uncertain: AtomicBool,
    cancelled: OnceCell<Result<(), CallbackError>>,
}

impl TurnOperations {
    pub fn new(
        backend: Arc<dyn OperationBackend>,
        turn_id: String,
        coding: bool,
        cancel_prompt: tokio_util::sync::CancellationToken,
    ) -> Self {
        Self {
            backend,
            turn_id,
            coding,
            stopping: AtomicBool::new(false),
            terminal_interrupted: AtomicBool::new(false),
            cancel_prompt,
            uncertain: AtomicBool::new(false),
            cancelled: OnceCell::new(),
        }
    }

    pub async fn cancel(&self) -> Result<(), CallbackError> {
        self.stopping.store(true, Ordering::Release);
        *self
            .cancelled
            .get_or_init(|| async {
                self.backend
                    .block_turn(&self.turn_id)
                    .map_err(|_| CallbackError::Unknown)?;
                self.backend
                    .cancel_turn(&self.turn_id)
                    .await
                    .map_err(|_| CallbackError::Unknown)
            })
            .await
    }

    fn context(&self) -> OperationContext {
        OperationContext {
            turn_id: self.turn_id.clone(),
            operation_id: uuid::Uuid::new_v4().to_string(),
        }
    }

    fn workspace_request(
        &self,
        action: &str,
        path: &Value,
        arguments: impl IntoIterator<Item = String>,
    ) -> Result<ExecRequest, CallbackError> {
        let raw = path.as_str().ok_or(CallbackError::Denied)?;
        let root = Path::new(&self.backend.paths().workspace_root().0);
        if raw.contains('\0') || !under_root(Path::new(raw), root) {
            return Err(CallbackError::Denied);
        }
        let relative = Path::new(raw)
            .strip_prefix(root)
            .map_err(|_| CallbackError::Denied)?;
        let file_limit = self
            .backend
            .files()
            .max_file_bytes()
            .unwrap_or(FILE_LIMIT)
            .min(FILE_LIMIT);
        let args = [
            "-I".into(),
            "-c".into(),
            include_str!("workspace.py").into(),
            self.backend.paths().workspace_root().0.clone(),
            action.into(),
            relative.to_str().ok_or(CallbackError::Denied)?.into(),
            file_limit.to_string(),
        ]
        .into_iter()
        .chain(arguments)
        .collect();
        Ok(ExecRequest {
            command: "python3".into(),
            args,
            cwd: Some(self.backend.paths().workspace_root().clone()),
            ..Default::default()
        })
    }

    async fn file(&self, method: &str, params: &Value) -> Callback {
        if self.stopping.load(Ordering::Acquire) {
            return Err(CallbackError::Denied);
        }
        let file_limit = self
            .backend
            .files()
            .max_file_bytes()
            .unwrap_or(FILE_LIMIT)
            .min(FILE_LIMIT);
        let reading = method == "fs/read_text_file";
        let (action, arguments) = if reading {
            if !params["line"].is_null() || !params["limit"].is_null() {
                return Err(CallbackError::Denied);
            }
            ("read", Vec::new())
        } else {
            let content = params["content"]
                .as_str()
                .filter(|text| text.len() <= file_limit && !text.contains('\0'))
                .ok_or(CallbackError::Denied)?;
            ("write", argument_chunks(content))
        };
        let request = self.workspace_request(action, &params["path"], arguments)?;
        let result = with_operation_context(self.context(), self.backend.exec().exec(request))
            .await
            .map_err(|error| {
                if reading {
                    CallbackError::Denied
                } else {
                    self.operation_error(error, false)
                }
            })?;
        if result.exit_code == Some(125) {
            return Err(CallbackError::Denied);
        }
        if result.timed_out || result.exit_code != Some(0) {
            if reading {
                return Err(CallbackError::Denied);
            }
            self.uncertain.store(true, Ordering::Release);
            return Err(CallbackError::Unknown);
        }
        if !reading {
            return Ok(json!({}));
        }
        let delimiter = result
            .stdout
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or(CallbackError::Denied)?;
        let size = std::str::from_utf8(&result.stdout[..delimiter])
            .ok()
            .and_then(|size| size.parse::<usize>().ok())
            .ok_or(CallbackError::Denied)?;
        let data = &result.stdout[delimiter + 1..];
        if data.len() != size || size > file_limit {
            return Err(CallbackError::Denied);
        }
        let text = std::str::from_utf8(data).map_err(|_| CallbackError::Denied)?;
        Ok(json!({"content":text}))
    }

    fn operation_error(&self, error: OperationError, terminal: bool) -> CallbackError {
        match error {
            OperationError::InvalidPath { .. }
            | OperationError::NotFound { .. }
            | OperationError::AlreadyExists { .. }
            | OperationError::NotDirectory { .. }
            | OperationError::NotFile { .. }
            | OperationError::PermissionDenied { .. }
            | OperationError::SandboxPolicyDenied { .. }
            | OperationError::Unsupported { .. }
            | OperationError::ExecutionInterrupted {
                state: ExecutionState::NotStarted,
                ..
            } => CallbackError::Denied,
            OperationError::ExecutionInterrupted { .. }
                if terminal && self.stopping.load(Ordering::Acquire) =>
            {
                CallbackError::Denied
            }
            _ => {
                self.uncertain.store(true, Ordering::Release);
                CallbackError::Unknown
            }
        }
    }
}

fn under_root(path: &Path, root: &Path) -> bool {
    path.is_absolute()
        && path.starts_with(root)
        && !path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
}

fn argument_chunks(mut input: &str) -> Vec<String> {
    let mut output = Vec::new();
    while !input.is_empty() {
        let mut end = input.len().min(32 * 1024);
        while !input.is_char_boundary(end) {
            end -= 1;
        }
        output.push(input[..end].into());
        input = &input[end..];
    }
    output
}

pub struct Callbacks {
    operations: Arc<TurnOperations>,
    terminals: HashMap<String, Terminal>,
    commands: JoinSet<()>,
    pub replies: JoinSet<(Value, Callback)>,
}

impl Callbacks {
    pub fn new(operations: Arc<TurnOperations>) -> Self {
        Self {
            operations,
            terminals: HashMap::new(),
            commands: JoinSet::new(),
            replies: JoinSet::new(),
        }
    }

    pub async fn dispatch(&mut self, id: Value, method: &str, params: Value) -> Option<Callback> {
        if !self.operations.coding {
            return Some(Err(CallbackError::Denied));
        }
        match method {
            "fs/read_text_file" | "fs/write_text_file" => {
                let operations = Arc::clone(&self.operations);
                let method = method.to_owned();
                self.replies.spawn(async move {
                    let reply = operations.file(&method, &params).await;
                    (id, reply)
                });
                None
            }
            "terminal/create" => Some(self.create(&params).await),
            "terminal/wait_for_exit" | "terminal/output" | "terminal/kill" | "terminal/release" => {
                let terminal_id = params["terminalId"].as_str().unwrap_or_default();
                let Some(terminal) = self.terminals.get(terminal_id).cloned() else {
                    return Some(Err(CallbackError::Denied));
                };
                if method == "terminal/release" {
                    if terminal.borrow().is_none() {
                        return Some(Err(CallbackError::Unknown));
                    }
                    self.terminals.remove(terminal_id);
                    return Some(Ok(json!({})));
                }
                let operations = Arc::clone(&self.operations);
                let method = method.to_owned();
                self.replies.spawn(async move {
                    (id, terminal_reply(operations, terminal, &method).await)
                });
                None
            }
            _ => Some(Err(CallbackError::Denied)),
        }
    }

    async fn create(&mut self, params: &Value) -> Callback {
        if self.operations.stopping.load(Ordering::Acquire)
            || self.terminals.len() >= MAX_TERMINALS
            || !params["env"].as_array().is_none_or(Vec::is_empty)
            || (!params["env"].is_null() && !params["env"].is_array())
        {
            return Err(CallbackError::Denied);
        }
        let command = params["command"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or(CallbackError::Denied)?;
        let args = serde_json::from_value::<Vec<String>>(params["args"].clone())
            .map_err(|_| CallbackError::Denied)?;
        let limit = params["outputByteLimit"]
            .as_u64()
            .unwrap_or(64 * 1024)
            .min(FILE_LIMIT as u64) as usize;
        // xiaoO v1 delegates stat and parent creation through terminal.
        // Execute those operations against the same descriptor-scoped paths.
        let root_cwd = params["cwd"].as_str().map(Path::new)
            == Some(Path::new(
                &self.operations.backend.paths().workspace_root().0,
            ));
        let request = match (command, args.as_slice()) {
            ("bash", [flag, _, kind, path]) if flag == "-c" && kind == "stat" => {
                if !root_cwd {
                    return Err(CallbackError::Denied);
                }
                self.operations
                    .workspace_request("stat", &json!(path), [])?
            }
            ("mkdir", [flag, end, path]) if flag == "-p" && end == "--" => {
                if !root_cwd {
                    return Err(CallbackError::Denied);
                }
                self.operations
                    .workspace_request("mkdir", &json!(path), [])?
            }
            _ => self.operations.workspace_request(
                "exec",
                &params["cwd"],
                std::iter::once(command.into()).chain(args),
            )?,
        };
        let backend = Arc::clone(&self.operations);
        let (sender, receiver) = watch::channel(None);
        let terminal_id = uuid::Uuid::new_v4().to_string();
        self.terminals.insert(terminal_id.clone(), receiver);
        while let Some(result) = self.commands.try_join_next() {
            if result.is_err() {
                self.operations.uncertain.store(true, Ordering::Release);
            }
        }
        self.commands.spawn(async move {
            let result =
                with_operation_context(backend.context(), backend.backend.exec().exec(request))
                    .await
                    .map(|result| {
                        let mut output = result.stdout;
                        output.extend(result.stderr);
                        let truncated = output.len() > limit;
                        let mut start = output.len().saturating_sub(limit);
                        while output.get(start).is_some_and(|byte| byte & 0xc0 == 0x80) {
                            start += 1;
                        }
                        let output = String::from_utf8_lossy(&output[start..]);
                        let mut length = output.len().min(limit);
                        while !output.is_char_boundary(length) {
                            length -= 1;
                        }
                        TerminalOutput {
                            truncated: truncated || length < output.len(),
                            output: output[..length].into(),
                            exit_code: if result.timed_out {
                                Some(124)
                            } else {
                                result.exit_code
                            },
                        }
                    })
                    .map_err(|error| backend.operation_error(error, true));
            sender.send_replace(Some(result));
        });
        Ok(json!({"terminalId":terminal_id}))
    }

    pub async fn settle(&mut self, require_released: bool) -> Result<(), CallbackError> {
        while let Some(result) = self.replies.join_next().await {
            let _ = result.map_err(|_| CallbackError::Unknown)?;
        }
        while let Some(result) = self.commands.join_next().await {
            result.map_err(|_| CallbackError::Unknown)?;
        }
        if require_released && !self.terminals.is_empty() {
            return Err(CallbackError::Unknown);
        }
        Ok(())
    }
}

async fn terminal_reply(
    operations: Arc<TurnOperations>,
    mut terminal: Terminal,
    method: &str,
) -> Callback {
    if method == "terminal/kill" {
        if terminal.borrow().is_none() {
            if !operations.stopping.load(Ordering::Acquire)
                && !operations.cancel_prompt.is_cancelled()
            {
                operations
                    .terminal_interrupted
                    .store(true, Ordering::Release);
                operations.cancel_prompt.cancel();
            }
            operations.cancel().await?;
        }
        terminal
            .wait_for(Option::is_some)
            .await
            .map_err(|_| CallbackError::Unknown)?;
        return Ok(json!({}));
    }
    let ready = terminal
        .wait_for(Option::is_some)
        .await
        .map_err(|_| CallbackError::Unknown)?;
    let result = ready
        .as_ref()
        .ok_or(CallbackError::Unknown)?
        .as_ref()
        .map_err(|error| *error)?;
    let exit = json!({"exitCode": result.exit_code});
    match method {
        "terminal/wait_for_exit" => Ok(exit),
        "terminal/output" => {
            Ok(json!({"output":result.output,"truncated":result.truncated,"exitStatus":exit}))
        }
        _ => Err(CallbackError::Denied),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[tokio::test]
    async fn delegated_file_and_terminal_paths_reject_symlink_components() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("workspace");
        let neighbor = temp.path().join("neighbor");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&neighbor).unwrap();
        fs::write(root.join("visible"), "visible").unwrap();
        fs::write(neighbor.join("marker"), "unchanged").unwrap();
        symlink(&neighbor, root.join("alias")).unwrap();
        symlink(neighbor.join("marker"), root.join("leaf")).unwrap();
        let backend =
            platform_sandbox::local::local_backend(root.clone(), None, None, None).unwrap();
        let operations = Arc::new(TurnOperations::new(
            backend,
            "scope".into(),
            true,
            tokio_util::sync::CancellationToken::new(),
        ));
        operations.backend.begin_turn("scope").await.unwrap();
        let read = |name: &str| json!({"path":root.join(name)});
        assert!(
            matches!(operations.file("fs/read_text_file", &read("visible")).await,
            Ok(value) if value["content"] == "visible")
        );
        assert!(matches!(
            operations.file("fs/read_text_file", &read("leaf")).await,
            Err(CallbackError::Denied)
        ));
        assert!(matches!(
            operations
                .file(
                    "fs/write_text_file",
                    &json!({
                        "path":root.join("alias/marker"), "content":"changed"
                    })
                )
                .await,
            Err(CallbackError::Denied)
        ));
        let legitimate = json!({"path":root.join("visible"), "content":"updated"});
        assert!(operations
            .file("fs/write_text_file", &legitimate)
            .await
            .is_ok());
        assert_eq!(fs::read_to_string(root.join("visible")).unwrap(), "updated");
        let mut callbacks = Callbacks::new(operations);
        let stat = callbacks
            .create(&json!({
                "command":"bash", "args":["-c", "", "stat", root.join("visible")],
                "cwd":format!("{}/", root.display())
            }))
            .await
            .ok()
            .unwrap();
        let mut receiver = callbacks.terminals[stat["terminalId"].as_str().unwrap()].clone();
        let ready = receiver.wait_for(Option::is_some).await.unwrap();
        assert!(matches!(&*ready, Some(Ok(output)) if output.exit_code == Some(0)));
        let terminal = callbacks
            .create(&json!({
                "command":"/bin/true", "args":[], "cwd":root.join("alias")
            }))
            .await
            .ok()
            .unwrap();
        let id = terminal["terminalId"].as_str().unwrap();
        let mut receiver = callbacks.terminals[id].clone();
        let ready = receiver.wait_for(Option::is_some).await.unwrap();
        assert!(matches!(&*ready, Some(Ok(output)) if output.exit_code == Some(125)));
        assert_eq!(
            fs::read_to_string(neighbor.join("marker")).unwrap(),
            "unchanged"
        );
    }
}
