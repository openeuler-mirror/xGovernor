use platform_agent_support::tool_output;
use platform_agent_support::{with_operation_context, OperationExecutionExt};
use platform_contracts_operation::{
    capability::exec::ExecRequest, ExecutionState, OperationBackend, OperationContext,
    OperationError,
};
use platform_deployment::limits::AgentLimits;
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

#[derive(Clone, Debug)]
pub enum CallbackError {
    Denied,
    Unknown,
    Diagnostic {
        unknown: bool,
        details: String,
        limit: Option<usize>,
    },
}

impl CallbackError {
    pub fn response(self, credentials: &crate::Credentials) -> Value {
        let (unknown, details) = match self {
            Self::Denied => (false, None),
            Self::Unknown => (true, None),
            Self::Diagnostic {
                unknown,
                details,
                limit,
            } => {
                let details = (!credentials
                    .values()
                    .any(|secret| !secret.is_empty() && details.contains(secret)))
                .then(|| tool_output::bytes(details, limit, "tool_output_bytes", false).0);
                (unknown, details)
            }
        };
        let mut response = if unknown {
            json!({"code":-32603,"message":"workspace operation result unknown"})
        } else {
            json!({"code":-32000,"message":"workspace operation rejected"})
        };
        if let Some(details) = details {
            response["data"] = json!({"diagnostic": details});
        }
        response
    }
}

type Callback = Result<Value, CallbackError>;

#[derive(Clone)]
struct TerminalOutput {
    output: String,
    truncated: bool,
    exit_code: Option<i32>,
    timed_out: bool,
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
    limits: AgentLimits,
    cancelled: OnceCell<Result<(), CallbackError>>,
}

impl TurnOperations {
    pub fn new(
        backend: Arc<dyn OperationBackend>,
        turn_id: String,
        coding: bool,
        limits: AgentLimits,
        cancel_prompt: tokio_util::sync::CancellationToken,
    ) -> Self {
        Self {
            backend,
            turn_id,
            coding,
            limits,
            stopping: AtomicBool::new(false),
            terminal_interrupted: AtomicBool::new(false),
            cancel_prompt,
            uncertain: AtomicBool::new(false),
            cancelled: OnceCell::new(),
        }
    }

    pub async fn cancel(&self) -> Result<(), CallbackError> {
        self.stopping.store(true, Ordering::Release);
        self.cancelled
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
            .clone()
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
        let file_limit = self.backend.files().max_file_bytes();
        let args = [
            "-I".into(),
            "-c".into(),
            include_str!("workspace.py").into(),
            self.backend.paths().workspace_root().0.clone(),
            action.into(),
            relative.to_str().ok_or(CallbackError::Denied)?.into(),
            file_limit.map_or_else(String::new, |limit| limit.to_string()),
        ]
        .into_iter()
        .chain(arguments)
        .collect();
        Ok(ExecRequest {
            command: "python3".into(),
            timeout_ms: if action == "exec" {
                self.limits.command_timeout_ms(None)
            } else {
                None
            },
            args,
            cwd: Some(self.backend.paths().workspace_root().clone()),
            ..Default::default()
        })
    }

    async fn file(&self, method: &str, params: &Value) -> Callback {
        if self.stopping.load(Ordering::Acquire) {
            return Err(CallbackError::Denied);
        }
        let reading = method == "fs/read_text_file";
        let (action, arguments) = if reading {
            ("read", Vec::new())
        } else {
            let content = params["content"]
                .as_str()
                .filter(|text| !text.contains('\0'))
                .ok_or(CallbackError::Denied)?;
            ("write", argument_chunks(content))
        };
        let request = self.workspace_request(action, &params["path"], arguments)?;
        let result = with_operation_context(self.context(), self.backend.exec().exec(request))
            .await
            .map_err(|error| self.operation_error(error, !reading, false))?;
        if result.timed_out || result.exit_code != Some(0) {
            let unknown = !reading && result.exit_code != Some(125);
            let description = format!(
                "workspace command exit_code={:?}; timed_out={}",
                result.exit_code, result.timed_out,
            );
            return Err(self.diagnostic(unknown, description, &result.stdout, &result.stderr));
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
        if data.len() != size {
            return Err(CallbackError::Denied);
        }
        let text = std::str::from_utf8(data).map_err(|_| CallbackError::Denied)?;
        let offset = params["line"]
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(1)
            .saturating_sub(1);
        let requested = params["limit"]
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0);
        let content = if offset != 0 || requested.is_some() || self.limits.read_lines.is_some() {
            tool_output::text_lines(
                text,
                offset,
                requested,
                self.limits.read_lines,
                self.limits.tool_output_bytes,
            )
        } else {
            tool_output::bytes(
                text.into(),
                self.limits.tool_output_bytes,
                "tool_output_bytes",
                false,
            )
            .0
        };
        Ok(json!({"content":content}))
    }

    fn operation_error(
        &self,
        error: OperationError,
        mutating: bool,
        terminal: bool,
    ) -> CallbackError {
        let unknown = mutating
            && !(terminal && self.stopping.load(Ordering::Acquire))
            && !matches!(
                error,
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
                    }
            );
        let description = error.to_string();
        match error {
            OperationError::ExecutionInterrupted { stdout, stderr, .. } => {
                self.diagnostic(unknown, description, &stdout, &stderr)
            }
            _ => self.diagnostic(unknown, description, &[], &[]),
        }
    }

    fn diagnostic(
        &self,
        unknown: bool,
        mut text: String,
        stdout: &[u8],
        stderr: &[u8],
    ) -> CallbackError {
        if unknown {
            self.uncertain.store(true, Ordering::Release);
        }
        for (label, bytes) in [("stdout", stdout), ("stderr", stderr)] {
            if !bytes.is_empty() {
                text.push_str(&format!("\n{label}:\n{}", String::from_utf8_lossy(bytes)));
            }
        }
        CallbackError::Diagnostic {
            unknown,
            details: text,
            limit: self.limits.tool_output_bytes,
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
        // xiaoO v1 delegates stat and parent creation through terminal.
        // Execute those operations against the same descriptor-scoped paths.
        let root_cwd = params["cwd"].as_str().map(Path::new)
            == Some(Path::new(
                &self.operations.backend.paths().workspace_root().0,
            ));
        let mut output_limit = ("terminal_output_bytes", None);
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
            _ => {
                output_limit = self.operations.limits.terminal_output_limit();
                self.operations.workspace_request(
                    "exec",
                    &params["cwd"],
                    std::iter::once(command.into()).chain(args),
                )?
            }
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
                        let (output, truncated) = tool_output::bytes(
                            String::from_utf8_lossy(&output).into_owned(),
                            output_limit.1,
                            output_limit.0,
                            true,
                        );
                        TerminalOutput {
                            output,
                            truncated,
                            exit_code: result.exit_code,
                            timed_out: result.timed_out,
                        }
                    })
                    .map_err(|error| backend.operation_error(error, true, true));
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
        .map_err(Clone::clone)?;
    let exit = json!({"exitCode": result.exit_code, "timedOut": result.timed_out});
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
    async fn acp_pre_dispatch_rejections_settle_as_tool_failures() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let target = root.join("target");
        let backend =
            platform_sandbox::local::local_backend(root.clone(), None, None, None).unwrap();
        let operations = Arc::new(TurnOperations::new(
            backend.clone(),
            "rejected".into(),
            true,
            AgentLimits::default(),
            Default::default(),
        ));
        backend.begin_turn("active").await.unwrap();
        let mut callbacks = Callbacks::new(operations.clone());

        let credentials = Default::default();
        assert!(callbacks
            .dispatch(
                json!(1),
                "fs/write_text_file",
                json!({"path":target,"content":"changed"})
            )
            .await
            .is_none());
        let (_, write) = callbacks.replies.join_next().await.unwrap().unwrap();
        assert_eq!(write.unwrap_err().response(&credentials)["code"], -32000);
        assert!(!target.exists());

        let created = callbacks
            .dispatch(
                json!(2),
                "terminal/create",
                json!({"command":"false","args":[],"cwd":root}),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(callbacks
            .dispatch(json!(3), "terminal/wait_for_exit", created.clone())
            .await
            .is_none());
        let (_, wait) = callbacks.replies.join_next().await.unwrap().unwrap();
        assert_eq!(wait.unwrap_err().response(&credentials)["code"], -32000);
        assert!(callbacks
            .dispatch(json!(4), "terminal/kill", created.clone())
            .await
            .is_none());
        callbacks
            .replies
            .join_next()
            .await
            .unwrap()
            .unwrap()
            .1
            .unwrap();
        callbacks
            .dispatch(json!(5), "terminal/release", created)
            .await
            .unwrap()
            .unwrap();

        callbacks.settle(true).await.unwrap();
        assert!(!operations.uncertain.load(Ordering::Acquire));
        assert!(!operations.cancel_prompt.is_cancelled());
        backend.finish_turn("active").await.unwrap();
        backend.begin_turn("next").await.unwrap();
    }

    #[tokio::test]
    async fn acp_file_and_terminal_outputs_honor_only_configured_caps() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let target = root.join("long.txt");
        let text = "a".repeat(1_100_000) + "\nfile-tail\n";
        fs::write(&target, &text).unwrap();
        let backend =
            platform_sandbox::local::local_backend(root.clone(), None, None, None).unwrap();
        for limits in [
            AgentLimits::default(),
            AgentLimits {
                terminal_output_bytes: Some(128),
                read_lines: Some(1),
                ..Default::default()
            },
        ] {
            let operations = Arc::new(TurnOperations::new(
                backend.clone(),
                "turn".into(),
                true,
                limits,
                Default::default(),
            ));
            backend.begin_turn("turn").await.unwrap();
            let value = operations
                .file("fs/read_text_file", &json!({"path":target}))
                .await
                .unwrap();
            if limits.read_lines.is_none() {
                assert_eq!(value["content"], text);
            } else {
                assert!(value["content"]
                    .as_str()
                    .unwrap()
                    .contains("read_lines=1; actual=2"));
                let page = tool_output::text_lines(&text, 0, None, Some(1), Some(128));
                assert!(page.contains("tool_output_bytes=128; actual=1100000"));
                assert!(page.contains("next offset=2"));
                assert_eq!(
                    tool_output::text_lines(&text, 1, None, Some(1), Some(128)),
                    "file-tail"
                );
            }
            let mut callbacks = Callbacks::new(operations);
            let terminal = callbacks
                .create(&json!({
                    "command":"cat", "args":["long.txt"], "cwd":root, "outputByteLimit":65536,
                }))
                .await
                .unwrap();
            let receiver = callbacks.terminals[terminal["terminalId"].as_str().unwrap()].clone();
            let output = terminal_reply(callbacks.operations.clone(), receiver, "terminal/output")
                .await
                .unwrap();
            if limits.terminal_output_bytes.is_none() {
                assert_eq!(output["output"], text);
                assert_eq!(output["truncated"], false);
            } else {
                assert!(output["output"]
                    .as_str()
                    .unwrap()
                    .contains("terminal_output_bytes=128; actual=1100011"));
                assert_eq!(output["truncated"], true);
            }
            callbacks.settle(false).await.unwrap();
            backend.finish_turn("turn").await.unwrap();
        }
    }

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
            AgentLimits {
                command_timeout_s: Some(1),
                ..Default::default()
            },
            tokio_util::sync::CancellationToken::new(),
        ));
        operations.backend.begin_turn("scope").await.unwrap();
        assert_eq!(
            operations
                .workspace_request("exec", &json!(root), ["true".into()])
                .unwrap()
                .timeout_ms,
            Some(1000)
        );
        assert_eq!(
            operations
                .workspace_request("stat", &json!(root), [])
                .unwrap()
                .timeout_ms,
            None
        );
        let read = |name: &str| json!({"path":root.join(name)});
        assert!(
            matches!(operations.file("fs/read_text_file", &read("visible")).await,
            Ok(value) if value["content"] == "visible")
        );
        assert!(matches!(
            operations.file("fs/read_text_file", &read("leaf")).await,
            Err(CallbackError::Diagnostic { unknown: false, .. })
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
            Err(CallbackError::Diagnostic { unknown: false, .. })
        ));
        let legitimate = json!({"path":root.join("visible"), "content":"updated"});
        assert!(operations
            .file("fs/write_text_file", &legitimate)
            .await
            .is_ok());
        assert_eq!(fs::read_to_string(root.join("visible")).unwrap(), "updated");
        let mut callbacks = Callbacks::new(operations);
        let slow = callbacks
            .create(&json!({
                "command":"sleep", "args":["30"], "cwd":root
            }))
            .await
            .unwrap();
        let terminal = callbacks.terminals[slow["terminalId"].as_str().unwrap()].clone();
        let exit = terminal_reply(
            callbacks.operations.clone(),
            terminal,
            "terminal/wait_for_exit",
        )
        .await
        .unwrap();
        assert_eq!(exit["timedOut"], true);
        assert_ne!(exit["exitCode"], 124);
        let natural = callbacks
            .create(&json!({
                "command": "sh", "args": ["-c", "exit 124"], "cwd": root,
            }))
            .await
            .unwrap();
        let receiver = callbacks.terminals[natural["terminalId"].as_str().unwrap()].clone();
        let natural_exit = terminal_reply(
            callbacks.operations.clone(),
            receiver,
            "terminal/wait_for_exit",
        )
        .await
        .unwrap();
        assert_eq!(natural_exit["exitCode"], 124);
        assert_eq!(natural_exit["timedOut"], false);
        assert!(!callbacks.operations.cancel_prompt.is_cancelled());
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
