//! MCP stdio adapter for the run application's operations.
use async_trait::async_trait;
pub use orchestration_query::{
    self as query, display, follow, result, result_value, validate_page_size, RunAction, RunClient,
    UniqueJson, MAX_PAGE_SIZE,
};
use orchestration_query::{actions, start_schema};
use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

pub const PROTOCOL: &str = "2025-11-25";
pub fn supports_protocol(version: &str) -> bool {
    matches!(
        version,
        "2024-11-05" | "2025-03-26" | "2025-06-18" | PROTOCOL
    )
}

pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

pub struct Progress {
    token: Value,
    count: u64,
    output: mpsc::Sender<Value>,
}

impl Progress {
    pub fn requested(request: &Value) -> bool {
        let token = &request["params"]["_meta"]["progressToken"];
        request["jsonrpc"] == "2.0"
            && request.get("id").is_some()
            && request["method"] == "tools/call"
            && request["params"]["name"] == RunAction::Follow.name()
            && (token.is_string() || token.is_number())
    }
}

#[async_trait]
impl query::Progress for Progress {
    async fn send(&mut self, message: String) -> Result<(), String> {
        self.count += 1;
        self.output
            .send(json!({
                "jsonrpc":"2.0", "method":"notifications/progress",
                "params":{"progressToken":self.token,"progress":self.count,"message":message}
            }))
            .await
            .map_err(|_| "progress stream closed".to_owned())
    }
}

pub struct McpServer<C> {
    client: C,
}

impl<C: RunClient> McpServer<C> {
    pub fn new(client: C) -> Self {
        Self { client }
    }

    /// Handle one classic MCP JSON-RPC message. Notifications have no response.
    pub async fn handle(&self, request: Value) -> Option<Value> {
        self.dispatch(request, None).await
    }

    /// Queue notifications and the final reply on one ordered transport.
    pub async fn stream(&self, request: Value, output: mpsc::Sender<Value>) {
        let progress = Progress::requested(&request).then(|| Progress {
            token: request["params"]["_meta"]["progressToken"].clone(),
            count: 0,
            output: output.clone(),
        });
        tokio::select! {
            _ = output.closed() => (),
            reply = self.dispatch(request, progress) => {
                if let Some(reply) = reply {
                    let _ = output.send(reply).await;
                }
            }
        }
    }

    async fn dispatch(&self, request: Value, mut progress: Option<Progress>) -> Option<Value> {
        let id = request.get("id").cloned();
        if request.get("jsonrpc") != Some(&json!("2.0"))
            || !request.get("method").is_some_and(Value::is_string)
        {
            return Some(rpc_error(
                id.unwrap_or(Value::Null),
                -32600,
                "Invalid request",
            ));
        }
        let id = id?;
        let params = &request["params"];
        let result = match request["method"].as_str().unwrap() {
            "initialize" => {
                json!({
                    "protocolVersion": params["protocolVersion"].as_str()
                        .filter(|version| supports_protocol(version)).unwrap_or(PROTOCOL),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "xg-go", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": "For confirmation_required, show the preview without the token. Obtain user consent before retrying with --confirm and the supplied confirm_token. Local Git checkouts can receive uncommitted changes from worktree or E2B runs. Check the outcome and ask before manual application. Summarize terminal results briefly. Host tools may truncate or compact long answers."
                })
            }
            "ping" => json!({}),
            "tools/list" => {
                json!({"tools": tools(self.client.default_algorithm(), self.client.installed_algorithms())})
            }
            "tools/call" => {
                let Some(action) = actions()
                    .into_iter()
                    .find(|a| Some(a.name()) == params["name"].as_str())
                else {
                    return Some(rpc_error(id, -32602, "Unknown tool"));
                };
                let mut arguments = params.get("arguments").cloned().unwrap_or(json!({}));
                let response = match action {
                    RunAction::Command => {
                        let schema = command_schema();
                        let text = arguments.as_object_mut().and_then(|f| f.remove("command"));
                        match (text, arguments) {
                            (Some(Value::String(text)), Value::Object(fields))
                                if fields
                                    .keys()
                                    .all(|key| schema["properties"].get(key).is_some()) =>
                            {
                                self.client.command(&text, fields).await
                            }
                            _ => Err(query::invalid("invalid command arguments").json()),
                        }
                    }
                    action => match query::Query::parse(action, arguments) {
                        Ok(query) => query
                            .execute_with_progress(
                                &self.client,
                                true,
                                progress.as_mut().map(|p| p as &mut dyn query::Progress),
                            )
                            .await
                            .map_err(|e| e.json()),
                        Err(error) => Err(error.json()),
                    },
                };
                match response {
                    Ok(mut value) => {
                        let text = if action == RunAction::Follow {
                            let mut text = format!(
                                "next_sequence={} terminal={}\n{}",
                                value["next_sequence"],
                                value["terminal"],
                                value["text"].as_str().unwrap_or("")
                            );
                            if let Some(body) = value["finished"].as_str() {
                                text.push('\n');
                                text.push_str(body);
                            }
                            text
                        } else if let Some(display) = value["display"].as_str() {
                            display.to_owned()
                        } else {
                            value.to_string()
                        };
                        if let Some(fields) = value.as_object_mut() {
                            fields.remove("display");
                        }
                        json!({
                            "content": [{"type":"text","text":text}], "structuredContent": {"result": value}, "isError": false
                        })
                    }
                    Err(message) => json!({
                        "content": [{"type": "text", "text": message}], "isError": true
                    }),
                }
            }
            _ => return Some(rpc_error(id, -32601, "Method not found")),
        };
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }

    /// Serve newline-delimited MCP messages; stdout contains protocol output only.
    /// On EOF, return control to the application to cancel runs owned by this connection.
    pub async fn serve<R, W>(&self, mut input: R, mut output: W) -> std::io::Result<()>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        use std::future::{poll_fn, Future};
        use std::pin::Pin;
        use std::task::Poll;

        type FollowCall<'a> = Pin<Box<dyn Future<Output = Option<Value>> + Send + 'a>>;
        let mut follows: Vec<(Value, FollowCall<'_>)> = Vec::new();
        let mut bytes = Vec::new();
        let mut text_progress = false;
        let (output_tx, mut messages) = mpsc::channel(1);
        loop {
            let response = tokio::select! {
                biased;
                (index, response) = poll_fn(|cx| {
                    for (index, (_, call)) in follows.iter_mut().enumerate() {
                        if let Poll::Ready(response) = call.as_mut().poll(cx) {
                            return Poll::Ready((index, response));
                        }
                    }
                    Poll::Pending
                }), if !follows.is_empty() => {
                    drop(follows.swap_remove(index));
                    response
                }
                message = messages.recv() => message,
                length = input.read_until(b'\n', &mut bytes) => {
                    if length? == 0 {
                        return Ok(());
                    }
                    let parsed = serde_json::from_slice::<UniqueJson>(&bytes);
                    bytes.clear();
                    match parsed {
                        Ok(UniqueJson(request)) if request["method"] == "notifications/cancelled" => {
                            follows.retain(|(id, _)| id != &request["params"]["requestId"]);
                            None
                        }
                        Ok(UniqueJson(request)) if request["method"] == "tools/call"
                            && request["params"]["name"] == RunAction::Follow.name()
                            && request.get("id").is_some() =>
                        {
                            let id = request["id"].clone();
                            let call: FollowCall<'_> = if text_progress && Progress::requested(&request) {
                                let stream = self.stream(request, output_tx.clone());
                                Box::pin(async { stream.await; None })
                            } else {
                                Box::pin(self.handle(request))
                            };
                            follows.push((id, call));
                            None
                        }
                        Ok(UniqueJson(request)) => {
                            let initialize = request["method"] == "initialize";
                            let reply = self.handle(request).await;
                            if initialize {
                                text_progress = reply.as_ref().and_then(|r| r["result"]["protocolVersion"].as_str())
                                    .is_some_and(|v| v != "2024-11-05");
                            }
                            reply
                        }
                        Err(_) => Some(rpc_error(Value::Null, -32700, "Parse error")),
                    }
                }
            };
            if let Some(response) = response {
                output.write_all(response.to_string().as_bytes()).await?;
                output.write_all(b"\n").await?;
                output.flush().await?;
            }
        }
    }
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn tools(default: &str, installed: Vec<String>) -> Vec<Value> {
    let mut description =
        format!("Default algorithm: {default}. Use --algorithm NAME to override. ");
    for name in installed {
        description.push_str(&format!(" {name}: "));
        if let Some(spec) = query::algorithm(&name) {
            description.push_str(&format!(
                "budget={}, preset={}, prompt_profile={}, auto_follow={}. ",
                spec.budget, spec.preset, spec.prompt_profile, spec.auto_follow
            ));
        } else {
            description.push_str("external plugin. ");
        }
    }
    description.push_str("Start a run or pass status, list, cancel or result as command text. Use run_follow for progress. Use search for Git code changes with multiple viable approaches and a test or script to judge the result, or at the user's explicit request. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions. Only when the selected algorithm has preset=true, ask for Low, Medium, High, or Custom (active xg-go configuration) and wait for the choice unless the user already selected a level, supplied search settings, or requested defaults. Pass the choice with --preset LEVEL before the -- separator. For a requested profile with prompt_profile=true pass --prompt-profile NAME independently of the preset. Preserve the algorithm, parameters, profile and start_key on confirmation and retries. Show confirmation details and wait for consent before appending --confirm TOKEN. Briefly summarize final results.");

    actions().into_iter().map(|action| {
        let (description, schema) = match action {
            RunAction::Command => (description.as_str(), command_schema()),
            action => {
                let description = match action {
                    RunAction::Status => "Read a snapshot or a page of events. Continue with next_sequence as after_sequence.",
                    RunAction::Follow => "Follow an accepted run. Start at after_sequence 0 or omit it for a snapshot. Repeat with next_sequence until terminal or detached. Summarize the final report briefly.",
                    RunAction::List => "List runs. Continue with next_cursor as cursor.",
                    RunAction::Cancel => "Request cancellation. Check effective before reporting cancellation.",
                    RunAction::Result => "Read the run result, patch outcome and selected answer. Summarize briefly. Obtain consent before manual application.",
                    RunAction::Command => unreachable!(),
                };
                (description, query::schema(action))
            },
        };
        json!({"name": action.name(), "description": description, "inputSchema": schema})
    }).collect()
}

fn command_schema() -> Value {
    let mut schema = start_schema().clone();
    let sources = &mut schema["properties"]["code_source"];
    sources["oneOf"]
        .as_array_mut()
        .expect("code source variants")
        .retain(|variant| {
            matches!(
                variant["properties"]["kind"]["enum"][0].as_str(),
                Some("task" | "local_repository")
            )
        });
    let fields = schema["properties"].as_object_mut().unwrap();
    for key in ["approval", "goal", "algorithm"] {
        fields.remove(key);
    }
    fields.insert("command".into(), json!({"type":"string"}));
    schema["required"] = json!(["command"]);
    schema["title"] = json!("Command");
    schema
}
