//! MCP stdio adapter for the run application's five entry actions.
pub mod display;
pub mod follow;
mod json;

pub use self::json::UniqueJson;
use async_trait::async_trait;
use orchestration_contract::run::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Map, Value};
use std::sync::OnceLock;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

pub const PROTOCOL: &str = "2025-11-25";
/// Use the same version set at transport validation and initialization.
pub fn supports_protocol(version: &str) -> bool {
    matches!(
        version,
        "2024-11-05" | "2025-03-26" | "2025-06-18" | PROTOCOL
    )
}

pub const MAX_PAGE_SIZE: u32 = 1000;

pub fn validate_page_size(limit: u32) -> Result<(), RunError> {
    if (1..=MAX_PAGE_SIZE).contains(&limit) {
        Ok(())
    } else {
        Err(RunError::new(
            RunErrorCode::InvalidRequest,
            format!("limit must be between 1 and {MAX_PAGE_SIZE}"),
        ))
    }
}

#[derive(Clone, Copy)]
pub enum StartScope {
    Stdio,
    Http { local_repositories: bool },
    BoundSession,
}

impl StartScope {
    pub fn supports_protocol(self, version: &str) -> bool {
        supports_protocol(version) && (matches!(self, Self::Stdio) || version != "2024-11-05")
    }
}

pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunAction {
    Start,
    Command,
    Follow,
    Status,
    Cancel,
    Result,
    List,
}

impl RunAction {
    fn name(self) -> &'static str {
        match self {
            Self::Start => "run_start",
            Self::Command => "xg_go_command",
            Self::Follow => "run_follow",
            Self::Status => "run_status",
            Self::Cancel => "run_cancel",
            Self::Result => "run_result",
            Self::List => "run_list",
        }
    }
}

/// The application owns admission, durable acceptance, cancellation and results.
/// Start must return its receipt after acceptance, without waiting for execution.
/// Errors must be safe for display to the invoking agent.
#[async_trait]
pub trait RunClient: Send + Sync {
    fn normalize_start(
        &self,
        request: Value,
        algorithm: Option<&str>,
        parameters: Option<Map<String, Value>>,
    ) -> Result<StartRequest, RunError>;
    /// Entry applications may return a workspace confirmation preview before acceptance.
    async fn start_entry(&self, request: StartRequest) -> Result<Value, String>;
    async fn command(&self, _text: &str) -> Result<Value, String> {
        Err(RunError::new(RunErrorCode::InvalidRequest, "command is unavailable").json())
    }
    async fn status(&self, request: StatusRequest) -> Result<StatusResponse, String>;
    async fn follow_checkpoint(
        &self,
        _run: &str,
        _after: u64,
        _layout: &display::Settings,
    ) -> Result<Option<follow::Follow>, String> {
        Ok(None)
    }
    async fn cancel(&self, request: CancelRequest) -> Result<CancelResponse, String>;
    async fn result(&self, request: ResultRequest) -> Result<ResultResponse, String>;
    async fn result_entry(&self, request: ResultRequest) -> Result<Value, String> {
        self.result(request).await.map(encode)
    }
    async fn list(&self, request: ListRequest) -> Result<ListResponse, String>;
}

pub struct McpServer<C> {
    client: C,
    scope: StartScope,
}

impl<C: RunClient> McpServer<C> {
    pub fn new(client: C) -> Self {
        Self::with_scope(client, StartScope::Stdio)
    }

    pub fn with_scope(client: C, scope: StartScope) -> Self {
        Self { client, scope }
    }

    /// Handle one classic MCP JSON-RPC message. Notifications have no response.
    pub async fn handle(&self, request: Value) -> Option<Value> {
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
                        .filter(|version| self.scope.supports_protocol(version)).unwrap_or(PROTOCOL),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "xg-go", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": "If a local workspace manifest is returned, present it and obtain user consent before retrying with the supplied workspace approval. Never apply patches automatically."
                })
            }
            "ping" => json!({}),
            "tools/list" => json!({"tools": tools(self.scope)}),
            "tools/call" => {
                let Some(action) = actions()
                    .into_iter()
                    .find(|a| Some(a.name()) == params["name"].as_str())
                else {
                    return Some(rpc_error(id, -32602, "Unknown tool"));
                };
                let mut arguments = params.get("arguments").cloned().unwrap_or(json!({}));
                macro_rules! forward {
                    ($method:ident, $request:ty) => {{
                        let Ok(request) = decode::<$request>(arguments) else {
                            return Some(rpc_error(id, -32602, "Invalid tool arguments"));
                        };
                        self.client.$method(request).await.map(encode)
                    }};
                }
                let response = match action {
                    RunAction::Follow => {
                        #[derive(serde::Deserialize)]
                        #[serde(deny_unknown_fields)]
                        struct FollowRequest {
                            run_id: String,
                            after_sequence: Option<u64>,
                            limit: Option<u32>,
                        }
                        let Ok(req) = decode::<FollowRequest>(arguments) else {
                            return Some(rpc_error(id, -32602, "Invalid follow arguments"));
                        };
                        let mut follow = follow::Follow::default();
                        let mut cursor = req.after_sequence;
                        loop {
                            match follow
                                .read_page(
                                    &self.client,
                                    &req.run_id,
                                    cursor,
                                    req.limit.unwrap_or(MAX_PAGE_SIZE),
                                )
                                .await
                            {
                                Ok(page)
                                    if !page.terminal && !page.has_more && page.text.is_empty() =>
                                {
                                    cursor = Some(page.next_sequence);
                                    tokio::time::sleep(follow::REFRESH).await;
                                }
                                result => break result.map(encode),
                            }
                        }
                    }
                    RunAction::Command => {
                        match arguments
                            .as_object()
                            .filter(|object| object.len() == 1)
                            .and_then(|object| object.get("command"))
                            .and_then(Value::as_str)
                        {
                            Some(text) => self.client.command(text).await,
                            None => Err(RunError::new(
                                RunErrorCode::InvalidRequest,
                                "command must be a string",
                            )
                            .json()),
                        }
                    }
                    RunAction::Start => {
                        let request = match self.client.normalize_start(arguments, None, None) {
                            Ok(request) => request,
                            Err(error) => {
                                return Some(json!({"jsonrpc":"2.0","id":id,"error":{
                                    "code":-32602,"message":error.message,"data":error
                                }}))
                            }
                        };
                        self.client.start_entry(request).await.map(encode)
                    }
                    RunAction::Status | RunAction::List => {
                        let limit = arguments["limit"]
                            .as_u64()
                            .and_then(|n| u32::try_from(n).ok());
                        if let Some(error) = limit.and_then(|n| validate_page_size(n).err()) {
                            Err(error.json())
                        } else if action == RunAction::Status {
                            let snapshot = arguments.get("after_sequence").is_none()
                                && arguments.get("limit").is_none();
                            if let Some(object) = arguments.as_object_mut() {
                                object.entry("after_sequence").or_insert(json!(0));
                                object.entry("limit").or_insert(json!(MAX_PAGE_SIZE));
                            }
                            let Ok(request) = decode::<StatusRequest>(arguments) else {
                                return Some(rpc_error(id, -32602, "Invalid tool arguments"));
                            };
                            if snapshot {
                                follow::snapshot(&self.client, request).await
                            } else {
                                follow::status(&self.client, request).await
                            }
                        } else {
                            forward!(list, ListRequest)
                        }
                    }
                    RunAction::Cancel => forward!(cancel, CancelRequest),
                    RunAction::Result => forward!(result_entry, ResultRequest),
                };
                match response {
                    Ok(mut value) => {
                        let text = if action == RunAction::Follow {
                            format!(
                                "next_sequence={} terminal={}\n{}",
                                value["next_sequence"],
                                value["terminal"],
                                value["text"].as_str().unwrap_or("")
                            )
                        } else if let Some(display) = value["display"].as_str() {
                            display.to_owned()
                        } else {
                            value.to_string()
                        };
                        if action == RunAction::Status {
                            value.as_object_mut().unwrap().remove("display");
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
    /// EOF closes the adapter and never cancels runs owned by the application.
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
                            follows.push((request["id"].clone(), Box::pin(self.handle(request))));
                            None
                        }
                        Ok(UniqueJson(request)) => self.handle(request).await,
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

fn decode<T: DeserializeOwned>(arguments: Value) -> Result<T, serde_json::Error> {
    serde_json::from_value(arguments)
}

fn encode<T: Serialize>(response: T) -> Value {
    serde_json::to_value(response).expect("run responses serialize to JSON")
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn actions() -> [RunAction; 7] {
    [
        RunAction::Start,
        RunAction::Command,
        RunAction::Status,
        RunAction::Cancel,
        RunAction::Result,
        RunAction::List,
        RunAction::Follow,
    ]
}

fn tools(scope: StartScope) -> Vec<Value> {
    actions().into_iter().map(|action| {
        let (description, schema) = match action {
            RunAction::Start => (
                "Start a background run. Use search for Git code changes with multiple viable approaches and a test or script to judge the result, or at the user's explicit request. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions. Select an installed algorithm with algorithm and pass parameters in algorithm_parameters. Omit selection for MCTS. For a new MCTS run, ask for Low, Medium, High, or Custom (active xg-go configuration) and wait for the choice unless the user already selected a level, supplied search settings, or requested defaults. Pass the choice as algorithm_parameters.preset. Reuse start_key on retry. For local_repository, omit approval.workspace to request the upload manifest, then resend with the returned approval only after user consent. Acceptance returns a run ID.",
                scoped_start_schema(scope),
            ),
            RunAction::Follow => (
                "Follow an accepted run in this conversation. Show text verbatim, then repeat with next_sequence until terminal or detached. Stopping observation leaves the run active.",
                json!({"type":"object","properties":{"run_id":{"type":"string"},"after_sequence":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":MAX_PAGE_SIZE}},"required":["run_id"],"additionalProperties":false}),
            ),
            RunAction::Command => (
                "Run an xg-go command or query using the user's command text. Use search for Git code changes with multiple viable approaches and a test or script to judge the result, or at the user's explicit request. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions. For a new MCTS run, ask for Low, Medium, High, or Custom (active xg-go configuration) and wait for the choice unless the user already selected a level, supplied search settings, or requested defaults. Pass the choice with --preset LEVEL before the -- separator.",
                json!({"type":"object","properties":{"command":{"type":"string"}},
                    "required":["command"],"additionalProperties":false}),
            ),
            RunAction::List => (
                "List runs using the run application's session filter and pagination.",
                json!({"type": "object", "properties": {
                    "source_session_id": {"type": ["string", "null"]},
                    "cursor": {"type": ["string", "null"]},
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_PAGE_SIZE}
                }, "required": ["limit"]}),
            ),
            action => {
                let mut schema = json!({"type": "object", "properties": {
                    "run_id": {"type": "string"}
                }, "required": ["run_id"]});
                let description = match action {
                    RunAction::Status => {
                        schema["properties"]["after_sequence"] = json!({"type": "integer", "minimum": 0});
                        schema["properties"]["limit"] = json!({"type": "integer", "minimum": 1, "maximum": MAX_PAGE_SIZE});
                        schema["required"] = json!(["run_id"]);
                        "Read run status and events. Pass next_sequence as after_sequence on subsequent queries."
                    }
                    RunAction::Cancel => {
                        schema["properties"]["reason"] = json!({"type": "string"});
                        schema["required"] = json!(["run_id", "reason"]);
                        "Request cancellation and report whether it has taken effect. Do not infer cancellation from a request receipt."
                    }
                    _ => "Read the run summary and controlled artifact references, including patch and workspace. Never apply patches automatically.",
                };
                (description, schema)
            },
        };
        json!({"name": action.name(), "description": description, "inputSchema": schema})
    }).collect()
}

fn start_schema() -> &'static Value {
    static SCHEMA: OnceLock<Value> = OnceLock::new();
    SCHEMA.get_or_init(build_start_schema)
}

fn build_start_schema() -> Value {
    // Inline references because MCP clients differ in support for local $defs.
    // Serde's tagged enums/defaults/options remain defined by the run contract.
    let mut settings = schemars::gen::SchemaSettings::draft07();
    settings.inline_subschemas = true;
    let mut schema = serde_json::to_value(
        settings
            .into_generator()
            .into_root_schema_for::<StartRequest>(),
    )
    .expect("run request schema serializes");
    let config = &mut schema["properties"]["config"];
    config["required"]
        .as_array_mut()
        .expect("run config schema lists required fields")
        .retain(|field| {
            !matches!(
                field.as_str(),
                Some("algorithm" | "backend" | "network_policy" | "requirements")
            )
        });
    config["properties"]["algorithm"]["description"] =
        json!("Full algorithm configuration. If supplied with top-level algorithm or algorithm_parameters, the corresponding values must agree.");
    schema["properties"]["algorithm"] = json!({"type": "string", "description": "Installed algorithm name. Defaults to mcts if config.algorithm is also omitted."});
    schema["properties"]["algorithm_parameters"] = json!({"type": "object", "description": "Algorithm-specific parameters. For MCTS these override the default parameters."});
    fn close_objects(schema: &mut Value) {
        if let Some(object) = schema.as_object_mut() {
            if object.get("properties").is_some_and(Value::is_object) {
                object.insert("additionalProperties".into(), json!(false));
            }
            object.values_mut().for_each(close_objects);
        } else if let Some(items) = schema.as_array_mut() {
            items.iter_mut().for_each(close_objects);
        }
    }
    close_objects(&mut schema);
    schema
}

fn scoped_start_schema(scope: StartScope) -> Value {
    let mut schema = start_schema().clone();
    let sources = &mut schema["properties"]["code_source"];
    sources["oneOf"]
        .as_array_mut()
        .expect("code source variants")
        .retain_mut(
            |variant| match (scope, variant["properties"]["kind"]["enum"][0].as_str()) {
                (StartScope::BoundSession, Some("snapshot")) => {
                    variant["properties"]["state_id"] = json!({"const":"session_workspace"});
                    true
                }
                (StartScope::Stdio | StartScope::Http { .. }, Some("task")) => true,
                (
                    StartScope::Stdio
                    | StartScope::Http {
                        local_repositories: true,
                    },
                    Some("local_repository"),
                ) => true,
                _ => false,
            },
        );
    if matches!(scope, StartScope::BoundSession) {
        schema["properties"]["approval"]["properties"]
            .as_object_mut()
            .unwrap()
            .remove("workspace");
        schema["properties"]
            .as_object_mut()
            .unwrap()
            .remove("source_session");
    }
    schema
}

pub fn validate_start_fields(request: &Value) -> Result<(), RunError> {
    fn check(value: &Value, schema: &Value, path: &str) -> Result<(), RunError> {
        if let Some(variants) = schema["oneOf"].as_array() {
            if let Some(variant) = variants.iter().find(|variant| {
                ["kind", "selection"].iter().any(|&tag| {
                    variant["properties"][tag]["enum"]
                        .as_array()
                        .is_some_and(|options| options.contains(&value[tag]))
                })
            }) {
                return check(value, variant, path);
            }
        }
        if let (Some(object), Some(properties)) =
            (value.as_object(), schema["properties"].as_object())
        {
            for (key, child) in object {
                let field = format!("{path}.{key}");
                let schema = properties.get(key).ok_or_else(|| {
                    RunError::new(
                        RunErrorCode::InvalidRequest,
                        format!("unknown field {field}"),
                    )
                })?;
                check(child, schema, &field)?;
            }
        }
        Ok(())
    }
    check(request, start_schema(), "$")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_schema_and_field_check_share_public_objects() {
        for (scope, expected) in [
            (StartScope::Stdio, vec!["task", "local_repository"]),
            (
                StartScope::Http {
                    local_repositories: false,
                },
                vec!["task"],
            ),
            (
                StartScope::Http {
                    local_repositories: true,
                },
                vec!["task", "local_repository"],
            ),
            (StartScope::BoundSession, vec!["snapshot"]),
        ] {
            let schema = scoped_start_schema(scope);
            let kinds: Vec<_> = schema["properties"]["code_source"]["oneOf"]
                .as_array()
                .unwrap()
                .iter()
                .map(|variant| variant["properties"]["kind"]["enum"][0].as_str().unwrap())
                .collect();
            assert_eq!(kinds, expected);
            if matches!(scope, StartScope::BoundSession) {
                assert_eq!(
                    schema.pointer("/properties/code_source/oneOf/0/properties/state_id/const"),
                    Some(&json!("session_workspace"))
                );
                assert!(schema
                    .pointer("/properties/approval/properties/workspace")
                    .is_none());
            }
        }
        for (raw, path) in [
            (
                json!({"config":{"budget":{"max_tokens":1}}}),
                "$.config.budget",
            ),
            (
                json!({"config":{"backend":{"selection":"auto","extra":1}}}),
                "$.config.backend.extra",
            ),
            (
                json!({"code_source":{"kind":"task","extra":1}}),
                "$.code_source.extra",
            ),
            (
                json!({"config":{"algorithm":{"extra":1}}}),
                "$.config.algorithm.extra",
            ),
            (
                json!({"approval":{"workspace":{"extra":1}}}),
                "$.approval.workspace.extra",
            ),
        ] {
            assert_eq!(
                validate_start_fields(&raw).unwrap_err().message,
                format!("unknown field {path}")
            );
        }
        assert!(validate_start_fields(
            &json!({"config":{"algorithm":{"parameters":{"custom":1}}}})
        )
        .is_ok());
    }
}
