//! MCP stdio adapter for the run application's five entry actions.
mod json;

pub use self::json::UniqueJson;
use async_trait::async_trait;
use orchestration_contract::run::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Map, Value};
use std::sync::OnceLock;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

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

const MAX_MESSAGE: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunAction {
    Start,
    Command,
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
                    "instructions": "Confirm the run limits and expected duration before starting. Present unset token or time limits as unlimited (不限). If a local workspace manifest is returned, present it and obtain user consent before retrying with the supplied workspace approval. Never apply patches automatically."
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
                let arguments = params.get("arguments").cloned().unwrap_or(json!({}));
                macro_rules! forward {
                    ($method:ident, $request:ty) => {{
                        let Ok(request) = decode::<$request>(arguments) else {
                            return Some(rpc_error(id, -32602, "Invalid tool arguments"));
                        };
                        self.client.$method(request).await.map(encode)
                    }};
                }
                let response = match action {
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
                            forward!(status, StatusRequest)
                        } else {
                            forward!(list, ListRequest)
                        }
                    }
                    RunAction::Cancel => forward!(cancel, CancelRequest),
                    RunAction::Result => forward!(result_entry, ResultRequest),
                };
                match response {
                    Ok(value) => {
                        let mut content = vec![json!({"type":"text","text":value.to_string()})];
                        if let Some(budget) = value.get("budget") {
                            let unlimited: Vec<_> =
                                [("max_tokens", "Token"), ("max_time_ms", "时间")]
                                    .into_iter()
                                    .filter_map(|(field, label)| {
                                        budget[field].is_null().then_some(label)
                                    })
                                    .collect();
                            if !unlimited.is_empty() {
                                content.push(json!({"type":"text",
                                    "text":format!("{}上限不限", unlimited.join("和"))}));
                            }
                        }
                        json!({
                            "content": content, "structuredContent": {"result": value}, "isError": false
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
        loop {
            let mut bytes = Vec::new();
            let count = (&mut input)
                .take(MAX_MESSAGE + 1)
                .read_until(b'\n', &mut bytes)
                .await?;
            if count == 0 {
                return Ok(());
            }
            if count as u64 > MAX_MESSAGE {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "MCP message exceeds size limit",
                ));
            }
            let response = match serde_json::from_slice(&bytes) {
                Ok(UniqueJson(request)) => self.handle(request).await,
                Err(_) => Some(rpc_error(Value::Null, -32700, "Parse error")),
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

fn actions() -> [RunAction; 6] {
    [
        RunAction::Start,
        RunAction::Command,
        RunAction::Status,
        RunAction::Cancel,
        RunAction::Result,
        RunAction::List,
    ]
}

fn tools(scope: StartScope) -> Vec<Value> {
    actions().into_iter().map(|action| {
        let (description, schema) = match action {
            RunAction::Start => (
                "Start a background run. Select an installed algorithm with algorithm and pass parameters in algorithm_parameters. Omit selection for MCTS. Token and time limits are optional. Confirm the limits and expected duration with the user first. Reuse start_key on retry. For local_repository, omit approval.workspace to request the upload manifest, then resend with the returned approval only after user consent. Acceptance returns a run ID.",
                scoped_start_schema(scope),
            ),
            RunAction::Command => (
                "Run an xg-go command or query using the user's command text.",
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
                        schema["required"] = json!(["run_id", "after_sequence", "limit"]);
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
                json!({"config":{"budget":{"max_token":1}}}),
                "$.config.budget.max_token",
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
