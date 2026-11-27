//! MCP stdio adapter for the run application's five entry actions.
use async_trait::async_trait;
use orchestration_contract::run::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const PROTOCOL: &str = "2025-11-25";
/// Use the same version set at transport validation and initialization.
pub fn supports_protocol(version: &str) -> bool {
    matches!(
        version,
        "2024-11-05" | "2025-03-26" | "2025-06-18" | PROTOCOL
    )
}

const MAX_MESSAGE: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunAction {
    Start,
    Status,
    Cancel,
    Result,
    List,
}

impl RunAction {
    fn name(self) -> &'static str {
        match self {
            Self::Start => "run_start",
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
    async fn start(&self, request: StartRequest) -> Result<StartResponse, String>;
    /// Entry applications may return a workspace confirmation preview before acceptance.
    async fn start_entry(&self, request: StartRequest) -> Result<Value, String> {
        self.start(request).await.map(encode)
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
}

impl<C: RunClient> McpServer<C> {
    pub fn new(client: C) -> Self {
        Self { client }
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
                let requested = params["protocolVersion"].as_str().unwrap_or(PROTOCOL);
                let version = if supports_protocol(requested) {
                    requested
                } else {
                    PROTOCOL
                };
                json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "xg-go", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": "Confirm budget and expected duration before starting. If a local workspace manifest is returned, present it and obtain user consent before retrying with the supplied workspace approval. Never apply patches automatically."
                })
            }
            "ping" => json!({}),
            "tools/list" => json!({"tools": tools()}),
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
                    RunAction::Start => {
                        let request = match decode_tool_start(arguments) {
                            Ok(request) => request,
                            Err(error) => return Some(rpc_error(id, -32602, &error.message)),
                        };
                        self.client.start_entry(request).await.map(encode)
                    }
                    RunAction::Status => forward!(status, StatusRequest),
                    RunAction::Cancel => forward!(cancel, CancelRequest),
                    RunAction::Result => forward!(result_entry, ResultRequest),
                    RunAction::List => forward!(list, ListRequest),
                };
                match response {
                    Ok(value) => json!({
                        "content": [{"type": "text", "text": value.to_string()}],
                        "structuredContent": {"result": value},
                        "isError": false
                    }),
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
                Ok(request) => self.handle(request).await,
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

fn invalid_start(message: impl Into<String>) -> RunError {
    RunError::new(RunErrorCode::InvalidRequest, message)
}

fn decode_tool_start(mut value: Value) -> Result<StartRequest, RunError> {
    let fields = value
        .as_object_mut()
        .ok_or_else(|| invalid_start("run_start arguments must be an object"))?;
    let name = fields
        .remove("algorithm")
        .map(|name| decode::<String>(name).map_err(|_| invalid_start("algorithm must be a string")))
        .transpose()?;
    let parameters = fields
        .remove("algorithm_parameters")
        .map(|parameters| {
            decode::<Map<String, Value>>(parameters)
                .map_err(|_| invalid_start("algorithm_parameters must be an object"))
        })
        .transpose()?;
    resolve_start_request(value, name.as_deref(), parameters)
}

/// Resolve the CLI selector and defaults without changing the typed run contract.
pub fn decode_start_request(
    value: Value,
    algorithm: Option<&str>,
) -> Result<StartRequest, RunError> {
    resolve_start_request(value, algorithm, None)
}

fn resolve_start_request(
    mut value: Value,
    name: Option<&str>,
    parameters: Option<Map<String, Value>>,
) -> Result<StartRequest, RunError> {
    if let Some(algorithm) = value["config"].get("algorithm") {
        if name.is_some_and(|name| algorithm["namespace"].as_str() != Some(name)) {
            return Err(invalid_start(
                "algorithm conflicts with config.algorithm.namespace",
            ));
        }
        if parameters
            .is_some_and(|parameters| algorithm["parameters"].as_object() != Some(&parameters))
        {
            return Err(invalid_start(
                "algorithm_parameters conflicts with config.algorithm.parameters",
            ));
        }
    } else {
        let name = name.unwrap_or("mcts");
        let mut defaults = if name == "mcts" {
            mcts_parameters(&value["code_source"])
        } else {
            Map::new()
        };
        defaults.extend(parameters.into_iter().flatten());
        let config = value
            .get_mut("config")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid_start("config must be an object"))?;
        config.insert(
            "algorithm".into(),
            json!({
                "namespace": name,
                "version": "1",
                "schema": format!("urn:xgovernor:{name}:run-config:1"),
                "parameters": defaults,
            }),
        );
    }
    decode(value).map_err(|_| invalid_start("invalid start request"))
}

fn mcts_parameters(source: &Value) -> Map<String, Value> {
    let task = match (source["kind"].as_str(), source["task"].as_str()) {
        (Some("task"), Some("swe_bench" | "swe-bench" | "sweverified")) => {
            json!({"mode": "sweverified", "arguments": {"instance_id": source["reference"]}})
        }
        (Some("task"), Some("deepswe" | "deep_swe")) => {
            json!({"mode": "deepswe", "arguments": {"task_id": source["reference"]}})
        }
        (Some("task"), Some("zsoft")) => {
            json!({"mode": "zsoft", "arguments": {"task_id": source["reference"]}})
        }
        _ => json!({"mode": "generic"}),
    };
    Map::from_iter([
        ("max_iters".into(), json!(1)),
        ("branching".into(), json!(2)),
        ("max_concurrent".into(), json!(1)),
        ("task".into(), task),
    ])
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

fn actions() -> [RunAction; 5] {
    [
        RunAction::Start,
        RunAction::Status,
        RunAction::Cancel,
        RunAction::Result,
        RunAction::List,
    ]
}

fn tools() -> Vec<Value> {
    actions().into_iter().map(|action| {
        let (description, schema) = match action {
            RunAction::Start => (
                "Start a background run. Select an installed algorithm with algorithm and pass parameters in algorithm_parameters. Omit selection for MCTS. Confirm budget and expected duration with the user first. Reuse start_key on retry. For local_repository, omit approval.workspace to request the upload manifest, then resend with the returned approval only after user consent. Acceptance returns a run ID.",
                start_schema(),
            ),
            RunAction::List => (
                "List runs using the run application's session filter and pagination.",
                json!({"type": "object", "properties": {
                    "source_session_id": {"type": ["string", "null"]},
                    "cursor": {"type": ["string", "null"]},
                    "limit": {"type": "integer", "minimum": 0, "maximum": u32::MAX}
                }, "required": ["limit"]}),
            ),
            action => {
                let mut schema = json!({"type": "object", "properties": {
                    "run_id": {"type": "string"}
                }, "required": ["run_id"]});
                let description = match action {
                    RunAction::Status => {
                        schema["properties"]["after_sequence"] = json!({"type": "integer", "minimum": 0});
                        schema["properties"]["limit"] = json!({"type": "integer", "minimum": 0, "maximum": u32::MAX});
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

fn start_schema() -> Value {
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
        .retain(|field| field != "algorithm");
    config["properties"]["algorithm"]["description"] =
        json!("Full algorithm configuration. If supplied with top-level algorithm or algorithm_parameters, the corresponding values must agree.");
    schema["properties"]["algorithm"] = json!({"type": "string", "description": "Installed algorithm name. Defaults to mcts if config.algorithm is also omitted."});
    schema["properties"]["algorithm_parameters"] = json!({"type": "object", "description": "Algorithm-specific parameters. For MCTS these override the default parameters."});
    schema
}
