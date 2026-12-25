//! Shared command, query and presentation models for run clients.
pub mod display;
pub mod follow;
mod json;
pub mod result;

pub use self::json::UniqueJson;
use async_trait::async_trait;
pub use orchestration_contract::algorithm;
use orchestration_contract::{execution::Failure, run::*};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunAction {
    Command,
    Follow,
    Status,
    Cancel,
    Result,
    List,
}

impl RunAction {
    pub fn name(self) -> &'static str {
        match self {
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
    fn default_algorithm(&self) -> &str {
        orchestration_contract::DEFAULT_ALGORITHM
    }
    fn installed_algorithms(&self) -> Vec<String> {
        vec![]
    }
    /// Runs directory used to display local patch paths and retrieval commands.
    fn local_runs_dir(&self) -> Option<&std::path::Path> {
        None
    }
    async fn command(&self, _text: &str, _fields: Map<String, Value>) -> Result<Value, String> {
        Err(RunError::new(RunErrorCode::InvalidRequest, "command is unavailable").json())
    }
    async fn status(&self, request: StatusRequest) -> Result<StatusPage, String>;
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
        self.result(request).await.map(result_value)
    }
    async fn list(&self, request: ListRequest) -> Result<ListResponse, String>;
}

#[async_trait]
pub trait Progress: Send {
    async fn send(&mut self, message: String) -> Result<(), String>;
}

pub fn result_value(reply: ResultResponse) -> Value {
    let mut value = encode(&reply);
    if reply.result.is_some() && reply.failure.is_none() {
        value["patch_message"] = follow::patch_line(&reply.run, &reply.patch_view, None).into();
    }
    value
}

fn encode<T: Serialize>(response: T) -> Value {
    serde_json::to_value(response).expect("run responses serialize to JSON")
}

pub fn actions() -> [RunAction; 6] {
    [
        RunAction::Command,
        RunAction::Status,
        RunAction::Cancel,
        RunAction::Result,
        RunAction::List,
        RunAction::Follow,
    ]
}

pub fn start_schema() -> &'static Value {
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
        json!("Full algorithm configuration. If supplied with --algorithm or algorithm_parameters, the corresponding values must agree.");
    schema["properties"]["algorithm"] = json!({"type": "string", "description": "Installed algorithm name. Defaults to the configured algorithm, then mcts."});
    schema["properties"]["prompt_profile"] = json!({"type":"string","minLength":1,"maxLength":128,"description":"Configured prompt profile name. Equivalent to --prompt-profile NAME; omit to use generic prompts."});
    schema["properties"]["algorithm_parameters"] = json!({"type": "object", "description": "Algorithm-specific parameters. Overrides the selected algorithm defaults."});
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

pub const DEFAULT_LIMIT: u32 = 100;
pub const MAX_PAGE_SIZE: u32 = 1000;

pub fn invalid(message: impl Into<String>) -> RunError {
    RunError::new(RunErrorCode::InvalidRequest, message)
}

pub fn validate_page_size(limit: u32) -> Result<(), RunError> {
    if (1..=MAX_PAGE_SIZE).contains(&limit) {
        Ok(())
    } else {
        Err(invalid(format!(
            "limit must be between 1 and {MAX_PAGE_SIZE}"
        )))
    }
}

pub fn client_error(error: String) -> RunError {
    serde_json::from_str(&error)
        .unwrap_or_else(|_| RunError::new(RunErrorCode::Internal, "run operation unavailable"))
}

pub fn auto_follow(algorithm: &str) -> bool {
    orchestration_contract::algorithm(algorithm).is_some_and(|s| s.auto_follow)
}

#[derive(Serialize)]
pub struct StatusPage {
    #[serde(flatten)]
    pub page: StatusResponse,
    pub algorithm: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

pub fn recording_line(complete: bool, last_sequence: u64, reason: Option<&str>) -> String {
    let state = if complete { "complete" } else { "incomplete" };
    let reason = match reason {
        Some("size_limit") => ", size limit reached",
        Some("write_failed") => ", write failed",
        Some("sync_failed") => ", sync failed",
        _ => "",
    };
    format!("Execution recording: {state} (last sequence {last_sequence}{reason})")
}

pub fn summary(run: &RunSummary, failure: Option<&Failure>) -> RunSummary {
    let mut run = run.clone();
    if run.status == RunStatus::Failed {
        let detail = failure
            .map(|f| f.message.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&run.summary);
        if !run
            .summary
            .strip_prefix(detail)
            .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('\n'))
        {
            run.summary = detail.to_owned();
        }
    }
    run
}

pub fn action(verb: &str) -> Option<RunAction> {
    crate::actions()
        .into_iter()
        .find(|a| a.name().strip_prefix("run_") == Some(verb))
}

pub fn schema(action: RunAction) -> Value {
    use RunAction::*;
    let mut schema = json!({"type":"object","additionalProperties":false,
        "properties":{"run_id":{"type":"string","minLength":1}},"required":["run_id"]});
    if action == RunAction::List {
        schema["required"] = json!([]);
        schema["properties"] = json!({
            "source_session_id":{"type":["string","null"]}, "cursor":{"type":["string","null"]}
        });
    }
    let fields = &mut schema["properties"];
    if matches!(action, Status | Follow) {
        fields["after_sequence"] = json!({"type":"integer","minimum":0});
    }
    if matches!(action, Status | Follow | List) {
        fields["limit"] =
            json!({"type":"integer","minimum":1,"maximum":MAX_PAGE_SIZE,"default":DEFAULT_LIMIT});
    }
    if action == RunAction::Cancel {
        fields["reason"] = json!({"type":"string","default":"user requested cancellation"});
    }
    schema
}

pub enum Query {
    Status(StatusRequest, bool),
    Follow(String, Option<u64>, u32),
    List(ListRequest),
    Cancel(CancelRequest),
    Result(ResultRequest),
}

impl Query {
    pub fn parse(action: RunAction, mut args: Value) -> Result<Self, RunError> {
        let schema = schema(action);
        let fields = args
            .as_object_mut()
            .ok_or_else(|| invalid("expected query arguments"))?;
        for key in fields.keys() {
            if schema["properties"].get(key).is_none() {
                return Err(invalid(format!("unknown query argument {key}")));
            }
        }
        let snapshot = !fields.contains_key("after_sequence") && !fields.contains_key("limit");
        for (name, spec) in schema["properties"].as_object().unwrap() {
            if let Some(default) = spec.get("default") {
                fields.entry(name).or_insert_with(|| default.clone());
            }
        }
        if schema["required"].get(0).is_some()
            && args["run_id"].as_str().unwrap_or("").trim().is_empty()
        {
            return Err(invalid("a run ID is required"));
        }
        let decode = |_| invalid("invalid query arguments");
        if let Some(limit) = args.get("limit") {
            validate_page_size(serde_json::from_value(limit.clone()).map_err(decode)?)?;
        }
        Ok(match action {
            RunAction::Status | RunAction::Follow => {
                let after = args.get("after_sequence").and_then(Value::as_u64);
                if args.get("after_sequence").is_none() {
                    args["after_sequence"] = json!(0);
                }
                let req: StatusRequest = serde_json::from_value(args).map_err(decode)?;
                if action == RunAction::Follow {
                    Self::Follow(req.run_id, after, req.limit)
                } else {
                    Self::Status(req, snapshot)
                }
            }
            RunAction::List => Self::List(serde_json::from_value(args).map_err(decode)?),
            RunAction::Cancel => Self::Cancel(serde_json::from_value(args).map_err(decode)?),
            RunAction::Result => Self::Result(serde_json::from_value(args).map_err(decode)?),
            RunAction::Command => return Err(invalid("expected a query")),
        })
    }

    pub async fn execute(self, client: &impl RunClient, wait: bool) -> Result<Value, RunError> {
        self.execute_with_progress(client, wait, None).await
    }

    pub async fn execute_with_progress(
        self,
        client: &impl RunClient,
        wait: bool,
        progress: Option<&mut dyn Progress>,
    ) -> Result<Value, RunError> {
        self.dispatch(client, wait, progress)
            .await
            .map_err(client_error)
    }

    async fn dispatch(
        self,
        client: &impl RunClient,
        wait: bool,
        progress: Option<&mut dyn Progress>,
    ) -> Result<Value, String> {
        match self {
            Self::Status(req, true) => follow::snapshot(client, req).await,
            Self::Status(req, false) => follow::status(client, req).await,
            Self::List(req) => client.list(req).await.map(encode),
            Self::Cancel(req) => client.cancel(req).await.map(encode),
            Self::Result(req) => result::query(client, req).await,
            Self::Follow(id, after, limit) => {
                let mut reader = follow::Follow::default();
                if wait {
                    return reader
                        .next_update(client, &id, after, limit, progress)
                        .await
                        .map(encode);
                }
                let page = reader.read_page(client, &id, after, limit).await?;
                let mut value = encode(&page);
                value["limit"] = limit.into();
                value["run_id"] = id.into();
                value["after_sequence"] = after.into();
                if let Some(body) = page.finished {
                    value["display"] = body.into();
                }
                Ok(value)
            }
        }
    }
}
