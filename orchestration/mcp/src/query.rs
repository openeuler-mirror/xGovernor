//! Normalize command and tool inputs before calling the authorized run client.
use crate::{encode, follow, result, RunAction, RunClient};
use orchestration_contract::{execution::Failure, run::*};
use serde::Serialize;
use serde_json::{json, Value};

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
    algorithm == "mcts"
}

#[derive(Serialize)]
pub struct StatusPage {
    #[serde(flatten)]
    pub page: StatusResponse,
    pub algorithm: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

pub fn summary(run: &RunSummary, failure: Option<&Failure>) -> RunSummary {
    let mut run = run.clone();
    if run.status == RunStatus::Failed {
        let detail = failure
            .map(|f| f.message.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&run.summary);
        let payload = detail
            .strip_prefix("algorithm failed: ")
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .filter(|p| p["code"] == "NoCandidates");
        run.summary = payload
            .as_ref()
            .and_then(|p| p["message"].as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(detail)
            .to_owned();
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

    pub(crate) async fn execute_with_progress(
        self,
        client: &impl RunClient,
        wait: bool,
        progress: Option<crate::Progress>,
    ) -> Result<Value, RunError> {
        self.dispatch(client, wait, progress)
            .await
            .map_err(client_error)
    }

    async fn dispatch(
        self,
        client: &impl RunClient,
        wait: bool,
        progress: Option<crate::Progress>,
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
