use crate::RuntimeUsage;
use crate::{RuntimeError, RuntimeEvent, RuntimeFailure, RuntimeStateSnapshot};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Internal worker response envelope shared by runtime worker supervisors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkerResponse {
    Ready,
    Event {
        event: RuntimeEvent,
    },
    State {
        state: RuntimeStateSnapshot,
    },
    Error {
        error: RuntimeError,
    },
    #[serde(other)]
    Unknown,
}

pub fn encode_worker_response(response: &WorkerResponse) -> Result<String, serde_json::Error> {
    encode_ndjson(response)
}

pub fn decode_worker_response(line: &str) -> Result<WorkerResponse, serde_json::Error> {
    decode_ndjson(line)
}

/// Projects worker control-plane failures into the normalized terminal event
/// vocabulary used after a turn has already been accepted.
pub fn worker_error_event(error: RuntimeError) -> RuntimeEvent {
    let (code, message, retryable) = match error {
        RuntimeError::WorkerUnavailable { message, retryable } => {
            ("worker_unavailable", message, retryable)
        }
        other => (
            "worker_protocol_error",
            format!("worker protocol error: {other:?}"),
            false,
        ),
    };
    RuntimeEvent::Failed {
        error: RuntimeFailure {
            code: code.into(),
            message,
            retryable,
            details: Value::Null,
        },
        usage: RuntimeUsage::default(),
        trace: None,
    }
}

fn encode_ndjson<T: Serialize>(value: &T) -> Result<String, serde_json::Error> {
    let mut line = serde_json::to_string(value)?;
    line.push('\n');
    Ok(line)
}

fn decode_ndjson<T: for<'de> Deserialize<'de>>(line: &str) -> Result<T, serde_json::Error> {
    serde_json::from_str(line.trim_end_matches(['\r', '\n']))
}
