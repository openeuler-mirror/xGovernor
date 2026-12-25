//! Classify and sanitize model diagnostics reported by ACP agents.
use crate::{schema::Error, TurnUsage};
use serde_json::{json, Value};

#[derive(Default)]
pub struct ModelError<'a> {
    pub status: Option<u64>,
    pub timeout: bool,
    pub request: Option<&'a str>,
    pub retryable: Option<bool>,
}

pub(crate) struct PromptFailure {
    pub code: &'static str,
    pub message: String,
    pub details: Value,
    pub usage: TurnUsage,
}

pub(crate) fn prompt_failure(
    model: ModelError<'_>,
    error: &Error,
    redact: fn(String) -> String,
) -> PromptFailure {
    let http = model.status.filter(|s| (100..=599).contains(s));
    let (category, code, transient) = match http {
        Some(401 | 403) => ("authentication", "llm_auth", false),
        Some(404) => ("model", "llm_model", false),
        Some(429) => ("rate_limit", "acp_prompt_failed", true),
        Some(502..=504) => ("gateway", "llm_gateway", true),
        Some(408) => ("timeout", "llm_timeout", true),
        _ if model.timeout => ("timeout", "llm_timeout", true),
        Some(500..=599) => ("server", "llm_server", true),
        _ => ("prompt", "acp_prompt_failed", false),
    };
    let request = model.request.filter(|id| {
        !id.is_empty()
            && id.len() <= 128
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            && !id.starts_with("sk-")
            && !id.starts_with("eyJ")
            && redact(id.to_string()) == *id
    });
    let rpc = i32::from(error.code);
    let mut message = format!("ACP error {rpc}: {category}");
    if let Some(status) = http {
        message.push_str(&format!(" (HTTP {status})"));
    } else if !model.timeout && model.request.is_none() && model.retryable.is_none() {
        message.push_str(&format!(": {}", redact(error.message.clone())));
    }
    if model.timeout {
        message.push_str(" (model request timed out)");
    }
    if let Some(id) = request {
        message.push_str(&format!(" (request {id})"));
    }
    // A transient model request does not make a turn with tool calls safe to replay.
    let retryable = model.retryable.unwrap_or(transient);
    if http.is_some() || model.timeout || model.retryable.is_some() {
        message.push_str(&format!(" (model request retryable: {retryable})"));
    }
    PromptFailure {
        code,
        message,
        usage: TurnUsage::from_error(error),
        details: json!({"rpc_code":rpc,"category":category,"http_status":http,
            "timed_out":model.timeout,"request_id":request,"request_retryable":retryable}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeout_preserves_explicit_retry_policy_and_rejects_sensitive_ids() {
        for id in ["leaked", "bad\nid", "sk-private"] {
            let model = ModelError {
                timeout: true,
                request: Some(id),
                retryable: Some(false),
                ..Default::default()
            };
            let error = Error::new(-32000, "failed");
            let failure = prompt_failure(model, &error, |s| s.replace("leaked", "[redacted]"));
            assert_eq!(failure.code, "llm_timeout");
            assert_eq!(failure.details["request_retryable"], false);
            assert!(failure.details["request_id"].is_null());
            assert!(!failure.message.contains(id));
        }
    }
}
