use std::time::Duration;

use platform_contracts_agent::RecentTurnText;
use serde::Deserialize;
use session_core::{SecurityContext, SessionApplication};

/// How many prior turns are used to summarize the task. The current
/// `/xg-go` message is intercepted before `submit_turn`, so it never reaches
/// the runtime transcript and must be appended separately.
const HISTORY_LIMIT: usize = 20;
const EXTRACT_TIMEOUT: Duration = Duration::from_secs(60);

/// A hosted entry authorizes the existing workspace only. The model may
/// summarize the task but cannot select paths, Git URLs or materialization.
pub(crate) async fn extract_hosted_goal(
    app: &SessionApplication,
    ctx: &SecurityContext,
    runtime_id: &str,
    goal: &str,
) -> String {
    const MAX_HISTORY_BYTES: usize = 24 * 1024;
    const MAX_GOAL_BYTES: usize = 16 * 1024;
    let Some(config) = LlmConfig::from_env() else {
        return goal.into();
    };
    let history = app
        .conversation_context(ctx, runtime_id, HISTORY_LIMIT)
        .await
        .unwrap_or_default();
    let mut remaining = MAX_HISTORY_BYTES;
    let mut bounded = Vec::new();
    for mut turn in history.into_iter().rev() {
        if remaining == 0 {
            break;
        }
        turn.text.truncate(utf8_prefix(&turn.text, remaining).len());
        remaining -= turn.text.len();
        bounded.push(turn);
    }
    bounded.reverse();
    match run_extraction(&config, &build_consolidation_context(&bounded, goal)).await {
        Ok(summary) if summary.len() <= MAX_GOAL_BYTES => summary,
        _ => goal.into(),
    }
}

pub(crate) fn utf8_prefix(text: &str, max_bytes: usize) -> &str {
    let mut end = text.len().min(max_bytes);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn build_consolidation_context(history: &[RecentTurnText], current: &str) -> String {
    let mut parts = Vec::with_capacity(history.len() + 2);
    parts.push("前序对话（可能为空）:".to_string());
    for item in history {
        parts.push(format!("[{}] {}", item.role, item.text));
    }
    parts.push("当前 /xg-go 指令:".to_string());
    parts.push(current.trim().to_string());
    parts.join("\n\n")
}

async fn run_extraction(config: &LlmConfig, context: &str) -> Result<String, String> {
    let client = reqwest::Client::builder()
        .timeout(EXTRACT_TIMEOUT)
        .build()
        .map_err(|error| error.to_string())?;

    let payload = serde_json::json!({
        "model": config.model,
        "temperature": 0.0,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": context}
        ],
    });

    let mut request = client.post(config.endpoint()).json(&payload);
    if let Some(api_key) = config.api_key.as_ref() {
        request = request.bearer_auth(api_key);
    }
    let response = request.send().await.map_err(|error| error.to_string())?;
    let status = response.status();
    let body = response.text().await.map_err(|error| error.to_string())?;
    if !status.is_success() {
        return Err(format!("LLM context extraction HTTP {status}: {body}"));
    }
    let content = parse_chat_content(&body)?;
    parse_goal(&content)
}

struct LlmConfig {
    api_base: String,
    model: String,
    api_key: Option<String>,
}

impl LlmConfig {
    fn from_env() -> Option<Self> {
        let env = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let api_base = env("XGOVERNOR_LLM_API_BASE")?;
        let model =
            env("XGOVERNOR_LLM_MODEL").unwrap_or_else(|| "DeepSeek-V4.1-Flash-1017".to_string());
        let api_key = env("XGOVERNOR_LLM_KEY_ENV").and_then(|key_env| env(&key_env));
        Some(Self {
            api_base,
            model,
            api_key,
        })
    }

    fn endpoint(&self) -> String {
        let base = self.api_base.trim_end_matches('/');
        if base.ends_with("/chat/completions") {
            base.to_string()
        } else {
            format!("{base}/chat/completions")
        }
    }
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
}

#[derive(Deserialize)]
struct ChatChoice {
    message: ChatMessageContent,
}

#[derive(Deserialize)]
struct ChatMessageContent {
    content: Option<String>,
}

fn parse_chat_content(body: &str) -> Result<String, String> {
    let parsed: ChatResponse = serde_json::from_str(body)
        .map_err(|error| format!("invalid chat completion response: {error}"))?;
    parsed
        .choices
        .into_iter()
        .next()
        .and_then(|choice| choice.message.content)
        .filter(|content| !content.trim().is_empty())
        .ok_or_else(|| "chat completion has no assistant text content".to_string())
}

fn parse_goal(content: &str) -> Result<String, String> {
    #[derive(Deserialize)]
    struct Summary {
        goal: String,
    }

    let mut cleaned = content.trim();
    if let Some(stripped) = cleaned.strip_prefix("```json") {
        cleaned = stripped;
    } else if let Some(stripped) = cleaned.strip_prefix("```") {
        cleaned = stripped;
    }
    while cleaned.ends_with("```") {
        cleaned = cleaned[..cleaned.len() - 3].trim_end();
    }
    let summary: Summary = serde_json::from_str(cleaned)
        .map_err(|error| format!("goal is not valid JSON: {error}"))?;
    if summary.goal.trim().is_empty() {
        return Err("summary goal is empty".to_string());
    }
    Ok(summary.goal)
}

const SYSTEM_PROMPT: &str = "\
你是任务梳理助手。根据前序对话和当前 /xg-go 指令，把用户目标梳理为可执行的任务。\n\
代码来源是已确认的会话工作区，任务应使用 /home/user/workspace/repo 下的现有文件。\n\
只输出 JSON 对象 {\"goal\":\"任务描述\"}，goal 必须非空。";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_fenced_goal() {
        let goal = parse_goal("```json\n{\"goal\":\"实现加法器\"}\n```").unwrap();
        assert_eq!(goal, "实现加法器");
    }

    #[test]
    fn rejects_missing_goal() {
        assert!(parse_goal("{}").is_err());
    }
}
