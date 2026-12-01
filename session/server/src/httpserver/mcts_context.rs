use platform_contracts_agent::RecentTurnText;
use serde::Deserialize;
use session_core::{SecurityContext, SessionApplication};

/// A hosted entry authorizes the existing workspace only. The model may
/// summarize the task but cannot select paths, Git URLs or materialization.
pub(crate) async fn extract_hosted_goal(
    app: &SessionApplication,
    ctx: &SecurityContext,
    runtime_id: &str,
    goal: &str,
) -> String {
    let Ok(Some(config)) = LlmConfig::from_env() else {
        return goal.into();
    };
    let history = app
        .conversation_context(ctx, runtime_id, usize::MAX)
        .await
        .unwrap_or_default();
    summarize_goal(&config, &history, goal).await
}

async fn summarize_goal(config: &LlmConfig, history: &[RecentTurnText], goal: &str) -> String {
    run_extraction(config, &build_consolidation_context(history, goal))
        .await
        .unwrap_or_else(|_| goal.into())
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
    let mut client = reqwest::Client::builder();
    if let Some(timeout) = crate::limits::SessionLimits::from_env()?.model {
        client = client.timeout(timeout);
    }
    let client = client.build().map_err(|error| error.to_string())?;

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

pub fn validate_model_config() -> Result<(), &'static str> {
    LlmConfig::from_env().map(|_| ())
}

struct LlmConfig {
    api_base: String,
    model: String,
    api_key: Option<String>,
}

impl LlmConfig {
    fn from_env() -> Result<Option<Self>, &'static str> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(
        mut lookup: impl FnMut(&str) -> Option<String>,
    ) -> Result<Option<Self>, &'static str> {
        let mut env = |name: &str| {
            lookup(name)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let Some(api_base) = env("XGOVERNOR_LLM_API_BASE") else {
            return Ok(None);
        };
        let model = env("XGOVERNOR_LLM_MODEL")
            .ok_or("XGOVERNOR_LLM_MODEL must be set when XGOVERNOR_LLM_API_BASE is set")?;
        let api_key = env("XGOVERNOR_LLM_KEY_ENV").and_then(|key_env| env(&key_env));
        Ok(Some(Self {
            api_base,
            model,
            api_key,
        }))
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

    #[tokio::test]
    async fn hosted_goal_keeps_constraints_from_long_history_and_accepts_a_full_summary() {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_base = format!("http://{}/v1", listener.local_addr().unwrap());
        let summary = "Detailed requirement. ".repeat(1_000);
        let returned = summary.clone();
        let routes = Router::new().route("/v1/chat/completions", post(move |Json(body): Json<Value>| {
            let returned = returned.clone();
            async move {
                let input = body["messages"][1]["content"].as_str().unwrap();
                assert!(input.contains("Preserve the input file"));
                assert!(input.contains("Finish with the requested export"));
                assert!(input.len() > 24 * 1024);
                Json(json!({"choices":[{"message":{"content": json!({"goal": returned}).to_string()}}]}))
            }
        }));
        let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        let config = LlmConfig {
            api_base,
            model: "test-model".into(),
            api_key: None,
        };
        let history = std::iter::once(RecentTurnText {
            role: "user".into(),
            text: "Preserve the input file".into(),
        })
        .chain((0..30).map(|_| RecentTurnText {
            role: "assistant".into(),
            text: "intermediate work; ".repeat(100),
        }))
        .collect::<Vec<_>>();
        assert_eq!(
            summarize_goal(&config, &history, "Finish with the requested export").await,
            summary
        );
        server.abort();
    }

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

#[cfg(test)]
mod env_tests {
    use super::*;

    #[test]
    fn configured_endpoint_requires_an_explicit_model() {
        let config = LlmConfig::from_lookup(|name| match name {
            "XGOVERNOR_LLM_API_BASE" => Some("https://models.example.invalid/v1".into()),
            "XGOVERNOR_LLM_MODEL" => Some(" ".into()),
            _ => None,
        });
        assert!(matches!(config, Err(message) if message.contains("XGOVERNOR_LLM_MODEL")));
        assert!(matches!(LlmConfig::from_lookup(|_| None), Ok(None)));
    }
}
