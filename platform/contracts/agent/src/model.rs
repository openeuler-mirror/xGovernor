use serde::{Deserialize, Serialize};

/// Explicit wire protocol for custom model endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LlmApi {
    #[serde(rename = "openai-completions")]
    OpenaiCompletions,
    #[serde(rename = "openai-responses")]
    OpenaiResponses,
    #[serde(rename = "anthropic-messages")]
    AnthropicMessages,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LlmInput {
    Text,
    Image,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmCapabilities {
    pub reasoning: Option<bool>,
    pub input: Option<Vec<LlmInput>>,
    pub context_window: Option<u32>,
    pub max_tokens: Option<u32>,
}

impl LlmCapabilities {
    pub fn validate(&self) -> Result<(), String> {
        if self.input.as_ref().is_some_and(Vec::is_empty) {
            return Err("llm.capabilities.input must not be empty".into());
        }
        if self.context_window == Some(0) || self.max_tokens == Some(0) {
            return Err("model token limits must be positive".into());
        }
        if let (Some(context), Some(output)) = (self.context_window, self.max_tokens) {
            if output > context {
                return Err("max_tokens must not exceed context_window".into());
            }
        }
        Ok(())
    }
}

/// Request-only LLM configuration. `api_key` must be consumed during request
/// handling and must never be projected into a descriptor or persistent state.
#[derive(Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct LlmOverrideRequest {
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub api_base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<LlmApi>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<LlmCapabilities>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
}

impl std::fmt::Debug for LlmOverrideRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmOverrideRequest")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("api_key", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

/// Safe response/persistence projection: a key value cannot be represented.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedLlmDescriptor {
    pub provider: String,
    pub model: String,
    #[serde(default)]
    pub api_base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<LlmApi>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<LlmCapabilities>,
    pub credential_source: String,
}
