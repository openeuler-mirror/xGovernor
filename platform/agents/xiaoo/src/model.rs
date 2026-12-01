use crate::{invalid, unsupported};
use platform_agent_support::RuntimeHostError;
use platform_contracts_agent::{
    LlmApi, LlmCapabilities, LlmInput, ModelCredential, ResolvedLlmDescriptor, ResolvedModel,
};
use platform_deployment::limits::{min_limit, AgentLimits};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::{contains_secret, policy::Role, RuntimeError};

pub const ACTIVE: &str = "active";
pub const MODEL_KEY: &str = "XGOVERNOR_ACP_MODEL_KEY";

pub(crate) struct Model {
    provider: String,
    model: String,
    api_base: String,
    context_window: Option<u32>,
    max_tokens: Option<u32>,
    credential: ModelCredential,
}

impl Model {
    pub fn from_deployment(config: &ResolvedModel) -> Result<Self, RuntimeHostError> {
        if config.provider.trim().is_empty() || config.model.trim().is_empty() {
            return Err(invalid("xiaoO model provider and name are required"));
        }
        platform_deployment::model::model_endpoint(&config.api_base).map_err(invalid)?;
        if let Some(caps) = &config.capabilities {
            platform_deployment::model::validate_capabilities(caps).map_err(invalid)?;
            if caps.reasoning.is_some()
                || caps
                    .input
                    .as_ref()
                    .is_some_and(|input| input != &[LlmInput::Text])
            {
                return Err(unsupported("llm_capabilities").into());
            }
            if caps.context_window.is_some_and(|size| size < 4096) {
                return Err(invalid("xiaoO requires a context window of at least 4096"));
            }
        }
        let model = Self {
            provider: config.provider.clone(),
            model: config.model.clone(),
            api_base: config.api_base.clone(),
            context_window: config
                .capabilities
                .as_ref()
                .and_then(|caps| caps.context_window),
            max_tokens: config
                .capabilities
                .as_ref()
                .and_then(|caps| caps.max_tokens),
            credential: config.credential.clone(),
        };
        if model.api() != Some(config.api) {
            return Err(unsupported("llm_api").into());
        }
        model.credential()?;
        Ok(model)
    }

    fn api(&self) -> Option<LlmApi> {
        match self.provider.as_str() {
            "anthropic" => Some(LlmApi::AnthropicMessages),
            "openai" | "openai-compatible" | "deepseek" => Some(LlmApi::OpenaiCompletions),
            _ => None,
        }
    }

    pub fn descriptor(&self) -> ResolvedLlmDescriptor {
        ResolvedLlmDescriptor {
            provider: self.provider.clone(),
            model: self.model.clone(),
            api_base: Some(self.api_base.clone()),
            api: self.api(),
            capabilities: Some(LlmCapabilities {
                input: Some(vec![LlmInput::Text]),
                context_window: self.context_window,
                max_tokens: self.max_tokens,
                ..Default::default()
            }),
            credential_source: "deployment".into(),
        }
    }

    fn credential(&self) -> Result<&str, RuntimeHostError> {
        self.credential
            .as_str()
            .ok()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid("xiaoO model credential unavailable"))
    }
}

#[derive(Clone, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ModelOptions {
    pub(crate) reasoning_efforts: Option<BTreeSet<String>>,
    pub(crate) default_reasoning: Option<String>,
}

impl ModelOptions {
    pub fn default_effort(&self) -> &str {
        self.default_reasoning.as_deref().unwrap_or("default")
    }

    pub fn supports(&self, effort: &str) -> bool {
        self.reasoning_efforts
            .as_ref()
            .map_or(effort == "default", |efforts| efforts.contains(effort))
    }

    pub fn validate(&self) -> Result<(), RuntimeHostError> {
        if !self.supports(self.default_effort())
            || self
                .reasoning_efforts
                .iter()
                .flatten()
                .any(|value| !matches!(value.as_str(), "default" | "off" | "high" | "max"))
        {
            return Err(invalid("invalid xiaoO reasoning options"));
        }
        Ok(())
    }
}

pub(crate) fn valid_profile_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub(crate) type Credentials = BTreeMap<String, String>;

pub(crate) fn protected(value: &Value, credentials: &Credentials) -> bool {
    credentials.values().any(|key| contains_secret(value, key))
}

pub(crate) fn launch_config(
    model: &Model,
    reasoning: &ModelOptions,
    role: Option<&Role>,
    coding: bool,
    interactive: bool,
    limits: AgentLimits,
) -> Result<(String, Credentials), RuntimeHostError> {
    #[derive(Serialize)]
    struct Profile<'a> {
        provider: &'a str,
        model: &'a str,
        api_base: Option<&'a str>,
        api_key_env: String,
        context_window: Option<u32>,
        max_tokens: Option<u32>,
        #[serde(flatten)]
        reasoning: &'a ModelOptions,
    }
    #[derive(Serialize)]
    struct Delegation {
        permission: &'static str,
        exclusive_writer: bool,
        allow_interaction: bool,
    }
    #[derive(Serialize)]
    struct Limits {
        llm_attempt_timeout_ms: Option<u64>,
        retry_count: Option<u32>,
    }
    #[derive(Serialize)]
    struct Config<'a> {
        default_model: &'static str,
        default_role: Option<&'static str>,
        models: BTreeMap<&'a str, Profile<'a>>,
        roles: BTreeMap<&'static str, &'a Role>,
        delegation: Delegation,
        limits: Option<Limits>,
    }
    let credentials = Credentials::from([(MODEL_KEY.into(), model.credential()?.to_owned())]);
    let profile = Profile {
        provider: &model.provider,
        model: &model.model,
        api_base: Some(&model.api_base),
        api_key_env: MODEL_KEY.into(),
        context_window: model.context_window,
        max_tokens: model.max_tokens,
        reasoning,
    };
    let mut role = role.cloned();
    if let Some(steps) = limits.steps {
        let role = role.get_or_insert_with(Role::default);
        role.max_turns = min_limit(role.max_turns, Some(steps));
    }
    let role = role.as_ref();
    let text = toml::to_string(&Config {
        default_model: ACTIVE,
        default_role: role.map(|_| "session"),
        models: [(ACTIVE, profile)].into(),
        roles: role.map(|role| ("session", role)).into_iter().collect(),
        delegation: Delegation {
            permission: if coding { "preauthorized" } else { "deny" },
            exclusive_writer: coding,
            allow_interaction: interactive,
        },
        limits: (limits.model_timeout_s.is_some() || limits.transient_retries.is_some()).then_some(
            Limits {
                llm_attempt_timeout_ms: limits
                    .model_timeout_s
                    .map(|seconds| u64::from(seconds) * 1000),
                retry_count: limits.transient_retries,
            },
        ),
    })
    .map_err(|_| invalid("could not encode xiaoO launcher configuration"))?;
    if credentials.values().any(|key| text.contains(key)) {
        return Err(invalid(
            "launcher configuration contains a model credential",
        ));
    }
    Ok((text, credentials))
}

pub(crate) fn reasoning_id(value: &str) -> Result<&'static str, RuntimeError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "default" | "auto" => Ok("default"),
        "off" | "none" | "disabled" => Ok("off"),
        "high" => Ok("high"),
        "max" | "xhigh" | "maximum" => Ok("max"),
        _ => Err(invalid("invalid xiaoO reasoning effort").into()),
    }
}
