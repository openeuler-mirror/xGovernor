use crate::{invalid, unsupported};
use platform_agent_support::RuntimeHostError;
use platform_contracts_agent::{
    LlmApi, LlmCapabilities, LlmInput, LlmOverrideRequest, ResolvedLlmDescriptor,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::{contains_secret, policy::Role, RuntimeError, Settings};

pub const ACTIVE: &str = "active";
pub const MODEL_KEY: &str = "XGOVERNOR_ACP_MODEL_KEY";

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Model {
    provider: String,
    model: String,
    api_base: Option<String>,
    api_key_env: String,
    context_window: Option<u32>,
}

impl Model {
    pub fn resolve(
        settings: &crate::Settings,
        override_: Option<&LlmOverrideRequest>,
        saved: Option<Self>,
    ) -> Result<Self, RuntimeHostError> {
        let mut model = saved.unwrap_or_else(|| Self {
            provider: settings.provider.clone().unwrap_or_default(),
            model: settings.model.clone().unwrap_or_default(),
            api_base: settings.api_base.clone(),
            api_key_env: settings.api_key_env.clone().unwrap_or_default(),
            context_window: None,
        });
        if let Some(config) = override_ {
            Self::validate_override(config)?;
            if let Some(provider) = &config.provider {
                if provider != &model.provider {
                    model.api_base = None;
                }
                model.provider.clone_from(provider);
            }
            if let Some(name) = &config.model {
                model.model.clone_from(name);
            }
            if config.api_base.is_some() {
                model.api_base.clone_from(&config.api_base);
            }
            if let Some(key) = &config.api_key_env {
                model.api_key_env.clone_from(key);
            }
            if let Some(context) = config
                .capabilities
                .as_ref()
                .and_then(|caps| caps.context_window)
            {
                model.context_window = Some(context);
            }
            if config.api.is_some() && model.api() != config.api {
                return Err(unsupported("llm_api").into());
            }
        }
        if model.provider.trim().is_empty() || model.model.trim().is_empty() {
            return Err(invalid(
                "xiaoO requires provider and model in llm or ext.xiaoo",
            ));
        }
        if let Some(endpoint) = &model.api_base {
            let url =
                reqwest::Url::parse(endpoint).map_err(|_| invalid("invalid model endpoint"))?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(invalid(
                    "model endpoint must be HTTP(S) without credentials, query or fragment",
                ));
            }
        }
        if model.api_key_env.is_empty() || model.api_key_env.contains(['=', '\0']) {
            return Err(invalid("xiaoO requires a valid api_key_env"));
        }
        if model.context_window.is_some_and(|size| size < 4096) {
            return Err(invalid("xiaoO requires a context window of at least 4096"));
        }
        Ok(model)
    }

    pub fn validate_override(config: &LlmOverrideRequest) -> Result<(), RuntimeHostError> {
        if config.api_key.is_some() {
            return Err(invalid("xiaoO requires a host credential reference"));
        }
        if config.api == Some(LlmApi::OpenaiResponses) {
            return Err(unsupported("openai-responses").into());
        }
        if let Some(caps) = &config.capabilities {
            caps.validate().map_err(invalid)?;
            if caps.max_tokens.is_some()
                || caps.reasoning.is_some()
                || caps
                    .input
                    .as_ref()
                    .is_some_and(|input| input != &[LlmInput::Text])
            {
                return Err(unsupported("llm_capabilities").into());
            }
        }
        Ok(())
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
            api_base: self.api_base.clone(),
            api: self.api(),
            capabilities: Some(LlmCapabilities {
                input: Some(vec![LlmInput::Text]),
                context_window: self.context_window,
                ..Default::default()
            }),
            credential_source: format!("env:{}", self.api_key_env),
        }
    }

    pub fn credential(&self) -> Result<String, RuntimeHostError> {
        std::env::var(&self.api_key_env)
            .ok()
            .map(|value| value.trim().to_owned())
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

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelSetting {
    llm: LlmOverrideRequest,
    #[serde(default)]
    reasoning: ModelOptions,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelProfile {
    pub model: Model,
    pub reasoning: ModelOptions,
}

pub(crate) fn configured_models(
    settings: &Settings,
    model: &Model,
) -> Result<BTreeMap<String, ModelProfile>, RuntimeHostError> {
    settings
        .model_profiles
        .iter()
        .map(|(id, config)| {
            if id == ACTIVE || !valid_profile_id(id) {
                return Err(invalid("invalid xiaoO alternate model profile ID"));
            }
            config.reasoning.validate()?;
            let model = Model::resolve(settings, Some(&config.llm), Some(model.clone()))?;
            Ok((
                id.clone(),
                ModelProfile {
                    model,
                    reasoning: config.reasoning.clone(),
                },
            ))
        })
        .collect()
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
    models: &BTreeMap<String, ModelProfile>,
    role: Option<&Role>,
    coding: bool,
    interactive: bool,
) -> Result<(String, Credentials), RuntimeHostError> {
    #[derive(Serialize)]
    struct Profile<'a> {
        provider: &'a str,
        model: &'a str,
        api_base: Option<&'a str>,
        api_key_env: String,
        context_window: Option<u32>,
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
    struct Config<'a> {
        default_model: &'static str,
        default_role: Option<&'static str>,
        models: BTreeMap<&'a str, Profile<'a>>,
        roles: BTreeMap<&'static str, &'a Role>,
        delegation: Delegation,
    }
    let mut credentials = Credentials::new();
    let mut profiles = BTreeMap::new();
    for (index, (id, profile)) in models.iter().enumerate() {
        if !valid_profile_id(id) {
            return Err(invalid("invalid xiaoO model profile ID"));
        }
        profile.reasoning.validate()?;
        let model = Model::resolve(&Settings::default(), None, Some(profile.model.clone()))?;
        let env = if id == ACTIVE {
            MODEL_KEY.to_owned()
        } else {
            format!("{MODEL_KEY}_{index}")
        };
        credentials.insert(env.clone(), model.credential()?);
        profiles.insert(
            id.as_str(),
            Profile {
                provider: &profile.model.provider,
                model: &profile.model.model,
                api_base: profile.model.api_base.as_deref(),
                api_key_env: env,
                context_window: profile.model.context_window,
                reasoning: &profile.reasoning,
            },
        );
    }
    let text = toml::to_string(&Config {
        default_model: ACTIVE,
        default_role: role.map(|_| "session"),
        models: profiles,
        roles: role.map(|role| ("session", role)).into_iter().collect(),
        delegation: Delegation {
            permission: if coding { "preauthorized" } else { "deny" },
            exclusive_writer: coding,
            allow_interaction: interactive,
        },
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
