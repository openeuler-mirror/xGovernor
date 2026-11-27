use platform_contracts_agent::{
    DeploymentBinding, LlmApi, LlmCapabilities, ModelCredential, ResolvedModel,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::net::IpAddr;
use url::Url;

use crate::credential::{
    parse_credential_ref, resolve_credential_ref, CredentialError, CredentialPurpose,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelEntry {
    pub provider: String,
    pub model: String,
    pub api_base: String,
    pub credential_ref: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<LlmApi>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<LlmCapabilities>,
}

#[derive(Debug, thiserror::Error)]
pub enum ModelConfigError {
    #[error("{0}")]
    Rule(&'static str),
    #[error(transparent)]
    Credential(#[from] CredentialError),
}

/// Validate an entry without reading its credential. Return whether the
/// endpoint uses unencrypted HTTP on a non-loopback host.
pub fn validate_model_entry(entry: &ModelEntry) -> Result<bool, ModelConfigError> {
    if entry.revision == Some(0) {
        return Err(ModelConfigError::Rule("revision must be positive"));
    }
    if entry.provider.trim().is_empty() {
        return Err(ModelConfigError::Rule("provider must be nonempty"));
    }
    if entry.model.trim().is_empty() {
        return Err(ModelConfigError::Rule("model must be nonempty"));
    }
    let endpoint = model_endpoint(&entry.api_base).map_err(ModelConfigError::Rule)?;
    if let Some(capabilities) = &entry.capabilities {
        validate_capabilities(capabilities).map_err(ModelConfigError::Rule)?;
    }
    parse_credential_ref(&entry.credential_ref).map_err(|_| {
        ModelConfigError::Rule("credential_ref must use env:NAME or file:/absolute/path")
    })?;
    Ok(uses_non_loopback_http(&endpoint))
}

impl ModelEntry {
    /// Assemble the fields of an already validated deployment entry.
    pub fn describe(&self, name: &str, credential: ModelCredential) -> ResolvedModel {
        ResolvedModel {
            profile: name.into(),
            revision: self.revision.unwrap_or(1),
            provider: self.provider.clone(),
            model: self.model.clone(),
            api: self.api.unwrap_or(LlmApi::OpenaiCompletions),
            api_base: self.api_base.clone(),
            capabilities: self.capabilities.clone(),
            credential,
        }
    }
}

pub fn resolve_model(name: &str, entry: &ModelEntry) -> Result<ResolvedModel, ModelConfigError> {
    validate_model_entry(entry)?;
    let credential = resolve_credential_ref(&entry.credential_ref, CredentialPurpose::Model)?;
    Ok(entry.describe(name, credential))
}

pub fn model_endpoint(value: &str) -> Result<Url, &'static str> {
    let (_, rest) = value
        .split_once("://")
        .filter(|(scheme, _)| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        })
        .ok_or("api_base must be an absolute HTTP or HTTPS URL")?;
    if value.contains('\\') || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("api_base must not contain backslashes, whitespace or control characters");
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err("api_base must include a host");
    }
    if authority.contains('@') {
        return Err("api_base must not contain userinfo");
    }
    let endpoint =
        Url::parse(value).map_err(|_| "api_base must be a valid HTTP or HTTPS URL with a host")?;
    if endpoint.host_str().is_none() {
        return Err("api_base must include a host");
    }
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err("api_base must not contain userinfo");
    }
    if endpoint.query().is_some() {
        return Err("api_base must not contain a query");
    }
    if endpoint.fragment().is_some() {
        return Err("api_base must not contain a fragment");
    }
    Ok(endpoint)
}

fn uses_non_loopback_http(endpoint: &Url) -> bool {
    endpoint.scheme() == "http"
        && endpoint.host_str().is_some_and(|host| {
            host.trim_end_matches('.') != "localhost"
                && !host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.to_canonical().is_loopback())
        })
}

pub fn validate_capabilities(capabilities: &LlmCapabilities) -> Result<(), &'static str> {
    if capabilities.input.as_ref().is_some_and(Vec::is_empty) {
        return Err("llm.capabilities.input must not be empty");
    }
    if capabilities.context_window == Some(0) || capabilities.max_tokens == Some(0) {
        return Err("model token limits must be positive");
    }
    if let (Some(context), Some(output)) = (capabilities.context_window, capabilities.max_tokens) {
        if output > context {
            return Err("max_tokens must not exceed context_window");
        }
    }
    Ok(())
}

pub fn deployment_binding(
    model: Option<&ResolvedModel>,
    backend: &str,
    template: Option<&str>,
    backend_description: &Value,
) -> DeploymentBinding {
    let model_description = model.map(|entry| {
        json!({
            "profile": entry.profile,
            "revision": entry.revision,
            "provider": entry.provider,
            "model": entry.model,
            "api": entry.api,
            "api_base": entry.api_base,
            "capabilities": entry.capabilities,
        })
    });
    let mut description = json!({"model": model_description, "backend": backend_description});
    description.sort_all_objects();
    let canonical = serde_json::to_vec(&description).expect("JSON values are serializable");
    DeploymentBinding {
        version: 1,
        model_profile: model.map(|entry| entry.profile.clone()),
        model_revision: model.map(|entry| entry.revision),
        backend: backend.into(),
        template: template.map(str::to_owned),
        deployment_digest: format!("{:x}", Sha256::digest(canonical)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Stored session configuration cannot be reused. Contact the deployment operator.")]
pub struct BindingMismatch;

pub fn verify_binding(
    stored: Option<&DeploymentBinding>,
    current: &DeploymentBinding,
) -> Result<(), BindingMismatch> {
    if current.version == 1 && stored == Some(current) {
        Ok(())
    } else {
        Err(BindingMismatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_rejects_missing_changed_and_unsupported_bindings() {
        let current = DeploymentBinding {
            version: 1,
            model_profile: Some("solver".into()),
            model_revision: Some(1),
            backend: "e2b".into(),
            template: Some("greeting".into()),
            deployment_digest: "a".repeat(64),
        };
        let mut changed = current.clone();
        changed.model_revision = Some(2);
        assert_eq!(verify_binding(Some(&current), &current), Ok(()));
        assert_eq!(verify_binding(None, &current), Err(BindingMismatch));
        assert_eq!(
            verify_binding(Some(&changed), &current),
            Err(BindingMismatch)
        );
        changed.version = 2;
        assert_eq!(
            verify_binding(Some(&changed), &changed),
            Err(BindingMismatch)
        );
    }
}
