use crate::{LlmApi, LlmCapabilities};
use serde::{Deserialize, Serialize};
use std::fmt;

/// A model and credential resolved together from trusted deployment configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedModel {
    pub profile: String,
    pub revision: u32,
    pub provider: String,
    pub model: String,
    pub api: LlmApi,
    pub api_base: String,
    pub capabilities: Option<LlmCapabilities>,
    pub credential: ModelCredential,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ModelCredential(Vec<u8>);

impl ModelCredential {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn as_str(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.0)
    }
}

impl fmt::Debug for ModelCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

impl Drop for ModelCredential {
    fn drop(&mut self) {
        for byte in &mut self.0 {
            // SAFETY: each byte is initialized and exclusively borrowed.
            unsafe { std::ptr::write_volatile(byte, 0) };
        }
    }
}

/// Persisted names and versions identifying the deployment that owns a resource.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentBinding {
    pub version: u32,
    pub model_profile: Option<String>,
    pub model_revision: Option<u32>,
    pub backend: String,
    pub template: Option<String>,
    pub deployment_digest: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_credentials_are_redacted() {
        let credential = ModelCredential::new(b"synthetic-model-secret".to_vec());
        assert_eq!(credential.as_bytes(), b"synthetic-model-secret");
        assert_eq!(format!("{credential:?}"), "[REDACTED]");
    }
}
