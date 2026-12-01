use platform_contracts_agent::{
    ResolvedLlmDescriptor, RuntimeError, RuntimeExtensions, RuntimeWorkspace,
    RuntimeWorkspaceAccess,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxCapability {
    Exec,
    FileRead,
    FileWrite,
    Pause,
    Snapshot,
    Network,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IsolationBoundary {
    Host,
    Process,
    Container,
    VirtualMachine,
    Remote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkIsolation {
    None,
    Restricted,
    Isolated,
}

/// An E2B sandbox is known to be offline only when the outgoing policy
/// explicitly disables internet access and has no outbound exceptions.
pub fn e2b_network_isolation(options: &Value) -> NetworkIsolation {
    if platform_sandbox::e2b::network_isolated(options) {
        NetworkIsolation::Isolated
    } else {
        NetworkIsolation::None
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IsolationFacts {
    pub boundary: IsolationBoundary,
    pub workspace_access: RuntimeWorkspaceAccess,
    pub network: NetworkIsolation,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug)]
pub enum WorkspaceSource {
    DaemonDefault,
    LocalPath {
        path: String,
    },
    Git {
        url: String,
        reference: Option<String>,
        subdirectory: Option<String>,
    },
}

pub struct ExecutionEnvironmentRequest<'a> {
    pub conversation_id: &'a str,
    pub workspace: WorkspaceSource,
    pub provider_options: &'a Value,
    pub ext: &'a RuntimeExtensions,
}

pub struct ExecutionEnvironment {
    pub workspace: RuntimeWorkspace,
    pub isolation: IsolationFacts,
    pub sandbox_capabilities: BTreeSet<SandboxCapability>,
    pub llm: Option<ResolvedLlmDescriptor>,
}

/// Validate adapter configuration and resolve the facts needed to start execution.
pub trait ExecutionEnvironmentNormalizer: Send + Sync {
    fn normalize(
        &self,
        request: &ExecutionEnvironmentRequest<'_>,
    ) -> Result<ExecutionEnvironment, RuntimeError>;
}

/// Validate the source before workspace allocation and again before invoking Git.
pub fn validate_git_workspace(
    source: &str,
    subdirectory: Option<&str>,
) -> Result<url::Url, RuntimeError> {
    if subdirectory.is_some() {
        return Err(RuntimeError::InvalidRequest {
            code: "invalid_git_workspace".into(),
            message: "Git workspace subdirectory is not supported".into(),
        });
    }
    let parsed = url::Url::parse(source)
        .ok()
        .filter(|_| source.starts_with("https://"));
    let url = parsed.ok_or_else(|| RuntimeError::InvalidRequest {
        code: "invalid_git_workspace".into(),
        message: "Git workspace requires a valid HTTPS URL".into(),
    })?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(RuntimeError::InvalidRequest {
            code: "invalid_git_workspace".into(),
            message: "Git workspace URL must not carry credentials, a query, or a fragment".into(),
        });
    }
    Ok(url)
}
