use platform_contracts_agent::{
    LlmOverrideRequest, ResolvedLlmDescriptor, RuntimeError, RuntimeExtensions, RuntimeWorkspace,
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
    pub llm: Option<&'a LlmOverrideRequest>,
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
