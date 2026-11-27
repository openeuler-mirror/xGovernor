//! Runtime registration and E2B workspace admission for orchestration hosts.
use platform_agent_opencode::OpenCodeRuntime;
use platform_sandbox::quota::InstanceManager;
use session_core::*;
use std::{collections::HashMap, sync::Arc};

/// The core coordinator supplies each runtime with the manager's per-instance
/// operation backend. OpenCode fences that binding by session and turn generation.
pub fn opencode_registration(
    executable: impl Into<std::path::PathBuf>,
    manager: Arc<InstanceManager>,
) -> RuntimeRegistration {
    RuntimeRegistration::new(
        Arc::new(OpenCodeRuntime::new(executable)),
        HashMap::from([("e2b".into(), manager)]),
        Arc::new(E2bEnvironment),
    )
}

/// E2B admission shared by host-selected Agent runtimes. Git materialization is
/// performed by prepare_root against the immutable template's workspace.
pub struct E2bEnvironment;
#[async_trait::async_trait]
impl SessionEnvironmentNormalizer for E2bEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        request: &session_contract::SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        let root = request.deployment.options["provider_options"]["workspace_root"]
            .as_str()
            .unwrap_or("/home/user/workspace");
        if !std::path::Path::new(root).is_absolute()
            || std::path::Path::new(root)
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(SessionDomainError::InvalidRequest {
                message: "absolute normalized workspace required".into(),
            });
        }
        let offline =
            request.deployment.options["provider_options"]["allow_internet_access"] == false;
        Ok(NormalizedSessionEnvironment {
            workspace: WorkspaceFacts {
                workspace_id: request.conversation_id.clone(),
                root: root.into(),
                access: WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            isolation: IsolationFacts {
                boundary: IsolationBoundary::Remote,
                workspace_access: WorkspaceAccess::ReadWrite,
                network: if offline {
                    NetworkIsolation::Isolated
                } else {
                    NetworkIsolation::None
                },
                metadata: serde_json::json!({"backend_id":"e2b"}),
            },
            sandbox_capabilities: [
                SandboxCapability::Exec,
                SandboxCapability::FileRead,
                SandboxCapability::FileWrite,
                SandboxCapability::Snapshot,
            ]
            .into(),
            llm: None,
            lease: None,
        })
    }
}

/// Docker admission for host-selected runtimes. The provider owns image and
/// container validation, while this normalizer reports the selected boundary.
pub struct DockerEnvironment;
#[async_trait::async_trait]
impl SessionEnvironmentNormalizer for DockerEnvironment {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        request: &session_contract::SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        use platform_sandbox::docker::{DockerNetworkMode, DockerProviderOptions};

        if !matches!(
            request.workspace,
            session_contract::WorkspaceSpec::DaemonDefault
                | session_contract::WorkspaceSpec::Git { .. }
        ) {
            return Err(SessionDomainError::InvalidRequest {
                message: "Docker requires an image workspace".into(),
            });
        }
        let options =
            DockerProviderOptions::parse_host(&request.deployment.options["provider_options"])
                .map_err(|e| SessionDomainError::InvalidRequest {
                    message: e.to_string(),
                })?;
        let offline = match options.network_mode {
            DockerNetworkMode::None => true,
            DockerNetworkMode::Bridge if options.isolate_peers => false,
            _ => {
                return Err(SessionDomainError::InvalidRequest {
                    message: "Docker requires an explicit isolated network mode".into(),
                })
            }
        };
        Ok(NormalizedSessionEnvironment {
            workspace: WorkspaceFacts {
                workspace_id: request.conversation_id.clone(),
                root: options.workspace_root().into(),
                access: WorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            isolation: IsolationFacts {
                boundary: IsolationBoundary::Container,
                workspace_access: WorkspaceAccess::ReadWrite,
                network: if offline {
                    NetworkIsolation::Isolated
                } else {
                    NetworkIsolation::Restricted
                },
                metadata: serde_json::json!({"backend_id":"docker"}),
            },
            sandbox_capabilities: [
                SandboxCapability::Exec,
                SandboxCapability::FileRead,
                SandboxCapability::FileWrite,
                SandboxCapability::Snapshot,
            ]
            .into_iter()
            .chain((!offline).then_some(SandboxCapability::Network))
            .collect(),
            llm: None,
            lease: None,
        })
    }
}
