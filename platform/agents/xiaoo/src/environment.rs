use crate::{invalid, Model, Settings, DOCKER_BACKEND_ID, E2B_BACKEND_ID, LOCAL_BACKEND_ID};
use platform_agent_support::{
    ExecutionEnvironment, ExecutionEnvironmentNormalizer, ExecutionEnvironmentRequest,
    IsolationBoundary, IsolationFacts, NetworkIsolation, RuntimeHostError, SandboxCapability,
    WorkspaceSource,
};
use platform_contracts_agent::{RuntimeError, RuntimeWorkspace, RuntimeWorkspaceAccess};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const E2B_WORKSPACE_ROOT: &str = "/home/user/workspace";

pub struct XiaooEnvironment {
    default_local_root: String,
    configured_backends: BTreeSet<String>,
    docker_snapshots: bool,
}

impl XiaooEnvironment {
    pub fn with_docker_snapshots(mut self, enabled: bool) -> Self {
        self.docker_snapshots = enabled;
        self
    }
    pub fn new(
        default_local_root: impl Into<String>,
        configured_backends: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            default_local_root: default_local_root.into(),
            configured_backends: configured_backends.into_iter().collect(),
            docker_snapshots: false,
        }
    }
}

impl ExecutionEnvironmentNormalizer for XiaooEnvironment {
    fn normalize(
        &self,
        request: &ExecutionEnvironmentRequest<'_>,
    ) -> Result<ExecutionEnvironment, RuntimeError> {
        self.resolve(request).map_err(Into::into)
    }
}

impl XiaooEnvironment {
    fn resolve(
        &self,
        request: &ExecutionEnvironmentRequest<'_>,
    ) -> Result<ExecutionEnvironment, RuntimeHostError> {
        if request.llm.and_then(|llm| llm.api_key.as_ref()).is_some() {
            return Err(RuntimeHostError::InvalidRequest {
                message: "xiaoO rejects inline api_key; use ext.xiaoo.api_key_env".into(),
            });
        }
        let ext = Settings::read(request.ext)?;
        let llm = Model::resolve(&ext, request.llm, None)?;
        if ext.tools_enabled != Some(false) && ext.backend_id == LOCAL_BACKEND_ID {
            return Err(invalid("local xiaoO sessions require tools_enabled=false"));
        }
        if !self.configured_backends.contains(&ext.backend_id) {
            return Err(RuntimeHostError::InvalidRequest {
                message: format!("xiaoo backend_id '{}' is not configured", ext.backend_id),
            });
        }
        let mut docker_options = None;
        if ext.backend_id == DOCKER_BACKEND_ID {
            docker_options = Some(
                platform_agent_support::docker_workspace(request.provider_options).map_err(
                    |error| RuntimeHostError::InvalidRequest {
                        message: error.to_string(),
                    },
                )?,
            );
            if let WorkspaceSource::Git { url, .. } = &request.workspace {
                if !url.starts_with("https://") {
                    return Err(RuntimeHostError::InvalidRequest {
                        message: "Docker Git workspaces require HTTPS".into(),
                    });
                }
            }
        }
        let docker_root = docker_options
            .as_ref()
            .map(|options| options.root.as_str())
            .unwrap_or("/workspace");
        let docker_network = if docker_options
            .as_ref()
            .is_some_and(|options| options.network_isolated)
        {
            NetworkIsolation::Isolated
        } else {
            NetworkIsolation::None
        };
        let (root, boundary, network, metadata) =
            match (&request.workspace, ext.backend_id.as_str()) {
                (WorkspaceSource::DaemonDefault, LOCAL_BACKEND_ID) => (
                    self.default_local_root.clone(),
                    IsolationBoundary::Host,
                    NetworkIsolation::None,
                    Value::Null,
                ),
                (WorkspaceSource::LocalPath { path }, LOCAL_BACKEND_ID) => (
                    path.clone(),
                    IsolationBoundary::Host,
                    NetworkIsolation::None,
                    Value::Null,
                ),
                (WorkspaceSource::DaemonDefault, E2B_BACKEND_ID) => (
                    E2B_WORKSPACE_ROOT.into(),
                    IsolationBoundary::Remote,
                    NetworkIsolation::Restricted,
                    Value::Null,
                ),
                (
                    WorkspaceSource::Git {
                        url,
                        reference,
                        subdirectory,
                    },
                    E2B_BACKEND_ID,
                ) => (
                    E2B_WORKSPACE_ROOT.into(),
                    IsolationBoundary::Remote,
                    NetworkIsolation::Restricted,
                    json!({"url": url, "reference": reference, "subdirectory": subdirectory}),
                ),
                (WorkspaceSource::DaemonDefault, DOCKER_BACKEND_ID) => (
                    docker_root.into(),
                    IsolationBoundary::Container,
                    docker_network.clone(),
                    Value::Null,
                ),
                (
                    WorkspaceSource::Git {
                        url,
                        reference,
                        subdirectory,
                    },
                    DOCKER_BACKEND_ID,
                ) => (
                    docker_root.into(),
                    IsolationBoundary::Container,
                    docker_network.clone(),
                    json!({"url":url,"reference":reference,"subdirectory":subdirectory}),
                ),
                (workspace, backend_id) => {
                    return Err(RuntimeHostError::InvalidRequest {
                        message: format!(
                        "workspace {workspace:?} is not supported by xiaoO backend '{backend_id}'"
                    ),
                    })
                }
            };
        let local = ext.backend_id == LOCAL_BACKEND_ID;
        let access = if local {
            RuntimeWorkspaceAccess::ReadOnly
        } else {
            RuntimeWorkspaceAccess::ReadWrite
        };
        let mut sandbox = BTreeSet::new();
        if !local {
            sandbox.extend([
                SandboxCapability::Exec,
                SandboxCapability::FileRead,
                SandboxCapability::FileWrite,
            ]);
        }
        if ext.backend_id == E2B_BACKEND_ID {
            sandbox.extend([SandboxCapability::Snapshot, SandboxCapability::Network]);
        }
        if ext.backend_id == DOCKER_BACKEND_ID && self.docker_snapshots {
            sandbox.insert(SandboxCapability::Snapshot);
        }
        Ok(ExecutionEnvironment {
            workspace: RuntimeWorkspace {
                workspace_id: format!("xiaoo:{}", ext.backend_id),
                root,
                access,
                revision: None,
                metadata,
            },
            isolation: IsolationFacts {
                boundary,
                workspace_access: access,
                network,
                metadata: json!({"backend_id": ext.backend_id, "controller_boundary":"host"}),
            },
            sandbox_capabilities: sandbox,
            llm: Some(llm.descriptor()),
        })
    }
}
