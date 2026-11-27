use crate::application::map_runtime_error;
use crate::runtime_types::runtime_llm_override;
use crate::{
    NormalizedSessionEnvironment, SecurityContext, SessionDomainError, SessionEnvironmentNormalizer,
};
use platform_execution::{
    ExecutionEnvironmentNormalizer, ExecutionEnvironmentRequest, WorkspaceSource,
};
use session_contract::{SessionOpenRequest, WorkspaceSpec};

/// Adapt a platform environment normalizer to the session open request.
pub struct SessionEnvironment<N> {
    normalizer: N,
    deployment_templates: bool,
}

impl<N> SessionEnvironment<N> {
    pub fn new(normalizer: N) -> Self {
        Self {
            normalizer,
            deployment_templates: false,
        }
    }

    /// For callers that resolve deployment templates before invoking the session application.
    pub fn with_deployment_templates(mut self) -> Self {
        self.deployment_templates = true;
        self
    }
}

#[async_trait::async_trait]
impl<N: ExecutionEnvironmentNormalizer> SessionEnvironmentNormalizer for SessionEnvironment<N> {
    async fn normalize(
        &self,
        _ctx: &SecurityContext,
        request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError> {
        let workspace = match &request.workspace {
            WorkspaceSpec::DaemonDefault => WorkspaceSource::DaemonDefault,
            WorkspaceSpec::LocalPath { path } => WorkspaceSource::LocalPath { path: path.clone() },
            WorkspaceSpec::Git {
                url,
                reference,
                subdirectory,
            } => WorkspaceSource::Git {
                url: url.clone(),
                reference: reference.clone(),
                subdirectory: subdirectory.clone(),
            },
        };
        let llm = request.llm.as_ref().map(runtime_llm_override);
        let options = &request.deployment.options["provider_options"];
        // Workspace normalization uses the root and network policy. Image
        // admission belongs to the deployment catalog and provider.
        let mut workspace_options;
        let options = if self.deployment_templates && options.get("image").is_some() {
            workspace_options = options.clone();
            workspace_options.as_object_mut().unwrap().remove("image");
            &workspace_options
        } else {
            options
        };
        let normalized = self
            .normalizer
            .normalize(&ExecutionEnvironmentRequest {
                conversation_id: &request.conversation_id,
                workspace,
                provider_options: options,
                ext: &request.ext,
                llm: llm.as_ref(),
            })
            .map_err(map_runtime_error)?;
        Ok(NormalizedSessionEnvironment {
            workspace: normalized.workspace,
            isolation: normalized.isolation,
            sandbox_capabilities: normalized.sandbox_capabilities,
            llm: normalized.llm.map(Into::into),
            lease: None,
        })
    }
}
