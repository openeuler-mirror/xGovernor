use crate::{
    AgentDriver, AgentNetworkPolicy, ExecutableProbe, RuntimeCancelRequest, RuntimeCapability,
    RuntimeCapabilityContext, RuntimeError, RuntimeEvent, RuntimeInteractionRequest,
    RuntimeStartRequest, RuntimeStateSnapshot, RuntimeTurnRequest,
};
use async_trait::async_trait;
use platform_contracts_operation::OperationBackend;
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::sync::mpsc;

pub type RuntimeEventReceiver = mpsc::Receiver<RuntimeEvent>;

#[derive(Clone)]
pub struct RuntimeExecutionContext {
    pub operation_backend: Arc<dyn OperationBackend>,
    pub network_policy: AgentNetworkPolicy,
}

/// Runtime implementation seam independent of xGovernor's session/domain
/// crate. A host may adapt this trait to its own persistence and wire model.
#[async_trait]
pub trait AgentRuntime: Send + Sync {
    fn executable_probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "probe_executable".into(),
        })
    }

    fn agent_driver(&self) -> Result<Box<dyn AgentDriver + '_>, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "instance_admission".into(),
        })
    }

    fn runtime_kind(&self) -> &str;
    fn capabilities(&self) -> BTreeSet<RuntimeCapability>;
    fn supports_tool_policy(&self) -> bool {
        false
    }

    /// Validate a deployment-resolved model before allocating execution resources.
    fn validate_model(&self, model: Option<&crate::ResolvedModel>) -> Result<(), RuntimeError> {
        if model.is_some() {
            return Err(RuntimeError::UnsupportedCapability {
                capability: "model_profile".into(),
            });
        }
        Ok(())
    }

    fn capabilities_for_context(
        &self,
        _context: &RuntimeCapabilityContext,
    ) -> BTreeSet<RuntimeCapability> {
        self.capabilities()
    }

    /// Validate adapter-owned recovery state before acquiring the provider.
    async fn verify_restore_state(
        &self,
        _runtime_id: &str,
        _snapshot: &RuntimeStateSnapshot,
        _binding: &crate::DeploymentBinding,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "verify_restore_state".into(),
        })
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        execution_context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError>;
    async fn attach(
        &self,
        runtime_id: &str,
        execution_context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError>;
    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError>;
    async fn check_alive(&self, runtime_id: &str) -> Result<bool, RuntimeError>;
    async fn submit_turn(
        &self,
        request: RuntimeTurnRequest,
    ) -> Result<RuntimeEventReceiver, RuntimeError>;
    async fn answer_interaction(
        &self,
        request: RuntimeInteractionRequest,
    ) -> Result<(), RuntimeError>;
    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError>;

    /// Open-time LLM connectivity probe. Called **before** the sandbox is
    /// provisioned, so a failure aborts the session open without any
    /// runtime-side side effects. The default is a no-op for runtimes that
    /// do not configure an LLM endpoint.
    async fn probe_llm(&self, _request: &RuntimeStartRequest) -> Result<(), RuntimeError> {
        Ok(())
    }

    /// Credential-free model configuration confirmed by the running adapter.
    /// None means this runtime does not supply model metadata.
    async fn describe_llm(
        &self,
        _runtime_id: &str,
    ) -> Result<Option<crate::ResolvedLlmDescriptor>, RuntimeError> {
        Ok(None)
    }

    async fn export_state(&self, _runtime_id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "state_export".into(),
        })
    }

    /// Immutable export for branches; durable restart state may reference live files.
    async fn export_checkpoint_state(
        &self,
        runtime_id: &str,
    ) -> Result<RuntimeStateSnapshot, RuntimeError> {
        self.export_state(runtime_id).await
    }

    /// Read-only view of the most recent conversational turns kept by this
    /// runtime (user/assistant text only, oldest first). Used by the host to
    /// consolidate prior context before materializing a `/xg-go` task. The
    /// default is empty for runtimes that do not keep a transcript.
    async fn recent_turn_texts(
        &self,
        _runtime_id: &str,
        _limit: usize,
    ) -> Result<Vec<crate::RecentTurnText>, RuntimeError> {
        Ok(Vec::new())
    }

    /// Release private resources owned by an immutable checkpoint export.
    async fn delete_checkpoint_state(
        &self,
        _state: &RuntimeStateSnapshot,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    async fn load_state(
        &self,
        _runtime_id: &str,
        _state: RuntimeStateSnapshot,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "state_export".into(),
        })
    }
}
