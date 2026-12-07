use crate::{
    LlmApi, RecentTurnText, ResolvedLlmDescriptor, RuntimeCapabilities, RuntimeError, RuntimeEvent,
    RuntimeFailure, RuntimeInteractionRequest, RuntimeStartRequest, RuntimeStateSnapshot,
    RuntimeTurnRequest, RuntimeUsage,
};
use async_trait::async_trait;
use platform_contracts_operation::OperationBackend;
use std::{
    any::Any,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionPurpose {
    NewRoot,
    SessionOpen,
    BorrowedRootStart,
    Restore,
    ReplaceWorker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreMode {
    Resume,
    InheritHistory,
    FilesystemOnly,
}

pub struct AdmissionRequest<'a> {
    pub purpose: AdmissionPurpose,
    pub restore_mode: Option<RestoreMode>,
    pub start: &'a RuntimeStartRequest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelProbeTarget {
    Configured,
    Unconfigured,
    AgentManaged,
}

pub trait PreparedAgentStart: Any + Send + Sync {}
pub trait VerifiedAgentState: Any + Send + Sync {}
pub trait StartCredential: Any + Send + Sync {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelProbeKey {
    pub normalized_endpoint: String,
    pub model: String,
    pub protocol: LlmApi,
    pub mode_and_config_identity: String,
    pub deployment_revision: String,
    pub credential_source: String,
    pub credential_generation: String,
}

pub struct PreparedAdmission {
    pub features: RuntimeCapabilities,
    pub model_probe: ModelProbeTarget,
    pub probe_key: Option<ModelProbeKey>,
    pub material: Box<dyn PreparedAgentStart>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutableIdentity {
    pub version: String,
    pub build_commit: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeRejection {
    Configuration,
    Authentication,
    ModelUnavailable,
    Unsupported,
    Protocol,
    Unclassified,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeTransient {
    Connection,
    RateLimited,
    ProviderUnavailable,
    Deadline,
}

#[derive(Debug)]
pub enum ModelProbeResult {
    Verified,
    Rejected {
        kind: ProbeRejection,
        error: RuntimeError,
    },
    Transient {
        kind: ProbeTransient,
        retry_after: Option<Duration>,
        error: RuntimeError,
    },
}

pub enum TurnPreparation {
    Ready,
    ReplaceWorker { request: RuntimeStartRequest },
}

#[derive(Debug)]
pub enum TurnDispatchError {
    NotDispatched(RuntimeError),
    ResultUnknown(RuntimeError),
}

/// The host's network policy for Agent-native tools in this execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentNetworkPolicy {
    Offline,
    AllowInternet,
}

pub struct DriverExecutionContext {
    pub operation_backend: Arc<dyn OperationBackend>,
    pub network_policy: AgentNetworkPolicy,
    /// Optional overall startup deadline. Component probes have their own deadlines.
    pub startup_deadline: Option<Instant>,
    pub generation: u64,
    pub credential: Box<dyn StartCredential>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TurnKey {
    pub runtime_id: String,
    pub generation: u64,
    pub turn_id: String,
}

/// Read-only access to the host's current absolute deadlines.
pub trait TurnDeadlineView: Send + Sync {
    fn work_deadline(&self) -> Option<Instant>;
    fn cleanup_deadline(&self) -> Option<Instant>;
}

pub struct TurnPolicy {
    pub key: TurnKey,
    pub deadlines: Arc<dyn TurnDeadlineView>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum NativeTurnEnd {
    Complete,
    MaxTurns,
    ModelOutputLimit,
    Stopped,
    Failed(RuntimeFailure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletedTurnOutcome {
    Complete,
    MaxTurns,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeTurnResult {
    Completed { outcome: CompletedTurnOutcome },
    ModelOutputLimit,
    TimedOut,
    Cancelled,
    Failed { error: RuntimeFailure },
    ResultUnknown { error: RuntimeFailure },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObservedTokenCounts {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeUsageEvidence {
    Complete(RuntimeUsage),
    ObservedLowerBound(ObservedTokenCounts),
    Unknown,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeTurnTerminal {
    pub result: RuntimeTurnResult,
    pub usage: RuntimeUsageEvidence,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeDriverEvent {
    pub key: TurnKey,
    pub kind: RuntimeDriverEventKind,
    pub usage: RuntimeUsageEvidence,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeDriverEventKind {
    /// A nonterminal stream event.
    Stream(RuntimeEvent),
    End(NativeTurnEnd),
    StopConfirmed,
    TransportFailed(RuntimeError),
}

pub type RuntimeDriverEventReceiver = mpsc::Receiver<RuntimeDriverEvent>;

#[async_trait]
pub trait ExecutableProbe: Send + Sync {
    fn executable_path(&self) -> &Path;

    async fn probe_executable(
        &self,
        _deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "probe_executable".into(),
        })
    }
}

/// Driver contract for admission and turn coordination by the execution layer.
#[async_trait]
pub trait AgentDriver: ExecutableProbe {
    fn runtime_kind(&self) -> &str;
    fn capabilities(&self) -> RuntimeCapabilities;

    async fn prepare_start(
        &self,
        _request: &AdmissionRequest<'_>,
        _restore: Option<Box<dyn VerifiedAgentState>>,
        _deadline: Instant,
    ) -> Result<PreparedAdmission, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "prepare_start".into(),
        })
    }

    async fn probe_model(
        &self,
        _material: &dyn PreparedAgentStart,
        _deadline: Instant,
    ) -> ModelProbeResult {
        ModelProbeResult::Rejected {
            kind: ProbeRejection::Unsupported,
            error: RuntimeError::UnsupportedCapability {
                capability: "probe_model".into(),
            },
        }
    }

    async fn verify_restore_state(
        &self,
        _request: &AdmissionRequest<'_>,
        _state: &RuntimeStateSnapshot,
        _deadline: Instant,
    ) -> Result<Box<dyn VerifiedAgentState>, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "verify_restore_state".into(),
        })
    }

    async fn start(
        &self,
        _material: Box<dyn PreparedAgentStart>,
        _context: DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "start".into(),
        })
    }

    async fn attach(
        &self,
        _runtime_id: &str,
        _context: DriverExecutionContext,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "attach".into(),
        })
    }

    async fn stop(&self, _runtime_id: &str) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "stop".into(),
        })
    }

    async fn check_alive(&self, _runtime_id: &str) -> Result<bool, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "check_alive".into(),
        })
    }

    async fn prepare_turn(
        &self,
        _request: &RuntimeTurnRequest,
    ) -> Result<TurnPreparation, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "prepare_turn".into(),
        })
    }

    async fn submit_turn(
        &self,
        _request: RuntimeTurnRequest,
        _policy: TurnPolicy,
    ) -> Result<RuntimeDriverEventReceiver, TurnDispatchError> {
        Err(TurnDispatchError::NotDispatched(
            RuntimeError::UnsupportedCapability {
                capability: "submit_turn".into(),
            },
        ))
    }

    async fn cancel(&self, _turn: TurnKey, _cleanup_deadline: Instant) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "cancel".into(),
        })
    }

    async fn answer_interaction(
        &self,
        _request: RuntimeInteractionRequest,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "answer_interaction".into(),
        })
    }

    async fn describe_llm(
        &self,
        _runtime_id: &str,
    ) -> Result<Option<ResolvedLlmDescriptor>, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "describe_llm".into(),
        })
    }

    async fn recent_turn_texts(
        &self,
        _runtime_id: &str,
        _limit: usize,
    ) -> Result<Vec<RecentTurnText>, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "recent_turn_texts".into(),
        })
    }

    async fn export_state(&self, _runtime_id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "export_state".into(),
        })
    }

    async fn export_checkpoint_state(
        &self,
        _runtime_id: &str,
    ) -> Result<RuntimeStateSnapshot, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "export_checkpoint_state".into(),
        })
    }

    async fn delete_checkpoint_state(
        &self,
        _state: &RuntimeStateSnapshot,
    ) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "delete_checkpoint_state".into(),
        })
    }
}
