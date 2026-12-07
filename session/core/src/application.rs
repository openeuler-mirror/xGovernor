use crate::provider_options::{
    has_credential, missing_e2b_restore_option, record_options, retain_in_metadata,
    retained_options, uses_inline_e2b_key,
};
use crate::runtime_types::{project_runtime_event, runtime_answer};
use crate::{
    project_session, project_session_summary, CheckpointLineage, EffectiveCapabilities,
    IsolationFacts, LeaseCheckFailure, NetworkIsolation, OpaqueRuntimeState, RuntimeCapability,
    SecurityContext, SessionDomainError, SessionLease, SessionLeaseTable, SessionRecord,
    SessionStatus, WorkspaceFacts,
};
use base64::Engine;
use platform_contracts_agent::{
    AdmissionPurpose, AgentNetworkPolicy, AgentRuntime, DeploymentBinding, ResolvedModel,
    RuntimeEntryContext, RuntimeError, RuntimeEvent, RuntimeExecutionContext, RuntimeFailure,
    RuntimeInteractionRequest as RuntimeInteractionInput, RuntimeStartRequest, RuntimeTurnOutcome,
    RuntimeTurnRequest as RuntimeTurnInput,
};
use platform_contracts_operation::capability::{
    exec::ExecRequest,
    filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
    path::{ResolveBase, ResolvePathRequest},
};
use platform_contracts_operation::{OperationBackend, OperationError};
use platform_deployment::model::{deployment_binding, verify_binding, BindingMismatch};
use platform_execution::{
    self as execution, CaptureCheckpointError, OperationGuard, QuiescentCheckpointError,
    StartInstanceError, SubmitTurnError, TurnGate,
};
use platform_sandbox::quota::{InstanceManager, PROVIDER_BINDING};
use session_contract::{
    SessionCheckpointDeleteRequest, SessionCheckpointDeleteResult, SessionCheckpointListResponse,
    SessionCheckpointRequest, SessionCheckpointResult, SessionCheckpointSummary,
    SessionControlResponse, SessionEvent, SessionForkRequest, SessionHeartbeatResponse,
    SessionInteractionRequest, SessionLeaseClaim, SessionLifecycleStatus, SessionListResponse,
    SessionLoadRequest, SessionOpenRequest, SessionOpenResponse, SessionSubmitReceipt,
    SessionTurnRequest,
};
use session_contract::{
    SessionExecRequest, SessionExecResult, SessionFileReadRequest, SessionFileReadResult,
    SessionFileWriteRequest, SessionFileWriteResult,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

tokio::task_local! {
    static REQUEST_DEADLINE: Instant;
}

/// Run a transport request with its admission deadline.
pub async fn with_request_deadline<T>(
    deadline: Instant,
    request: impl std::future::Future<Output = T>,
) -> T {
    REQUEST_DEADLINE.scope(deadline, request).await
}

async fn export_runtime_snapshot(
    runtime: &dyn AgentRuntime,
    runtime_id: &str,
) -> Result<(OpaqueRuntimeState, Option<crate::ResolvedLlm>), SessionDomainError> {
    let state = runtime
        .export_state(runtime_id)
        .await
        .map_err(map_runtime_error)?;
    let llm = runtime
        .describe_llm(runtime_id)
        .await
        .map_err(map_runtime_error)?
        .map(Into::into);
    Ok((state, llm))
}

fn map_provider_error(
    error: platform_contracts_sandbox::ProviderControlError,
) -> SessionDomainError {
    match error {
        platform_contracts_sandbox::ProviderControlError::NotFound { resource_ref } => {
            SessionDomainError::NotFound {
                runtime_id: resource_ref,
            }
        }
        platform_contracts_sandbox::ProviderControlError::InvalidRequest { message } => {
            SessionDomainError::InvalidRequest { message }
        }
        platform_contracts_sandbox::ProviderControlError::UnsupportedCapability {
            capability,
            ..
        } => SessionDomainError::UnsupportedCapability {
            family: crate::CapabilityFamily::Sandbox,
            capability,
        },
        platform_contracts_sandbox::ProviderControlError::ResourceLimitExceeded {
            max,
            owner_ref,
            ..
        } => {
            let scope = if owner_ref == "snapshot storage" {
                "snapshot storage"
            } else {
                "provider containers"
            };
            SessionDomainError::QuotaExceeded {
                scope: scope.into(),
                limit: max as u32,
            }
        }
        platform_contracts_sandbox::ProviderControlError::Conflict { message } => {
            SessionDomainError::Conflict { message }
        }
        error => SessionDomainError::Unavailable {
            message: error.to_string(),
        },
    }
}

pub(crate) fn map_runtime_error(error: RuntimeError) -> SessionDomainError {
    match error {
        RuntimeError::InvalidRequest { message, .. } => {
            SessionDomainError::InvalidRequest { message }
        }
        RuntimeError::NotFound { runtime_id } => SessionDomainError::NotFound { runtime_id },
        RuntimeError::Conflict { message, .. } => SessionDomainError::Conflict { message },
        RuntimeError::UnsupportedCapability { capability } => {
            SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Runtime,
                capability,
            }
        }
        RuntimeError::DeadlineExceeded { message }
        | RuntimeError::Protocol { message, .. }
        | RuntimeError::WorkerUnavailable { message, .. } => {
            SessionDomainError::Unavailable { message }
        }
        RuntimeError::OperationResultUnknown { code, message } => SessionDomainError::Unavailable {
            message: format!("{code}: {message}"),
        },
        RuntimeError::StateCorrupt { message } => SessionDomainError::InvalidRequest { message },
        RuntimeError::Internal { message } => SessionDomainError::Internal {
            message,
            source: None,
        },
    }
}

fn runtime_capability(
    capability: platform_contracts_agent::RuntimeCapability,
) -> Option<session_contract::SessionRuntimeCapability> {
    Some(match capability {
        platform_contracts_agent::RuntimeCapability::Interaction => {
            session_contract::SessionRuntimeCapability::Interaction
        }
        platform_contracts_agent::RuntimeCapability::Steering => {
            session_contract::SessionRuntimeCapability::Steering
        }
        platform_contracts_agent::RuntimeCapability::StateExport => {
            session_contract::SessionRuntimeCapability::StateExport
        }
        platform_contracts_agent::RuntimeCapability::ModelOverride => {
            session_contract::SessionRuntimeCapability::ModelOverride
        }
        platform_contracts_agent::RuntimeCapability::ReasoningControl => {
            session_contract::SessionRuntimeCapability::ReasoningControl
        }
        platform_contracts_agent::RuntimeCapability::ModelDescription
        | platform_contracts_agent::RuntimeCapability::RecentTurnTexts
        | platform_contracts_agent::RuntimeCapability::Unknown => return None,
    })
}

fn provider_id_from_metadata(metadata: &serde_json::Value) -> Option<&str> {
    metadata
        .get("backend_id")
        .or_else(|| metadata.get("tool_backend_id"))
        .and_then(serde_json::Value::as_str)
}

fn provider_for_request(
    registration: &RuntimeRegistration,
    request: &SessionOpenRequest,
) -> Result<(String, Arc<InstanceManager>), SessionDomainError> {
    let provider_id = request
        .ext
        .values()
        .find_map(provider_id_from_metadata)
        .map(str::to_owned)
        .or_else(|| {
            (registration.providers.len() == 1)
                .then(|| registration.providers.keys().next().unwrap().clone())
        })
        .ok_or_else(|| SessionDomainError::InvalidRequest {
            message: "runtime extension must specify backend_id".into(),
        })?;
    let manager = registration
        .providers
        .get(&provider_id)
        .cloned()
        .ok_or_else(|| SessionDomainError::InvalidRequest {
            message: format!("provider backend_id '{provider_id}' is not registered"),
        })?;
    Ok((provider_id, manager))
}

fn provider_for_isolation(
    registration: &RuntimeRegistration,
    isolation: &IsolationFacts,
) -> Result<(String, Arc<InstanceManager>), SessionDomainError> {
    let provider_id = provider_id_from_metadata(&isolation.metadata)
        .map(str::to_owned)
        .or_else(|| {
            (registration.providers.len() == 1)
                .then(|| registration.providers.keys().next().unwrap().clone())
        })
        .ok_or_else(|| SessionDomainError::Internal {
            message: "persisted session is missing provider backend_id".into(),
            source: None,
        })?;
    let manager = registration
        .providers
        .get(&provider_id)
        .cloned()
        .ok_or_else(|| SessionDomainError::InvalidRequest {
            message: format!("provider backend_id '{provider_id}' is not registered"),
        })?;
    Ok((provider_id, manager))
}

fn provider_options(
    workspace: &WorkspaceFacts,
    mut options: serde_json::Value,
    provider_id: &str,
) -> serde_json::Value {
    // Workspace admission belongs to the normalizer, never the options blob.
    options["workspace_root"] = serde_json::json!(workspace.root);
    if provider_id != "docker" || !options["bootstrap"].is_boolean() {
        if let Some(options) = options.as_object_mut() {
            options.remove("bootstrap");
        }
    }
    if provider_id == "e2b" {
        if options.get("allow_internet_access").is_none()
            && options.get("allowInternetAccess").is_none()
        {
            options["allow_internet_access"] = serde_json::json!(true);
        }
    }
    options
}

fn agent_network_policy(isolation: &IsolationFacts) -> AgentNetworkPolicy {
    match isolation.network {
        NetworkIsolation::None => AgentNetworkPolicy::AllowInternet,
        NetworkIsolation::Restricted | NetworkIsolation::Isolated => AgentNetworkPolicy::Offline,
    }
}

pub struct SessionSubmission {
    pub receipt: SessionSubmitReceipt,
    /// `Some` for a newly started turn. `None` when the receipt was replayed
    /// for a duplicate `client_request_id` — the original turn's event stream
    /// (if still unclaimed) is the one to attach to; no new stream exists.
    pub events: Option<mpsc::Receiver<SessionEvent>>,
}

/// One runtime implementation and the environment normalizer that owns its
/// provider/workspace admission rules. Keeping the pair together prevents a
/// session from being normalized with (for example) Pi rules and then
/// started by xiaoO.
#[derive(Clone)]
pub struct RuntimeRegistration {
    pub runtime: Arc<dyn AgentRuntime>,
    pub providers: Arc<HashMap<String, Arc<InstanceManager>>>,
    pub environment: Arc<dyn SessionEnvironmentNormalizer>,
}

impl RuntimeRegistration {
    pub fn new(
        runtime: Arc<dyn AgentRuntime>,
        providers: HashMap<String, Arc<InstanceManager>>,
        environment: Arc<dyn SessionEnvironmentNormalizer>,
    ) -> Self {
        Self {
            runtime,
            providers: Arc::new(providers),
            environment,
        }
    }

    pub fn with_providers(
        runtime: Arc<dyn AgentRuntime>,
        providers: HashMap<String, Arc<InstanceManager>>,
        environment: Arc<dyn SessionEnvironmentNormalizer>,
    ) -> Self {
        Self::new(runtime, providers, environment)
    }
}

fn map_operation_error(error: OperationError) -> SessionDomainError {
    let description = error.to_string();
    match error {
        OperationError::NotFound { path } => SessionDomainError::InvalidRequest {
            message: format!("file or path not found: {path}"),
        },
        OperationError::Unsupported { message } => SessionDomainError::UnsupportedCapability {
            family: crate::CapabilityFamily::Sandbox,
            capability: message,
        },
        OperationError::Transport { message } => SessionDomainError::Unavailable { message },
        OperationError::ExecutionInterrupted {
            stdout,
            stderr,
            exit_code,
            timed_out,
            ..
        } => SessionDomainError::ExecInterrupted {
            message: description,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
            exit_code,
            timed_out,
        },
        error => SessionDomainError::InvalidRequest {
            message: error.to_string(),
        },
    }
}

#[derive(Default)]
struct SessionTurns {
    receipts: HashMap<String, String>,
    pending_interactions: Vec<SessionEvent>,
}

#[derive(Default)]
struct TurnReceipts {
    sessions: Mutex<HashMap<String, SessionTurns>>,
}

impl TurnReceipts {
    fn replayed_receipt(&self, runtime_id: &str, client_request_id: &str) -> Option<String> {
        self.sessions
            .lock()
            .expect("turn receipt lock poisoned")
            .get(runtime_id)?
            .receipts
            .get(client_request_id)
            .cloned()
    }

    fn remember_receipt(&self, runtime_id: &str, client_request_id: &str, turn_id: &str) {
        self.sessions
            .lock()
            .expect("turn receipt lock poisoned")
            .entry(runtime_id.to_string())
            .or_default()
            .receipts
            .insert(client_request_id.to_string(), turn_id.to_string());
    }

    fn forget_session(&self, runtime_id: &str) {
        self.sessions.lock().unwrap().remove(runtime_id);
    }

    fn remember_interaction(&self, runtime_id: &str, event: SessionEvent) {
        self.sessions
            .lock()
            .unwrap()
            .entry(runtime_id.into())
            .or_default()
            .pending_interactions
            .push(event);
    }

    fn clear_interactions(&self, runtime_id: &str, turn: &str, interaction: Option<&str>) {
        if let Some(session) = self.sessions.lock().unwrap().get_mut(runtime_id) {
            session.pending_interactions.retain(|event| {
                !matches!(event, SessionEvent::InteractionRequested { turn_id, interaction_id, .. }
                    if turn_id == turn && interaction.is_none_or(|id| id == interaction_id))
            });
        }
    }
}

struct IntentGuard {
    active: Arc<Mutex<std::collections::HashSet<String>>>,
    id: String,
}
impl Drop for IntentGuard {
    fn drop(&mut self) {
        self.active
            .lock()
            .expect("intent gate poisoned")
            .remove(&self.id);
    }
}

fn creation_rejected(error: &platform_contracts_sandbox::ProviderControlError) -> bool {
    matches!(
        error,
        platform_contracts_sandbox::ProviderControlError::ResourceLimitExceeded { .. }
    ) || matches!(error, platform_contracts_sandbox::ProviderControlError::ProviderFailure { details, .. } if details["creation_rejected"] == true)
}

/// The deployment catalog used by a session host.
pub trait SessionDeploymentPolicy: Send + Sync {
    fn resolve_model(&self, profile: &str) -> Result<ResolvedModel, SessionDomainError>;

    fn binding(
        &self,
        backend: &str,
        template: Option<&str>,
        profile: Option<&str>,
    ) -> Result<DeploymentBinding, SessionDomainError>;
}

fn binding_conflict() -> SessionDomainError {
    SessionDomainError::Conflict {
        message: BindingMismatch.to_string(),
    }
}

fn is_binding_conflict(error: &SessionDomainError) -> bool {
    matches!(error, SessionDomainError::Conflict { message } if *message == BindingMismatch.to_string())
}

#[derive(Clone)]
pub struct SessionApplication {
    deployment: Option<Arc<dyn SessionDeploymentPolicy>>,
    turn_timeouts: (Option<Duration>, Option<Duration>),
    startup_timeout: Option<Duration>,
    runtimes: Arc<BTreeMap<String, RuntimeRegistration>>,
    default_runtime_kind: Arc<str>,
    records: Arc<dyn SessionRepository>,
    turn_ids: Arc<dyn TurnIdGenerator>,
    runtime_ids: Arc<dyn RuntimeIdGenerator>,
    clock: Arc<dyn Clock>,
    /// `None` (the `new()` default) leaves lease enforcement off, matching
    /// today's behavior exactly. `Some` opts every lease-gated method
    /// (`close`/`heartbeat`/`submit_turn`) into single-writer enforcement via
    /// `SessionLeaseTable`; see `docs/session_orchestration_skeleton.md`
    /// (Component B / Open decision 3) for why this is a process-wide
    /// construction-time switch rather than a per-request flag.
    lease_table: Option<Arc<SessionLeaseTable>>,
    turn_gate: Arc<TurnGate>,
    turn_receipts: Arc<TurnReceipts>,
    snapshot_transactions: Arc<tokio::sync::RwLock<()>>,
    intent_reconciliation: Arc<tokio::sync::Mutex<()>>,
    active_intents: Arc<Mutex<std::collections::HashSet<String>>>,
    snapshot_publication: Arc<tokio::sync::Mutex<()>>,
}

impl SessionApplication {
    pub fn new(
        runtime: Arc<dyn AgentRuntime>,
        providers: HashMap<String, Arc<InstanceManager>>,
        records: Arc<dyn SessionRepository>,
        turn_ids: Arc<dyn TurnIdGenerator>,
        runtime_ids: Arc<dyn RuntimeIdGenerator>,
        environment: Arc<dyn SessionEnvironmentNormalizer>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let default_runtime_kind = runtime.runtime_kind().to_string();
        Self::with_runtime_registry(
            default_runtime_kind,
            [RuntimeRegistration::new(runtime, providers, environment)],
            records,
            turn_ids,
            runtime_ids,
            clock,
        )
        .expect("single runtime registration is valid")
    }

    /// Construct an application that can host multiple runtime kinds in one
    /// process. `default_runtime_kind` is used only for new open requests
    /// that omit `runtime_kind`; persisted sessions are always routed by
    /// `OpaqueRuntimeState.runtime_kind`.
    pub fn with_runtime_registry(
        default_runtime_kind: impl Into<String>,
        registrations: impl IntoIterator<Item = RuntimeRegistration>,
        records: Arc<dyn SessionRepository>,
        turn_ids: Arc<dyn TurnIdGenerator>,
        runtime_ids: Arc<dyn RuntimeIdGenerator>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, SessionDomainError> {
        let default_runtime_kind = default_runtime_kind.into();
        let mut runtimes = BTreeMap::new();
        for registration in registrations {
            let kind = registration.runtime.runtime_kind().trim().to_string();
            if kind.is_empty() {
                return Err(SessionDomainError::InvalidRequest {
                    message: "runtime kind must not be empty".into(),
                });
            }
            if runtimes.insert(kind.clone(), registration).is_some() {
                return Err(SessionDomainError::InvalidRequest {
                    message: format!("duplicate runtime kind: {kind}"),
                });
            }
        }
        if !runtimes.contains_key(&default_runtime_kind) {
            return Err(SessionDomainError::InvalidRequest {
                message: format!("default runtime kind '{default_runtime_kind}' is not registered"),
            });
        }
        Ok(Self {
            deployment: None,
            turn_timeouts: (None, None),
            startup_timeout: None,
            runtimes: Arc::new(runtimes),
            default_runtime_kind: Arc::from(default_runtime_kind),
            records,
            turn_ids,
            runtime_ids,
            clock,
            lease_table: None,
            turn_gate: Arc::new(TurnGate::default()),
            turn_receipts: Arc::default(),
            snapshot_transactions: Default::default(),
            intent_reconciliation: Default::default(),
            active_intents: Default::default(),
            snapshot_publication: Default::default(),
        })
    }

    pub fn with_startup_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.startup_timeout = timeout;
        self
    }

    fn startup_deadline(&self) -> Option<Instant> {
        let request = REQUEST_DEADLINE.try_with(|deadline| *deadline).ok();
        let startup = self
            .startup_timeout
            .and_then(|timeout| Instant::now().checked_add(timeout));
        request.into_iter().chain(startup).min()
    }

    pub fn with_turn_timeouts(
        mut self,
        turn_timeout: impl Into<Option<Duration>>,
        interaction_timeout: impl Into<Option<Duration>>,
    ) -> Self {
        self.turn_timeouts = (turn_timeout.into(), interaction_timeout.into());
        self
    }

    pub fn with_deployment_policy(mut self, deployment: Arc<dyn SessionDeploymentPolicy>) -> Self {
        self.deployment = Some(deployment);
        self
    }

    fn verified_binding(
        &self,
        value: &serde_json::Value,
    ) -> Result<Option<DeploymentBinding>, SessionDomainError> {
        let Some(policy) = &self.deployment else {
            return Ok(None);
        };
        let stored = serde_json::from_value::<DeploymentBinding>(value.clone())
            .map_err(|_| binding_conflict())?;
        let current = policy
            .binding(
                &stored.backend,
                stored.template.as_deref(),
                stored.model_profile.as_deref(),
            )
            .map_err(|_| binding_conflict())?;
        verify_binding(Some(&stored), &current).map_err(|_| binding_conflict())?;
        Ok(Some(current))
    }

    fn resolve_model(
        &self,
        profile: Option<&str>,
    ) -> Result<Option<ResolvedModel>, SessionDomainError> {
        profile
            .map(|profile| {
                self.deployment
                    .as_ref()
                    .ok_or_else(|| SessionDomainError::Unavailable {
                        message: "Session model deployment unavailable".into(),
                    })?
                    .resolve_model(profile)
            })
            .transpose()
    }

    fn verify_runtime_binding(
        &self,
        metadata: &serde_json::Value,
        runtime_state: &OpaqueRuntimeState,
    ) -> Result<Option<DeploymentBinding>, SessionDomainError> {
        let Some(binding) = self.verified_binding(&metadata["binding"])? else {
            return Ok(None);
        };
        if metadata.get("bootstrap").is_some()
            || metadata["provider_options"].get("bootstrap").is_some()
        {
            return Err(binding_conflict());
        }
        if matches!(runtime_state.runtime_kind.as_str(), "pi" | "xiaoo")
            && !runtime_state.state.is_null()
        {
            let stored =
                serde_json::from_value::<DeploymentBinding>(runtime_state.state["binding"].clone())
                    .ok();
            verify_binding(stored.as_ref(), &binding).map_err(|_| binding_conflict())?;
            let state = &runtime_state.state;
            let legacy = match runtime_state.runtime_kind.as_str() {
                "pi" => {
                    ["executable", "extension_dir"]
                        .iter()
                        .any(|field| !state[*field].is_null())
                        || ["llm_config", "llm_config_ref"]
                            .iter()
                            .any(|field| !state["checkpoint"][*field].is_null())
                }
                "xiaoo" => {
                    !state["model"].is_null()
                        || state["options"]["alternate_models"]
                            .as_object()
                            .is_some_and(|models| !models.is_empty())
                }
                _ => false,
            };
            if legacy {
                return Err(binding_conflict());
            }
        }
        Ok(Some(binding))
    }

    fn restore_model(
        &self,
        metadata: &serde_json::Value,
        runtime_state: &OpaqueRuntimeState,
    ) -> Result<(DeploymentBinding, Option<ResolvedModel>), SessionDomainError> {
        let Some(binding) = self.verify_runtime_binding(metadata, runtime_state)? else {
            return Ok((DeploymentBinding::default(), None));
        };
        let model = self.resolve_model(binding.model_profile.as_deref())?;
        Ok((binding, model))
    }

    async fn verify_session_provider(
        &self,
        record: &SessionRecord,
        binding: &DeploymentBinding,
    ) -> Result<(), SessionDomainError> {
        let Some(policy) = &self.deployment else {
            return Ok(());
        };
        let registration = self.registration_for_record(record)?;
        let (backend, manager) = provider_for_isolation(registration, &record.isolation)
            .map_err(|_| binding_conflict())?;
        if binding.backend != backend {
            return Err(binding_conflict());
        }
        if !record.runtime.state.is_null() {
            registration
                .runtime
                .verify_restore_state(&record.runtime_id, &record.runtime, binding)
                .await
                .map_err(map_runtime_error)?;
        }
        if let Some(instance) = manager
            .recorded_instance(&record.runtime_id)
            .await
            .map_err(map_provider_error)?
        {
            let expected = policy.binding(&binding.backend, binding.template.as_deref(), None)?;
            let stored = serde_json::from_value(instance.metadata[PROVIDER_BINDING].clone()).ok();
            verify_binding(stored.as_ref(), &expected).map_err(|_| binding_conflict())?;
        }
        Ok(())
    }

    fn bind_provider_options(
        &self,
        options: &mut serde_json::Value,
        binding: &serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        if let (Some(policy), Some(binding)) = (&self.deployment, self.verified_binding(binding)?) {
            let provider_binding =
                policy.binding(&binding.backend, binding.template.as_deref(), None)?;
            options[PROVIDER_BINDING] = serde_json::json!(provider_binding);
        }
        Ok(())
    }

    pub async fn quarantined_provider_instances(
        &self,
    ) -> Result<Vec<(String, String, String)>, SessionDomainError> {
        let mut entries = std::collections::BTreeSet::new();
        for registration in self.runtimes.values() {
            for (backend, manager) in registration.providers.iter() {
                for (runtime, instance) in
                    manager.quarantined().await.map_err(map_provider_error)?
                {
                    entries.insert((backend.clone(), runtime, instance));
                }
            }
        }
        Ok(entries.into_iter().collect())
    }

    fn claim_intent(&self, id: &str) -> Option<IntentGuard> {
        self.active_intents
            .lock()
            .expect("intent gate poisoned")
            .insert(id.to_owned())
            .then(|| IntentGuard {
                active: self.active_intents.clone(),
                id: id.to_owned(),
            })
    }

    async fn start_or_resume_intent(
        &self,
        id: &str,
        proposed: serde_json::Value,
    ) -> Result<serde_json::Value, SessionDomainError> {
        self.verify_intent_references(&proposed).await?;
        let (body, inserted) = self
            .records
            .register_operation_intent(id, proposed.clone())
            .await?;
        if inserted {
            return Ok(body);
        }
        if self.quarantine_legacy_intent(id, &body).await? {
            return Err(binding_conflict());
        }
        self.verified_binding(&body["binding"])?;
        self.verify_intent_references(&body).await?;
        let identity = [
            "kind",
            "provider",
            "runtime_kind",
            "target",
            "source",
            "checkpoint",
            "source_checkpoint",
            "source_generation",
            "source_snapshot",
            "request_source",
            "owner",
            "binding",
        ];
        if identity
            .iter()
            .any(|field| body[*field] != proposed[*field])
        {
            return Err(SessionDomainError::Conflict {
                message: "operation source, owner, or deployment binding changed".into(),
            });
        }
        // A retry resumes durable reconciliation of the original provider request.
        // Leave in-flight requests alone and respect the reconciliation deadline.
        if body["retry_count"].as_u64().unwrap_or(0) > 0
            && body["retry_at_ms"].as_u64().unwrap_or(0) <= self.clock.now_ms()
        {
            if let Some(error) = self.attempt_snapshot_reconciliation(id, &body).await? {
                return Err(error);
            }
        }
        Err(SessionDomainError::Conflict {
            message: "original operation is being reconciled".into(),
        })
    }

    async fn verify_intent_references(
        &self,
        body: &serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        let intents = self.records.operation_intents().await?;
        let quarantined = quarantined_intent_references(&intents);
        if operation_references(body).any(|reference| quarantined.contains(reference)) {
            return Err(SessionDomainError::Conflict {
                message: "operation references a quarantined resource".into(),
            });
        }
        Ok(())
    }

    async fn mark_provider_dispatched(
        &self,
        id: &str,
        intent: &mut serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        intent["provider_dispatched"] = serde_json::json!(true);
        self.records.save_operation_intent(id, intent.clone()).await
    }

    fn provider_request_id(id: &str, body: &serde_json::Value) -> String {
        match body["generation"].as_str() {
            Some(generation) => format!("{id}:{generation}"),
            None => id.to_owned(),
        }
    }

    async fn begin_provider_step(
        &self,
        id: &str,
        body: &mut serde_json::Value,
        kind: &str,
    ) -> Result<(), SessionDomainError> {
        let sequence = body["provider_step_sequence"]
            .as_u64()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or_else(binding_conflict)?;
        body["provider_step_sequence"] = sequence.into();
        body["provider_step"] = serde_json::json!({"kind": kind, "sequence": sequence});
        self.records.save_operation_intent(id, body.clone()).await
    }

    async fn finish_provider_step(
        &self,
        id: &str,
        body: &mut serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        body["provider_step"] = serde_json::Value::Null;
        self.records.save_operation_intent(id, body.clone()).await
    }

    // Start a new settling window after interrupted queries. Only completed
    // empty E2B observations at least 30 seconds apart count toward absence.
    async fn observe_absence(
        &self,
        id: &str,
        body: &mut serde_json::Value,
        resource: &str,
    ) -> Result<bool, SessionDomainError> {
        let now = self.clock.now_ms();
        let mut confirmed = false;
        if let Some(started) = body["created_at_ms"].as_u64() {
            let settling = body[resource]["settling_started_at_ms"]
                .as_u64()
                .unwrap_or(now);
            if body[resource].is_null() {
                body[resource] = serde_json::json!({"settling_started_at_ms": settling});
            }
            let last = body[resource]["last_absent_at_ms"].as_u64().unwrap_or(0);
            if now >= started.max(settling).saturating_add(3_600_000)
                && now >= last.saturating_add(30_000)
            {
                let count = body[resource]["absent_observations"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(1);
                body[resource] = serde_json::json!({
                    "settling_started_at_ms": settling, "absent_observations": count, "last_absent_at_ms": now,
                });
                confirmed = count >= 3;
            }
        }
        self.finish_provider_step(id, body).await?;
        Ok(confirmed)
    }

    fn registration(&self, kind: &str) -> Result<&RuntimeRegistration, SessionDomainError> {
        self.runtimes
            .get(kind)
            .ok_or_else(|| SessionDomainError::InvalidRequest {
                message: format!("unknown runtime_kind '{kind}'"),
            })
    }

    fn registration_for_record(
        &self,
        record: &SessionRecord,
    ) -> Result<&RuntimeRegistration, SessionDomainError> {
        self.registration(&record.runtime.runtime_kind)
    }

    /// Opt in to `SessionLeaseTable`-backed single-writer enforcement
    /// (Phase 3 of `docs/session_orchestration_skeleton.md`). Left unset by
    /// `new()` so existing callers are unaffected.
    pub fn with_lease_table(mut self, lease_table: Arc<SessionLeaseTable>) -> Self {
        self.lease_table = Some(lease_table);
        self
    }

    /// Thin audit-logging wrapper around
    /// [`Self::open_impl`] — see [`audit_log`].
    pub async fn open(
        &self,
        ctx: &SecurityContext,
        request: SessionOpenRequest,
    ) -> Result<SessionOpenResponse, SessionDomainError> {
        let requested_runtime_id = request.runtime_id.clone();
        let result = self.open_impl(ctx, request).await;
        let runtime_id_for_log = result
            .as_ref()
            .ok()
            .map(|response| response.runtime_id.as_str())
            .or(requested_runtime_id.as_deref());
        audit_log(ctx, "open", runtime_id_for_log, &result);
        result
    }

    async fn open_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionOpenRequest,
    ) -> Result<SessionOpenResponse, SessionDomainError> {
        let deadline = self.startup_deadline();
        let runtime_id = request
            .runtime_id
            .clone()
            .unwrap_or_else(|| self.runtime_ids.next_runtime_id());
        Self::validate_runtime_id(&runtime_id)?;
        if let Some(mut record) = self.records.get(&runtime_id).await? {
            let binding =
                self.verify_runtime_binding(&record.isolation.metadata, &record.runtime)?;
            if let (Some(choice), Some(binding)) = (&request.llm, binding.as_ref()) {
                if binding.model_profile.as_deref() != Some(choice.profile.as_str()) {
                    return Err(binding_conflict());
                }
            }
            if let Some(requested_kind) = request.runtime_kind.as_deref() {
                if requested_kind != record.runtime.runtime_kind {
                    return Err(SessionDomainError::Conflict {
                        message: format!(
                            "session runtime_kind is '{}', not requested '{}'",
                            record.runtime.runtime_kind, requested_kind
                        ),
                    });
                }
            }
            self.ensure_runtime_attached(ctx, &record, deadline).await?;
            // `ensure_runtime_attached` already persisted a `running` ->
            // `idle` restoration fallback (§1.3); mirror it onto this local
            // copy so the response the caller sees matches what was saved
            // rather than the pre-restoration snapshot fetched above.
            if record.status == SessionStatus::Running {
                record.status = SessionStatus::Idle;
            }
            return Ok(project_session(&record));
        }

        let runtime_kind = request
            .runtime_kind
            .as_deref()
            .unwrap_or(&self.default_runtime_kind);
        let registration = self.registration(runtime_kind)?;
        let runtime = Arc::clone(&registration.runtime);
        let profile = request.llm.as_ref().map(|choice| choice.profile.as_str());
        let model = self.resolve_model(profile)?;
        let (provider_id, manager) = provider_for_request(registration, &request)?;
        let mut binding = DeploymentBinding::default();
        if let Some(policy) = &self.deployment {
            let template = request.deployment.options["template"].as_str();
            binding = policy.binding(&provider_id, template, profile)?;
        }

        let _target = self.claim_operation(&runtime_id)?;
        let now = self.clock.now_ms();
        let create_intent = format!("create:{runtime_id}");
        let _intent_guard =
            self.claim_intent(&create_intent)
                .ok_or_else(|| SessionDomainError::Conflict {
                    message: "creation is being reconciled".into(),
                })?;
        let binding_json = self
            .deployment
            .as_ref()
            .map(|_| serde_json::json!(binding))
            .unwrap_or_default();
        let source = deployment_binding(None, &provider_id, None,
            &serde_json::json!({"workspace":request.workspace,"conversation":request.conversation_id,"sender":request.sender_id}),
        ).deployment_digest;
        let mut intent = self
            .start_or_resume_intent(
                &create_intent,
                serde_json::json!({
                    "kind":"create","provider":provider_id,"runtime_kind":runtime.runtime_kind(),
                    "target":runtime_id,"created_at_ms":now,"binding":binding_json,
                    "owner":ctx.owner_ref(),"request_source":source,
                }),
            )
            .await?;
        let prepared = async {
            let mut normalized = registration.environment.normalize(ctx, &request).await?;
            let request_options = request.deployment.options.get("provider_options");
            if let Some(options) = request_options {
                if !options.is_object() {
                    return Err(SessionDomainError::InvalidRequest {
                        message: "deployment.options.provider_options must be an object".into(),
                    });
                }
                record_options(&mut normalized.isolation.metadata, options);
            } else {
                retain_in_metadata(&mut normalized.isolation.metadata);
            }

            let mut runtime_wire_capabilities: std::collections::BTreeSet<_> = runtime
                .capabilities_for_context(&platform_contracts_agent::RuntimeCapabilityContext {
                    ext: request.ext.clone(),
                })
                .into_iter()
                .filter_map(runtime_capability)
                .collect();
            if normalized
                .sandbox_capabilities
                .contains(&crate::SandboxCapability::Snapshot)
                && runtime_wire_capabilities
                    .contains(&session_contract::SessionRuntimeCapability::StateExport)
            {
                runtime_wire_capabilities
                    .insert(session_contract::SessionRuntimeCapability::Checkpoint);
                runtime_wire_capabilities.insert(session_contract::SessionRuntimeCapability::Fork);
            }
            for requested in &request.requested_capabilities.sandbox {
                if !normalized
                    .sandbox_capabilities
                    .contains(&domain_sandbox_capability(requested))
                {
                    return Err(SessionDomainError::UnsupportedCapability {
                        family: crate::CapabilityFamily::Sandbox,
                        capability: capability_name(requested),
                    });
                }
            }
            for requested in &request.requested_capabilities.runtime {
                if !runtime_wire_capabilities.contains(requested) {
                    return Err(SessionDomainError::UnsupportedCapability {
                        family: crate::CapabilityFamily::Runtime,
                        capability: capability_name(requested),
                    });
                }
            }

            if self.deployment.is_some() {
                normalized.isolation.metadata["binding"] = binding_json;
            }
            let start_request = RuntimeStartRequest {
                runtime_id: runtime_id.clone(),
                conversation_id: request.conversation_id.clone(),
                sender_id: request.sender_id.clone(),
                workspace: normalized.workspace.clone(),
                state: None,
                model,
                binding,
                ext: request.ext.clone(),
            };
            let mut options = provider_options(
                &normalized.workspace,
                request_options.cloned().unwrap_or_else(|| {
                    retained_options(&normalized.isolation.metadata["provider_options"])
                }),
                &provider_id,
            );
            self.bind_provider_options(&mut options, &normalized.isolation.metadata["binding"])?;
            let request_id = Self::provider_request_id(&create_intent, &intent);
            options[platform_sandbox::quota::PROVIDER_OPERATION_REQUEST] =
                serde_json::json!(request_id);
            Ok((
                normalized,
                runtime_wire_capabilities,
                start_request,
                options,
            ))
        }
        .await;
        let (normalized, runtime_wire_capabilities, start_request, options) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                self.records
                    .finish_operation_intent(&create_intent, &intent)
                    .await?;
                return Err(error);
            }
        };
        let mut target = execution::StartupTarget::new(
            platform_contracts_sandbox::BackendId(provider_id.clone()),
            options,
            AdmissionPurpose::SessionOpen,
            agent_network_policy(&normalized.isolation),
            deadline,
        )
        .with_overall_deadline();
        target.snapshot = normalized
            .sandbox_capabilities
            .contains(&crate::SandboxCapability::Snapshot);
        set_requested_capabilities(&mut target, &request.requested_capabilities.runtime);
        let (acquired, effective) = match execution::start_instance(
            runtime.as_ref(),
            &manager,
            ctx.owner_ref(),
            start_request,
            target,
            async || {
                self.mark_provider_dispatched(&create_intent, &mut intent)
                    .await
            },
        )
        .await?
        {
            Ok(result) => result,
            Err(StartInstanceError::Preflight(error)) => {
                self.records
                    .finish_operation_intent(&create_intent, &intent)
                    .await?;
                return Err(map_runtime_error(error));
            }
            Err(StartInstanceError::Provider(error)) => {
                if creation_rejected(&error) {
                    self.records
                        .finish_operation_intent(&create_intent, &intent)
                        .await?;
                }
                return Err(map_provider_error(error));
            }
            Err(StartInstanceError::Runtime { error, released }) => {
                if released {
                    self.records
                        .finish_operation_intent(&create_intent, &intent)
                        .await?;
                }
                return Err(map_runtime_error(error));
            }
        };

        // Reuse the pre-existing runtime-state quarantine slot
        let (runtime_state, runtime_llm) =
            match export_runtime_snapshot(runtime.as_ref(), &runtime_id).await {
                Ok(state) => state,
                Err(SessionDomainError::UnsupportedCapability { .. }) => (
                    OpaqueRuntimeState {
                        runtime_kind: runtime.runtime_kind().into(),
                        schema_version: 1,
                        state: serde_json::Value::Null,
                    },
                    None,
                ),
                Err(error) => {
                    let _ = runtime.stop(&runtime_id).await;
                    let _ = manager.stop_acquired(&acquired).await;
                    return Err(error);
                }
            };

        let record = SessionRecord {
            runtime_id,
            conversation_id: request.conversation_id,
            sender_id: request.sender_id,
            status: SessionStatus::Idle,
            created_at_ms: now,
            updated_at_ms: now,
            workspace: normalized.workspace,
            isolation: normalized.isolation,
            capabilities: effective_session_capabilities(
                EffectiveCapabilities {
                    sandbox: normalized.sandbox_capabilities,
                    runtime: runtime_wire_capabilities
                        .into_iter()
                        .filter_map(domain_runtime_capability)
                        .collect(),
                },
                effective,
            ),
            runtime: runtime_state,
            llm: runtime_llm.or(normalized.llm),
            lease: normalized.lease,
            lineage: None,
            last_error: None,
            tenant_id: None,
            created_by: ctx.principal.clone(),
        };
        if let Err(error) = self.records.save(record.clone()).await {
            let _ = runtime.stop(&record.runtime_id).await;
            let _ = manager.stop_acquired(&acquired).await;
            return Err(error);
        }
        if let Some(lease_table) = &self.lease_table {
            match request
                .lease
                .client_id
                .as_deref()
                .filter(|id| !id.is_empty())
            {
                Some(client_id) => {
                    if let Err(failure) = lease_table
                        .heartbeat(
                            &record.runtime_id,
                            client_id,
                            request.lease.client_pid,
                            request.lease.client_hostname.clone(),
                        )
                        .await
                    {
                        let _ = runtime.stop(&record.runtime_id).await;
                        let _ = manager.stop_acquired(&acquired).await;
                        return Err(lease_check_failure_to_domain_error(
                            &record.runtime_id,
                            failure,
                        ));
                    }
                }
                // Record an unclaimed session in the lease table so the orphan
                // reaper can reclaim a client that dies before its first
                // heartbeat: the reaper only walks that table.
                None => lease_table.ensure_unclaimed(&record.runtime_id).await,
            }
        }
        self.records
            .finish_operation_intent(&create_intent, &intent)
            .await?;
        Ok(project_session(&record))
    }

    /// Thin audit-logging wrapper around
    /// [`Self::submit_turn_impl`] — see [`audit_log`].
    pub async fn submit_turn(
        &self,
        ctx: &SecurityContext,
        request: SessionTurnRequest,
    ) -> Result<SessionSubmission, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.submit_turn_impl(ctx, request, None).await;
        audit_log(ctx, "submit_turn", Some(&runtime_id), &result);
        result
    }

    pub async fn submit_hosted_run_feedback(
        &self,
        ctx: &SecurityContext,
        request: SessionTurnRequest,
        generation: u64,
    ) -> Result<SessionSubmission, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.submit_turn_impl(ctx, request, Some(generation)).await;
        audit_log(
            ctx,
            "submit_hosted_run_feedback",
            Some(&runtime_id),
            &result,
        );
        result
    }

    async fn submit_turn_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionTurnRequest,
        generation: Option<u64>,
    ) -> Result<SessionSubmission, SessionDomainError> {
        let deadline = self.startup_deadline();
        let record = self.require_session(ctx, &request.runtime_id).await?;
        let registration = self.registration_for_record(&record)?;
        let runtime = Arc::clone(&registration.runtime);
        let controlled = runtime.runtime_kind() == "xiaoo";
        if request.llm.is_some()
            && !record
                .capabilities
                .runtime
                .contains(&RuntimeCapability::ModelOverride)
        {
            return Err(unsupported_runtime_capability("model_override"));
        }
        if request.reasoning_effort.is_some()
            && !record
                .capabilities
                .runtime
                .contains(&RuntimeCapability::ReasoningControl)
        {
            return Err(unsupported_runtime_capability("reasoning_control"));
        }
        let (binding, default_model) =
            self.restore_model(&record.isolation.metadata, &record.runtime)?;
        let model = if let Some(choice) = &request.llm {
            self.resolve_model(Some(&choice.profile))?
        } else {
            default_model
        };
        if !controlled {
            self.ensure_runtime_attached(ctx, &record, deadline).await?;
        }
        self.check_lease_holder(&request.runtime_id, &request.lease)
            .await?;
        let runtime_id = request.runtime_id.clone();
        if let Some(generation) = generation {
            self.authorize_hosted_run(ctx, &runtime_id, generation, &request.lease)
                .await?;
        }

        // Idempotent replay: a retried submission (same `client_request_id`)
        // returns the original receipt instead of starting a second turn.
        // Checked before the active-turn claim so a retry of the *currently
        // running* turn replays its receipt rather than bouncing off its own
        // claim with `Conflict`.
        if let Some(request_id) = request.client_request_id.as_deref() {
            if let Some(turn_id) = self.turn_receipts.replayed_receipt(&runtime_id, request_id) {
                return Ok(SessionSubmission {
                    receipt: SessionSubmitReceipt {
                        runtime_id,
                        turn_id,
                        accepted_kind: session_contract::SessionAcceptedInputKind::Turn,
                    },
                    events: None,
                });
            }
        }

        let turn_id = self.turn_ids.next_turn_id();

        let input = RuntimeTurnInput {
            runtime_id: runtime_id.clone(),
            turn_id: turn_id.clone(),
            text: request.text,
            entry: RuntimeEntryContext {
                kind: request.entry.entry_kind,
                instance_id: request.entry.instance_id,
                message_id: request.entry.message_id,
                reply_to_message_id: request.entry.reply_to_message_id,
            },
            model,
            binding,
            reasoning_effort: request.reasoning_effort,
            ext: request.ext,
        };
        let (runtime_events, turn_guard) = if controlled {
            let guard = self
                .turn_gate
                .claim_operation(&runtime_id, turn_id.clone())
                .map_err(|id| SessionDomainError::Conflict {
                    message: format!("another turn is active on this session: {id}"),
                })?;
            let previous = self.require_session(ctx, &runtime_id).await?;
            self.ensure_runtime_attached(ctx, &previous, deadline)
                .await?;
            // Fence lazy recovery before ACP can change the workspace. A crash
            // or failed terminal save must leave the old snapshot unusable.
            let mut in_flight = previous.clone();
            in_flight.runtime.state = serde_json::Value::Null;
            in_flight.status = SessionStatus::Running;
            in_flight.updated_at_ms = self.clock.now_ms();
            self.records.save(in_flight).await?;
            let events = match runtime.submit_turn(input).await {
                Ok(events) => events,
                Err(error) => {
                    self.records.save(previous).await?;
                    return Err(map_runtime_error(error));
                }
            };
            (events, Some(guard))
        } else {
            let events = execution::submit_turn(&self.turn_gate, runtime.as_ref(), input)
                .await
                .map_err(|error| match error {
                    SubmitTurnError::Busy(active_turn_id) => SessionDomainError::Conflict {
                        message: format!(
                            "another turn is active on this session: {active_turn_id}"
                        ),
                    },
                    SubmitTurnError::Runtime(error) => map_runtime_error(error),
                })?;
            (events, None)
        };

        // Only a submission the runtime actually accepted is remembered for
        // replay — a rejected one should be retried for real.
        if let Some(request_id) = request.client_request_id.as_deref() {
            self.turn_receipts
                .remember_receipt(&runtime_id, request_id, &turn_id);
        }

        self.turn_gate
            .time_turn(&runtime_id, &turn_id, self.turn_timeouts);
        let (tx, rx) = mpsc::channel(64);
        let event_runtime_id = runtime_id.clone();
        let event_turn_id = turn_id.clone();
        let gate = Arc::clone(&self.turn_gate);
        let state_runtime = Arc::clone(&runtime);
        let records = Arc::clone(&self.records);
        let clock = Arc::clone(&self.clock);
        let receipts = Arc::clone(&self.turn_receipts);
        let mut usage_incomplete = false;
        let forwarding = execution::forward_turn_with_terminal(
            gate,
            runtime,
            runtime_id.clone(),
            turn_id.clone(),
            runtime_events,
            tx,
            move |mut event| {
                if let RuntimeEvent::Extension { namespace, payload } = &event {
                    usage_incomplete |= payload["kind"] == "usage_observation"
                        && ((namespace == "opencode" && payload["status"] == "incomplete")
                            || (namespace == "xiaoo"
                                && matches!(
                                    payload["status"].as_str(),
                                    Some("partial" | "unavailable")
                                )));
                }
                let usage_incomplete = usage_incomplete;
                let receipts = Arc::clone(&receipts);
                let state_runtime = Arc::clone(&state_runtime);
                let records = Arc::clone(&records);
                let clock = Arc::clone(&clock);
                let event_runtime_id = event_runtime_id.clone();
                let event_turn_id = event_turn_id.clone();
                async move {
                    // A terminal event is the durability boundary: persist the
                    // runtime's latest opaque state before allowing a client to
                    // observe completion. This makes a successful terminal event
                    // a reliable restart-recovery point for every adapter that
                    // implements state export.
                    if event.is_terminal() {
                        let stream_failure = match &event {
                            RuntimeEvent::Failed { error, .. }
                                if error.code == "event_stream_closed" =>
                            {
                                Some(&error.message)
                            }
                            _ => None,
                        };
                        receipts.clear_interactions(&event_runtime_id, &event_turn_id, None);
                        let incomplete_turn = match &event {
                            RuntimeEvent::Completed { outcome, .. } => {
                                *outcome == RuntimeTurnOutcome::Cancelled
                            }
                            RuntimeEvent::Failed { .. } => true,
                            _ => unreachable!("guarded by terminal match"),
                        };
                        let persisted = async {
                            let mut record =
                                records.get(&event_runtime_id).await?.ok_or_else(|| {
                                    SessionDomainError::NotFound {
                                        runtime_id: event_runtime_id.clone(),
                                    }
                                })?;
                            let mut export_error = None;
                            if let Some(message) = stream_failure {
                                record.last_error = Some(message.clone());
                            } else {
                                match state_runtime.export_state(&event_runtime_id).await {
                                    Ok(state) => record.runtime = state,
                                    Err(RuntimeError::UnsupportedCapability { .. }) => {}
                                    Err(error) if controlled => {
                                        // An older transcript may describe a different workspace
                                        // boundary. It must not be eligible for lazy restoration.
                                        record.runtime.state = serde_json::Value::Null;
                                        record.last_error = Some(
                                            "ACP state could not be saved at this workspace boundary"
                                                .into(),
                                        );
                                        export_error = Some(map_runtime_error(error));
                                    }
                                    Err(error) => return Err(map_runtime_error(error)),
                                }
                                if let Some(llm) = state_runtime
                                    .describe_llm(&event_runtime_id)
                                    .await
                                    .map_err(map_runtime_error)?
                                {
                                    record.llm = Some(llm.into());
                                }
                            }
                            record.status = match &event {
                                _ if export_error.is_some() => SessionStatus::Failed,
                                RuntimeEvent::Completed { .. } => SessionStatus::Idle,
                                RuntimeEvent::Failed { error, .. }
                                    if error.code == "cancelled"
                                        && error.details["usage_complete"] == false =>
                                {
                                    SessionStatus::Idle
                                }
                                RuntimeEvent::Failed { .. } => SessionStatus::Failed,
                                _ => unreachable!("guarded by terminal match"),
                            };
                            record.updated_at_ms = clock.now_ms();
                            records.save(record).await?;
                            Ok::<_, SessionDomainError>(export_error)
                        }
                        .await;
                        let error = match persisted {
                            Ok(None) => None,
                            Ok(Some(_)) if controlled && incomplete_turn => None,
                            Ok(Some(error)) | Err(error) => Some(error),
                        };
                        if let Some(error) = error {
                            let mut details = if controlled {
                                let (original, usage_observation) = match &event {
                                    RuntimeEvent::Failed { error, .. } => {
                                        (error.code.clone(), error.details.clone())
                                    }
                                    RuntimeEvent::Completed { outcome, .. } => (
                                        format!("{outcome:?}").to_ascii_lowercase(),
                                        serde_json::Value::Null,
                                    ),
                                    _ => unreachable!("guarded by terminal match"),
                                };
                                let mut details =
                                    usage_observation.as_object().cloned().unwrap_or_default();
                                details.insert("original_terminal".into(), original.into());
                                details.insert("previous_state_invalidated".into(), true.into());
                                serde_json::Value::Object(details)
                            } else {
                                serde_json::Value::Null
                            };
                            if let RuntimeEvent::Failed { error, .. } = &event {
                                if error.details["usage_complete"] == false {
                                    details["usage_complete"] = false.into();
                                }
                            }
                            let usage = match &event {
                                RuntimeEvent::Completed { usage, .. }
                                | RuntimeEvent::Failed { usage, .. } => *usage,
                                _ => unreachable!("guarded by terminal match"),
                            };
                            event = RuntimeEvent::Failed {
                                error: RuntimeFailure {
                                    code: "runtime_state_persist_failed".into(),
                                    message: error.to_string(),
                                    retryable: !controlled,
                                    details,
                                },
                                usage,
                                trace: None,
                            };
                        }
                    }
                    let mut event = project_runtime_event(&event_runtime_id, &event_turn_id, event);
                    if let SessionEvent::TurnCompleted { usage, .. } = &mut event {
                        if usage_incomplete {
                            *usage = session_contract::SessionUsageReport::Unknown;
                        }
                    }
                    if matches!(event, SessionEvent::InteractionRequested { .. }) {
                        receipts.remember_interaction(&event_runtime_id, event.clone());
                    }
                    event
                }
            },
            move || {
                execution::event_stream_closed(
                    !controlled,
                    serde_json::json!({
                        "usage_complete": false,
                        "previous_state_invalidated": controlled,
                    }),
                )
            },
        );
        if let Some(guard) = turn_guard {
            guard.handoff_to_forwarder();
        }
        tokio::spawn(forwarding);
        Ok(SessionSubmission {
            receipt: SessionSubmitReceipt {
                runtime_id,
                turn_id,
                accepted_kind: session_contract::SessionAcceptedInputKind::Turn,
            },
            events: Some(rx),
        })
    }

    /// Thin audit-logging wrapper around
    /// [`Self::answer_interaction_impl`] — see [`audit_log`].
    pub async fn answer_interaction(
        &self,
        ctx: &SecurityContext,
        request: SessionInteractionRequest,
    ) -> Result<SessionSubmitReceipt, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.answer_interaction_impl(ctx, request).await;
        audit_log(ctx, "answer_interaction", Some(&runtime_id), &result);
        result
    }

    async fn answer_interaction_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionInteractionRequest,
    ) -> Result<SessionSubmitReceipt, SessionDomainError> {
        let record = self.require_session(ctx, &request.runtime_id).await?;
        self.check_lease_holder(&request.runtime_id, &request.lease)
            .await?;
        if !record
            .capabilities
            .runtime
            .contains(&RuntimeCapability::Interaction)
        {
            return Err(unsupported_runtime_capability("interaction"));
        }
        let registration = self.registration_for_record(&record)?;
        let interaction_id = request.interaction_id.clone();
        let input = RuntimeInteractionInput {
            runtime_id: request.runtime_id.clone(),
            turn_id: request.turn_id.clone(),
            interaction_id: request.interaction_id,
            answer: runtime_answer(request.answer),
            ext: request.ext,
        };
        self.turn_gate
            .answer_interaction(registration.runtime.as_ref(), input)
            .await
            .map_err(map_runtime_error)?;
        self.turn_receipts.clear_interactions(
            &request.runtime_id,
            &request.turn_id,
            Some(&interaction_id),
        );
        Ok(SessionSubmitReceipt {
            runtime_id: request.runtime_id,
            turn_id: request.turn_id,
            accepted_kind: session_contract::SessionAcceptedInputKind::Interaction,
        })
    }

    /// Re-read the unanswered interactions of a visible, active turn.
    pub async fn pending_interactions(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        turn_id: &str,
    ) -> Result<Vec<SessionEvent>, SessionDomainError> {
        self.require_session(ctx, runtime_id).await?;
        if !self.turn_gate.is_active(runtime_id, turn_id) {
            return Ok(Vec::new());
        }
        Ok(self.turn_receipts.sessions.lock().unwrap()
            .get(runtime_id)
            .into_iter()
            .flat_map(|session| &session.pending_interactions)
            .filter(|event| matches!(event, SessionEvent::InteractionRequested { turn_id: id, .. } if id == turn_id))
            .cloned()
            .collect())
    }

    /// Stop the runtime, tombstone the record (`status: Closed`, kept in the
    /// repository rather than deleted — see
    /// `docs/session_orchestration_skeleton.md`, Open decision 2), and drop
    /// any lease. Lease-gated the same way `submit_turn`/`heartbeat` are:
    /// a no-op when `lease_table` is `None`. Thin audit-logging wrapper
    /// around [`Self::close_impl`] — see
    /// [`audit_log`].
    pub async fn close(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: SessionLeaseClaim,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let result = self.close_impl(ctx, runtime_id, lease).await;
        audit_log(ctx, "close", Some(runtime_id), &result);
        result
    }

    async fn close_impl(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: SessionLeaseClaim,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let _publication = self.snapshot_publication.lock().await;
        let record = self.require_session(ctx, runtime_id).await?;
        self.check_lease_holder(runtime_id, &lease).await?;
        self.finalize_closed_session(record, runtime_id, None).await
    }

    /// System-forced counterpart to `close`: called only by the reclaim
    /// sweep (`reclaim_sweeper.rs`) once `AgentRuntime::check_alive` has
    /// already confirmed the provider-side sandbox is gone. Deliberately
    /// skips `check_lease_holder` — unlike `close`, there is no live runtime
    /// left for a lease to protect, so a fresh/active lease must not block
    /// this from recording what the provider already did. Thin
    /// audit-logging wrapper around
    /// [`Self::reclaim_impl`] — see [`audit_log`].
    pub async fn reclaim(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let result = self.reclaim_impl(ctx, runtime_id).await;
        audit_log(ctx, "reclaim", Some(runtime_id), &result);
        result
    }

    async fn reclaim_impl(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        // TOCTOU guard: the reclaim sweep's candidate list is a snapshot, and
        // this record may have already reached a terminal status by the time
        // `check_alive` and this call run (e.g. the owning client noticed the
        // same dead sandbox and called `close` first). Must not overwrite a
        // legitimate `Closed`/`Failed` with a second close — treat "already
        // terminal" as a no-op success, since the desired end state (not left
        // dangling as active) already holds.
        if matches!(record.status, SessionStatus::Closed | SessionStatus::Failed) {
            return Ok(SessionControlResponse {
                runtime_id: runtime_id.to_string(),
                status: crate::projection::project_status(record.status),
                updated_at_ms: record.updated_at_ms,
            });
        }
        self.finalize_closed_session(
            record,
            runtime_id,
            Some("provider sandbox no longer exists (idle-timeout expiry)".to_string()),
        )
        .await
    }

    /// Shared tail for `close`/`reclaim`: stop the runtime (tolerating the
    /// no-in-memory-instance case the same way for both — see the §1.4
    /// comment below), tombstone the record as `Closed`, and drop
    /// lease/turn-gate bookkeeping. `note`, when present,
    /// overwrites `last_error` — used by `reclaim` to record why the session
    /// was force-closed; `close` passes `None` and leaves any prior error
    /// untouched.
    async fn finalize_closed_session(
        &self,
        mut record: SessionRecord,
        runtime_id: &str,
        note: Option<String>,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let intents = self.records.operation_intents().await?;
        let quarantined = quarantined_intent_references(&intents);
        if quarantined.contains(runtime_id) {
            return Err(SessionDomainError::Conflict {
                message: "runtime is referenced by a quarantined operation".into(),
            });
        }
        let registration = self.registration_for_record(&record)?;
        let runtime = Arc::clone(&registration.runtime);
        let provider = provider_for_isolation(registration, &record.isolation).ok();
        let target = if let Some((_, manager)) = &provider {
            Some(
                manager
                    .cleanup_target(runtime_id)
                    .await
                    .map_err(map_provider_error)?,
            )
        } else {
            None
        };
        let cleanup = if let (Some((_, manager)), Some(target)) = (&provider, &target) {
            Some(
                manager
                    .lock_cleanup_target(target)
                    .await
                    .map_err(map_provider_error)?
                    .ok_or_else(binding_conflict)?,
            )
        } else {
            None
        };
        // The sweeper's earlier liveness result can belong to another acquisition.
        if note.is_some() {
            if let Some((_, manager)) = &provider {
                if Self::runtime_and_provider_alive(runtime.as_ref(), manager, runtime_id).await? {
                    return Ok(SessionControlResponse {
                        runtime_id: runtime_id.to_string(),
                        status: crate::projection::project_status(record.status),
                        updated_at_ms: record.updated_at_ms,
                    });
                }
            }
        }
        match runtime.stop(runtime_id).await.map_err(map_runtime_error) {
            Ok(()) | Err(SessionDomainError::NotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        if let Some(cleanup) = &cleanup {
            cleanup.destroy().await.map_err(map_provider_error)?;
        }

        let now = self.clock.now_ms();
        record.status = SessionStatus::Closed;
        record.updated_at_ms = now;
        if note.is_some() {
            record.last_error = note;
        }
        self.records.save(record).await?;

        if let Some(lease_table) = &self.lease_table {
            lease_table.remove(runtime_id).await;
        }
        // Drop the closed session's active-turn slot and idempotency window.
        self.turn_gate.forget(runtime_id);
        self.turn_receipts.forget_session(runtime_id);

        Ok(SessionControlResponse {
            runtime_id: runtime_id.to_string(),
            status: SessionLifecycleStatus::Closed,
            updated_at_ms: now,
        })
    }

    /// Best-effort platform-liveness probe for the reclaim sweep
    /// (`reclaim_sweeper.rs`) — resolves `runtime_id`'s current record and
    /// runtime, then delegates to `AgentRuntime::check_alive`. Not
    /// audit-logged (unlike `close`/`reclaim`): this is a read-only probe, not
    /// a state-changing control operation.
    pub async fn check_alive(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
    ) -> Result<bool, SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        let registration = self.registration_for_record(&record)?;
        let (_, manager) = provider_for_isolation(registration, &record.isolation)?;
        Self::runtime_and_provider_alive(registration.runtime.as_ref(), &manager, runtime_id).await
    }

    async fn runtime_and_provider_alive(
        runtime: &dyn AgentRuntime,
        manager: &InstanceManager,
        runtime_id: &str,
    ) -> Result<bool, SessionDomainError> {
        let runtime_alive = runtime
            .check_alive(runtime_id)
            .await
            .map_err(map_runtime_error)?;
        let provider_alive = match manager.inspect_instance(runtime_id).await {
            Ok(_) => true,
            Err(platform_contracts_sandbox::ProviderControlError::NotFound { .. }) => false,
            Err(error) => return Err(map_provider_error(error)),
        };
        Ok(runtime_alive && provider_alive)
    }

    /// Release `lease.client_id`'s write lease without stopping the runtime,
    /// so it stays warm for the next `open`. A no-op (beyond the existence
    /// check) when lease enforcement is off or the claim carries no
    /// `client_id` — there is nothing in `SessionLeaseTable` to release.
    /// Thin audit-logging wrapper around
    /// [`Self::detach_impl`] — see [`audit_log`].
    pub async fn detach(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: SessionLeaseClaim,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let result = self.detach_impl(ctx, runtime_id, lease).await;
        audit_log(ctx, "detach", Some(runtime_id), &result);
        result
    }

    async fn detach_impl(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: SessionLeaseClaim,
    ) -> Result<SessionControlResponse, SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        if let Some(lease_table) = &self.lease_table {
            if let Some(client_id) = lease.client_id.as_deref() {
                lease_table.detach(runtime_id, client_id).await;
            }
        }
        Ok(SessionControlResponse {
            runtime_id: runtime_id.to_string(),
            status: crate::projection::project_status(record.status),
            updated_at_ms: record.updated_at_ms,
        })
    }

    /// Refresh `lease.client_id`'s write lease. When lease enforcement is
    /// off (`lease_table: None`) this is a trivially-accepted no-op, matching
    /// `close`/`submit_turn`'s off-by-default behavior. When enforcement is
    /// on, a claim with no `client_id` is rejected with `LeaseRequired`
    /// (there is no holder identity to record a heartbeat for). Thin
    /// audit-logging wrapper around
    /// [`Self::heartbeat_impl`] — see [`audit_log`].
    pub async fn heartbeat(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: SessionLeaseClaim,
    ) -> Result<SessionHeartbeatResponse, SessionDomainError> {
        let result = self.heartbeat_impl(ctx, runtime_id, lease).await;
        audit_log(ctx, "heartbeat", Some(runtime_id), &result);
        result
    }

    async fn heartbeat_impl(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: SessionLeaseClaim,
    ) -> Result<SessionHeartbeatResponse, SessionDomainError> {
        self.require_session(ctx, runtime_id).await?;

        let Some(lease_table) = &self.lease_table else {
            return Ok(SessionHeartbeatResponse {
                runtime_id: runtime_id.to_string(),
                accepted: true,
                lease_expires_at_ms: None,
            });
        };

        let client_id =
            lease
                .client_id
                .clone()
                .ok_or_else(|| SessionDomainError::LeaseRequired {
                    runtime_id: runtime_id.to_string(),
                })?;
        lease_table
            .heartbeat(
                runtime_id,
                &client_id,
                lease.client_pid,
                lease.client_hostname,
            )
            .await
            .map_err(|failure| lease_check_failure_to_domain_error(runtime_id, failure))?;

        Ok(SessionHeartbeatResponse {
            runtime_id: runtime_id.to_string(),
            accepted: true,
            lease_expires_at_ms: Some(self.clock.now_ms() + lease_table.stale_threshold_ms()),
        })
    }

    /// Validate exact-turn cancellation before delegating to `runtime.cancel()`.
    /// Deliberately not lease-gated:
    /// cancelling your own in-flight turn should not require holding the
    /// write lease (see `docs/session_orchestration_skeleton.md`, Component
    /// B). Thin audit-logging wrapper around
    /// [`Self::cancel_impl`] — see [`audit_log`].
    pub async fn cancel(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        turn_id: Option<&str>,
    ) -> Result<(), SessionDomainError> {
        let result = self.cancel_impl(ctx, runtime_id, turn_id).await;
        audit_log(ctx, "cancel", Some(runtime_id), &result);
        result
    }

    async fn cancel_impl(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        turn_id: Option<&str>,
    ) -> Result<(), SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        if turn_id.is_some_and(|turn_id| !self.turn_gate.is_active(runtime_id, turn_id)) {
            return Err(SessionDomainError::NotFound {
                runtime_id: runtime_id.to_string(),
            });
        }
        self.ensure_runtime_attached(ctx, &record, self.startup_deadline())
            .await?;
        let registration = self.registration_for_record(&record)?;
        execution::cancel_turn(registration.runtime.as_ref(), runtime_id, turn_id)
            .await
            .map_err(map_runtime_error)
    }

    /// Export `request.parent_runtime_id`'s state and start a new runtime
    /// from it. Not lease-gated (forking off a parent does not mutate it).
    /// `runtime.export_state` defaults to `UnsupportedCapability` on every
    /// `AgentRuntime` that hasn't opted in —
    /// so this correctly fails closed rather than faking a feature no
    /// adapter implements yet. Thin audit-logging wrapper
    /// around [`Self::fork_impl`] — see
    /// [`audit_log`].
    pub async fn fork(
        &self,
        ctx: &SecurityContext,
        request: SessionForkRequest,
    ) -> Result<SessionOpenResponse, SessionDomainError> {
        let parent_runtime_id = request.parent_runtime_id.clone();
        let requested_runtime_id = request.runtime_id.clone();
        let result = self.fork_impl(ctx, request).await;
        let runtime_id_for_log = result
            .as_ref()
            .ok()
            .map(|response| response.runtime_id.as_str())
            .or(requested_runtime_id.as_deref())
            .or(Some(parent_runtime_id.as_str()));
        audit_log(ctx, "fork", runtime_id_for_log, &result);
        result
    }

    fn claim_operation(&self, runtime_id: &str) -> Result<OperationGuard, SessionDomainError> {
        let operation_id = format!("operation-{}", self.turn_ids.next_turn_id());
        self.turn_gate
            .claim_operation(runtime_id, operation_id)
            .map_err(|active| SessionDomainError::Conflict {
                message: format!("session has an active operation or turn: {active}"),
            })
    }

    async fn operation_backend(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: &SessionLeaseClaim,
        capability: crate::SandboxCapability,
    ) -> Result<(Arc<dyn OperationBackend>, OperationGuard), SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        self.check_lease_holder(runtime_id, lease).await?;
        if !record.capabilities.sandbox.contains(&capability) {
            return Err(SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Sandbox,
                capability: format!("{capability:?}"),
            });
        }
        if matches!(
            capability,
            crate::SandboxCapability::Exec | crate::SandboxCapability::FileWrite
        ) && record.workspace.access != crate::WorkspaceAccess::ReadWrite
        {
            return Err(SessionDomainError::InvalidRequest {
                message: "workspace is read-only".into(),
            });
        }
        let registration = self.registration_for_record(&record)?;
        let (provider, manager) = provider_for_isolation(registration, &record.isolation)?;
        if record.runtime.runtime_kind == "xiaoo" && provider == "local" {
            return Err(SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Sandbox,
                capability: format!("{capability:?}"),
            });
        }
        let guard = self.claim_operation(runtime_id)?;
        Ok((
            manager
                .backend_for(runtime_id)
                .map_err(map_provider_error)?,
            guard,
        ))
    }

    pub async fn exec(
        &self,
        ctx: &SecurityContext,
        request: SessionExecRequest,
    ) -> Result<SessionExecResult, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.exec_impl(ctx, request, None).await;
        audit_log(ctx, "exec", Some(&runtime_id), &result);
        result
    }
    pub async fn exec_hosted_run_feedback(
        &self,
        ctx: &SecurityContext,
        request: SessionExecRequest,
        generation: u64,
    ) -> Result<SessionExecResult, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.exec_impl(ctx, request, Some(generation)).await;
        audit_log(ctx, "exec_hosted_run_feedback", Some(&runtime_id), &result);
        result
    }

    async fn exec_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionExecRequest,
        generation: Option<u64>,
    ) -> Result<SessionExecResult, SessionDomainError> {
        let (backend, guard) = self
            .operation_backend(
                ctx,
                &request.runtime_id,
                &request.lease,
                crate::SandboxCapability::Exec,
            )
            .await?;
        if let Some(generation) = generation {
            self.authorize_hosted_run(ctx, &request.runtime_id, generation, &request.lease)
                .await?;
        }
        let (command, args) = request
            .command
            .split_first()
            .filter(|(cmd, _)| !cmd.trim().is_empty())
            .ok_or_else(|| SessionDomainError::InvalidRequest {
                message: "command must contain a nonempty executable".into(),
            })?;
        let command = command.clone();
        let args = args.to_vec();
        let result = execution::exec_with_guard(backend, guard, move |backend| async move {
            let cwd = match request.cwd {
                Some(raw_path) => {
                    backend
                        .paths()
                        .resolve_path(ResolvePathRequest {
                            raw_path,
                            base: ResolveBase::WorkspaceRoot,
                        })
                        .await?
                }
                None => backend.paths().workspace_root().clone(),
            };
            backend
                .exec()
                .exec(ExecRequest {
                    command,
                    args,
                    cwd: Some(cwd),
                    env: Some(request.env.into_iter().collect()),
                    timeout_ms: request.timeout_ms.filter(|value| *value != 0),
                    ..Default::default()
                })
                .await
        })
        .await
        .map_err(map_operation_error)?;
        Ok(SessionExecResult {
            stdout: String::from_utf8_lossy(&result.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&result.stderr).into_owned(),
            exit_code: result.exit_code,
            timed_out: result.timed_out,
        })
    }

    pub async fn read_file(
        &self,
        ctx: &SecurityContext,
        request: SessionFileReadRequest,
    ) -> Result<SessionFileReadResult, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.read_file_impl(ctx, request).await;
        audit_log(ctx, "read_file", Some(&runtime_id), &result);
        result
    }
    async fn read_file_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionFileReadRequest,
    ) -> Result<SessionFileReadResult, SessionDomainError> {
        let (backend, _guard) = self
            .operation_backend(
                ctx,
                &request.runtime_id,
                &request.lease,
                crate::SandboxCapability::FileRead,
            )
            .await?;
        let path = backend
            .paths()
            .resolve_path(ResolvePathRequest {
                raw_path: request.path,
                base: ResolveBase::WorkspaceRoot,
            })
            .await
            .map_err(map_operation_error)?;
        let bytes = backend
            .files()
            .read_bytes(ReadBytesRequest { path: path.clone() })
            .await
            .map_err(map_operation_error)?;
        Ok(SessionFileReadResult {
            path: path.0,
            content_base64: base64::engine::general_purpose::STANDARD.encode(bytes),
            media_type: None,
        })
    }

    pub async fn write_file(
        &self,
        ctx: &SecurityContext,
        request: SessionFileWriteRequest,
    ) -> Result<SessionFileWriteResult, SessionDomainError> {
        let runtime_id = request.runtime_id.clone();
        let result = self.write_file_impl(ctx, request).await;
        audit_log(ctx, "write_file", Some(&runtime_id), &result);
        result
    }
    async fn write_file_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionFileWriteRequest,
    ) -> Result<SessionFileWriteResult, SessionDomainError> {
        let (backend, _guard) = self
            .operation_backend(
                ctx,
                &request.runtime_id,
                &request.lease,
                crate::SandboxCapability::FileWrite,
            )
            .await?;
        let content = base64::engine::general_purpose::STANDARD
            .decode(request.content_base64)
            .map_err(|_| SessionDomainError::InvalidRequest {
                message: "content_base64 is not valid base64".into(),
            })?;
        let bytes_written = content.len() as u64;
        let path = backend
            .paths()
            .resolve_path(ResolvePathRequest {
                raw_path: request.path,
                base: ResolveBase::WorkspaceRoot,
            })
            .await
            .map_err(map_operation_error)?;
        if request.create_parents {
            if let Some((parent, _)) = path.0.rsplit_once('/') {
                if !parent.is_empty() {
                    backend
                        .files()
                        .create_dir_all(&platform_contracts_operation::BackendPath(parent.into()))
                        .await
                        .map_err(map_operation_error)?;
                }
            }
        }
        backend
            .files()
            .write_bytes(WriteBytesRequest {
                path: path.clone(),
                content,
                mode: WriteMode::Overwrite,
            })
            .await
            .map_err(map_operation_error)?;
        Ok(SessionFileWriteResult {
            path: path.0,
            bytes_written,
        })
    }

    /// Read-only, most-recent conversational turns owned by `runtime_id`
    /// (user/assistant text, oldest first). This bypasses core's own record
    /// store on purpose: core keeps no transcript, so the host must ask the
    /// runtime adapter, which owns the full conversation history. Session existence
    /// and adapter attachment are validated here.
    pub async fn conversation_context(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        limit: usize,
    ) -> Result<Vec<platform_contracts_agent::RecentTurnText>, SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        self.ensure_runtime_attached(ctx, &record, self.startup_deadline())
            .await?;
        let registration = self.registration_for_record(&record)?;
        let runtime = Arc::clone(&registration.runtime);
        runtime
            .recent_turn_texts(&record.runtime_id, limit)
            .await
            .map_err(map_runtime_error)
    }

    /// Return the lifetime of the session currently bound to this runtime ID.
    pub async fn hosted_run_generation(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
    ) -> Result<u64, SessionDomainError> {
        Ok(self.require_session(ctx, runtime_id).await?.created_at_ms)
    }

    /// Hosted runs require a live, explicitly identified writer. The ordinary
    /// session operation check also runs immediately before each mutation.
    pub async fn authorize_hosted_run(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        generation: u64,
        lease: &SessionLeaseClaim,
    ) -> Result<(), SessionDomainError> {
        let record = self.require_session(ctx, runtime_id).await?;
        if record.created_at_ms != generation
            || matches!(record.status, SessionStatus::Closed | SessionStatus::Failed)
        {
            return Err(SessionDomainError::NotFound {
                runtime_id: runtime_id.into(),
            });
        }
        let required = || SessionDomainError::LeaseRequired {
            runtime_id: runtime_id.into(),
        };
        let client = lease
            .client_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(required)?;
        let table = self.lease_table.as_ref().ok_or_else(required)?;
        self.check_lease_holder(runtime_id, lease).await?;
        if !table
            .snapshot()
            .await
            .iter()
            .any(|(id, holder, heartbeat)| {
                id == runtime_id
                    && holder == client
                    && *heartbeat != 0
                    && self.clock.now_ms().saturating_sub(*heartbeat) <= table.stale_threshold_ms()
            })
        {
            return Err(required());
        }
        Ok(())
    }

    /// Recover the same private filesystem checkpoint after a daemon restart.
    /// A pending provider operation is left for the existing snapshot reconciler.
    pub async fn checkpoint_hosted_run(
        &self,
        ctx: &SecurityContext,
        request: SessionCheckpointRequest,
        generation: u64,
        checkpoint_id: &str,
    ) -> Result<SessionCheckpointResult, SessionDomainError> {
        self.checkpoint_with_memory(ctx, request, false, Some((generation, checkpoint_id)))
            .await
    }

    pub async fn checkpoint(
        &self,
        ctx: &SecurityContext,
        request: SessionCheckpointRequest,
    ) -> Result<SessionCheckpointResult, SessionDomainError> {
        self.checkpoint_with_memory(ctx, request, true, None).await
    }

    /// Full joint checkpoint with a cold-boot filesystem image. Agent state is
    /// still exported; sandbox processes and memory are deliberately excluded.
    pub async fn checkpoint_filesystem(
        &self,
        ctx: &SecurityContext,
        request: SessionCheckpointRequest,
    ) -> Result<SessionCheckpointResult, SessionDomainError> {
        self.checkpoint_with_memory(ctx, request, false, None).await
    }

    /// Pin a recorded filesystem checkpoint for a trusted run entry. The
    /// durable reference serializes with checkpoint deletion across processes.
    pub async fn pin_run_checkpoint(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
        lease: &SessionLeaseClaim,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<crate::PinnedRunCheckpoint, SessionDomainError> {
        if start_key.trim().is_empty() {
            return Err(SessionDomainError::InvalidRequest {
                message: "run start key is required".into(),
            });
        }
        let _transaction = self.snapshot_transactions.read().await;
        let session = self.require_session(ctx, runtime_id).await?;
        self.check_lease_holder(runtime_id, lease).await?;
        let _operation = self.claim_operation(runtime_id)?;
        let checkpoint = self
            .records
            .get_checkpoint(checkpoint_id)
            .await?
            .filter(|checkpoint| {
                checkpoint.source_runtime_id == runtime_id
                    && checkpoint.owner_ref == ctx.owner_ref()
                    && checkpoint.created_at_ms >= session.created_at_ms
                    && !matches!(
                        session.status,
                        SessionStatus::Closed | SessionStatus::Failed
                    )
            })
            .ok_or_else(|| SessionDomainError::NotFound {
                runtime_id: checkpoint_id.into(),
            })?;
        self.verify_runtime_binding(&checkpoint.isolation.metadata, &checkpoint.runtime_state)?;
        let registration = self.registration_for_record(&session)?;
        let (provider_id, manager) = provider_for_isolation(registration, &session.isolation)?;
        let source: crate::E2bCheckpointSource = serde_json::from_value(
            checkpoint.isolation.metadata[crate::run_checkpoint::SOURCE_METADATA].clone(),
        )
        .map_err(|_| SessionDomainError::InvalidRequest {
            message: "checkpoint has no verified E2B filesystem source".into(),
        })?;
        let current = manager
            .recorded_instance(runtime_id)
            .await
            .map_err(map_provider_error)?;
        if provider_id != "e2b"
            || current.is_none_or(|instance| {
                instance.instance_id.0 != source.instance_id
                    || instance.metadata["owner_ref"].as_str()
                        != Some(checkpoint.owner_ref.as_str())
            })
        {
            return Err(SessionDomainError::Conflict {
                message: "checkpoint belongs to a different session generation".into(),
            });
        }
        let mut workspace = checkpoint.workspace;
        workspace.metadata = serde_json::Value::Null;
        let manifest = execution::SnapshotManifest::new(
            platform_contracts_sandbox::BackendId(provider_id),
            platform_contracts_sandbox::ProviderSnapshotId(checkpoint.provider_snapshot_id),
            workspace,
            checkpoint.runtime_state,
        )
        .map_err(map_runtime_error)?;
        let Some(attempt_id) = self
            .records
            .pin_checkpoint(runtime_id, checkpoint_id, start_key)
            .await?
        else {
            return Err(SessionDomainError::Conflict {
                message: "checkpoint is being deleted or start key is already pinned".into(),
            });
        };
        Ok(crate::PinnedRunCheckpoint {
            attempt_id,
            source,
            manifest,
        })
    }

    /// Roll back only the attempt that was rejected before admission.
    pub async fn rollback_run_checkpoint(
        &self,
        attempt_id: &str,
    ) -> Result<(), SessionDomainError> {
        self.records.rollback_checkpoint_pin(attempt_id).await
    }

    /// The trusted entry releases this pin once the independent worker owns
    /// its root or its cleanup has been positively confirmed.
    pub async fn release_run_checkpoint(
        &self,
        runtime_id: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<(), SessionDomainError> {
        self.records
            .release_checkpoint_pin(runtime_id, checkpoint_id, start_key)
            .await
    }

    async fn checkpoint_with_memory(
        &self,
        ctx: &SecurityContext,
        request: SessionCheckpointRequest,
        include_memory: bool,
        hosted: Option<(u64, &str)>,
    ) -> Result<SessionCheckpointResult, SessionDomainError> {
        let _transaction = self.snapshot_transactions.write().await;
        let mut record = self.require_session(ctx, &request.runtime_id).await?;
        self.check_lease_holder(&request.runtime_id, &request.lease)
            .await?;
        let _guard = self.claim_operation(&request.runtime_id)?;
        if let Some((generation, _)) = hosted {
            self.authorize_hosted_run(ctx, &request.runtime_id, generation, &request.lease)
                .await?;
        }
        if !record
            .capabilities
            .runtime
            .contains(&RuntimeCapability::StateExport)
        {
            return Err(SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Runtime,
                capability: "state_export".into(),
            });
        }
        self.ensure_runtime_attached(ctx, &record, self.startup_deadline())
            .await?;
        self.refresh_docker_snapshot_capabilities(&mut record)
            .await?;
        if matches!(
            request.requested_scope,
            Some(session_contract::SessionCheckpointScope::WorkspaceOnly)
        ) {
            return Err(SessionDomainError::InvalidRequest {
                message: "only full checkpoint scope is supported".into(),
            });
        }
        let registration = self.registration_for_record(&record)?;
        let runtime = Arc::clone(&registration.runtime);
        if !record
            .capabilities
            .runtime
            .contains(&RuntimeCapability::Checkpoint)
            || !record
                .capabilities
                .sandbox
                .contains(&crate::SandboxCapability::Snapshot)
        {
            return Err(SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Runtime,
                capability: "checkpoint".into(),
            });
        }
        let (provider_id, manager) = provider_for_isolation(registration, &record.isolation)?;
        let checkpoint_id = hosted
            .map(|(_, id)| id.to_owned())
            .unwrap_or_else(|| format!("checkpoint-{}", self.runtime_ids.next_runtime_id()));
        let _intent_guard =
            self.claim_intent(&checkpoint_id)
                .ok_or_else(|| SessionDomainError::Conflict {
                    message: "checkpoint is being reconciled".into(),
                })?;
        if let Some((generation, _)) = hosted {
            if let Some(prior) = self.records.get_checkpoint(&checkpoint_id).await? {
                self.verify_runtime_binding(&prior.isolation.metadata, &prior.runtime_state)?;
                if prior.source_runtime_id != request.runtime_id
                    || prior.owner_ref != ctx.owner_ref()
                    || prior.created_at_ms < generation
                {
                    return Err(SessionDomainError::Conflict {
                        message: "checkpoint belongs to a different session generation".into(),
                    });
                }
                return Ok(SessionCheckpointResult {
                    checkpoint_id,
                    runtime_id: request.runtime_id,
                    checkpoint_scope: session_contract::SessionCheckpointScope::Full,
                    created_at_ms: prior.created_at_ms,
                });
            }
            if self
                .records
                .operation_intent(&checkpoint_id)
                .await?
                .is_some()
            {
                return Err(SessionDomainError::Conflict {
                    message: "checkpoint capture is being reconciled".into(),
                });
            }
        }
        let mut intent = self.start_or_resume_intent(&checkpoint_id, serde_json::json!({
            "kind":"checkpoint","created_at_ms":self.clock.now_ms(),"runtime_kind":record.runtime.runtime_kind,
            "provider":provider_id,"source":request.runtime_id,"checkpoint":checkpoint_id,
            "owner":ctx.owner_ref(),"binding":record.isolation.metadata["binding"],
        })).await?;
        let snapshot_request_id = Self::provider_request_id(&checkpoint_id, &intent);
        intent["snapshot_request_id"] = serde_json::json!(snapshot_request_id);
        self.records
            .save_operation_intent(&checkpoint_id, intent.clone())
            .await?;
        let captured = execution::capture_quiescent_checkpoint(
            runtime.as_ref(),
            &manager,
            &platform_contracts_sandbox::BackendId(provider_id.clone()),
            &request.runtime_id,
            &snapshot_request_id,
            include_memory,
            async |runtime_state| {
                intent["history"] = serde_json::to_value(&runtime_state).map_err(|e| {
                    SessionDomainError::Internal {
                        message: e.to_string(),
                        source: None,
                    }
                })?;
                self.records
                    .save_operation_intent(&checkpoint_id, intent.clone())
                    .await?;
                Ok(runtime_state)
            },
        )
        .await;
        let (runtime_state, provider_snapshot) = match captured {
            Ok(captured) => captured,
            Err(QuiescentCheckpointError::Control(error)) => {
                self.records
                    .finish_operation_intent(&checkpoint_id, &intent)
                    .await?;
                return Err(match error {
                    OperationError::Unsupported { .. } => map_operation_error(error),
                    _ => SessionDomainError::Conflict {
                        message: error.to_string(),
                    },
                });
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::Export(error))) => {
                self.records
                    .finish_operation_intent(&checkpoint_id, &intent)
                    .await?;
                return Err(map_runtime_error(error));
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::RecordExport(error))) => {
                return Err(error)
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::Snapshot {
                error,
                state,
            })) => {
                if let platform_contracts_sandbox::ProviderControlError::ProviderFailure {
                    details,
                    ..
                } = &error
                {
                    if let Some(snapshot_id) = details["snapshot_id"].as_str() {
                        intent["snapshot"] = serde_json::json!(snapshot_id);
                        self.records
                            .save_operation_intent(&checkpoint_id, intent.clone())
                            .await?;
                    }
                }
                if creation_rejected(&error) {
                    // Retire the runtime archive even when the platform rejected creation.
                    intent["resolved_snapshots"] = serde_json::json!([]);
                    self.records
                        .save_operation_intent(&checkpoint_id, intent.clone())
                        .await?;
                    runtime
                        .delete_checkpoint_state(&state)
                        .await
                        .map_err(map_runtime_error)?;
                    self.records
                        .finish_operation_intent(&checkpoint_id, &intent)
                        .await?;
                }
                return Err(map_provider_error(error));
            }
        };
        intent["snapshot"] = serde_json::json!(provider_snapshot.snapshot_id.0);
        self.records
            .save_operation_intent(&checkpoint_id, intent.clone())
            .await?;
        let _publication = self.snapshot_publication.lock().await;
        if self
            .records
            .get(&request.runtime_id)
            .await?
            .is_none_or(|r| matches!(r.status, SessionStatus::Closed | SessionStatus::Failed))
        {
            return Err(SessionDomainError::Conflict {
                message: "session closed during checkpoint".into(),
            });
        }

        if manager
            .inspect_instance(&request.runtime_id)
            .await
            .map_err(map_provider_error)?
            .state
            != platform_contracts_sandbox::ProviderLifecycleState::Active
        {
            return Err(SessionDomainError::Unavailable {
                message: "source is no longer active".into(),
            });
        }
        if let Some(metadata) = record.isolation.metadata.as_object_mut() {
            metadata.remove(crate::run_checkpoint::SOURCE_METADATA);
        }
        if !include_memory && provider_id == "e2b" {
            // The session options are server-owned after normalization, but
            // the provider ledger establishes the actual instance and policy.
            if let Some(source) = manager
                .recorded_instance(&request.runtime_id)
                .await
                .ok()
                .flatten()
                .and_then(|instance| {
                    crate::E2bCheckpointSource::recorded(
                        &instance,
                        &provider_snapshot,
                        &ctx.owner_ref(),
                        uses_inline_e2b_key(&record.isolation.metadata)
                            || missing_e2b_restore_option(
                                &record.isolation.metadata,
                                &serde_json::Value::Null,
                            )
                            .is_some(),
                    )
                })
            {
                record.isolation.metadata[crate::run_checkpoint::SOURCE_METADATA] =
                    serde_json::json!(source);
            }
        }
        let created_at_ms = self.clock.now_ms();
        if let Err(error) = self
            .records
            .save_checkpoint(crate::CheckpointRecord {
                checkpoint_id: checkpoint_id.clone(),
                source_runtime_id: request.runtime_id.clone(),
                provider_snapshot_id: provider_snapshot.snapshot_id.0.clone(),
                runtime_state: runtime_state.clone(),
                workspace: record.workspace,
                isolation: record.isolation,
                capabilities: record.capabilities,
                owner_ref: ctx.owner_ref(),
                tenant_id: record.tenant_id,
                created_by: Some(ctx.principal.clone()),
                created_at_ms,
            })
            .await
        {
            let _ = runtime.delete_checkpoint_state(&runtime_state).await;
            let _ = manager
                .delete_snapshot(
                    platform_contracts_sandbox::BackendId(provider_id),
                    provider_snapshot.snapshot_id,
                )
                .await;
            return Err(error);
        }
        self.records
            .finish_operation_intent(&checkpoint_id, &intent)
            .await?;
        Ok(SessionCheckpointResult {
            checkpoint_id,
            runtime_id: request.runtime_id,
            checkpoint_scope: session_contract::SessionCheckpointScope::Full,
            created_at_ms,
        })
    }

    pub async fn load_checkpoint(
        &self,
        ctx: &SecurityContext,
        request: SessionLoadRequest,
    ) -> Result<SessionOpenResponse, SessionDomainError> {
        self.load_checkpoint_with_fresh_runtime(ctx, request, None)
            .await
    }

    /// Restore a workspace, optionally starting a fresh Agent with its bootstrap
    /// configuration instead of importing the checkpoint's opaque conversation.
    pub async fn load_checkpoint_with_fresh_runtime(
        &self,
        ctx: &SecurityContext,
        request: SessionLoadRequest,
        fresh_runtime: Option<session_contract::SessionExtensions>,
    ) -> Result<SessionOpenResponse, SessionDomainError> {
        let deadline = self.startup_deadline();
        let _transaction = self.snapshot_transactions.read().await;
        let runtime_id = request
            .runtime_id
            .unwrap_or_else(|| self.runtime_ids.next_runtime_id());
        Self::validate_runtime_id(&runtime_id)?;
        let _deployment = request.deployment.clone();
        let mut checkpoint = self
            .records
            .get_checkpoint(&request.checkpoint_id)
            .await?
            .ok_or_else(|| SessionDomainError::NotFound {
                runtime_id: request.checkpoint_id.clone(),
            })?;
        if let Some(metadata) = checkpoint.isolation.metadata.as_object_mut() {
            metadata.remove(crate::run_checkpoint::SOURCE_METADATA);
        }
        let registration = self.registration(&checkpoint.runtime_state.runtime_kind)?;
        let runtime = Arc::clone(&registration.runtime);
        let (binding, model) =
            self.restore_model(&checkpoint.isolation.metadata, &checkpoint.runtime_state)?;
        let _target = self.claim_operation(&runtime_id)?;
        if self.records.get(&runtime_id).await?.is_some() {
            return Err(SessionDomainError::Conflict {
                message: "restore target already exists".into(),
            });
        }
        if request.llm.as_ref().is_some_and(|selection| {
            binding.model_profile.as_deref() != Some(selection.profile.as_str())
        }) {
            return Err(binding_conflict());
        }
        let (provider_id, manager) = provider_for_isolation(registration, &checkpoint.isolation)?;
        let request_options = &request.deployment.options["provider_options"];
        if provider_id == "e2b"
            && uses_inline_e2b_key(&checkpoint.isolation.metadata)
            && !has_credential(request_options, "api_key")
            && !has_credential(request_options, "api_key_env")
        {
            return Err(SessionDomainError::InvalidRequest {
                message: "loading this E2B checkpoint requires api_key or api_key_env".into(),
            });
        }
        if provider_id == "e2b" {
            if let Some(option) =
                missing_e2b_restore_option(&checkpoint.isolation.metadata, request_options)
            {
                return Err(SessionDomainError::InvalidRequest {
                    message: format!(
                        "loading this E2B checkpoint requires provider option {option}"
                    ),
                });
            }
        }
        let mut options = retained_options(&checkpoint.isolation.metadata["provider_options"]);
        if let Some(request_options) = request_options.as_object() {
            options
                .as_object_mut()
                .expect("retained provider options are an object")
                .extend(request_options.clone());
            record_options(&mut checkpoint.isolation.metadata, &options);
        } else {
            retain_in_metadata(&mut checkpoint.isolation.metadata);
        }
        let mut isolation_options = provider_options(&checkpoint.workspace, options, &provider_id);
        self.bind_provider_options(
            &mut isolation_options,
            &checkpoint.isolation.metadata["binding"],
        )?;
        let intent_id = format!("load:{runtime_id}");
        let _intent_guard =
            self.claim_intent(&intent_id)
                .ok_or_else(|| SessionDomainError::Conflict {
                    message: "restore is being reconciled".into(),
                })?;
        let mut intent = self
            .start_or_resume_intent(
                &intent_id,
                serde_json::json!({
                    "kind":"load","created_at_ms":self.clock.now_ms(),"provider":provider_id,
                    "runtime_kind":checkpoint.runtime_state.runtime_kind,"target":runtime_id,
                    "source_checkpoint":request.checkpoint_id,"source_snapshot":checkpoint.provider_snapshot_id,
            "owner":ctx.owner_ref(),
                    "binding":checkpoint.isolation.metadata["binding"],
                }),
            )
            .await?;
        isolation_options[platform_sandbox::quota::PROVIDER_OPERATION_REQUEST] =
            serde_json::json!(Self::provider_request_id(&intent_id, &intent));
        let mut target = execution::StartupTarget::new(
            platform_contracts_sandbox::BackendId(provider_id),
            isolation_options,
            AdmissionPurpose::Restore,
            agent_network_policy(&checkpoint.isolation),
            deadline,
        )
        .with_overall_deadline();
        target.source = Some(platform_contracts_sandbox::ProviderSnapshotId(
            checkpoint.provider_snapshot_id.clone(),
        ));
        target.snapshot = checkpoint
            .capabilities
            .sandbox
            .contains(&crate::SandboxCapability::Snapshot);
        set_requested_capabilities(&mut target, &request.requested_capabilities.runtime);
        let restored = execution::start_instance(
            runtime.as_ref(),
            &manager,
            ctx.owner_ref(),
            RuntimeStartRequest {
                runtime_id: runtime_id.clone(),
                conversation_id: request
                    .conversation_id
                    .clone()
                    .unwrap_or_else(|| checkpoint.source_runtime_id.clone()),
                sender_id: request
                    .sender_id
                    .clone()
                    .unwrap_or_else(|| ctx.principal.clone()),
                workspace: if fresh_runtime.is_some() {
                    let mut workspace = checkpoint.workspace.clone();
                    // The restored filesystem is already materialized.
                    workspace.metadata = serde_json::Value::Null;
                    workspace
                } else {
                    checkpoint.workspace.clone()
                },
                state: fresh_runtime
                    .is_none()
                    .then(|| checkpoint.runtime_state.clone()),
                model,
                binding,
                ext: fresh_runtime.unwrap_or_default(),
            },
            target,
            async || self.mark_provider_dispatched(&intent_id, &mut intent).await,
        )
        .await?;
        let (acquired, effective) = match restored {
            Ok(result) => result,
            Err(execution::RestoreInstanceError::Provider(error)) => {
                if creation_rejected(&error) {
                    self.records
                        .finish_operation_intent(&intent_id, &intent)
                        .await?;
                }
                return Err(map_provider_error(error));
            }
            Err(execution::RestoreInstanceError::Preflight(error)) => {
                self.records
                    .finish_operation_intent(&intent_id, &intent)
                    .await?;
                return Err(map_runtime_error(error));
            }
            Err(execution::RestoreInstanceError::Runtime { error, released }) => {
                if released {
                    self.records
                        .finish_operation_intent(&intent_id, &intent)
                        .await?;
                } else {
                    self.mark_restore_runtime_absent(&intent_id, &mut intent)
                        .await;
                }
                return Err(map_runtime_error(error));
            }
        };
        let (durable_state, runtime_llm) =
            match export_runtime_snapshot(runtime.as_ref(), &runtime_id).await {
                Ok(state) => state,
                Err(error) => {
                    self.record_failed_restore(
                        runtime.as_ref(),
                        &runtime_id,
                        &intent_id,
                        &mut intent,
                    )
                    .await;
                    let _ = manager.stop_acquired(&acquired).await;
                    return Err(error);
                }
            };
        let now = self.clock.now_ms();
        let record = SessionRecord {
            runtime_id: runtime_id.clone(),
            conversation_id: request
                .conversation_id
                .unwrap_or_else(|| checkpoint.source_runtime_id.clone()),
            sender_id: request.sender_id.unwrap_or_else(|| ctx.principal.clone()),
            status: SessionStatus::Idle,
            created_at_ms: now,
            updated_at_ms: now,
            workspace: checkpoint.workspace,
            isolation: checkpoint.isolation,
            capabilities: effective_session_capabilities(checkpoint.capabilities, effective),
            runtime: durable_state,
            llm: runtime_llm,
            lease: None,
            lineage: Some(CheckpointLineage {
                parent_runtime_id: None,
                source_checkpoint_id: Some(request.checkpoint_id),
            }),
            last_error: None,
            tenant_id: None,
            created_by: ctx.principal.clone(),
        };
        if let Err(error) = self.records.save(record.clone()).await {
            self.record_failed_restore(runtime.as_ref(), &runtime_id, &intent_id, &mut intent)
                .await;
            let _ = manager.stop_acquired(&acquired).await;
            return Err(error);
        }
        self.records
            .finish_operation_intent(&intent_id, &intent)
            .await?;
        Ok(project_session(&record))
    }

    async fn record_failed_restore(
        &self,
        runtime: &dyn AgentRuntime,
        runtime_id: &str,
        intent_id: &str,
        intent: &mut serde_json::Value,
    ) {
        let stopped = runtime.stop(runtime_id).await.is_ok()
            || matches!(runtime.check_alive(runtime_id).await, Ok(false));
        if stopped {
            self.mark_restore_runtime_absent(intent_id, intent).await;
        }
    }

    async fn mark_restore_runtime_absent(&self, intent_id: &str, intent: &mut serde_json::Value) {
        intent["runtime_failure_confirmed"] = serde_json::json!(true);
        let _ = self
            .records
            .save_operation_intent(intent_id, intent.clone())
            .await;
    }

    pub async fn delete_checkpoint(
        &self,
        ctx: &SecurityContext,
        request: SessionCheckpointDeleteRequest,
    ) -> Result<SessionCheckpointDeleteResult, SessionDomainError> {
        let checkpoint_id = request.checkpoint_id.clone();
        let result = self.delete_checkpoint_impl(ctx, request).await;
        audit_log(ctx, "checkpoint_delete", Some(&checkpoint_id), &result);
        result
    }

    /// Lists persisted checkpoints.
    pub async fn list_checkpoints(
        &self,
        ctx: &SecurityContext,
        limit: usize,
        offset: usize,
    ) -> Result<SessionCheckpointListResponse, SessionDomainError> {
        let result = self.list_checkpoints_impl(ctx, limit, offset).await;
        audit_log(ctx, "list_checkpoints", None, &result);
        result
    }

    async fn list_checkpoints_impl(
        &self,
        _ctx: &SecurityContext,
        limit: usize,
        offset: usize,
    ) -> Result<SessionCheckpointListResponse, SessionDomainError> {
        let page = self.records.list_checkpoints(None, limit, offset).await?;
        let returned = page.checkpoints.len();
        let has_more = (offset as u64).saturating_add(returned as u64) < page.total;
        Ok(SessionCheckpointListResponse {
            checkpoints: page
                .checkpoints
                .into_iter()
                .map(|entry| SessionCheckpointSummary {
                    checkpoint_id: entry.checkpoint_id,
                    source_runtime_id: entry.source_runtime_id,
                    tenant_id: entry.tenant_id,
                    created_by: entry.created_by,
                    created_at_ms: entry.created_at_ms,
                })
                .collect(),
            total: page.total,
            has_more,
            next_offset: has_more.then_some(offset.saturating_add(returned)),
        })
    }

    async fn delete_checkpoint_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionCheckpointDeleteRequest,
    ) -> Result<SessionCheckpointDeleteResult, SessionDomainError> {
        let _transaction = self.snapshot_transactions.write().await;
        let checkpoint = self
            .records
            .get_checkpoint(&request.checkpoint_id)
            .await?
            .ok_or_else(|| SessionDomainError::NotFound {
                runtime_id: request.checkpoint_id.clone(),
            })?;
        self.verify_runtime_binding(&checkpoint.isolation.metadata, &checkpoint.runtime_state)?;
        // External resources first, metadata last. If provider/archive
        // cleanup fails, keeping the SQLite row makes the operation
        // discoverable and retryable rather than silently orphaning it.
        let registration = self.registration(&checkpoint.runtime_state.runtime_kind)?;
        let (provider_id, manager) = provider_for_isolation(registration, &checkpoint.isolation)?;
        let intent_id = format!("delete:{}", request.checkpoint_id);
        let _intent_guard =
            self.claim_intent(&intent_id)
                .ok_or_else(|| SessionDomainError::Conflict {
                    message: "deletion is being reconciled".into(),
                })?;
        let intent = self.start_or_resume_intent(&intent_id, serde_json::json!({
            "kind":"delete","provider":provider_id,"runtime_kind":checkpoint.runtime_state.runtime_kind,
            "checkpoint":request.checkpoint_id,"snapshot":checkpoint.provider_snapshot_id,
            "history":checkpoint.runtime_state,"binding":checkpoint.isolation.metadata["binding"],
            "owner":ctx.owner_ref(),
        })).await?;
        manager
            .delete_snapshot(
                platform_contracts_sandbox::BackendId(provider_id),
                platform_contracts_sandbox::ProviderSnapshotId(
                    checkpoint.provider_snapshot_id.clone(),
                ),
            )
            .await
            .map_err(map_provider_error)?;
        registration
            .runtime
            .delete_checkpoint_state(&checkpoint.runtime_state)
            .await
            .map_err(map_runtime_error)?;
        self.records
            .delete_checkpoint(&request.checkpoint_id)
            .await?;
        self.records
            .finish_operation_intent(&intent_id, &intent)
            .await?;
        Ok(SessionCheckpointDeleteResult {
            checkpoint_id: request.checkpoint_id,
            deleted: true,
        })
    }

    async fn fork_impl(
        &self,
        ctx: &SecurityContext,
        request: SessionForkRequest,
    ) -> Result<SessionOpenResponse, SessionDomainError> {
        let deadline = self.startup_deadline();
        let runtime_id = request
            .runtime_id
            .clone()
            .unwrap_or_else(|| self.runtime_ids.next_runtime_id());
        Self::validate_runtime_id(&runtime_id)?;
        let _transaction = self.snapshot_transactions.write().await;
        let mut parent = self
            .require_session(ctx, &request.parent_runtime_id)
            .await?;
        self.check_lease_holder(&request.parent_runtime_id, &request.lease)
            .await?;
        let _guard = self.claim_operation(&request.parent_runtime_id)?;
        if !parent
            .capabilities
            .runtime
            .contains(&RuntimeCapability::StateExport)
        {
            return Err(SessionDomainError::UnsupportedCapability {
                family: crate::CapabilityFamily::Runtime,
                capability: "state_export".into(),
            });
        }
        let (binding, model) = self.restore_model(&parent.isolation.metadata, &parent.runtime)?;
        let registration = self.registration_for_record(&parent)?;
        execution::verify_restore_request(
            registration.runtime.as_ref(),
            &parent.runtime_id,
            Some(&parent.runtime),
            &binding,
        )
        .await
        .map_err(map_runtime_error)?;
        let _target = self.claim_operation(&runtime_id)?;
        if self.records.get(&runtime_id).await?.is_some() {
            return Err(SessionDomainError::Conflict {
                message: "fork target already exists".into(),
            });
        }
        let conversation_id = request
            .conversation_id
            .clone()
            .unwrap_or_else(|| parent.conversation_id.clone());
        let sender_id = request
            .sender_id
            .clone()
            .unwrap_or_else(|| parent.sender_id.clone());
        let now = self.clock.now_ms();

        let (provider_id, manager) = provider_for_isolation(registration, &parent.isolation)?;
        if provider_id == "e2b" && uses_inline_e2b_key(&parent.isolation.metadata) {
            return Err(SessionDomainError::InvalidRequest {
                message: "fork requires an E2B environment credential; create a checkpoint and supply credentials when loading it".into(),
            });
        }
        if provider_id == "e2b" {
            if let Some(option) =
                missing_e2b_restore_option(&parent.isolation.metadata, &serde_json::Value::Null)
            {
                return Err(SessionDomainError::InvalidRequest {
                    message: format!("create a checkpoint and supply E2B provider option {option} when loading it"),
                });
            }
        }
        retain_in_metadata(&mut parent.isolation.metadata);
        let intent_id = format!("fork:{runtime_id}");
        let _intent_guard =
            self.claim_intent(&intent_id)
                .ok_or_else(|| SessionDomainError::Conflict {
                    message: "fork is being reconciled".into(),
                })?;
        let mut intent = self.start_or_resume_intent(&intent_id, serde_json::json!({
            "kind":"fork","created_at_ms":self.clock.now_ms(),"provider":provider_id,
            "runtime_kind":parent.runtime.runtime_kind,"target":runtime_id,"source":request.parent_runtime_id,
            "source_generation":parent.created_at_ms,"owner":ctx.owner_ref(),
            "binding":parent.isolation.metadata["binding"],
        })).await?;
        let prepared = async {
            self.ensure_runtime_attached(ctx, &parent, deadline).await?;
            self.refresh_docker_snapshot_capabilities(&mut parent)
                .await?;
            let runtime = Arc::clone(&registration.runtime);
            if !parent
                .capabilities
                .runtime
                .contains(&RuntimeCapability::Fork)
                || !parent
                    .capabilities
                    .sandbox
                    .contains(&crate::SandboxCapability::Snapshot)
            {
                return Err(SessionDomainError::UnsupportedCapability {
                    family: crate::CapabilityFamily::Runtime,
                    capability: "fork".into(),
                });
            }

            Ok(runtime)
        }
        .await;
        let runtime = match prepared {
            Ok(runtime) => runtime,
            Err(error) => {
                self.records
                    .finish_operation_intent(&intent_id, &intent)
                    .await?;
                return Err(error);
            }
        };
        let snapshot_request_id = Self::provider_request_id(&intent_id, &intent);
        intent["snapshot_request_id"] = serde_json::json!(snapshot_request_id);
        self.records
            .save_operation_intent(&intent_id, intent.clone())
            .await?;
        let checkpoint = execution::capture_quiescent_checkpoint(
            runtime.as_ref(),
            &manager,
            &platform_contracts_sandbox::BackendId(provider_id.clone()),
            &request.parent_runtime_id,
            &snapshot_request_id,
            true,
            async |state| {
                intent["history"] =
                    serde_json::to_value(&state).map_err(|e| SessionDomainError::Internal {
                        message: e.to_string(),
                        source: None,
                    })?;
                self.records
                    .save_operation_intent(&intent_id, intent.clone())
                    .await?;
                Ok(state)
            },
        )
        .await;
        let (exported, snapshot) = match checkpoint {
            Ok(checkpoint) => checkpoint,
            Err(QuiescentCheckpointError::Control(error)) => {
                self.records
                    .finish_operation_intent(&intent_id, &intent)
                    .await?;
                return Err(match error {
                    OperationError::Unsupported { .. } => map_operation_error(error),
                    _ => SessionDomainError::Conflict {
                        message: error.to_string(),
                    },
                });
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::Export(error))) => {
                return Err(map_runtime_error(error))
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::RecordExport(error))) => {
                return Err(error)
            }
            Err(QuiescentCheckpointError::Capture(CaptureCheckpointError::Snapshot {
                error,
                state,
            })) => {
                if let platform_contracts_sandbox::ProviderControlError::ProviderFailure {
                    details,
                    ..
                } = &error
                {
                    if let Some(snapshot_id) = details["snapshot_id"].as_str() {
                        intent["snapshot"] = serde_json::json!(snapshot_id);
                        self.records
                            .save_operation_intent(&intent_id, intent.clone())
                            .await?;
                    }
                }
                let _ = runtime.delete_checkpoint_state(&state).await;
                return Err(map_provider_error(error));
            }
        };
        intent["snapshot"] = serde_json::json!(snapshot.snapshot_id.0);
        let mut options = provider_options(
            &parent.workspace,
            retained_options(&parent.isolation.metadata["provider_options"]),
            &provider_id,
        );
        self.bind_provider_options(&mut options, &parent.isolation.metadata["binding"])?;
        let load_request_id = Self::provider_request_id(&format!("load:{runtime_id}"), &intent);
        options[platform_sandbox::quota::PROVIDER_OPERATION_REQUEST] =
            serde_json::json!(load_request_id);
        let mut target = execution::StartupTarget::new(
            platform_contracts_sandbox::BackendId(provider_id.clone()),
            options,
            AdmissionPurpose::Restore,
            agent_network_policy(&parent.isolation),
            deadline,
        )
        .with_overall_deadline();
        target.source = Some(platform_contracts_sandbox::ProviderSnapshotId(
            snapshot.snapshot_id.0.clone(),
        ));
        target.snapshot = parent
            .capabilities
            .sandbox
            .contains(&crate::SandboxCapability::Snapshot);
        set_requested_capabilities(&mut target, &request.requested_capabilities.runtime);
        let restored = execution::start_instance(
            runtime.as_ref(),
            &manager,
            ctx.owner_ref(),
            RuntimeStartRequest {
                runtime_id: runtime_id.clone(),
                conversation_id: conversation_id.clone(),
                sender_id: sender_id.clone(),
                workspace: parent.workspace.clone(),
                state: Some(exported.clone()),
                model,
                binding,
                ext: Default::default(),
            },
            target,
            async || self.mark_provider_dispatched(&intent_id, &mut intent).await,
        )
        .await;
        let snapshot_cleanup = manager
            .delete_snapshot(
                platform_contracts_sandbox::BackendId(provider_id),
                snapshot.snapshot_id,
            )
            .await;
        let (acquired, effective) = match restored? {
            Ok(result) => result,
            Err(execution::RestoreInstanceError::Provider(error)) => {
                let _ = runtime.delete_checkpoint_state(&exported).await;
                return Err(map_provider_error(error));
            }
            Err(execution::RestoreInstanceError::Preflight(error)) => {
                let attachment_cleanup = runtime.delete_checkpoint_state(&exported).await;
                if snapshot_cleanup.is_ok() && attachment_cleanup.is_ok() {
                    self.records
                        .finish_operation_intent(&intent_id, &intent)
                        .await?;
                } else {
                    self.records
                        .save_operation_intent(&intent_id, intent)
                        .await?;
                }
                return Err(map_runtime_error(error));
            }
            Err(execution::RestoreInstanceError::Runtime { error, .. }) => {
                let _ = runtime.delete_checkpoint_state(&exported).await;
                return Err(map_runtime_error(error));
            }
        };

        let _ = runtime.delete_checkpoint_state(&exported).await;
        let (durable_state, runtime_llm) =
            match export_runtime_snapshot(runtime.as_ref(), &runtime_id).await {
                Ok(state) => state,
                Err(error) => {
                    let _ = runtime.stop(&runtime_id).await;
                    let _ = manager.stop_acquired(&acquired).await;
                    return Err(error);
                }
            };
        let _publication = self.snapshot_publication.lock().await;
        let source_ready = async {
            if self
                .records
                .get(&request.parent_runtime_id)
                .await?
                .is_none_or(|r| matches!(r.status, SessionStatus::Closed | SessionStatus::Failed))
            {
                return Err(SessionDomainError::Conflict {
                    message: "parent closed during fork".into(),
                });
            }
            if manager
                .inspect_instance(&request.parent_runtime_id)
                .await
                .map_err(map_provider_error)?
                .state
                != platform_contracts_sandbox::ProviderLifecycleState::Active
            {
                return Err(SessionDomainError::Unavailable {
                    message: "fork source is no longer active".into(),
                });
            }
            Ok(())
        }
        .await;
        if let Err(error) = source_ready {
            let _ = runtime.stop(&runtime_id).await;
            let _ = manager.stop_acquired(&acquired).await;
            return Err(error);
        }
        let record = SessionRecord {
            runtime_id: runtime_id.clone(),
            conversation_id,
            sender_id,
            status: SessionStatus::Idle,
            created_at_ms: now,
            updated_at_ms: now,
            workspace: parent.workspace,
            isolation: parent.isolation,
            capabilities: effective_session_capabilities(parent.capabilities, effective),
            runtime: durable_state,
            llm: runtime_llm.or(parent.llm),
            lease: None,
            lineage: Some(CheckpointLineage {
                parent_runtime_id: Some(request.parent_runtime_id),
                source_checkpoint_id: None,
            }),
            last_error: None,
            tenant_id: None,
            created_by: ctx.principal.clone(),
        };
        if let Err(error) = self.records.save(record.clone()).await {
            let _ = runtime.stop(&record.runtime_id).await;
            let _ = manager.stop_acquired(&acquired).await;
            return Err(error);
        }
        Ok(project_session(&record))
    }

    /// Shared `lease_table.is_some()`-gated holder check used by
    /// `submit_turn`/`close`. `Ok(())` unconditionally when lease enforcement
    /// is off. `SessionLeaseTable::check_holder` itself treats a claim with
    /// no `client_id` as an anonymous caller (passes only if the recorded
    /// lease, if any, is absent or stale) rather than rejecting outright —
    /// unlike `heartbeat`, which needs an identity to record against and so
    /// rejects a missing `client_id` explicitly.
    async fn check_lease_holder(
        &self,
        runtime_id: &str,
        lease: &SessionLeaseClaim,
    ) -> Result<(), SessionDomainError> {
        let Some(lease_table) = &self.lease_table else {
            return Ok(());
        };
        lease_table
            .check_holder(runtime_id, lease.client_id.as_deref())
            .await
            .map_err(|failure| lease_check_failure_to_domain_error(runtime_id, failure))
    }

    pub fn validate_runtime_id(runtime_id: &str) -> Result<(), SessionDomainError> {
        if runtime_id.is_empty()
            || runtime_id.len() > 128
            || runtime_id.starts_with('.')
            || !runtime_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(SessionDomainError::InvalidRequest {
                message: "runtime_id must be 1–128 ASCII letters, digits, dots, underscores or hyphens and must not start with a dot".into(),
            });
        }
        Ok(())
    }

    async fn require_session(
        &self,
        _ctx: &SecurityContext,
        runtime_id: &str,
    ) -> Result<SessionRecord, SessionDomainError> {
        Self::validate_runtime_id(runtime_id)?;
        let record =
            self.records
                .get(runtime_id)
                .await?
                .ok_or_else(|| SessionDomainError::NotFound {
                    runtime_id: runtime_id.into(),
                })?;
        if let Some(binding) =
            self.verify_runtime_binding(&record.isolation.metadata, &record.runtime)?
        {
            self.verify_session_provider(&record, &binding).await?;
        }
        Ok(record)
    }

    /// Bridges the "SQLite row exists, adapter has no in-memory instance" gap
    /// a daemon restart leaves behind (`platform/docs/pi_session_restore_plan.md`
    /// §1.2). Every session-lookup path that goes on to touch the runtime
    /// calls this right after `require_session`: a plain `attach` hit is the
    /// normal warm path (zero overhead, the common case); a `NotFound` with
    /// persisted runtime state (`record.runtime.state != Null`) replays
    /// `runtime.start` to lazily rebuild the adapter's in-memory instance,
    /// then retries `attach`. A `NotFound` with no persisted state (the
    /// runtime never captured any — e.g. `export_state` is unsupported, or
    /// this predates Phase 1) is genuinely unrecoverable and propagates
    /// unchanged. A restoration failure is recorded onto the row
    /// (`last_error` + `status: failed`, §1.4) before propagating, so the row
    /// itself explains why the next attempt hits the same wall until an
    /// explicit new `open`. On a successful restoration, a row left at
    /// `running` by the restart (the in-flight turn was orphaned, per §1.3)
    /// falls back to `idle`.
    // Legacy records did not advertise snapshots. Refresh only after the existing
    // attach path has checked the container policy and helper protocol.
    async fn refresh_docker_snapshot_capabilities(
        &self,
        record: &mut SessionRecord,
    ) -> Result<(), SessionDomainError> {
        if provider_id_from_metadata(&record.isolation.metadata) != Some("docker") {
            return Ok(());
        }
        let registration = self.registration_for_record(record)?;
        let (_, manager) = provider_for_isolation(registration, &record.isolation)?;
        let status = manager
            .inspect_instance(&record.runtime_id)
            .await
            .map_err(map_provider_error)?;
        if status
            .capabilities
            .lifecycle
            .contains(&platform_contracts_sandbox::ProviderCapability::Snapshot)
        {
            record
                .capabilities
                .sandbox
                .insert(crate::SandboxCapability::Snapshot);
        } else {
            record
                .capabilities
                .sandbox
                .remove(&crate::SandboxCapability::Snapshot);
        }
        if record
            .capabilities
            .sandbox
            .contains(&crate::SandboxCapability::Snapshot)
            && record
                .capabilities
                .runtime
                .contains(&RuntimeCapability::StateExport)
        {
            record
                .capabilities
                .runtime
                .insert(RuntimeCapability::Checkpoint);
            record.capabilities.runtime.insert(RuntimeCapability::Fork);
        } else {
            record
                .capabilities
                .runtime
                .remove(&RuntimeCapability::Checkpoint);
            record.capabilities.runtime.remove(&RuntimeCapability::Fork);
        }
        self.records.save(record.clone()).await
    }

    async fn ensure_runtime_attached(
        &self,
        ctx: &SecurityContext,
        record: &SessionRecord,
        deadline: Option<Instant>,
    ) -> Result<(), SessionDomainError> {
        Self::validate_runtime_id(&record.runtime_id)?;
        let (binding, model) = self.restore_model(&record.isolation.metadata, &record.runtime)?;
        let registration = self.registration_for_record(record)?;
        let runtime = Arc::clone(&registration.runtime);
        self.verify_session_provider(record, &binding).await?;
        match runtime
            .check_alive(&record.runtime_id)
            .await
            .map_err(map_runtime_error)
        {
            Ok(true) => return Ok(()),
            Ok(false) | Err(SessionDomainError::NotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        let (_, manager) = provider_for_isolation(registration, &record.isolation)?;
        let operation_backend = match manager
            .backend_for(&record.runtime_id)
            .map_err(map_provider_error)
        {
            Ok(backend) => backend,
            Err(error) => {
                if matches!(error, SessionDomainError::Unavailable { .. }) {
                    return Err(error);
                }
                self.mark_restoration_failed(record, &error).await;
                return Err(error);
            }
        };
        let context = RuntimeExecutionContext {
            operation_backend,
            network_policy: agent_network_policy(&record.isolation),
        };
        match runtime
            .attach(&record.runtime_id, context.clone())
            .await
            .map_err(map_runtime_error)
        {
            Ok(()) => return Ok(()),
            Err(SessionDomainError::NotFound { .. }) => {}
            Err(error) => return Err(error),
        }

        let refreshed;
        let record = if runtime.runtime_kind() == "xiaoo" {
            refreshed = self.require_session(ctx, &record.runtime_id).await?;
            &refreshed
        } else {
            record
        };

        if record.runtime.state == serde_json::Value::Null {
            return Err(SessionDomainError::NotFound {
                runtime_id: record.runtime_id.clone(),
            });
        }

        if let Err(error) = execution::start_runtime(
            runtime.as_ref(),
            RuntimeStartRequest {
                runtime_id: record.runtime_id.clone(),
                conversation_id: record.conversation_id.clone(),
                sender_id: record.sender_id.clone(),
                workspace: record.workspace.clone(),
                state: Some(record.runtime.clone()),
                model,
                binding,
                ext: Default::default(),
            },
            context.clone(),
            record.isolation.metadata["provider_options"].clone(),
            deadline,
        )
        .await
        .map_err(map_runtime_error)
        {
            self.mark_restoration_failed(record, &error).await;
            return Err(error);
        }

        if let Err(error) = runtime
            .attach(&record.runtime_id, context)
            .await
            .map_err(map_runtime_error)
        {
            self.mark_restoration_failed(record, &error).await;
            return Err(error);
        }

        if record.status == SessionStatus::Running {
            let mut updated = record.clone();
            updated.status = SessionStatus::Idle;
            updated.last_error=Some("previous turn interrupted by service restart; tool effects were not replayed or rolled back".into());
            updated.updated_at_ms = self.clock.now_ms();
            self.records.save(updated).await?;
        }
        Ok(())
    }

    /// Persists a failed restoration attempt onto the row (§1.4): `last_error`
    /// gets the adapter's fail-closed message (already carrying the
    /// `pi_sandbox_gone`/`pi_session_state_lost` prefix where applicable) and
    /// `status` flips to `failed`. Best-effort — a `SessionRepository` save
    /// failure here is swallowed so the caller still sees the original
    /// restoration error rather than having it masked by a save error.
    async fn mark_restoration_failed(&self, record: &SessionRecord, error: &SessionDomainError) {
        let mut updated = record.clone();
        updated.status = SessionStatus::Failed;
        updated.last_error = Some(error.to_string());
        updated.updated_at_ms = self.clock.now_ms();
        let _ = self.records.save(updated).await;
    }

    /// Ownership-only check for transport-layer paths that don't otherwise
    /// go through `SessionApplication` (e.g. `session/server`'s SSE stream
    /// handler, which reads its own in-process stream table keyed only by
    /// `runtime_id`/`turn_id`). Same 404 semantics as `require_session`.
    pub async fn check_visible(
        &self,
        ctx: &SecurityContext,
        runtime_id: &str,
    ) -> Result<(), SessionDomainError> {
        self.require_session(ctx, runtime_id).await.map(|_| ())
    }

    /// Thin audit-logging wrapper around [`Self::list_sessions_impl`] — see
    /// [`audit_log`]. Not tied to one `runtime_id`, so the audit line carries
    /// `runtime_id = "-"`.
    pub async fn list_sessions(
        &self,
        ctx: &SecurityContext,
        limit: usize,
    ) -> Result<SessionListResponse, SessionDomainError> {
        let result = self.list_sessions_impl(limit).await;
        audit_log(ctx, "list_sessions", None, &result);
        result
    }

    /// The most recently updated active sessions.
    async fn list_sessions_impl(
        &self,
        limit: usize,
    ) -> Result<SessionListResponse, SessionDomainError> {
        let page = self.records.list_active(None, limit).await?;
        let has_more = page.total_active as usize > page.sessions.len();
        Ok(SessionListResponse {
            sessions: page.sessions.iter().map(project_session_summary).collect(),
            has_more,
        })
    }

    pub async fn quarantine_legacy_snapshot_intents(&self) -> Result<(), SessionDomainError> {
        for (id, body) in self.records.operation_intents().await? {
            self.quarantine_legacy_intent(&id, &body).await?;
        }
        Ok(())
    }

    async fn quarantine_legacy_intent(
        &self,
        id: &str,
        body: &serde_json::Value,
    ) -> Result<bool, SessionDomainError> {
        if body["quarantined"].is_string() {
            return Ok(true);
        }
        let Some(reason) = operation_intent_invalid(body) else {
            return Ok(false);
        };
        self.records
            .quarantine_operation_intent(id, body, reason)
            .await?;
        tracing::warn!(intent = %id, reason, "quarantined unreadable operation intent");
        Ok(true)
    }

    /// Reconcile abandoned operations without holding the foreground snapshot lock.
    pub async fn reconcile_snapshot_intents(&self) -> Result<(), SessionDomainError> {
        let Ok(_reconcile) = self.intent_reconciliation.try_lock() else {
            return Ok(());
        };
        let intents = self.records.operation_intents().await?;
        let quarantined = quarantined_intent_references(&intents);
        let mut first_error = None;
        for (id, scanned) in &intents {
            let outcome = async {
                if self.quarantine_legacy_intent(&id, &scanned).await?
                    || self.verified_binding(&scanned["binding"]).is_err()
                {
                    return Ok(None);
                }
                if operation_references(&scanned).any(|resource| quarantined.contains(resource)) {
                    tracing::warn!(intent = %id, "operation references a quarantined resource");
                    return Ok(None);
                }
                let Some(_intent_guard) = self.claim_intent(&id) else {
                    return Ok(None);
                };
                let Some(body) = self.records.operation_intent(&id).await? else {
                    return Ok(None);
                };
                if body["generation"] != scanned["generation"]
                    || self.quarantine_legacy_intent(&id, &body).await?
                    || self.verified_binding(&body["binding"]).is_err()
                    || body["retry_at_ms"].as_u64().unwrap_or(0) > self.clock.now_ms()
                {
                    return Ok(None);
                }
                let _target = if let Some(target) = body["target"].as_str() {
                    match self.claim_operation(target) {
                        Ok(target) => Some(target),
                        Err(_) => return Ok(None),
                    }
                } else {
                    None
                };
                self.attempt_snapshot_reconciliation(&id, &body).await
            }
            .await;
            if let Some(error) = outcome
                .unwrap_or_else(Some)
                .filter(|error| !is_binding_conflict(error))
            {
                tracing::warn!(intent = %id, %error, "operation intent reconciliation failed");
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        Ok(())
    }

    /// Report the attempt's error after recording retry progress for this generation.
    async fn attempt_snapshot_reconciliation(
        &self,
        id: &str,
        body: &serde_json::Value,
    ) -> Result<Option<SessionDomainError>, SessionDomainError> {
        if self.quarantine_legacy_intent(id, body).await? {
            return Ok(Some(binding_conflict()));
        }
        let Err(error) = self.reconcile_snapshot_intent(id, body).await else {
            return Ok(None);
        };
        if is_binding_conflict(&error) {
            return Ok(Some(error));
        }
        let Some(mut pending) = self.records.operation_intent(id).await? else {
            return Ok(None);
        };
        if pending["generation"] != body["generation"] {
            return Ok(None);
        }
        let attempts = pending["retry_count"]
            .as_u64()
            .unwrap_or(0)
            .saturating_add(1);
        if !matches!(&error, SessionDomainError::Conflict { message } if message == "creation absence is not yet confirmed")
        {
            pending["instance_absence"] = serde_json::Value::Null;
            pending["snapshot_absence"] = serde_json::Value::Null;
        }
        pending["retry_count"] = serde_json::json!(attempts);
        pending["last_error"] = serde_json::json!(error.to_string());
        pending["retry_at_ms"] = serde_json::json!(self
            .clock
            .now_ms()
            .saturating_add((1000u64 << attempts.min(5)).min(30_000)));
        self.records.save_operation_intent(id, pending).await?;
        Ok(Some(error))
    }

    async fn reconcile_snapshot_intent(
        &self,
        id: &str,
        body: &serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        let mut body = body.clone();
        if !body["provider_step"].is_null() {
            body["instance_absence"] = serde_json::Value::Null;
            body["snapshot_absence"] = serde_json::Value::Null;
            self.finish_provider_step(id, &mut body).await?;
        }
        let kind = body["runtime_kind"].as_str().unwrap_or("");
        let registration = self.registration(kind)?;
        let provider = body["provider"].as_str().unwrap_or("").to_owned();
        let manager = registration.providers.get(&provider).ok_or_else(|| {
            SessionDomainError::Unavailable {
                message: "snapshot provider unavailable".into(),
            }
        })?;
        if self.deployment.is_some() {
            for key in ["source", "target"] {
                if let Some(runtime_id) = body[key].as_str() {
                    if let Some(record) = self.records.get(runtime_id).await? {
                        self.verify_runtime_binding(&record.isolation.metadata, &record.runtime)?;
                        if key == "source"
                            && body["source_generation"]
                                .as_u64()
                                .is_some_and(|generation| generation != record.created_at_ms)
                        {
                            return Err(binding_conflict());
                        }
                    }
                    if key == "source" {
                        manager
                            .recorded_instance(runtime_id)
                            .await
                            .map_err(map_provider_error)?;
                    }
                }
            }
            if let Some(checkpoint_id) = body["checkpoint"]
                .as_str()
                .or_else(|| body["source_checkpoint"].as_str())
            {
                if let Some(record) = self.records.get_checkpoint(checkpoint_id).await? {
                    self.verify_runtime_binding(&record.isolation.metadata, &record.runtime_state)?;
                    if body["source_snapshot"]
                        .as_str()
                        .is_some_and(|snapshot| snapshot != record.provider_snapshot_id)
                    {
                        return Err(binding_conflict());
                    }
                }
            }
        }
        let published = if body["kind"] == "delete" {
            false
        } else if let Some(checkpoint) = body["checkpoint"].as_str() {
            self.records.get_checkpoint(checkpoint).await?.is_some()
        } else {
            false
        };
        if let Some(target) = body["target"].as_str().map(str::to_owned) {
            use platform_sandbox::quota::PendingSettlement;

            let creating = body["kind"] == "create";
            let request = Self::provider_request_id(
                &format!("{}:{target}", if creating { "create" } else { "load" }),
                &body,
            );
            let target_published = self.records.get(&target).await?.is_some()
                && manager
                    .recorded_instance(&target)
                    .await
                    .map_err(map_provider_error)?
                    .is_some_and(|instance| {
                        instance.metadata[platform_sandbox::ledger::INSTANCE_GENERATION].as_str()
                            == Some(request.as_str())
                    });
            if !target_published && body["provider_dispatched"] == true {
                let mut absence_confirmed = false;
                let resolved =
                    if let Some(value) = body.get("resolved_load_instance") {
                        Some(serde_json::from_value(value.clone()).map_err(|e| {
                            SessionDomainError::Internal {
                                message: e.to_string(),
                                source: None,
                            }
                        })?)
                    } else {
                        self.begin_provider_step(id, &mut body, "observe-instance")
                            .await?;
                        let instance = manager
                            .pending_operation_instance(&target, &request, creating)
                            .await
                            .map_err(map_provider_error)?;
                        if instance.is_none() && provider == "e2b" {
                            if !self
                                .observe_absence(id, &mut body, "instance_absence")
                                .await?
                            {
                                return Err(SessionDomainError::Conflict {
                                    message: "creation absence is not yet confirmed".into(),
                                });
                            }
                            absence_confirmed = true;
                        }
                        if let Some(instance) = &instance {
                            body["resolved_load_instance"] = serde_json::to_value(instance)
                                .map_err(|e| SessionDomainError::Internal {
                                    message: e.to_string(),
                                    source: None,
                                })?;
                            body["instance_absence"] = serde_json::Value::Null;
                        }
                        if instance.is_some() || provider != "e2b" {
                            self.finish_provider_step(id, &mut body).await?;
                        }
                        if instance.is_none() && provider != "e2b" {
                            return Err(SessionDomainError::Conflict {
                                message: "provider creation outcome remains unknown".into(),
                            });
                        }
                        instance
                    };
                self.begin_provider_step(id, &mut body, "settle-instance")
                    .await?;
                let mut settlement = manager
                    .settle_pending_operation(&target, &request, resolved.as_ref(), async {
                        let _ = registration.runtime.stop(&target).await;
                    })
                    .await
                    .map_err(map_provider_error)?;
                self.finish_provider_step(id, &mut body).await?;
                if settlement == PendingSettlement::IdentityChanged {
                    let mut evidence = resolved.clone();
                    if provider == "e2b" && !absence_confirmed {
                        self.begin_provider_step(id, &mut body, "observe-displaced-instance")
                            .await?;
                        evidence = manager
                            .pending_provider_operation_instance(&target, &request, creating)
                            .await
                            .map_err(map_provider_error)?;
                        if let Some(observed) = &evidence {
                            body["instance_absence"] = serde_json::Value::Null;
                            let agrees = resolved.as_ref().is_none_or(|previous| {
                                previous.provider == observed.provider
                                    && previous.instance_id == observed.instance_id
                            });
                            if agrees {
                                body["resolved_load_instance"] = serde_json::to_value(observed)
                                    .map_err(|e| SessionDomainError::Internal {
                                        message: e.to_string(),
                                        source: None,
                                    })?;
                            }
                            self.finish_provider_step(id, &mut body).await?;
                            if !agrees {
                                return Err(SessionDomainError::Conflict {
                                    message: "provisioning request returned a different instance"
                                        .into(),
                                });
                            }
                        } else {
                            if !self
                                .observe_absence(id, &mut body, "instance_absence")
                                .await?
                            {
                                return Err(SessionDomainError::Conflict {
                                    message: "creation absence is not yet confirmed".into(),
                                });
                            }
                            absence_confirmed = true;
                        }
                    }
                    self.begin_provider_step(id, &mut body, "settle-displaced-instance")
                        .await?;
                    settlement = manager
                        .settle_displaced_operation(
                            &target,
                            &request,
                            creating,
                            evidence.as_ref(),
                            absence_confirmed,
                        )
                        .await
                        .map_err(map_provider_error)?;
                }
                if !body["provider_step"].is_null() {
                    self.finish_provider_step(id, &mut body).await?;
                }
                if settlement != PendingSettlement::Settled {
                    return Err(SessionDomainError::Conflict {
                        message: "displaced provisioning attempt remains unresolved".into(),
                    });
                }
            }
        }
        if !published {
            if body["snapshot"].is_null() {
                if let Some(request_id) = body["snapshot_request_id"].as_str().map(str::to_owned) {
                    let snapshots = if let Some(ids) = body.get("resolved_snapshots") {
                        serde_json::from_value(ids.clone()).map_err(|e| {
                            SessionDomainError::Internal {
                                message: e.to_string(),
                                source: None,
                            }
                        })?
                    } else {
                        self.begin_provider_step(id, &mut body, "observe-snapshot")
                            .await?;
                        let ids = manager
                            .pending_checkpoint_snapshots(
                                platform_contracts_sandbox::BackendId(provider.clone()),
                                &request_id,
                            )
                            .await
                            .map_err(map_provider_error)?;
                        if ids.is_empty()
                            && provider == "e2b"
                            && !self
                                .observe_absence(id, &mut body, "snapshot_absence")
                                .await?
                        {
                            return Err(SessionDomainError::Conflict {
                                message: "creation absence is not yet confirmed".into(),
                            });
                        }
                        let mut resolved = body.clone();
                        if !ids.is_empty() {
                            resolved["snapshot_absence"] = serde_json::Value::Null;
                        }
                        resolved["resolved_snapshots"] =
                            serde_json::to_value(&ids).map_err(|e| {
                                SessionDomainError::Internal {
                                    message: e.to_string(),
                                    source: None,
                                }
                            })?;
                        self.finish_provider_step(id, &mut resolved).await?;
                        body = resolved;
                        ids
                    };
                    for snapshot in snapshots {
                        self.begin_provider_step(id, &mut body, "delete-correlated-snapshot")
                            .await?;
                        manager
                            .delete_snapshot(
                                platform_contracts_sandbox::BackendId(provider.clone()),
                                snapshot,
                            )
                            .await
                            .map_err(map_provider_error)?;
                        self.finish_provider_step(id, &mut body).await?;
                    }
                }
            }
            if let Some(snapshot) = body["snapshot"].as_str().map(str::to_owned) {
                self.begin_provider_step(id, &mut body, "delete-snapshot")
                    .await?;
                manager
                    .delete_snapshot(
                        platform_contracts_sandbox::BackendId(provider.clone()),
                        platform_contracts_sandbox::ProviderSnapshotId(snapshot.into()),
                    )
                    .await
                    .map_err(map_provider_error)?;
                self.finish_provider_step(id, &mut body).await?;
            }
            if let Some(history) = body.get("history") {
                let state = serde_json::from_value(history.clone()).map_err(|e| {
                    SessionDomainError::Internal {
                        message: e.to_string(),
                        source: None,
                    }
                })?;
                registration
                    .runtime
                    .delete_checkpoint_state(&state)
                    .await
                    .map_err(map_runtime_error)?;
            }
        }
        if body["kind"] == "delete" {
            self.records
                .delete_checkpoint(body["checkpoint"].as_str().unwrap())
                .await?;
        }
        self.records.finish_operation_intent(id, &body).await?;
        Ok(())
    }

    /// All non-terminal sessions, most recently updated first, for the reclaim sweep.
    pub async fn list_active_sessions_for_reclaim_sweep(
        &self,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        self.records.list_active(None, limit).await
    }
}

fn operation_references(body: &serde_json::Value) -> impl Iterator<Item = &str> {
    [
        "source",
        "target",
        "checkpoint",
        "source_checkpoint",
        "snapshot",
        "source_snapshot",
    ]
    .into_iter()
    .filter_map(|key| body[key].as_str())
    .chain(
        body["resolved_snapshots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|id| id.as_str()),
    )
    .chain(body["resolved_load_instance"]["instance_id"].as_str())
}

fn quarantined_intent_references(
    intents: &[(String, serde_json::Value)],
) -> std::collections::HashSet<&str> {
    let mut references = std::collections::HashSet::new();
    for (key, body) in intents {
        if !body["quarantined"].is_string() && operation_intent_invalid(body).is_none() {
            continue;
        }
        if let Some((kind, id)) = key.split_once(':') {
            if matches!(kind, "create" | "load" | "fork" | "delete") {
                references.insert(id);
            }
        } else {
            // Checkpoint capture uses its own raw checkpoint ID as a key.
            references.insert(key);
        }
        references.extend(operation_references(body));
    }
    references
}

/// Return the quarantine reason used by both intent persistence and recovery.
pub(crate) fn operation_intent_invalid(body: &serde_json::Value) -> Option<&'static str> {
    let text = |name| {
        body[name]
            .as_str()
            .is_some_and(platform_sandbox::valid_resource_identifier)
    };
    if body["generation"].is_null() || body["generation"] == "" {
        Some("missing_generation")
    } else if !text("generation")
        || !text("provider")
        || !text("runtime_kind")
        || !match body["kind"].as_str() {
            Some("create" | "load" | "fork") => text("target"),
            Some("checkpoint") => text("checkpoint") || text("snapshot_request_id"),
            Some("delete") => text("checkpoint"),
            _ => false,
        }
        || [
            "source",
            "target",
            "checkpoint",
            "source_checkpoint",
            "snapshot",
            "snapshot_request_id",
            "source_snapshot",
            "owner",
        ]
        .iter()
        .any(|field| !body[*field].is_null() && !text(*field))
        || (!body["provider_dispatched"].is_null() && !body["provider_dispatched"].is_boolean())
        || [
            "source_generation",
            "created_at_ms",
            "retry_at_ms",
            "retry_count",
            "provider_step_sequence",
        ]
        .iter()
        .any(|field| !body[*field].is_null() && !body[*field].is_u64())
        || body.get("resolved_load_instance").is_some_and(|value| {
            serde_json::from_value::<platform_contracts_sandbox::ProviderInstance>(value.clone())
                .map_or(true, |instance| {
                    [
                        instance.instance_id.0,
                        instance.backend_id.0,
                        instance.provider.0,
                    ]
                    .iter()
                    .any(|id| !platform_sandbox::valid_resource_identifier(id))
                })
        })
        || body.get("resolved_snapshots").is_some_and(|value| {
            serde_json::from_value::<Vec<platform_contracts_sandbox::ProviderSnapshotId>>(
                value.clone(),
            )
            .map_or(true, |ids| {
                ids.iter()
                    .any(|id| !platform_sandbox::valid_resource_identifier(&id.0))
            })
        })
        || (!body["provider_step"].is_null()
            && (!body["provider_step"]["kind"]
                .as_str()
                .is_some_and(platform_sandbox::valid_resource_identifier)
                || body["provider_step"]["sequence"]
                    .as_u64()
                    .is_none_or(|sequence| {
                        sequence == 0 || Some(sequence) != body["provider_step_sequence"].as_u64()
                    })))
        || ["instance_absence", "snapshot_absence"].iter().any(|key| {
            let value = &body[*key];
            !value.is_null()
                && (value["settling_started_at_ms"].as_u64().is_none()
                    || ["absent_observations", "last_absent_at_ms"]
                        .iter()
                        .any(|field| !value[*field].is_null() && !value[*field].is_u64()))
        })
        || body.get("history").is_some_and(|value| {
            serde_json::from_value::<OpaqueRuntimeState>(value.clone()).is_err()
        })
    {
        Some("invalid_intent")
    } else {
        None
    }
}

/// Result of [`SessionRepository::list_active`]: `sessions` is capped at the
/// caller-supplied `limit` (most-recently-updated first), `total_active` is
/// the true count matching the filter, uncapped — callers derive `has_more`
/// from the two (`total_active > sessions.len()`) and can report an accurate
/// session count even when the list itself is truncated.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionListPage {
    pub sessions: Vec<SessionRecord>,
    pub total_active: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CheckpointListPage {
    pub checkpoints: Vec<CheckpointListEntry>,
    pub total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointListEntry {
    pub checkpoint_id: String,
    pub source_runtime_id: String,
    pub tenant_id: Option<String>,
    pub created_by: Option<String>,
    pub created_at_ms: u64,
}

#[async_trait::async_trait]
pub trait SessionRepository: Send + Sync {
    async fn get(&self, runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError>;
    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError>;
    async fn list_active(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError>;
    async fn register_operation_intent(
        &self,
        id: &str,
        body: serde_json::Value,
    ) -> Result<(serde_json::Value, bool), SessionDomainError> {
        self.save_operation_intent(id, body.clone()).await?;
        Ok((body, true))
    }
    async fn operation_intent(
        &self,
        id: &str,
    ) -> Result<Option<serde_json::Value>, SessionDomainError> {
        Ok(self
            .operation_intents()
            .await?
            .into_iter()
            .find(|(key, _)| key == id)
            .map(|(_, body)| body))
    }
    async fn finish_operation_intent(
        &self,
        id: &str,
        _body: &serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        self.delete_operation_intent(id).await
    }
    async fn quarantine_operation_intent(
        &self,
        id: &str,
        scanned: &serde_json::Value,
        reason: &str,
    ) -> Result<(), SessionDomainError> {
        let mut body = scanned.clone();
        if let Some(fields) = body.as_object_mut() {
            fields.insert("quarantined".into(), serde_json::json!(reason));
            self.save_operation_intent(id, body).await?;
        }
        Ok(())
    }
    async fn save_operation_intent(
        &self,
        _id: &str,
        _body: serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        Ok(())
    }
    async fn pin_checkpoint(
        &self,
        _runtime_id: &str,
        _checkpoint_id: &str,
        _start_key: &str,
    ) -> Result<Option<String>, SessionDomainError> {
        Err(SessionDomainError::Unavailable {
            message: "durable checkpoint pins are unavailable".into(),
        })
    }
    async fn rollback_checkpoint_pin(&self, _attempt_id: &str) -> Result<(), SessionDomainError> {
        Err(SessionDomainError::Unavailable {
            message: "durable checkpoint pins are unavailable".into(),
        })
    }
    async fn release_checkpoint_pin(
        &self,
        _runtime_id: &str,
        _checkpoint_id: &str,
        _start_key: &str,
    ) -> Result<(), SessionDomainError> {
        Err(SessionDomainError::Unavailable {
            message: "durable checkpoint pins are unavailable".into(),
        })
    }
    async fn operation_intents(
        &self,
    ) -> Result<Vec<(String, serde_json::Value)>, SessionDomainError> {
        Ok(vec![])
    }
    async fn delete_operation_intent(&self, _id: &str) -> Result<(), SessionDomainError> {
        Ok(())
    }
    async fn save_checkpoint(
        &self,
        _record: crate::CheckpointRecord,
    ) -> Result<(), SessionDomainError> {
        Err(SessionDomainError::Internal {
            message: "checkpoint repository is not configured".into(),
            source: None,
        })
    }
    async fn get_checkpoint(
        &self,
        _checkpoint_id: &str,
    ) -> Result<Option<crate::CheckpointRecord>, SessionDomainError> {
        Err(SessionDomainError::Internal {
            message: "checkpoint repository is not configured".into(),
            source: None,
        })
    }
    async fn delete_checkpoint(&self, _checkpoint_id: &str) -> Result<bool, SessionDomainError> {
        Err(SessionDomainError::Internal {
            message: "checkpoint repository is not configured".into(),
            source: None,
        })
    }
    async fn list_checkpoints(
        &self,
        _tenant_id: Option<&str>,
        _limit: usize,
        _offset: usize,
    ) -> Result<CheckpointListPage, SessionDomainError> {
        Err(SessionDomainError::Internal {
            message: "checkpoint repository is not configured".into(),
            source: None,
        })
    }
}

pub trait TurnIdGenerator: Send + Sync {
    fn next_turn_id(&self) -> String;
}

pub trait RuntimeIdGenerator: Send + Sync {
    fn next_runtime_id(&self) -> String;
}

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

pub struct NormalizedSessionEnvironment {
    pub workspace: WorkspaceFacts,
    pub isolation: IsolationFacts,
    pub sandbox_capabilities: std::collections::BTreeSet<crate::SandboxCapability>,
    pub llm: Option<crate::ResolvedLlm>,
    pub lease: Option<SessionLease>,
}

#[async_trait::async_trait]
pub trait SessionEnvironmentNormalizer: Send + Sync {
    async fn normalize(
        &self,
        ctx: &SecurityContext,
        request: &SessionOpenRequest,
    ) -> Result<NormalizedSessionEnvironment, SessionDomainError>;
}

fn set_requested_capabilities(
    target: &mut execution::StartupTarget,
    requested: &std::collections::BTreeSet<session_contract::SessionRuntimeCapability>,
) {
    use platform_contracts_agent::RuntimeCapability as AgentCapability;
    use session_contract::SessionRuntimeCapability::{Checkpoint, Fork};
    let require_checkpoint = requested.contains(&Checkpoint) || requested.contains(&Fork);
    target.required = [
        AgentCapability::Interaction,
        AgentCapability::Steering,
        AgentCapability::ModelOverride,
        AgentCapability::ReasoningControl,
        AgentCapability::StateExport,
    ]
    .into_iter()
    .filter(|capability| {
        runtime_capability(*capability).is_some_and(|wire| requested.contains(&wire))
            || *capability == AgentCapability::StateExport && require_checkpoint
    })
    .collect();
}

fn effective_session_capabilities(
    mut capabilities: EffectiveCapabilities,
    agent: Option<platform_contracts_agent::RuntimeCapabilities>,
) -> EffectiveCapabilities {
    if let Some(agent) = agent {
        capabilities.runtime = agent
            .features
            .into_iter()
            .filter_map(runtime_capability)
            .filter_map(domain_runtime_capability)
            .collect();
        if agent.checkpoint != platform_contracts_agent::CheckpointCapability::Unsupported {
            capabilities
                .runtime
                .extend([RuntimeCapability::Checkpoint, RuntimeCapability::Fork]);
        }
    }
    capabilities
}

fn domain_runtime_capability(
    capability: session_contract::SessionRuntimeCapability,
) -> Option<RuntimeCapability> {
    Some(match capability {
        session_contract::SessionRuntimeCapability::Interaction => RuntimeCapability::Interaction,
        session_contract::SessionRuntimeCapability::Steering => RuntimeCapability::Steering,
        session_contract::SessionRuntimeCapability::Fork => RuntimeCapability::Fork,
        session_contract::SessionRuntimeCapability::Checkpoint => RuntimeCapability::Checkpoint,
        session_contract::SessionRuntimeCapability::StateExport => RuntimeCapability::StateExport,
        session_contract::SessionRuntimeCapability::ModelOverride => {
            RuntimeCapability::ModelOverride
        }
        session_contract::SessionRuntimeCapability::ReasoningControl => {
            RuntimeCapability::ReasoningControl
        }
        _ => return None,
    })
}

fn domain_sandbox_capability(
    capability: &session_contract::SessionSandboxCapability,
) -> crate::SandboxCapability {
    match capability {
        session_contract::SessionSandboxCapability::Exec => crate::SandboxCapability::Exec,
        session_contract::SessionSandboxCapability::FileRead => crate::SandboxCapability::FileRead,
        session_contract::SessionSandboxCapability::FileWrite => {
            crate::SandboxCapability::FileWrite
        }
        session_contract::SessionSandboxCapability::Pause => crate::SandboxCapability::Pause,
        session_contract::SessionSandboxCapability::Snapshot => crate::SandboxCapability::Snapshot,
        session_contract::SessionSandboxCapability::Network => crate::SandboxCapability::Network,
        _ => unreachable!("unknown wire capabilities are discarded during deserialization"),
    }
}

fn capability_name<T: serde::Serialize>(capability: &T) -> String {
    serde_json::to_value(capability)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| "unknown".into())
}

fn unsupported_runtime_capability(capability: &str) -> SessionDomainError {
    SessionDomainError::UnsupportedCapability {
        family: crate::CapabilityFamily::Runtime,
        capability: capability.into(),
    }
}

/// Maps a lease-table rejection onto the wire-facing domain error. `Busy`
/// carries the holder identity straight through — `SessionDomainError::
/// LeaseConflict` has exactly these fields already (see
/// `docs/session_orchestration_skeleton.md`, Component B). `ClockSkew` is
/// surfaced as `Unavailable` rather than a lease-specific variant since it is
/// a daemon-wide fault, not a per-session conflict.
fn lease_check_failure_to_domain_error(
    runtime_id: &str,
    failure: LeaseCheckFailure,
) -> SessionDomainError {
    match failure {
        LeaseCheckFailure::Busy {
            holder_client_id,
            holder_hostname,
            holder_pid,
            ..
        } => SessionDomainError::LeaseConflict {
            runtime_id: runtime_id.to_string(),
            holder_client_id: Some(holder_client_id),
            holder_pid,
            holder_hostname,
        },
        LeaseCheckFailure::ClockSkew => SessionDomainError::Unavailable {
            message: "daemon wall clock is before UNIX_EPOCH; lease enforcement is fail-closed"
                .to_string(),
        },
    }
}

/// One structured event per control-plane
/// operation, carrying `principal`/`operation`/`runtime_id`/
/// `result`. Emitted as a `tracing::info!` under the `"audit"` target rather
/// than a bespoke persistence subsystem — this crate already depends on
/// `tracing`, and these facts can be recorded somewhere
/// queryable, not that this crate own storage/rotation/querying for them.
/// Whoever operates the daemon wires a `tracing` subscriber (file, syslog,
/// OTel, ...) onto the `"audit"` target the same way they would for any
/// other `tracing` output.
///
/// Every `SessionApplication` public method that changes or reveals
/// control-plane state funnels through this — see each method's thin
/// `pub async fn` wrapper around its `*_impl`. `check_visible` is the one
/// exception: it is a read-only session lookup used internally by
/// transport-layer code, not a control-plane operation in its own right.
fn audit_log<T>(
    ctx: &SecurityContext,
    operation: &str,
    runtime_id: Option<&str>,
    result: &Result<T, SessionDomainError>,
) {
    match result {
        Ok(_) => {
            tracing::info!(
                target: "audit",
                principal = %ctx.principal,
                operation,
                runtime_id = runtime_id.unwrap_or("-"),
                result = "ok",
            );
        }
        Err(error) => {
            tracing::info!(
                target: "audit",
                principal = %ctx.principal,
                operation,
                runtime_id = runtime_id.unwrap_or("-"),
                result = "error",
                error = %error,
            );
        }
    }
}
