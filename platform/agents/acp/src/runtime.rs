use crate::{schema::*, Client, Limits, Permissions};
use async_trait::async_trait;
use platform_agent_support::{trace::TurnTraceCapture, OperationExecutionExt};
use platform_contracts_agent::*;
use platform_execution::ToolPolicyContext;
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex, OnceLock,
    },
};
use tokio::{
    process::Command,
    sync::{mpsc, Mutex, OwnedMutexGuard},
};
use tokio_util::sync::CancellationToken;

mod operations;
mod state;
use operations::AcpOperations;
pub use operations::{TerminalLimits, ToolLimits};
pub use state::{run_standalone, AcpStateTransfer, STANDALONE_TIMEOUT};

pub type AcpCommand = Box<dyn Fn() -> Command + Send + Sync>;

/// Configures the Agent process launched for each execution instance.
#[async_trait]
pub trait AcpAgent: Send + Sync {
    fn kind(&self) -> &str;
    async fn prepare(
        &self,
        cwd: &Path,
        instance: &str,
        backend: &str,
    ) -> Result<AcpCommand, RuntimeError>;
    /// Returns the observed counts and whether they cover the entire turn.
    fn reported_usage(reply: &PromptResponse) -> Option<(RuntimeUsage, bool)> {
        let usage = crate::TurnUsage::from_prompt(reply, None);
        Some((usage.counts(), usage.complete))
    }
    fn probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "probe_executable".into(),
        })
    }
    fn state_transfer(&self) -> Option<AcpStateTransfer> {
        None
    }
}

#[derive(Clone)]
struct ActiveTurn {
    session: SessionId,
    id: String,
    cancel: CancellationToken,
    policy: ToolPolicyContext,
}

#[derive(Default)]
struct AcpPermissions {
    turn: StdMutex<Option<ActiveTurn>>,
    rejected: AtomicBool,
}

#[async_trait]
impl Permissions for AcpPermissions {
    async fn decide(
        &self,
        request: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse, Error> {
        let turn = self
            .turn
            .lock()
            .unwrap()
            .clone()
            .filter(|turn| turn.session == request.session_id)
            .ok_or_else(Error::invalid_params)?;
        let fields = request.tool_call.fields;
        let decide = |category| {
            turn.policy.decide(ToolPermission {
                category,
                title: fields.title.unwrap_or_default(),
                paths: fields
                    .locations
                    .unwrap_or_default()
                    .into_iter()
                    .map(|location| location.path.to_string_lossy().into_owned())
                    .collect(),
            })
        };
        let decision = match fields.kind {
            Some(ToolKind::Read | ToolKind::Search) => decide(ToolCategory::Read).await,
            Some(ToolKind::Edit | ToolKind::Delete | ToolKind::Move) => {
                decide(ToolCategory::Write).await
            }
            Some(ToolKind::Execute) => decide(ToolCategory::Exec).await,
            Some(ToolKind::Think | ToolKind::SwitchMode | ToolKind::Fetch) => {
                PermissionDecision::Allow
            }
            _ => PermissionDecision::Reject,
        };
        let option = match decision {
            PermissionDecision::Allow => PermissionOptionKind::AllowOnce,
            PermissionDecision::Reject => PermissionOptionKind::RejectOnce,
        };
        let allowed = request
            .options
            .into_iter()
            .find(|candidate| candidate.kind == option)
            .ok_or_else(Error::invalid_params)?;
        Ok(RequestPermissionResponse::new(
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(allowed.option_id)),
        ))
    }

    fn written(&self, request: &RequestPermissionRequest, outcome: &RequestPermissionOutcome) {
        let RequestPermissionOutcome::Selected(selected) = outcome else {
            return;
        };
        let rejected = request.options.iter().any(|option| {
            option.option_id == selected.option_id
                && option.kind == PermissionOptionKind::RejectOnce
        });
        if rejected {
            self.rejected.store(true, Ordering::Release);
        }
    }
}

pub struct AcpRuntime<A> {
    defaults: OnceLock<Value>,
    agent: A,
    limits: Result<ToolLimits, RuntimeError>,
    redact: fn(String) -> String,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

struct Session {
    id: SessionId,
    launch: AcpCommand,
    options: Mutex<Vec<SessionConfigOption>>,
    redact: fn(String) -> String,
    reported_usage: fn(&PromptResponse) -> Option<(RuntimeUsage, bool)>,
    stopping: AtomicBool,
    process: Arc<crate::wire::Process>,
    client: Arc<Mutex<Client>>,
    operations: Arc<AcpOperations>,
}

impl<A: AcpAgent> AcpRuntime<A> {
    pub fn new(agent: A) -> Self {
        Self::for_solver(agent, Ok(ToolLimits::default()), |_| "[redacted]".into())
    }

    pub fn for_solver(
        agent: A,
        limits: Result<ToolLimits, RuntimeError>,
        redact: fn(String) -> String,
    ) -> Self {
        Self {
            agent,
            defaults: OnceLock::new(),
            limits,
            redact,
            sessions: Mutex::default(),
        }
    }

    fn restore(&self, state: &RuntimeStateSnapshot) -> Result<AcpStateTransfer, RuntimeError> {
        let Some(transfer) = self.agent.state_transfer() else {
            return Err(unsupported_state("state_import"));
        };
        state.validate(self.runtime_kind(), 1)?;
        if state.state.is_null()
            || matches!(transfer, AcpStateTransfer::Standalone) && !state.state.is_string()
        {
            return Err(state::invalid_state());
        }
        Ok(transfer)
    }

    async fn session(&self, id: &str) -> Result<Arc<Session>, RuntimeError> {
        let sessions = self.sessions.lock().await;
        let session = sessions.get(id).ok_or_else(|| RuntimeError::NotFound {
            runtime_id: id.into(),
        })?;
        if session.stopping.load(Ordering::Acquire) {
            return Err(unavailable("ACP process cleanup unconfirmed"));
        }
        Ok(session.clone())
    }
}

impl Session {
    fn cancel(&self, id: Option<&str>) -> Result<(), RuntimeError> {
        let active = self.operations.permissions.turn.lock().unwrap();
        if let Some(turn) = active
            .as_ref()
            .filter(|turn| id.is_none_or(|id| id == turn.id))
        {
            let blocked = self.operations.backend.block_turn(&turn.id);
            turn.cancel.cancel();
            blocked.map_err(unavailable)?;
        }
        Ok(())
    }

    async fn configure(&self, client: &mut Client, role: &Value) -> Result<(), RuntimeFailure> {
        use SessionConfigOptionCategory::{Model, ThoughtLevel};
        let mut options = self.options.lock().await;
        for (key, category) in [("model", Model), ("reasoning", ThoughtLevel)] {
            let Some(value) = role["selection"][key].as_str() else {
                continue;
            };
            let invalid = || RuntimeFailure {
                retryable: false,
                details: Value::Null,
                code: "invalid_role_model".into(),
                message: format!("Unsupported {key} for role {}", role["profile"]),
            };
            let option = options
                .iter()
                .find(|o| o.category.as_ref() == Some(&category))
                .or_else(|| options.iter().find(|o| o.id.to_string() == key))
                .ok_or_else(invalid)?;
            let id = option.id.clone();
            let selected = |options: &[SessionConfigOption]| {
                options.iter().any(|o| {
                    o.id == id
                        && matches!(&o.kind, SessionConfigKind::Select(s)
                        if s.current_value.to_string() == value)
                })
            };
            if !selected(&options) {
                *options = client
                    .set_config_option(SetSessionConfigOptionRequest::new(
                        self.id.clone(),
                        id.clone(),
                        value,
                    ))
                    .await
                    .map_err(|_| invalid())?
                    .config_options;
                if !selected(&options) {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }

    fn idle(&self) -> Result<OwnedMutexGuard<Client>, RuntimeError> {
        self.client
            .clone()
            .try_lock_owned()
            .map_err(|_| RuntimeError::Conflict {
                code: "branch_busy".into(),
                message: "ACP session has an active operation".into(),
            })
    }
}

fn unavailable(error: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::WorkerUnavailable {
        message: error.to_string(),
        retryable: false,
    }
}

#[async_trait]
impl<A: AcpAgent> AgentRuntime for AcpRuntime<A> {
    fn executable_probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        self.limits.as_ref().map_err(Clone::clone)?;
        self.agent.probe()
    }

    fn runtime_kind(&self) -> &str {
        self.agent.kind()
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        if self.agent.state_transfer().is_some() {
            [RuntimeCapability::StateExport].into()
        } else {
            BTreeSet::new()
        }
    }

    fn supports_tool_policy(&self) -> bool {
        true
    }

    async fn verify_restore_state(
        &self,
        _: &str,
        state: &RuntimeStateSnapshot,
        _: &DeploymentBinding,
    ) -> Result<(), RuntimeError> {
        self.restore(state).map(drop)
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let state = match &request.state {
            Some(state) => Some((self.restore(state)?, &state.state)),
            None => None,
        };
        let permissions = Arc::<AcpPermissions>::default();
        let operations = Arc::new(AcpOperations {
            limits: self.limits.clone()?,
            backend: context.operation_backend,
            permissions: permissions.clone(),
            terminals: Mutex::default(),
        });
        let cwd = operations.cwd();
        let launch = self
            .agent
            .prepare(cwd, &request.runtime_id, operations.backend.backend_id())
            .await?;
        let restore = match state {
            Some((transfer, state)) => {
                Some(state::Restore::prepare(transfer, &launch, cwd, state).await?)
            }
            None => None,
        };
        let mut client = Client::spawn(
            &mut launch(),
            Limits::default(),
            &[],
            operations.clone(),
            permissions.clone(),
        )
        .map_err(unavailable)?;
        client
            .initialize(
                ClientCapabilities::new()
                    .fs(FileSystemCapabilities::new()
                        .read_text_file(true)
                        .write_text_file(true))
                    .terminal(true),
            )
            .await
            .map_err(unavailable)?;
        let (id, options) = match restore {
            Some(restore) => restore.load(&mut client, cwd).await?,
            None => {
                let response = client
                    .new_session(NewSessionRequest::new(cwd))
                    .await
                    .map_err(unavailable)?;
                let options = response.config_options.unwrap_or_default();
                // A restored branch may already carry a previous role's override.
                self.defaults.get_or_init(|| {
                    use SessionConfigOptionCategory::{Model, ThoughtLevel};
                    let current = |category| {
                        options.iter().find_map(|option| {
                            let SessionConfigKind::Select(select) = &option.kind else {
                                return None;
                            };
                            (option.category.as_ref() == Some(&category))
                                .then(|| select.current_value.to_string())
                        })
                    };
                    serde_json::json!({"profile":"default","selection":{
                        "model":current(Model), "reasoning":current(ThoughtLevel)
                    }})
                });
                (response.session_id, options)
            }
        };
        let mut sessions = self.sessions.lock().await;
        if sessions.contains_key(&request.runtime_id) {
            return Err(unavailable("ACP session already exists"));
        }
        sessions.insert(
            request.runtime_id,
            Arc::new(Session {
                id,
                launch,
                options: Mutex::new(options),
                redact: self.redact,
                reported_usage: A::reported_usage,
                stopping: AtomicBool::new(false),
                process: client.wire.process.clone(),
                client: Arc::new(Mutex::new(client)),
                operations,
            }),
        );
        Ok(())
    }

    async fn attach(&self, id: &str, context: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        let session = self.session(id).await?;
        if !Arc::ptr_eq(&session.operations.backend, &context.operation_backend) {
            return Err(unavailable("ACP workspace binding changed"));
        }
        Ok(())
    }

    async fn check_alive(&self, id: &str) -> Result<bool, RuntimeError> {
        let session = self.session(id).await?;
        Ok(session
            .client
            .try_lock()
            .map_or(true, |mut client| client.alive()))
    }

    async fn stop(&self, id: &str) -> Result<(), RuntimeError> {
        let Some(session) = self.sessions.lock().await.get(id).cloned() else {
            return Err(RuntimeError::NotFound {
                runtime_id: id.into(),
            });
        };
        session.stopping.store(true, Ordering::Release);
        let cancelled = session.cancel(None);
        if !session.process.terminate().await {
            return Err(unavailable("ACP process cleanup unconfirmed"));
        }
        let mut sessions = self.sessions.lock().await;
        if sessions.get(id).is_some_and(|s| Arc::ptr_eq(s, &session)) {
            sessions.remove(id);
        }
        cancelled
    }

    async fn submit_turn(
        &self,
        request: RuntimeTurnRequest,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let session = self.session(&request.runtime_id).await?;
        let mut client = session.idle()?;
        if let Some(role) = request.ext.get("role_options") {
            let role = if role["selection"].is_null() {
                self.defaults.get().unwrap_or(role)
            } else {
                role
            };
            if let Err(error) = session.configure(&mut client, role).await {
                let (events, receiver) = mpsc::channel(1);
                let _ = events
                    .send(RuntimeEvent::Failed {
                        error,
                        usage: RuntimeUsage::default(),
                        trace: None,
                    })
                    .await;
                return Ok(receiver);
            }
        }
        let policy = ToolPolicyContext::from_turn(&request)?;
        let turn = ActiveTurn {
            policy,
            session: session.id.clone(),
            id: request.turn_id,
            cancel: CancellationToken::new(),
        };
        session
            .operations
            .backend
            .begin_turn(&turn.id)
            .await
            .map_err(unavailable)?;
        let permissions = &session.operations.permissions;
        permissions.rejected.store(false, Ordering::Release);
        *permissions.turn.lock().unwrap() = Some(turn.clone());
        // A slow event consumer must never stall ACP callbacks or cancellation.
        let (events, mut pending) = mpsc::unbounded_channel();
        let (output, receiver) = mpsc::channel(64);
        tokio::spawn(async move {
            while let Some(event) = pending.recv().await {
                if output.send(event).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(run_turn(session, client, turn, request.text, events));
        Ok(receiver)
    }

    async fn answer_interaction(&self, _: RuntimeInteractionRequest) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "interaction".into(),
        })
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        self.session(&request.runtime_id)
            .await?
            .cancel(request.turn_id.as_deref())
    }

    async fn export_state(&self, id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        let session = self.session(id).await?;
        let transfer = self
            .agent
            .state_transfer()
            .ok_or_else(|| unsupported_state("state_export"))?;
        let mut client = session.idle()?;
        let state = transfer
            .export(&session.launch, &mut client, &session.id)
            .await?;
        RuntimeStateSnapshot::try_new(self.runtime_kind(), 1, &state)
    }
}

fn unsupported_state(capability: &str) -> RuntimeError {
    RuntimeError::UnsupportedCapability {
        capability: capability.into(),
    }
}

#[derive(Default)]
struct TurnUpdates {
    trace: TurnTraceCapture,
    tools: HashMap<String, String>,
    text: String,
}

impl TurnUpdates {
    fn record(&mut self, update: SessionUpdate, events: &mpsc::UnboundedSender<RuntimeEvent>) {
        use RuntimeToolActivityPhase::{Begin, End};
        use RuntimeToolActivityStatus::{Failed, Running, Succeeded};
        let thought = matches!(update, SessionUpdate::AgentThoughtChunk(_));
        let call: ToolCallUpdate = match update {
            SessionUpdate::AgentMessageChunk(chunk) | SessionUpdate::AgentThoughtChunk(chunk) => {
                if let ContentBlock::Text(content) = chunk.content {
                    if thought {
                        self.trace.text(RuntimeStepKind::Thought, &content.text);
                    } else {
                        self.text.push_str(&content.text);
                        self.trace.text(RuntimeStepKind::Reply, &content.text);
                    }
                }
                return;
            }
            SessionUpdate::ToolCall(call) => call.into(),
            SessionUpdate::ToolCallUpdate(call) => call,
            _ => return,
        };
        let id = call.tool_call_id.to_string();
        let fields = call.fields;
        let publish = |phase, status, name| {
            let _ = events.send(RuntimeEvent::ToolActivity {
                activity_id: id.clone(),
                phase,
                name,
                status,
                summary: None,
                ext: Default::default(),
            });
        };
        let mut args = fields.raw_input.map(|v| v.to_string());
        if !self.tools.contains_key(&id) {
            let Some(name) = fields.name.or(fields.title) else {
                return;
            };
            self.trace.start_tool(&id, Some(&name), args.take());
            self.tools.insert(id.clone(), name.clone());
            publish(Begin, Running, name);
        }
        let status = match fields.status {
            Some(ToolCallStatus::Completed) => Succeeded,
            Some(ToolCallStatus::Failed) => Failed,
            _ => return,
        };
        let name = self.tools.remove(&id).unwrap();
        let output = fields.raw_output.map(|v| v.to_string()).or_else(|| {
            fields
                .content
                .filter(|v| !v.is_empty())
                .and_then(|v| serde_json::to_string(&v).ok())
        });
        self.trace
            .finish_tool(&id, Some(&name), Some(status), args, output);
        publish(End, status, name);
    }
}

async fn run_turn(
    session: Arc<Session>,
    mut client: OwnedMutexGuard<Client>,
    turn: ActiveTurn,
    input: String,
    events: mpsc::UnboundedSender<RuntimeEvent>,
) {
    let mut updates = TurnUpdates::default();
    let reply = client
        .prompt(
            PromptRequest::new(session.id.clone(), vec![input.into()]),
            &turn.cancel,
            |notice| updates.record(notice.update, &events),
        )
        .await;
    let backend = &session.operations.backend;
    let cancelled = turn.cancel.is_cancelled();
    let grace = client.cancel_grace;
    let mut settled = true;
    if cancelled || reply.is_err() {
        let cancel = tokio::time::timeout(grace, backend.cancel_turn(&turn.id)).await;
        settled = matches!(cancel, Ok(Ok(())));
    }
    session.operations.terminals.lock().await.clear();
    let finish = tokio::time::timeout(grace, backend.finish_turn(&turn.id)).await;
    settled &= matches!(finish, Ok(Ok(())));
    let _ = session.operations.permissions.turn.lock().unwrap().take();
    if !settled {
        client.terminate().await;
    }
    let text = updates.text;
    if !text.is_empty() {
        let _ = events.send(RuntimeEvent::OutputDelta {
            stream_id: "assistant".into(),
            sequence: 1,
            delta: text,
        });
    }
    let policy_rejected = settled
        && !cancelled
        && session
            .operations
            .permissions
            .rejected
            .load(Ordering::Acquire);
    drop(client);
    let model_error = match &reply {
        Err(crate::Error::Rpc { error, .. }) => error.data.as_ref().map(|data| &data["modelError"]),
        _ => None,
    };
    let status = model_error.and_then(|model| model["httpStatus"].as_u64());
    let timed_out = model_error.is_some_and(|model| model["timedOut"] == true);
    let ((usage, complete), mut outcome) = match &reply {
        Ok(response) => (
            (session.reported_usage)(response).unwrap_or_default(),
            crate::prompt_outcome(response, cancelled, policy_rejected),
        ),
        Err(crate::Error::Rpc { error, .. }) => {
            let usage = crate::TurnUsage::from_error(error);
            // Some agents also use the ACP auth-required number for general prompt failures.
            let code = match status {
                Some(401 | 403) => "llm_auth",
                Some(404) => "llm_model",
                _ => "acp_prompt_failed",
            };
            ((usage.counts(), usage.complete), Err(code))
        }
        Err(_) => (Default::default(), Err("acp_prompt_failed")),
    };
    if !complete {
        let _ = events.send(RuntimeEvent::Extension {
            namespace: "acp".into(),
            payload: serde_json::json!({"kind":"usage_observation","status":"incomplete"}),
        });
    }
    if !settled || (cancelled && reply.is_err()) {
        outcome = Err("operation_result_unknown");
    }
    let trace = Some(updates.trace.finish(outcome.is_ok()));
    let event = match outcome {
        Ok(outcome) => RuntimeEvent::Completed {
            outcome,
            usage,
            trace,
        },
        Err(code) => RuntimeEvent::Failed {
            error: RuntimeFailure {
                code: code.into(),
                message: match reply {
                    Ok(reply) => format!("ACP stop reason: {:?}", reply.stop_reason),
                    Err(crate::Error::Rpc { error, .. }) => {
                        let code = i32::from(error.code);
                        let mut message =
                            format!("ACP error {code}: {}", (session.redact)(error.message));
                        if let Some(status) = status {
                            message.push_str(&format!(" (HTTP {status})"));
                        }
                        if timed_out {
                            message.push_str(" (model request timed out)");
                        }
                        message
                    }
                    Err(error) => error.to_string(),
                },
                retryable: false,
                details: serde_json::json!({"usage_complete":complete}),
            },
            usage,
            trace,
        },
    };
    let _ = events.send(event);
}

#[cfg(test)]
mod tests;
