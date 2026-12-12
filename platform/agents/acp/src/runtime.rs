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
pub use state::AcpStateTransfer;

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
    fn reported_usage(_reply: &PromptResponse) -> Option<(RuntimeUsage, bool)> {
        None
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
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

struct Session {
    id: SessionId,
    launch: AcpCommand,
    options: Mutex<Vec<SessionConfigOption>>,
    reported_usage: fn(&PromptResponse) -> Option<(RuntimeUsage, bool)>,
    client: Arc<Mutex<Client>>,
    operations: Arc<AcpOperations>,
}

impl<A> AcpRuntime<A> {
    pub fn new(agent: A) -> Self {
        Self {
            agent,
            defaults: OnceLock::new(),
            sessions: Mutex::default(),
        }
    }

    async fn session(&self, id: &str) -> Result<Arc<Session>, RuntimeError> {
        self.sessions
            .lock()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| RuntimeError::NotFound {
                runtime_id: id.into(),
            })
    }
}

impl Session {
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

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let state = if let Some(state) = &request.state {
            let transfer = self
                .agent
                .state_transfer()
                .ok_or_else(|| unsupported_state("state_import"))?;
            state.validate(self.runtime_kind(), 1)?;
            Some((transfer, &state.state))
        } else {
            None
        };
        let permissions = Arc::<AcpPermissions>::default();
        let operations = Arc::new(AcpOperations {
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
        self.sessions.lock().await.insert(
            request.runtime_id,
            Arc::new(Session {
                id,
                launch,
                options: Mutex::new(options),
                reported_usage: A::reported_usage,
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
            .map_or(true, |client| client.pid().is_some()))
    }

    async fn stop(&self, id: &str) -> Result<(), RuntimeError> {
        self.cancel(RuntimeCancelRequest {
            runtime_id: id.into(),
            turn_id: None,
        })
        .await?;
        let session = self.session(id).await?;
        if !session.client.lock().await.terminate().await {
            return Err(unavailable("ACP process cleanup unconfirmed"));
        }
        self.sessions.lock().await.remove(id);
        Ok(())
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
        let (events, receiver) = mpsc::channel(64);
        tokio::spawn(run_turn(session, client, turn, request.text, events));
        Ok(receiver)
    }

    async fn answer_interaction(&self, _: RuntimeInteractionRequest) -> Result<(), RuntimeError> {
        Err(RuntimeError::UnsupportedCapability {
            capability: "interaction".into(),
        })
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        let session = self.session(&request.runtime_id).await?;
        let active = session.operations.permissions.turn.lock().unwrap();
        if let Some(turn) = active
            .as_ref()
            .filter(|turn| request.turn_id.as_ref().is_none_or(|id| id == &turn.id))
        {
            session
                .operations
                .backend
                .block_turn(&turn.id)
                .map_err(unavailable)?;
            turn.cancel.cancel();
        }
        Ok(())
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
    fn record(&mut self, update: SessionUpdate, events: &mpsc::Sender<RuntimeEvent>) {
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
            let _ = events.try_send(RuntimeEvent::ToolActivity {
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
    events: mpsc::Sender<RuntimeEvent>,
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
    if cancelled || reply.is_err() {
        let _ = backend.cancel_turn(&turn.id).await;
    }
    session.operations.terminals.lock().await.clear();
    let settled = backend.finish_turn(&turn.id).await.is_ok();
    let _ = session.operations.permissions.turn.lock().unwrap().take();
    if !settled {
        client.terminate().await;
    }
    let text = updates.text;
    if !text.is_empty() {
        let _ = events
            .send(RuntimeEvent::OutputDelta {
                stream_id: "assistant".into(),
                sequence: 1,
                delta: text,
            })
            .await;
    }
    let policy_rejected = settled
        && !cancelled
        && session
            .operations
            .permissions
            .rejected
            .load(Ordering::Acquire);
    drop(client);
    let (mut usage, mut complete) = reply
        .as_ref()
        .ok()
        .and_then(session.reported_usage)
        .unwrap_or_default();
    let outcome = reply.ok().and_then(|reply| {
        if let Some(report) = reply.usage {
            complete = true;
            usage = RuntimeUsage {
                input_tokens: report.input_tokens,
                output_tokens: report.output_tokens,
                total_tokens: report.total_tokens,
            };
        }
        Some(match reply.stop_reason {
            _ if cancelled => RuntimeTurnOutcome::Cancelled,
            StopReason::EndTurn | StopReason::Cancelled if policy_rejected => {
                RuntimeTurnOutcome::PolicyRejected
            }
            StopReason::EndTurn => RuntimeTurnOutcome::Complete,
            StopReason::Cancelled => RuntimeTurnOutcome::Cancelled,
            StopReason::MaxTokens => RuntimeTurnOutcome::ModelOutputLimit,
            StopReason::MaxTurnRequests => RuntimeTurnOutcome::MaxTurns,
            _ => return None,
        })
    });
    if !complete {
        let _ = events
            .send(RuntimeEvent::Extension {
                namespace: "acp".into(),
                payload: serde_json::json!({"kind":"usage_observation","status":"incomplete"}),
            })
            .await;
    }
    let failure_code = if settled {
        "acp_prompt_failed"
    } else {
        "operation_result_unknown"
    };
    let trace = Some(updates.trace.finish(settled && outcome.is_some()));
    let event = match outcome.filter(|_| settled) {
        Some(outcome) => RuntimeEvent::Completed {
            outcome,
            usage,
            trace,
        },
        None => RuntimeEvent::Failed {
            error: RuntimeFailure {
                code: failure_code.into(),
                message: "ACP turn did not complete".into(),
                retryable: false,
                details: serde_json::json!({"usage_complete":complete}),
            },
            usage,
            trace,
        },
    };
    let _ = events.send(event).await;
}
