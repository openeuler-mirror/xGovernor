use crate::{schema::*, Client, Limits, Permissions};
use async_trait::async_trait;
use platform_agent_support::OperationExecutionExt;
use platform_contracts_agent::*;
use platform_execution::ToolPolicyContext;
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex,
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

/// Configures the Agent process launched for each execution instance.
pub trait AcpAgent: Send + Sync {
    fn kind(&self) -> &str;
    fn command(&self, cwd: &Path, instance: &str) -> Result<Command, RuntimeError>;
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
    agent: A,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
}

struct Session {
    id: SessionId,
    client: Arc<Mutex<Client>>,
    operations: Arc<AcpOperations>,
}

impl<A> AcpRuntime<A> {
    pub fn new(agent: A) -> Self {
        Self {
            agent,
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
        let mut command = self.agent.command(cwd, &request.runtime_id)?;
        let restore = match state {
            Some((transfer, state)) => Some(
                state::Restore::prepare(transfer, &self.agent, cwd, &request.runtime_id, state)
                    .await?,
            ),
            None => None,
        };
        let mut client = Client::spawn(
            &mut command,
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
        let id = match restore {
            Some(restore) => restore.load(&mut client, cwd).await?,
            None => {
                client
                    .new_session(NewSessionRequest::new(cwd))
                    .await
                    .map_err(unavailable)?
                    .session_id
            }
        };
        self.sessions.lock().await.insert(
            request.runtime_id,
            Arc::new(Session {
                id,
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
        let client = session.idle()?;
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
            .export(
                &self.agent,
                &mut client,
                session.operations.cwd(),
                id,
                &session.id,
            )
            .await?;
        RuntimeStateSnapshot::try_new(self.runtime_kind(), 1, &state)
    }
}

fn unsupported_state(capability: &str) -> RuntimeError {
    RuntimeError::UnsupportedCapability {
        capability: capability.into(),
    }
}

async fn run_turn(
    session: Arc<Session>,
    mut client: OwnedMutexGuard<Client>,
    turn: ActiveTurn,
    input: String,
    events: mpsc::Sender<RuntimeEvent>,
) {
    let mut text = String::new();
    let reply = client
        .prompt(
            PromptRequest::new(session.id.clone(), vec![input.into()]),
            &turn.cancel,
            |notice| {
                if let SessionUpdate::AgentMessageChunk(chunk) = notice.update {
                    if let ContentBlock::Text(content) = chunk.content {
                        text.push_str(&content.text);
                    }
                }
            },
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
    let mut usage = RuntimeUsage::default();
    let outcome = reply.ok().and_then(|reply| {
        if let Some(report) = reply.usage {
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
    let failure_code = if settled {
        "acp_prompt_failed"
    } else {
        "operation_result_unknown"
    };
    let event = match outcome.filter(|_| settled) {
        Some(outcome) => RuntimeEvent::Completed {
            outcome,
            usage,
            trace: None,
        },
        None => RuntimeEvent::Failed {
            error: RuntimeFailure {
                code: failure_code.into(),
                message: "ACP turn did not complete".into(),
                retryable: false,
                details: Value::Null,
            },
            usage,
            trace: None,
        },
    };
    let _ = events.send(event).await;
}
