//! ACP v1 over a managed Agent's stdio.
pub use agent_client_protocol_schema::v1 as schema;
pub use wire::{Message, Wire};

use agent_client_protocol_schema::ProtocolVersion;
use async_trait::async_trait;
use schema::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{process::Command, task::JoinSet};
use tokio_util::sync::CancellationToken;
use wire::with_timeout;

mod adapters;
pub use adapters::ModelError;
mod runtime;
pub use runtime::{
    run_standalone, AcpAgent, AcpCommand, AcpRuntime, AcpStateTransfer, TerminalLimits, ToolLimits,
    STANDALONE_TIMEOUT,
};
mod receipt;
mod wire;
pub use receipt::{decode_prompt, prompt_outcome, TurnUsage};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("could not start ACP process: {0}")]
    Spawn(#[from] std::io::Error),
    #[error("{0}")]
    Protocol(&'static str),
    #[error("ACP request timed out")]
    Timeout {
        stderr: String,
        cleanup_confirmed: bool,
    },
    #[error("an ACP request is still outstanding")]
    Busy,
    #[error("ACP connection lost: {reason}")]
    Connection {
        reason: &'static str,
        stderr: String,
        cleanup_confirmed: bool,
    },
    #[error("ACP request failed: {error}")]
    Rpc {
        error: schema::Error,
        stderr: String,
    },
}

#[derive(Default)]
pub struct Limits {
    pub request_timeout: Option<Duration>,
    pub stderr_bytes: Option<usize>,
}

pub enum Operation {
    ReadFile(ReadTextFileRequest),
    WriteFile(WriteTextFileRequest),
    CreateTerminal(CreateTerminalRequest),
    TerminalOutput(TerminalOutputRequest),
    WaitForExit(WaitForTerminalExitRequest),
    KillTerminal(KillTerminalRequest),
    ReleaseTerminal(ReleaseTerminalRequest),
}

#[async_trait]
pub trait Operations: Send + Sync {
    /// Execute an operation in the workspace bound to the request's session.
    async fn operate(&self, operation: Operation) -> Result<Value, schema::Error>;
}

#[async_trait]
pub trait Permissions: Send + Sync {
    async fn decide(
        &self,
        request: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse, schema::Error>;

    /// Observe the permission outcome after its response was written to the Agent.
    fn written(&self, _request: &RequestPermissionRequest, _outcome: &RequestPermissionOutcome) {}
}

type NotificationHandler = Box<dyn FnMut(&str, &str, &Value) + Send>;

/// A client serializes session requests while servicing Agent operations and updates.
pub struct Client {
    wire: Wire,
    cancel_grace: Duration,
    unsettled_effects: usize,
    operations: Arc<dyn Operations>,
    permissions: Arc<dyn Permissions>,
    capabilities: ClientCapabilities,
    notification: Option<NotificationHandler>,
}

impl Client {
    pub fn spawn(
        command: &mut Command,
        limits: Limits,
        secrets: &[&str],
        operations: Arc<dyn Operations>,
        permissions: Arc<dyn Permissions>,
    ) -> Result<Self, Error> {
        let mut wire = Wire::spawn(command, Some((secrets, limits.stderr_bytes)))?;
        wire.request_timeout = limits.request_timeout;
        Ok(Self {
            wire,
            cancel_grace: Duration::from_secs(25),
            unsettled_effects: 0,
            operations,
            permissions,
            capabilities: ClientCapabilities::default(),
            notification: None,
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.wire.pid()
    }

    pub fn alive(&mut self) -> bool {
        self.wire.alive()
    }

    pub async fn terminate(&mut self) -> bool {
        self.wire.terminate().await
    }

    /// Receive session notifications with their originating session ID and method.
    pub fn on_notification(&mut self, handler: impl FnMut(&str, &str, &Value) + Send + 'static) {
        self.notification = Some(Box::new(handler));
    }

    pub async fn initialize(
        &mut self,
        capabilities: ClientCapabilities,
    ) -> Result<InitializeResponse, Error> {
        let request = InitializeRequest::new(ProtocolVersion::V1).client_capabilities(capabilities);
        let response: InitializeResponse = self
            .exchange(AGENT_METHOD_NAMES.initialize, &request)
            .await?;
        if response.protocol_version != ProtocolVersion::V1 {
            return Err(self.wire.failed("unsupported ACP protocol version").await);
        }
        self.capabilities = request.client_capabilities;
        Ok(response)
    }

    pub async fn new_session(
        &mut self,
        request: NewSessionRequest,
    ) -> Result<NewSessionResponse, Error> {
        self.exchange(AGENT_METHOD_NAMES.session_new, request).await
    }

    pub async fn load_session(
        &mut self,
        request: LoadSessionRequest,
        mut update: impl FnMut(SessionNotification),
    ) -> Result<LoadSessionResponse, Error> {
        let session = request.session_id.clone();
        let result = self
            .call(AGENT_METHOD_NAMES.session_load, request, None, |params| {
                if params["sessionId"] == session.0.as_ref() {
                    update(decode(params.clone())?);
                }
                Ok(())
            })
            .await?;
        self.parse_response(result).await
    }

    pub async fn set_config_option(
        &mut self,
        request: SetSessionConfigOptionRequest,
    ) -> Result<SetSessionConfigOptionResponse, Error> {
        self.exchange(AGENT_METHOD_NAMES.session_set_config_option, request)
            .await
    }

    pub async fn close_session(
        &mut self,
        session: SessionId,
    ) -> Result<CloseSessionResponse, Error> {
        self.exchange(
            AGENT_METHOD_NAMES.session_close,
            CloseSessionRequest::new(session),
        )
        .await
    }

    async fn exchange<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: impl Serialize,
    ) -> Result<T, Error> {
        let result = self.extension(method, params).await?;
        self.parse_response(result).await
    }

    async fn parse_response<T: DeserializeOwned>(&mut self, value: Value) -> Result<T, Error> {
        self.wire.finish(decode(value)).await
    }

    /// Call an Agent extension on the same connection while it is idle.
    pub async fn extension(
        &mut self,
        method: &str,
        params: impl Serialize,
    ) -> Result<Value, Error> {
        self.call(method, params, None, |_| Ok(())).await
    }

    /// Stream updates until the Agent returns its stop reason and optional
    /// per-turn usage. Dropping this future with a request outstanding leaves
    /// the connection busy. Use the cancellation token to settle and reuse it.
    pub async fn prompt(
        &mut self,
        request: PromptRequest,
        cancel: &CancellationToken,
        mut update: impl FnMut(SessionNotification),
    ) -> Result<PromptResponse, Error> {
        let session = request.session_id.clone();
        let value = self
            .call(
                AGENT_METHOD_NAMES.session_prompt,
                request,
                Some((&session, cancel)),
                |params| {
                    if params["sessionId"] == session.0.as_ref() {
                        update(decode(params.clone())?);
                    }
                    Ok(())
                },
            )
            .await?;
        self.wire.finish(decode_prompt(value)).await
    }

    async fn call(
        &mut self,
        method: &str,
        params: impl Serialize,
        turn: Option<(&SessionId, &CancellationToken)>,
        update: impl FnMut(&Value) -> Result<(), Error>,
    ) -> Result<Value, Error> {
        let grace = self.cancel_grace;
        let result = {
            let request = with_timeout(
                self.wire.request_timeout,
                self.drive(method, params, turn, update),
            );
            tokio::pin!(request);
            // Include blocked stdin writes, even the cancel notification itself.
            tokio::select! {
                biased;
                _ = async { turn.unwrap().1.cancelled().await }, if turn.is_some() => {
                    with_timeout(Some(grace), request).await
                }
                result = &mut request => result,
            }
        };
        self.wire.finish(result).await
    }

    async fn drive(
        &mut self,
        method: &str,
        params: impl Serialize,
        turn: Option<(&SessionId, &CancellationToken)>,
        mut update: impl FnMut(&Value) -> Result<(), Error>,
    ) -> Result<Value, Error> {
        let id = self.wire.request(method, params).await?;
        let mut replies = JoinSet::new();
        let mut pending = HashMap::<tokio::task::Id, Pending>::new();
        let mut cancelled = false;
        let permission_cancel = CancellationToken::new();
        loop {
            tokio::select! {
                biased;
                _ = async { turn.unwrap().1.cancelled().await }, if turn.is_some() && !cancelled => {
                    self.wire.cancel(&turn.unwrap().0.0).await?;
                    cancelled = true;
                    permission_cancel.cancel();
                }
                message = self.wire.next(id) => match message? {
                    Message::Result(result) => {
                        if !pending.is_empty() {
                            return Err(Error::Protocol("ACP request completed with pending callbacks"));
                        }
                        return result.map_err(|error| self.wire.rpc_error(error));
                    }
                    Message::Update(params) => {
                        update(&params)?;
                        self.notify(CLIENT_METHOD_NAMES.session_update, &params);
                    }
                    Message::Notification { method, params } if method == PROTOCOL_LEVEL_METHOD_NAMES.cancel_request => {
                        let request_id = &params["requestId"];
                        if let Some((&key, callback)) = pending.iter().find(|(_, p)| &p.id == request_id) {
                            if let Some(token) = &callback.before_dispatch {
                                token.cancel();
                            } else {
                                callback.task.abort();
                                let id = pending.remove(&key).unwrap().id;
                                self.wire.respond(id, Err(json!(schema::Error::request_cancelled()))).await?;
                            }
                        }
                    }
                    Message::Notification { method, params } => self.notify(&method, &params),
                    Message::Request { id, method, params } => {
                        if !allows(&self.capabilities, &method) {
                            self.wire.respond(id, Err(json!(schema::Error::method_not_found()))).await?;
                            continue;
                        }
                        if pending.values().any(|callback| callback.id == id) {
                            return Err(Error::Protocol("duplicate ACP callback ID"));
                        }
                        let operations = Arc::clone(&self.operations);
                        let permissions = Arc::clone(&self.permissions);
                        let cancel = if turn.is_some_and(|(session, _)| params["sessionId"] == session.0.as_ref()) {
                            permission_cancel.clone()
                        } else {
                            CancellationToken::new()
                        };
                        let effect = matches!(method.as_str(),
                            "fs/write_text_file" | "terminal/create" | "terminal/kill" | "terminal/release");
                        let before_dispatch = effect.then(CancellationToken::new);
                        let token = before_dispatch.clone();
                        let task = replies.spawn(async move {
                            // Once dispatched, a mutation must return its actual receipt.
                            if token.is_some_and(|token| token.is_cancelled()) {
                                return Reply::Operation(Err(schema::Error::request_cancelled()));
                            }
                            if method == CLIENT_METHOD_NAMES.session_request_permission {
                                permission(permissions.as_ref(), params, &cancel).await
                            } else {
                                Reply::Operation(operate(operations.as_ref(), &method, params).await)
                            }
                        });
                        self.unsettled_effects += usize::from(effect);
                        pending.insert(task.id(), Pending { id, task, before_dispatch });
                    }
                },
                Some(reply) = replies.join_next_with_id(), if !replies.is_empty() => {
                    let task = match &reply { Ok((task, _)) => *task, Err(error) => error.id() };
                    let Some(Pending { id, before_dispatch, .. }) = pending.remove(&task) else { continue };
                    match reply.map_err(|_| Error::Protocol("ACP callback failed"))?.1 {
                        Reply::Operation(result) => self.wire.respond(id, result.map_err(|error| json!(error))).await?,
                        Reply::Permission(request, mut result) => {
                            if cancelled && turn.is_some_and(|(session, _)| session == &request.session_id) {
                                result = Ok(cancelled_permission());
                            }
                            self.wire.respond(id, result.as_ref().map(|response| json!(response)).map_err(|error| json!(error))).await?;
                            if let Ok(response) = result {
                                self.permissions.written(&request, &response.outcome);
                            }
                        }
                    }
                    self.unsettled_effects -= usize::from(before_dispatch.is_some());
                }
            }
        }
    }

    fn notify(&mut self, method: &str, params: &Value) {
        if let (Some(session), Some(handler)) =
            (params["sessionId"].as_str(), &mut self.notification)
        {
            handler(session, method, params);
        }
    }
}

struct Pending {
    id: Value,
    task: tokio::task::AbortHandle,
    before_dispatch: Option<CancellationToken>,
}

enum Reply {
    Operation(Result<Value, schema::Error>),
    Permission(
        Box<RequestPermissionRequest>,
        Result<RequestPermissionResponse, schema::Error>,
    ),
}

async fn permission(
    permissions: &dyn Permissions,
    params: Value,
    cancel: &CancellationToken,
) -> Reply {
    let Ok(request) = serde_json::from_value::<RequestPermissionRequest>(params) else {
        return Reply::Operation(Err(schema::Error::invalid_params()));
    };
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Ok(cancelled_permission()),
        result = permissions.decide(request.clone()) => result,
    };
    Reply::Permission(Box::new(request), result)
}

fn cancelled_permission() -> RequestPermissionResponse {
    RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled)
}

fn allows(capabilities: &ClientCapabilities, method: &str) -> bool {
    match method {
        "fs/read_text_file" => capabilities.fs.read_text_file,
        "fs/write_text_file" => capabilities.fs.write_text_file,
        "terminal/create"
        | "terminal/output"
        | "terminal/wait_for_exit"
        | "terminal/kill"
        | "terminal/release" => capabilities.terminal,
        "session/request_permission" => true,
        _ => false,
    }
}

async fn operate(
    operations: &dyn Operations,
    method: &str,
    params: Value,
) -> Result<Value, schema::Error> {
    let operation = match method {
        "fs/read_text_file" => serde_json::from_value(params).map(Operation::ReadFile),
        "fs/write_text_file" => serde_json::from_value(params).map(Operation::WriteFile),
        "terminal/create" => serde_json::from_value(params).map(Operation::CreateTerminal),
        "terminal/output" => serde_json::from_value(params).map(Operation::TerminalOutput),
        "terminal/wait_for_exit" => serde_json::from_value(params).map(Operation::WaitForExit),
        "terminal/kill" => serde_json::from_value(params).map(Operation::KillTerminal),
        "terminal/release" => serde_json::from_value(params).map(Operation::ReleaseTerminal),
        _ => return Err(schema::Error::method_not_found()),
    }
    .map_err(|_| schema::Error::invalid_params())?;
    operations.operate(operation).await
}

pub(crate) fn decode<T: DeserializeOwned>(params: Value) -> Result<T, Error> {
    serde_json::from_value(params).map_err(|_| Error::Protocol("invalid ACP message payload"))
}
