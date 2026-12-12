mod admission;
mod environment;
mod interaction;
mod operations;
mod policy;
mod turn;
mod wire;

pub use environment::XiaooEnvironment;

use async_trait::async_trait;
use interaction::Form;
use operations::TurnOperations;
use platform_agent_support::{OperationExecutionExt, RuntimeHostError};
use platform_contracts_agent::*;
use platform_contracts_operation::OperationBackend;
use platform_deployment::limits::AgentLimits;
use platform_deployment::model::{verify_binding, BindingMismatch};
use policy::{Role, ToolPolicy};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as SyncMutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard, RwLock};
use tokio_util::sync::CancellationToken;
use wire::{session_id, Wire, EXPORT, FORMAT, IMPORT, PROFILE};

pub const EXT_NAMESPACE: &str = "xiaoo";
pub const LOCAL_BACKEND_ID: &str = "local";
pub const DOCKER_BACKEND_ID: &str = "docker";
pub const E2B_BACKEND_ID: &str = "e2b";
const WORKTREE_BACKEND_ID: &str = "worktree";
const STATE_SCHEMA_VERSION: u32 = 2;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    backend_id: String,
    allow_interaction: Option<bool>,
    system_prompt: Option<String>,
    max_turns: Option<u32>,
    tool_policy: Option<ToolPolicy>,
    discovery: Option<Value>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            backend_id: String::new(),
            allow_interaction: None,
            system_prompt: None,
            max_turns: None,
            tool_policy: None,
            discovery: None,
        }
    }
}

impl Settings {
    fn tools_denied(&self) -> bool {
        self.tool_policy
            .as_ref()
            .is_some_and(ToolPolicy::denies_all)
    }

    fn read(ext: &RuntimeExtensions) -> Result<Self, RuntimeHostError> {
        let Some(value) = ext.get(EXT_NAMESPACE) else {
            return Ok(Self::default());
        };
        let settings: Self = serde_json::from_value(value.clone())
            .map_err(|_| invalid("invalid ext.xiaoo configuration"))?;
        if settings.discovery.as_ref().is_some_and(|discovery| {
            !matches!(discovery.as_object(), Some(discovery) if discovery.values().all(|value| value == false))
        }) {
            return Err(unsupported("xiaoo_discovery").into());
        }
        Ok(settings)
    }
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SessionOptions {
    role: Option<Role>,
    interactive: bool,
}

impl SessionOptions {
    fn new(settings: &Settings, coding: bool) -> Result<Self, RuntimeError> {
        let role = Role::resolve(settings, coding)?;
        let interactive = settings.allow_interaction == Some(true);
        if interactive && !coding {
            return Err(unsupported("xiaoo_interaction_requires_coding"));
        }
        Ok(Self {
            role: (role != Role::default()).then_some(role),
            interactive,
        })
    }

    async fn enable_interaction(
        &self,
        wire: &mut Wire,
        id: &str,
        response: &Value,
    ) -> Result<(), RuntimeError> {
        if self.interactive {
            if !response["configOptions"].as_array().is_some_and(|options| {
                options.iter().any(|option| {
                    option["id"] == "interaction"
                        && option["options"].as_array().is_some_and(|values| {
                            values.iter().any(|value| value["value"] == "interactive")
                        })
                })
            }) {
                return Err(wire::unsupported_installation("interactive form option"));
            }
            wire.select(id, "interaction", "interactive").await?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<DeploymentBinding>,
    logical_root: String,
    coding: bool,
    conversation: Value,
    #[serde(default)]
    options: SessionOptions,
}

impl Snapshot {
    fn decode(state: &RuntimeStateSnapshot) -> Result<Self, RuntimeError> {
        state.validate(EXT_NAMESPACE, STATE_SCHEMA_VERSION)?;
        let mut envelope = state.state.clone();
        if !envelope["model"].is_null() {
            return Err(configuration_conflict());
        }
        if let Some(options) = envelope.get_mut("options").and_then(Value::as_object_mut) {
            options.remove("reasoning");
            if let Some(legacy) = options.remove("alternate_models") {
                if !legacy.as_object().is_some_and(|models| models.is_empty()) {
                    return Err(configuration_conflict());
                }
            }
        }
        let snapshot = serde_json::from_value::<Self>(envelope)
            .map_err(|_| state_error("invalid xiaoO checkpoint envelope"))?;
        validate_conversation(&snapshot.conversation)?;
        Ok(snapshot)
    }
}

pub struct XiaooRuntime {
    executable: PathBuf,
    limits: AgentLimits,
    sessions: RwLock<HashMap<String, Arc<Session>>>,
}

impl Default for XiaooRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl XiaooRuntime {
    pub fn new() -> Self {
        Self::with_executable(
            std::env::var_os("XGOVERNOR_XIAOO_ACP")
                .map(PathBuf::from)
                .or_else(|| platform_agent_support::process::launcher_executable("xiaoo".as_ref()))
                .unwrap_or_else(|| PathBuf::from("xiaoo")),
        )
    }

    pub fn with_executable(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            limits: AgentLimits::default(),
            sessions: RwLock::default(),
        }
    }

    pub fn with_limits(mut self, limits: AgentLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The caller owns the enclosing job deadline and cancellation.
    pub fn with_caller_deadline(executable: impl Into<PathBuf>) -> Self {
        Self::with_executable(executable)
    }

    async fn session(&self, id: &str) -> Result<Arc<Session>, RuntimeError> {
        self.sessions
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| RuntimeError::NotFound {
                runtime_id: id.into(),
            })
    }

    async fn launch_prepared(
        &self,
        prepared: admission::XiaooStart,
        backend: Arc<dyn OperationBackend>,
    ) -> Result<Session, RuntimeError> {
        let admission::XiaooStart {
            workspace,
            binding,
            snapshot,
            coding,
            options,
            config,
            ..
        } = prepared;
        if coding
            && (workspace.access != RuntimeWorkspaceAccess::ReadWrite
                || !matches!(
                    backend.backend_id(),
                    E2B_BACKEND_ID | DOCKER_BACKEND_ID | WORKTREE_BACKEND_ID
                )
                || backend.execution_control().is_none())
        {
            return Err(unsupported("xiaoo_isolated_tool_delegation"));
        }
        let logical_root = match (coding, backend.backend_id()) {
            (true, WORKTREE_BACKEND_ID) => workspace.root.clone(),
            (true, _) => backend.paths().workspace_root().0.clone(),
            (false, _) => "/workspace".into(),
        };
        if !Path::new(&logical_root).is_absolute() || logical_root.contains('\0') {
            return Err(invalid("invalid xiaoO workspace root").into());
        }
        if snapshot
            .as_ref()
            .is_some_and(|state| state.logical_root != logical_root)
        {
            return Err(state_error(
                "restored workspace must keep the original logical root",
            ));
        }
        let root = private_acp_config(&config).await?;
        let mut wire = Wire::spawn(self, root.path()).await?;
        wire.initialize(coding, options.interactive).await?;
        let response = if let Some(snapshot) = snapshot {
            wire.exchange(
                IMPORT,
                json!({"state":snapshot.conversation,"cwd":logical_root,"mcpServers":[]}),
                None,
            )
            .await?
        } else {
            if workspace.metadata.get("url").is_some() {
                if !coding {
                    return Err(unsupported("xiaoo_git_workspace"));
                }
                let git = &workspace.metadata;
                let url = git["url"]
                    .as_str()
                    .ok_or_else(|| invalid("Git workspace URL is missing"))?;
                let subdirectory = git.get("subdirectory").filter(|value| !value.is_null());
                platform_agent_support::git::materialize_git_workspace(
                    backend.as_ref(),
                    url,
                    git["reference"].as_str(),
                    subdirectory.map(|value| value.as_str().unwrap_or_default()),
                )
                .await?;
            }
            wire.exchange(
                "session/new",
                json!({"cwd":logical_root,"mcpServers":[]}),
                None,
            )
            .await?
        };
        let id = session_id(&response)?;
        options
            .enable_interaction(&mut wire, &id, &response)
            .await?;
        Ok(Session {
            wire: Mutex::new(Connection {
                wire,
                id,
                _root: root,
            }),
            binding,
            options,
            logical_root,
            coding,
            backend,
            gate: Arc::default(),
            active: Mutex::default(),
            closing: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
        })
    }
}

struct Connection {
    wire: Wire,
    _root: tempfile::TempDir,
    id: String,
}

struct Active {
    turn_id: String,
    cancel: CancellationToken,
    form: Form,
}

struct Session {
    binding: DeploymentBinding,
    wire: Mutex<Connection>,
    options: SessionOptions,
    logical_root: String,
    coding: bool,
    backend: Arc<dyn OperationBackend>,
    gate: Arc<Mutex<()>>,
    active: Mutex<Option<Active>>,
    closing: AtomicBool,
    poisoned: AtomicBool,
}

impl Session {
    fn claim(&self) -> Result<OwnedMutexGuard<()>, RuntimeError> {
        let gate = self
            .gate
            .clone()
            .try_lock_owned()
            .map_err(|_| RuntimeError::Conflict {
                code: "conflict".into(),
                message: "xiaoO session is busy".into(),
            })?;
        if self.closing.load(Ordering::Acquire) || self.poisoned.load(Ordering::Acquire) {
            return Err(unavailable("xiaoO session is not available"));
        }
        Ok(gate)
    }

    async fn export(&self) -> Result<Snapshot, RuntimeError> {
        let _gate = self.claim()?;
        let mut connection = self.wire.lock().await;
        let id = connection.id.clone();
        let result = connection
            .wire
            .exchange(EXPORT, json!({"sessionId":id}), Some(&self.poisoned))
            .await?;
        let conversation = result
            .get("state")
            .cloned()
            .ok_or_else(|| state_error("ACP export omitted its state"))?;
        validate_conversation(&conversation)?;
        Ok(Snapshot {
            conversation,
            binding: Some(self.binding.clone()),
            logical_root: self.logical_root.clone(),
            coding: self.coding,
            options: self.options.clone(),
        })
    }
}

async fn private_acp_config(config: &str) -> Result<tempfile::TempDir, RuntimeError> {
    let root = platform_agent_support::process::private_tempdir("xiaoo-acp-", None)
        .map_err(|_| unavailable("cannot create private ACP runtime directory"))?;
    platform_agent_support::process::write_private_file(
        &root.path().join("acp.toml"),
        config.as_bytes(),
    )
    .await
    .map_err(|_| unavailable("cannot prepare ACP launcher configuration"))?;
    Ok(root)
}

#[async_trait]
impl platform_agent_acp::AcpAgent for XiaooRuntime {
    fn kind(&self) -> &str {
        "xiaoo"
    }

    fn probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Ok(self)
    }

    fn state_transfer(&self) -> Option<platform_agent_acp::AcpStateTransfer> {
        Some(platform_agent_acp::AcpStateTransfer::Extension {
            export: EXPORT,
            import: IMPORT,
        })
    }

    async fn prepare(
        &self,
        _: &Path,
        _: &str,
        _: &str,
    ) -> Result<platform_agent_acp::AcpCommand, RuntimeError> {
        let executable = self.executable.clone();
        let config = policy::launch_config(None, true, false, self.limits, "ask")?;
        let root = private_acp_config(&config).await?;
        let path = std::env::var_os("XIAOO_CONFIG")
            .map(std::path::absolute)
            .transpose()
            .map_err(|_| unavailable("cannot resolve XIAOO_CONFIG"))?;
        Ok(Box::new(move || {
            let mut command = tokio::process::Command::new(&executable);
            if let Some(path) = &path {
                command.env("XIAOO_CONFIG", path);
            }
            command
                .current_dir(root.path())
                .arg("acp")
                .arg("--config")
                .arg(root.path().join("acp.toml"));
            command
        }))
    }

    fn reported_usage(
        reply: &platform_agent_acp::schema::PromptResponse,
    ) -> Option<(RuntimeUsage, bool)> {
        let report = reply.meta.as_ref()?.get(wire::USAGE)?;
        let input_tokens = report["inputTokens"].as_u64()?;
        let output_tokens = report["outputTokens"].as_u64()?;
        (report["version"] == 1).then_some((
            RuntimeUsage {
                input_tokens,
                output_tokens,
                total_tokens: input_tokens.saturating_add(output_tokens),
            },
            report["status"] == "complete",
        ))
    }
}

#[async_trait]
impl ExecutableProbe for XiaooRuntime {
    fn executable_path(&self) -> &Path {
        &self.executable
    }

    async fn probe_executable(
        &self,
        deadline: Instant,
    ) -> Result<ExecutableIdentity, RuntimeError> {
        let config = policy::launch_config(None, true, false, AgentLimits::default(), "ask")?;
        let root = private_acp_config(&config).await?;
        let mut wire = Wire::spawn(self, root.path()).await?;
        platform_agent_support::process::run_probe(
            &mut wire,
            deadline,
            async |wire| wire.initialize(true, false).await,
            Wire::finish_probe,
        )
        .await?
        .map_err(|_| RuntimeError::DeadlineExceeded {
            message: "xiaoO ACP executable probe timed out".into(),
        })?
    }
}

#[async_trait]
impl AgentRuntime for XiaooRuntime {
    fn agent_driver(&self) -> Result<Box<dyn AgentDriver + '_>, RuntimeError> {
        Ok(Box::new(admission::XiaooDriver(self)))
    }

    fn executable_probe(&self) -> Result<&dyn ExecutableProbe, RuntimeError> {
        Ok(self)
    }

    fn runtime_kind(&self) -> &str {
        EXT_NAMESPACE
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::from([RuntimeCapability::StateExport])
    }

    fn capabilities_for_context(
        &self,
        context: &RuntimeCapabilityContext,
    ) -> BTreeSet<RuntimeCapability> {
        let mut capabilities = self.capabilities();
        if Settings::read(&context.ext).is_ok_and(|settings| {
            !settings.tools_denied() && settings.allow_interaction == Some(true)
        }) {
            capabilities.insert(RuntimeCapability::Interaction);
        }
        capabilities
    }

    async fn verify_restore_state(
        &self,
        _runtime_id: &str,
        state: &RuntimeStateSnapshot,
        binding: &DeploymentBinding,
    ) -> Result<(), RuntimeError> {
        let snapshot = Snapshot::decode(state)?;
        verify_binding(snapshot.binding.as_ref(), binding).map_err(|_| configuration_conflict())
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let driver = admission::XiaooDriver(self);
        let snapshot = request.state.as_ref().map(Snapshot::decode).transpose()?;
        let prepared = admission::XiaooStart::prepare(&request, snapshot, self.limits)?;
        driver
            .probe_executable(Instant::now() + Duration::from_secs(10))
            .await?;
        platform_agent_support::start_prepared_compat(
            &driver,
            &request.runtime_id,
            Box::new(prepared),
            context,
        )
        .await
    }

    async fn attach(&self, id: &str, context: RuntimeExecutionContext) -> Result<(), RuntimeError> {
        let session = self.session(id).await?;
        if !Arc::ptr_eq(&session.backend, &context.operation_backend) {
            return Err(unavailable("xiaoO workspace binding changed"));
        }
        if session.closing.load(Ordering::Acquire) || session.poisoned.load(Ordering::Acquire) {
            return Err(unavailable("xiaoO session is quarantined or closing"));
        }
        let Ok(_gate) = session.gate.try_lock() else {
            return Ok(());
        };
        if session.closing.load(Ordering::Acquire) || session.poisoned.load(Ordering::Acquire) {
            return Err(unavailable("xiaoO session is quarantined or closing"));
        }
        if !session.wire.lock().await.wire.alive() {
            let mut sessions = self.sessions.write().await;
            if sessions
                .get(id)
                .is_some_and(|current| Arc::ptr_eq(current, &session))
            {
                sessions.remove(id);
            }
            return Err(RuntimeError::NotFound {
                runtime_id: id.into(),
            });
        }
        Ok(())
    }

    async fn check_alive(&self, id: &str) -> Result<bool, RuntimeError> {
        let session = self.session(id).await?;
        if session.poisoned.load(Ordering::Acquire) || session.closing.load(Ordering::Acquire) {
            return Ok(false);
        }
        let alive = session
            .wire
            .try_lock()
            .map_or(true, |mut connection| connection.wire.alive());
        Ok(alive)
    }

    async fn stop(&self, id: &str) -> Result<(), RuntimeError> {
        let session = self.session(id).await?;
        {
            let active = session.active.lock().await;
            session.closing.store(true, Ordering::Release);
            if let Some(active) = &*active {
                active.cancel.cancel();
            }
        }
        let _gate = tokio::time::timeout(turn::CLEANUP_TIMEOUT * 2, session.gate.lock())
            .await
            .map_err(|_| unavailable("xiaoO turn cleanup is still in progress"))?;
        let mut connection = session.wire.lock().await;
        if connection.wire.alive() {
            if connection.wire.close_session {
                let id = connection.id.clone();
                let _ = connection
                    .wire
                    .exchange(
                        "session/close",
                        json!({"sessionId":id}),
                        Some(&session.poisoned),
                    )
                    .await;
            }
            connection.wire.terminate().await;
        }
        let mut sessions = self.sessions.write().await;
        if sessions
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, &session))
        {
            sessions.remove(id);
        }
        Ok(())
    }

    async fn submit_turn(
        &self,
        request: RuntimeTurnRequest,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        let session = self.session(&request.runtime_id).await?;
        let gate = session.claim()?;
        verify_binding(Some(&session.binding), &request.binding)
            .map_err(|_| configuration_conflict())?;
        let tools_off = policy::turn_tools_off(&request.ext)?;
        if tools_off && session.coding && !session.wire.lock().await.wire.turn_tool_policy {
            return Err(wire::unsupported_installation("turnToolPolicy"));
        }
        let limits = self
            .limits
            .with_tool_environment(|name| std::env::var_os(name))
            .map_err(|error| invalid(&error))?;
        let cancel = CancellationToken::new();
        let form = Form::new(session.options.interactive);
        {
            let mut active = session.active.lock().await;
            if session.closing.load(Ordering::Acquire) {
                return Err(unavailable("xiaoO session is closing"));
            }
            session
                .backend
                .begin_turn(&request.turn_id)
                .await
                .map_err(|_| unavailable("could not begin branch operation scope"))?;
            *active = Some(Active {
                turn_id: request.turn_id.clone(),
                cancel: cancel.clone(),
                form: form.clone(),
            });
        }
        let (sender, receiver) = mpsc::channel(64);
        let time_limit = self
            .limits
            .turn_timeout_s
            .map(|seconds| Duration::from_secs(seconds.into()));
        tokio::spawn(async move {
            let mut connection = session.wire.lock().await;
            let id = connection.id.clone();
            let operations = Arc::new(TurnOperations::new(
                session.backend.clone(),
                request.turn_id.clone(),
                session.coding,
                Some(session.logical_root.clone()),
                limits,
                cancel.clone(),
            ));
            let mut trace = platform_agent_support::trace::TurnTraceCapture::default();
            let (mut terminal, poisoned) = turn::run(
                &mut connection.wire,
                &id,
                &request,
                operations,
                cancel,
                &sender,
                form,
                tools_off && session.coding,
                time_limit,
                &mut trace,
            )
            .await;
            terminal.set_trace(trace.finish(true));
            if poisoned {
                session.poisoned.store(true, Ordering::Release);
                connection.wire.terminate().await;
            }
            drop(connection);
            *session.active.lock().await = None;
            drop(gate);
            let _ = sender.send(terminal).await;
        });
        Ok(receiver)
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        let session = self.session(&request.runtime_id).await?;
        let active = session.active.lock().await;
        if let Some(active) = active.as_ref().filter(|active| {
            request
                .turn_id
                .as_ref()
                .is_none_or(|id| id == &active.turn_id)
        }) {
            active.cancel.cancel();
        }
        Ok(())
    }

    async fn answer_interaction(
        &self,
        request: RuntimeInteractionRequest,
    ) -> Result<(), RuntimeError> {
        let session = self.session(&request.runtime_id).await?;
        if !session.options.interactive {
            return Err(unsupported("interaction"));
        }
        let active = session.active.lock().await;
        let active = active
            .as_ref()
            .filter(|active| active.turn_id == request.turn_id && !active.cancel.is_cancelled())
            .ok_or_else(|| invalid("xiaoO interaction does not belong to an active turn"))?;
        active.form.answer(request)
    }

    async fn export_state(&self, id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        let snapshot = self.session(id).await?.export().await?;
        RuntimeStateSnapshot::try_new(EXT_NAMESPACE, STATE_SCHEMA_VERSION, &snapshot)
    }

    async fn recent_turn_texts(
        &self,
        id: &str,
        limit: usize,
    ) -> Result<Vec<RecentTurnText>, RuntimeError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let snapshot = self.session(id).await?.export().await?;
        let history = snapshot.conversation["messages"]
            .as_array()
            .ok_or_else(|| state_error("ACP state omitted messages"))?;
        let mut result = Vec::new();
        for msg in history.iter().rev() {
            if let Some(role @ ("user" | "assistant")) = msg["role"].as_str() {
                let text = msg["blocks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                if !text.trim().is_empty() {
                    result.push(RecentTurnText {
                        role: role.into(),
                        text,
                    });
                    if result.len() == limit {
                        break;
                    }
                }
            }
        }
        result.reverse();
        Ok(result)
    }

    async fn load_state(&self, id: &str, state: RuntimeStateSnapshot) -> Result<(), RuntimeError> {
        let snapshot = Snapshot::decode(&state)?;
        let session = self.session(id).await?;
        let _gate = session.claim()?;
        verify_binding(snapshot.binding.as_ref(), &session.binding)
            .map_err(|_| configuration_conflict())?;
        let mut connection = session.wire.lock().await;
        if snapshot.logical_root != session.logical_root
            || snapshot.coding != session.coding
            || snapshot.options != session.options
        {
            return Err(state_error(
                "checkpoint configuration differs from the running xiaoO instance",
            ));
        }
        if !connection.wire.close_session {
            return Err(wire::unsupported_installation("sessionCapabilities.close"));
        }
        let response = connection
            .wire
            .exchange(
                IMPORT,
                json!({"state":snapshot.conversation,"cwd":session.logical_root,"mcpServers":[]}),
                Some(&session.poisoned),
            )
            .await?;
        let new_id = session_id(&response)?;
        if let Err(error) = session
            .options
            .enable_interaction(&mut connection.wire, &new_id, &response)
            .await
        {
            session.poisoned.store(true, Ordering::Release);
            connection.wire.terminate().await;
            return Err(error);
        }
        let previous = connection.id.clone();
        if new_id == previous
            || connection
                .wire
                .exchange(
                    "session/close",
                    json!({"sessionId":previous}),
                    Some(&session.poisoned),
                )
                .await
                .is_err()
        {
            session.poisoned.store(true, Ordering::Release);
            connection.wire.terminate().await;
            return Err(unavailable("could not switch to imported ACP identity"));
        }
        connection.id = new_id;
        Ok(())
    }
}

fn validate_conversation(state: &Value) -> Result<(), RuntimeError> {
    if state["format"] == FORMAT && state["version"] == 1 {
        return Ok(());
    }
    Err(state_error("unsupported xiaoO portable conversation state"))
}

fn configuration_conflict() -> RuntimeError {
    RuntimeError::Conflict {
        code: "conflict".into(),
        message: BindingMismatch.to_string(),
    }
}

fn invalid(message: impl Into<String>) -> RuntimeHostError {
    RuntimeHostError::InvalidRequest {
        message: message.into(),
    }
}

fn unsupported(capability: &str) -> RuntimeError {
    RuntimeError::UnsupportedCapability {
        capability: capability.into(),
    }
}

fn unavailable(message: &str) -> RuntimeError {
    RuntimeError::WorkerUnavailable {
        message: message.into(),
        retryable: false,
    }
}

fn state_error(message: &str) -> RuntimeError {
    RuntimeError::StateCorrupt {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_xiaoo_schema_two_portable_checkpoint() {
        let state: RuntimeStateSnapshot = serde_json::from_str(
            r#"{
            "runtime_kind":"xiaoo","schema_version":2,"state":{
                "logical_root":"/workspace","coding":true,
                "binding":{"version":1,"model_profile":"test","model_revision":1,
                           "backend":"e2b","template":null,"deployment_digest":"fixture"},
                "conversation":{"format":"xiaoo-acp-conversation","version":1,
                                "modelProfile":"active","messages":[],"plan":[],"history":[]}
            }
        }"#,
        )
        .unwrap();
        let snapshot = Snapshot::decode(&state).unwrap();
        assert!(snapshot.coding);
        assert_eq!(snapshot.logical_root, "/workspace");
        assert_eq!(snapshot.binding.unwrap().version, 1);
        assert_eq!(snapshot.conversation["messages"], json!([]));
    }
}
