mod environment;
mod interaction;
mod model;
mod operations;
mod policy;
mod turn;
mod wire;

pub use environment::XiaooEnvironment;

use async_trait::async_trait;
use interaction::Form;
use model::{Credentials, Model, ModelOptions, ModelProfile, ModelSetting, ACTIVE};
use operations::TurnOperations;
use platform_agent_support::{OperationExecutionExt, RuntimeHostError};
use platform_contracts_agent::*;
use platform_contracts_operation::{capability::exec::ExecRequest, OperationBackend};
use policy::{Role, ToolPolicy};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as SyncMutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard, RwLock};
use tokio_util::sync::CancellationToken;
use wire::{session_id, Wire, EXPORT, FORMAT, IMPORT, PROFILE};

pub const SUPPORTED_BUILD_COMMIT: &str = "dfc6aa6b08f05fe30d7834a9fbf3cef662e79192";
pub const SUPPORTED_VERSION: &str = "0.1.0-acp.preview";
pub const EXT_NAMESPACE: &str = "xiaoo";
pub const LOCAL_BACKEND_ID: &str = "local";
pub const DOCKER_BACKEND_ID: &str = "docker";
pub const E2B_BACKEND_ID: &str = "e2b";
const STATE_SCHEMA_VERSION: u32 = 2;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    backend_id: String,
    provider: Option<String>,
    model: Option<String>,
    api_key_env: Option<String>,
    api_base: Option<String>,
    tools_enabled: Option<bool>,
    allow_interaction: Option<bool>,
    system_prompt: Option<String>,
    max_turns: Option<u32>,
    tool_policy: Option<ToolPolicy>,
    model_profiles: BTreeMap<String, ModelSetting>,
    reasoning: ModelOptions,
    discovery: Option<Value>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            backend_id: String::new(),
            provider: None,
            model: None,
            api_key_env: None,
            api_base: None,
            tools_enabled: None,
            allow_interaction: None,
            system_prompt: None,
            max_turns: None,
            tool_policy: None,
            model_profiles: BTreeMap::new(),
            reasoning: ModelOptions::default(),
            discovery: None,
        }
    }
}

impl Settings {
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
        settings.reasoning.validate()?;
        Ok(settings)
    }
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SessionOptions {
    role: Option<Role>,
    interactive: bool,
    reasoning: ModelOptions,
    alternate_models: BTreeMap<String, ModelProfile>,
}

impl SessionOptions {
    fn new(settings: &Settings, coding: bool, model: &Model) -> Result<Self, RuntimeError> {
        let role = Role::resolve(settings, coding)?;
        let interactive = settings.allow_interaction == Some(true);
        if interactive && !coding {
            return Err(unsupported("xiaoo_interaction_requires_coding"));
        }
        Ok(Self {
            role: (role != Role::default()).then_some(role),
            interactive,
            reasoning: settings.reasoning.clone(),
            alternate_models: model::configured_models(settings, model)?,
        })
    }

    fn models(&self, model: &Model) -> BTreeMap<String, ModelProfile> {
        let mut profiles = self.alternate_models.clone();
        profiles.insert(
            ACTIVE.into(),
            ModelProfile {
                model: model.clone(),
                reasoning: self.reasoning.clone(),
            },
        );
        profiles
    }

    fn import_params(&self, state: Value, cwd: &str, profile: &str) -> Value {
        let mut params = json!({"state":state,"cwd":cwd,"mcpServers":[],"modelProfile":profile});
        if self.role.is_some() {
            params["roleProfile"] = json!("session");
        }
        params
    }

    async fn enable_interaction(&self, wire: &mut Wire, id: &str) -> Result<(), RuntimeError> {
        if self.interactive {
            wire.select(id, "interaction", "interactive").await?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    model: Model,
    logical_root: String,
    coding: bool,
    conversation: Value,
    #[serde(default)]
    options: SessionOptions,
}

impl Snapshot {
    fn decode(state: &RuntimeStateSnapshot) -> Result<Self, RuntimeError> {
        state.validate(EXT_NAMESPACE, STATE_SCHEMA_VERSION)?;
        let snapshot = serde_json::from_value::<Self>(state.state.clone())
            .map_err(|_| state_error("invalid xiaoO checkpoint envelope"))?;
        let profile = validate_conversation(&snapshot.conversation)?;
        if profile != ACTIVE && !snapshot.options.alternate_models.contains_key(profile) {
            return Err(state_error("checkpoint model profile is unavailable"));
        }
        Ok(snapshot)
    }
}

pub struct XiaooRuntime {
    executable: PathBuf,
    sessions: RwLock<HashMap<String, Arc<Session>>>,
    starting: SyncMutex<HashSet<String>>,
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
                .unwrap_or_else(|| PathBuf::from("xiaoo")),
        )
    }

    pub fn with_executable(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            sessions: RwLock::default(),
            starting: SyncMutex::default(),
        }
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

    async fn launch_wire(
        &self,
        config: String,
        credentials: &Credentials,
        coding: bool,
        interactive: bool,
    ) -> Result<(tempfile::TempDir, Wire), RuntimeError> {
        let root = tempfile::Builder::new()
            .prefix("xiaoo-acp-")
            .tempdir()
            .map_err(|_| unavailable("cannot create private ACP runtime directory"))?;
        tokio::fs::write(root.path().join("acp.toml"), config)
            .await
            .map_err(|_| unavailable("cannot prepare ACP launcher configuration"))?;
        let wire = Wire::launch(self, root.path(), credentials, coding, interactive).await?;
        Ok((root, wire))
    }

    async fn launch(
        &self,
        request: RuntimeStartRequest,
        backend: Arc<dyn OperationBackend>,
    ) -> Result<Session, RuntimeError> {
        let snapshot = request.state.as_ref().map(Snapshot::decode).transpose()?;
        let settings = Settings::read(&request.ext)?;
        if settings.tools_enabled == Some(false)
            && snapshot.as_ref().is_some_and(|state| state.coding)
        {
            return Err(unsupported("xiaoo_checkpoint_tool_policy_conflict"));
        }
        let coding = snapshot
            .as_ref()
            .map_or(settings.tools_enabled != Some(false), |state| state.coding);
        if coding
            && (request.workspace.access != RuntimeWorkspaceAccess::ReadWrite
                || !matches!(backend.backend_id(), E2B_BACKEND_ID | DOCKER_BACKEND_ID)
                || backend.execution_control().is_none())
        {
            return Err(unsupported("xiaoo_isolated_tool_delegation"));
        }
        let logical_root = if coding {
            backend.paths().workspace_root().0.clone()
        } else {
            "/workspace".into()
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
        let (model, options) = if let Some(saved) = &snapshot {
            (saved.model.clone(), saved.options.clone())
        } else {
            let model = Model::resolve(&settings, request.llm.as_ref(), None)?;
            let options = SessionOptions::new(&settings, coding, &model)?;
            (model, options)
        };
        let models = options.models(&model);
        let profile = if let Some(saved) = &snapshot {
            let profile = validate_conversation(&saved.conversation)?;
            select_model(&models, profile, request.llm.as_ref())?.to_owned()
        } else {
            ACTIVE.to_owned()
        };
        let (config, credentials) =
            model::launch_config(&models, options.role.as_ref(), coding, options.interactive)?;
        let (root, mut wire) = self
            .launch_wire(config, &credentials, coding, options.interactive)
            .await?;
        let response = if let Some(snapshot) = snapshot {
            if model::protected(&snapshot.conversation, &credentials) {
                return Err(state_error(
                    "portable conversation contains a configured credential",
                ));
            }
            wire.exchange(
                IMPORT,
                options.import_params(snapshot.conversation, &logical_root, &profile),
            )
            .await?
        } else {
            if request.workspace.metadata.get("url").is_some() {
                if !coding {
                    return Err(unsupported("xiaoo_git_workspace"));
                }
                materialize_git(backend.as_ref(), &request.workspace.metadata).await?;
            }
            let mut params = json!({"cwd":logical_root,"mcpServers":[]});
            if options.role.is_some() {
                params["_meta"][PROFILE]["roleProfile"] = json!("session");
            }
            wire.exchange("session/new", params).await?
        };
        let id = session_id(&response)?;
        options.enable_interaction(&mut wire, &id).await?;
        let reasoning = models[&profile].reasoning.default_effort().to_owned();
        Ok(Session {
            wire: Mutex::new(Connection {
                wire,
                id,
                reasoning,
            }),
            model,
            models,
            profile: SyncMutex::new(profile),
            policy: options.role.as_ref().map_or_else(
                || Role::default().ceiling(coding),
                |role| role.ceiling(coding),
            ),
            options,
            credentials,
            logical_root,
            coding,
            backend,
            _root: root,
            gate: Arc::default(),
            active: Mutex::default(),
            closing: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
        })
    }
}

struct StartReservation<'a> {
    starting: &'a SyncMutex<HashSet<String>>,
    id: &'a str,
}

impl Drop for StartReservation<'_> {
    fn drop(&mut self) {
        self.starting
            .lock()
            .expect("xiaoO start registry poisoned")
            .remove(self.id);
    }
}

struct Connection {
    wire: Wire,
    id: String,
    reasoning: String,
}

struct Active {
    turn_id: String,
    cancel: CancellationToken,
    form: Form,
}

struct Session {
    wire: Mutex<Connection>,
    model: Model,
    models: BTreeMap<String, ModelProfile>,
    profile: SyncMutex<String>,
    policy: BTreeSet<String>,
    options: SessionOptions,
    credentials: Credentials,
    logical_root: String,
    coding: bool,
    backend: Arc<dyn OperationBackend>,
    _root: tempfile::TempDir,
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

    fn current_profile(&self) -> String {
        self.profile
            .lock()
            .expect("model profile lock poisoned")
            .clone()
    }

    async fn configure_turn(
        &self,
        connection: &mut Connection,
        profile: &str,
        effort: &str,
    ) -> Result<(), RuntimeError> {
        if self.current_profile() != profile {
            connection
                .wire
                .select(&connection.id, "model", profile)
                .await?;
            *self.profile.lock().expect("model profile lock poisoned") = profile.into();
            connection.reasoning = self.models[profile].reasoning.default_effort().into();
        }
        if connection.reasoning != effort {
            connection
                .wire
                .select(&connection.id, "reasoning", effort)
                .await?;
            connection.reasoning = effort.into();
        }
        Ok(())
    }

    async fn export(&self) -> Result<Snapshot, RuntimeError> {
        let _gate = self.claim()?;
        let mut connection = self.wire.lock().await;
        let id = connection.id.clone();
        let result = connection
            .wire
            .exchange(EXPORT, json!({"sessionId":id}))
            .await?;
        let conversation = result
            .get("state")
            .cloned()
            .ok_or_else(|| state_error("ACP export omitted its state"))?;
        if validate_conversation(&conversation)? != self.current_profile() {
            return Err(state_error("ACP export changed model profile"));
        }
        if model::protected(&conversation, &self.credentials) {
            return Err(state_error(
                "portable conversation contains a configured credential",
            ));
        }
        Ok(Snapshot {
            conversation,
            model: self.model.clone(),
            logical_root: self.logical_root.clone(),
            coding: self.coding,
            options: self.options.clone(),
        })
    }
}

#[async_trait]
impl AgentRuntime for XiaooRuntime {
    fn runtime_kind(&self) -> &str {
        EXT_NAMESPACE
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::from([
            RuntimeCapability::StateExport,
            RuntimeCapability::ModelOverride,
            RuntimeCapability::ReasoningControl,
        ])
    }

    fn capabilities_for_context(
        &self,
        context: &RuntimeCapabilityContext,
    ) -> BTreeSet<RuntimeCapability> {
        let mut capabilities = self.capabilities();
        if Settings::read(&context.ext).is_ok_and(|settings| {
            settings.tools_enabled != Some(false) && settings.allow_interaction == Some(true)
        }) {
            capabilities.insert(RuntimeCapability::Interaction);
        }
        capabilities
    }

    fn validate_llm_config(&self, config: Option<&LlmOverrideRequest>) -> Result<(), RuntimeError> {
        config
            .map(Model::validate_override)
            .transpose()
            .map_err(Into::into)
            .map(|_| ())
    }

    async fn probe_llm(&self, request: &RuntimeStartRequest) -> Result<(), RuntimeError> {
        let settings = Settings::read(&request.ext)?;
        let model = Model::resolve(&settings, request.llm.as_ref(), None)?;
        SessionOptions::new(&settings, settings.tools_enabled != Some(false), &model)?;
        let model = ModelProfile {
            model,
            reasoning: ModelOptions::default(),
        };
        let (config, credentials) =
            model::launch_config(&[(ACTIVE.into(), model)].into(), None, false, false)?;
        let (_root, mut wire) = self.launch_wire(config, &credentials, false, false).await?;
        wire.probe().await
    }

    async fn describe_llm(&self, id: &str) -> Result<Option<ResolvedLlmDescriptor>, RuntimeError> {
        let session = self.session(id).await?;
        Ok(Some(
            session.models[&session.current_profile()]
                .model
                .descriptor(),
        ))
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let id = request.runtime_id.clone();
        let sessions = self.sessions.read().await;
        {
            let mut starting = self.starting.lock().expect("xiaoO start registry poisoned");
            if sessions.contains_key(&id) || !starting.insert(id.clone()) {
                return Err(invalid("xiaoO runtime ID already in use").into());
            }
        }
        let _reservation = StartReservation {
            starting: &self.starting,
            id: &id,
        };
        drop(sessions);
        let session = self.launch(request, context.operation_backend).await?;
        self.sessions
            .write()
            .await
            .insert(id.clone(), Arc::new(session));
        Ok(())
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
            let id = connection.id.clone();
            let _ = connection
                .wire
                .exchange("session/close", json!({"sessionId":id}))
                .await;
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
        if request.ext.contains_key("xgovernor.turn_token_budget") {
            return Err(unsupported("turn_token_budget"));
        }
        let session = self.session(&request.runtime_id).await?;
        let gate = session.claim()?;
        let current = session.current_profile();
        let profile = select_model(&session.models, &current, request.llm.as_ref())?.to_owned();
        let model = &session.models[&profile];
        let effort = request
            .reasoning_effort
            .as_deref()
            .map(model::reasoning_id)
            .transpose()?
            .unwrap_or_else(|| model.reasoning.default_effort())
            .to_owned();
        if !model.reasoning.supports(&effort) {
            return Err(unsupported("reasoning_effort"));
        }
        let tools = policy::turn_tools(&request.ext, &session.policy)?;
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
        tokio::spawn(async move {
            let mut connection = session.wire.lock().await;
            let id = connection.id.clone();
            let operations = Arc::new(TurnOperations::new(
                session.backend.clone(),
                request.turn_id.clone(),
                session.coding,
                cancel.clone(),
            ));
            let configured = session
                .configure_turn(&mut connection, &profile, &effort)
                .await;
            let (terminal, poisoned) = turn::run(
                &mut connection.wire,
                &id,
                &request,
                operations,
                cancel,
                &session.credentials,
                &sender,
                form,
                tools,
                configured,
            )
            .await;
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
        active.form.answer(request, &session.credentials)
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
                        text: text.chars().take(8000).collect(),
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
        if snapshot.logical_root != session.logical_root
            || snapshot.coding != session.coding
            || snapshot.model != session.model
            || snapshot.options != session.options
        {
            return Err(state_error(
                "checkpoint configuration differs from the running xiaoO instance",
            ));
        }
        if model::protected(&snapshot.conversation, &session.credentials) {
            return Err(state_error(
                "portable conversation contains a configured credential",
            ));
        }
        let profile = validate_conversation(&snapshot.conversation)?.to_owned();
        let mut connection = session.wire.lock().await;
        let response = connection
            .wire
            .exchange(
                IMPORT,
                session.options.import_params(
                    snapshot.conversation,
                    &session.logical_root,
                    &profile,
                ),
            )
            .await?;
        let new_id = session_id(&response)?;
        if let Err(error) = session
            .options
            .enable_interaction(&mut connection.wire, &new_id)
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
                .exchange("session/close", json!({"sessionId":previous}))
                .await
                .is_err()
        {
            session.poisoned.store(true, Ordering::Release);
            connection.wire.terminate().await;
            return Err(unavailable("could not switch to imported ACP identity"));
        }
        connection.id = new_id;
        connection.reasoning = session.models[&profile].reasoning.default_effort().into();
        *session.profile.lock().expect("model profile lock poisoned") = profile;
        Ok(())
    }
}

async fn materialize_git(
    backend: &dyn OperationBackend,
    metadata: &Value,
) -> Result<(), RuntimeError> {
    let url = metadata["url"]
        .as_str()
        .filter(|s| s.starts_with("https://"))
        .ok_or_else(|| invalid("xiaoO Git workspace requires HTTPS"))?;
    let url = reqwest::Url::parse(url).map_err(|_| invalid("invalid Git workspace URL"))?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid("Git workspace URL must not carry credentials").into());
    }
    let mut args = vec!["clone".to_owned()];
    if let Some(reference) = metadata["reference"].as_str() {
        args.extend(["--branch".into(), reference.into()]);
    }
    args.extend([
        "--".into(),
        url.into(),
        backend.paths().workspace_root().0.clone(),
    ]);
    let result = backend
        .exec()
        .exec(ExecRequest {
            command: "git".into(),
            args,
            timeout_ms: Some(120_000),
            ..Default::default()
        })
        .await
        .map_err(|_| unavailable("xiaoO Git workspace clone failed"))?;
    if result.exit_code != Some(0) || result.timed_out {
        return Err(unavailable("xiaoO Git workspace clone failed"));
    }
    Ok(())
}

fn validate_conversation(state: &Value) -> Result<&str, RuntimeError> {
    if state["format"] == FORMAT && state["version"] == 1 {
        if let Some(profile) = state["modelProfile"]
            .as_str()
            .filter(|id| model::valid_profile_id(id))
        {
            return Ok(profile);
        }
    }
    Err(state_error("unsupported xiaoO portable conversation state"))
}

fn select_model<'a>(
    models: &'a BTreeMap<String, ModelProfile>,
    current: &'a str,
    settings: Option<&LlmOverrideRequest>,
) -> Result<&'a str, RuntimeError> {
    let Some(settings) = settings else {
        return Ok(current);
    };
    let existing = &models[current].model;
    let requested = Model::resolve(&Settings::default(), Some(settings), Some(existing.clone()))?;
    if requested == *existing {
        return Ok(current);
    }
    let mut matches = models
        .iter()
        .filter(|(_, profile)| profile.model == requested);
    let (id, _) = matches
        .next()
        .ok_or_else(|| unsupported("model_override"))?;
    if matches.next().is_some() {
        return Err(invalid("xiaoO model override matches multiple approved profiles").into());
    }
    Ok(id)
}

fn contains_secret(value: &Value, secret: &str) -> bool {
    match value {
        Value::String(text) => text.contains(secret),
        Value::Array(values) => values.iter().any(|value| contains_secret(value, secret)),
        Value::Object(values) => values
            .iter()
            .any(|(key, value)| key.contains(secret) || contains_secret(value, secret)),
        Value::Number(_) | Value::Bool(_) | Value::Null => value.to_string().contains(secret),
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
    fn credential_scan_checks_nested_json_scalar_encodings() {
        let data = json!({"items": [123456, true, null]});
        for credential in ["123456", "true", "null"] {
            assert!(contains_secret(&data, credential));
        }
        assert!(!contains_secret(&data, "unrelated-key"));
    }
}
