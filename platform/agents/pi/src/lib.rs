mod admission;
pub mod bridge;
mod process_reaper;
mod session_directory;
mod session_file;
mod version;
pub mod worker;

use platform_agent_support::{process::ControlledChild, OperationExecutionExt};
pub use worker::run_worker_from_env;

use async_trait::async_trait;
use bridge::Bridge;
use platform_agent_support::{
    ExecutionEnvironment, ExecutionEnvironmentNormalizer, ExecutionEnvironmentRequest,
    IsolationBoundary, IsolationFacts, NetworkIsolation, RuntimeHostError, SandboxCapability,
    WorkspaceSource,
};
use platform_contracts_agent::{
    decode_worker_response, worker_error_event, RuntimeCancelRequest, RuntimeFailure,
    WorkerRequest, WorkerResponse,
};
use platform_contracts_agent::{
    AgentRuntime, RecentTurnText, RuntimeCapability, RuntimeCapabilityContext, RuntimeEvent,
    RuntimeEventReceiver, RuntimeExecutionContext,
    RuntimeInteractionRequest as RuntimeInteractionInput, RuntimeStartRequest,
    RuntimeTurnRequest as RuntimeTurnInput,
};
use platform_contracts_agent::{
    ResolvedLlmDescriptor, RuntimeError, RuntimeStateSnapshot, RuntimeWorkspace,
    RuntimeWorkspaceAccess,
};
use platform_contracts_agent::{RuntimeExtensions, RuntimeInteractionAnswer, RuntimeUsage};
use platform_contracts_operation::OperationBackend;
use platform_deployment::limits::AgentLimits;
use platform_deployment::model::{validate_capabilities, verify_binding, BindingMismatch};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, watch, Mutex, RwLock};
use uuid::Uuid;

/// Namespaced `ext` key this adapter reads its bootstrap config from,
/// matching the "runtime-specific input belongs in namespaced ext bags"
/// convention documented on `platform_contracts_agent::RuntimeExtensions`. As of the
/// bridge-backed architecture (see the module doc), presence of this
/// namespace is now **mandatory** — `backend_id` names which of this
/// `PiRuntime`'s composed `InstanceManager`s should provision the sandbox
/// Pi's tools will be routed to, mirroring `runtime-local`'s
/// `read_local_runtime_ext` fail-closed pattern exactly (a missing/empty
/// `backend_id` is meaningless: there is no sandbox to attach the bridge to
/// without it).
pub const EXT_NAMESPACE: &str = "runtime_pi";

pub const PI_EXECUTABLE_ENV: &str = "XGOVERNOR_PI_EXECUTABLE";
pub const PI_NODE_ENV: &str = "XGOVERNOR_PI_NODE";
pub const PI_EXTENSION_DIR_ENV: &str = "XGOVERNOR_PI_EXTENSION_DIR";

const DEFAULT_PI_EXECUTABLE: &str = "pi";
const PI_EXTENSION_INSTALL_DIR: &str = "share/xgovernor/pi-extension";

/// Pi RPC dialog methods that expect an `extension_ui_response` reply. Every
/// other `extension_ui_request` method (`notify`, `setStatus`, `setWidget`,
/// `setTitle`, `set_editor_text`, ...) is fire-and-forget and is surfaced as
/// an `Extension` event instead of an `InteractionRequested` one, since there
/// is nothing for `answer_interaction` to reply to.
const DIALOG_METHODS: &[&str] = &["select", "confirm", "input", "editor"];

/// How long `cancel` lets the worker's cooperative abort run before the
/// supervisor force-kills it. The abort itself is a single stdin write, so
/// this only bounds how long a wedged LLM HTTP read can keep the turn (and
/// the session's single-turn gate) pinned.
const DEFAULT_CANCEL_GRACE: Duration = Duration::from_secs(5);
const TURN_CLEANUP_LIMIT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Deserialize)]
struct PiRuntimeExt {
    /// Which of this `PiRuntime`'s composed `InstanceManager`s should
    /// provision the sandbox backing this session. Mandatory: see
    /// [`EXT_NAMESPACE`]'s doc for why a default/fallback would be
    /// meaningless here.
    backend_id: String,
    #[serde(flatten)]
    role: PiRoleConfig,
}

/// Per-session defaults and per-turn overrides. Persisted separately from Pi history.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct PiRoleConfig {
    #[serde(default)]
    system_prompt: Option<String>,
    #[serde(default)]
    max_turns: Option<u32>,
    #[serde(default)]
    tools_enabled: Option<bool>,
    #[serde(default)]
    tool_policy: ToolPolicy,
}

const SANDBOX_TOOLS: &[&str] = &["read", "write", "edit", "bash", "ls", "find", "grep"];

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolPolicy {
    #[serde(default)]
    allow: Option<BTreeSet<String>>,
    #[serde(default)]
    deny: Option<BTreeSet<String>>,
}

fn reject_launch_overrides(value: &Value) -> Result<(), RuntimeHostError> {
    for field in ["executable", "extension_dir", "discovery"] {
        if value.get(field).is_some() {
            return Err(RuntimeHostError::InvalidRequest {
                message: format!("runtime_pi.{field} is not accepted"),
            });
        }
    }
    Ok(())
}

const PI_ROLE_FILE: &str = "xgovernor-role.json";
impl PiRoleConfig {
    fn validate(&self) -> Result<(), RuntimeHostError> {
        for name in self
            .tool_policy
            .allow
            .iter()
            .chain(self.tool_policy.deny.iter())
            .flatten()
        {
            if !SANDBOX_TOOLS.contains(&name.as_str()) {
                return Err(RuntimeHostError::InvalidRequest {
                    message: format!("unknown Pi bridge tool: {name}"),
                });
            }
        }
        if self.max_turns == Some(0) {
            return Err(RuntimeHostError::InvalidRequest {
                message: "max_turns must be positive".into(),
            });
        }
        Ok(())
    }
    fn merge(&mut self, next: Self) {
        if next.system_prompt.is_some() {
            self.system_prompt = next.system_prompt;
        }
        if next.max_turns.is_some() {
            self.max_turns = next.max_turns;
        }
        if next.tool_policy.allow.is_some() {
            self.tool_policy.allow = next.tool_policy.allow;
        }
        if next.tool_policy.deny.is_some() {
            self.tool_policy.deny = next.tool_policy.deny;
        }
        if next.tools_enabled.is_some() {
            self.tools_enabled = next.tools_enabled;
        }
    }
}
async fn read_role(dir: &std::path::Path) -> Result<PiRoleConfig, RuntimeHostError> {
    match tokio::fs::read(dir.join(PI_ROLE_FILE)).await {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| RuntimeHostError::InvalidRequest {
            message: format!("invalid Pi role state: {e}"),
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(PiRoleConfig::default()),
        Err(e) => Err(RuntimeHostError::Unavailable {
            message: e.to_string(),
        }),
    }
}
async fn write_role(dir: &std::path::Path, role: &PiRoleConfig) -> Result<(), RuntimeHostError> {
    role.validate()?;
    private_write(
        &dir.join(PI_ROLE_FILE),
        &serde_json::to_vec(role).expect("role is serializable"),
    )
    .await
}

fn deployment_path(name: &str) -> std::io::Result<Option<PathBuf>> {
    let path = std::env::var_os(name).map(PathBuf::from);
    if path.as_ref().is_some_and(|path| !path.is_absolute()) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{name} requires an absolute path"),
        ));
    }
    Ok(path)
}

fn installed_node() -> std::io::Result<Option<tempfile::TempDir>> {
    use std::os::unix::fs::PermissionsExt;
    let executable = |path: &Path| {
        path.metadata()
            .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
    };
    let configured = deployment_path(PI_NODE_ENV)?;
    let node = match configured {
        Some(path) if executable(&path) => path,
        Some(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "XGOVERNOR_PI_NODE must identify an executable file",
            ))
        }
        None => match std::env::var_os("PATH")
            .into_iter()
            .flat_map(|paths| {
                std::env::split_paths(&paths)
                    .filter(|path| path.is_absolute())
                    .map(|path| path.join("node"))
                    .collect::<Vec<_>>()
            })
            .find(|path| executable(path))
        {
            Some(path) => path,
            None => return Ok(None),
        },
    };
    let directory = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    std::os::unix::fs::symlink(node.canonicalize()?, directory.path().join("node"))?;
    Ok(Some(directory))
}

fn installed_extension_dir(executable: &Path) -> std::io::Result<PathBuf> {
    executable
        .parent()
        .and_then(Path::parent)
        .map(|prefix| prefix.join(PI_EXTENSION_INSTALL_DIR))
        .ok_or_else(|| {
            std::io::Error::other("cannot determine the Pi extension installation prefix")
        })
}

const LOCAL_BACKEND_ID: &str = "local";
const E2B_BACKEND_ID: &str = "e2b";
const DOCKER_BACKEND_ID: &str = "docker";
const E2B_WORKSPACE_ROOT: &str = "/home/user/workspace";
const PI_LLM_STATE_FILE: &str = ".xgovernor-llm.json";
pub const PI_WORKER_ENV: &str = "XGOVERNOR_PI_WORKER";

/// Per-session Pi model selection and capability overrides. This is deliberately
/// provider-neutral: `provider` and `model` are passed through exactly as the
/// caller selected them. When `api_base` is present, the bundled extension
/// registers that endpoint with its explicit protocol (Chat Completions by default) before selecting
/// the model; otherwise Pi's built-in provider catalogue is used.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PiLlmConfig {
    provider: String,
    model: String,
    #[serde(default)]
    api_base: Option<String>,
    #[serde(default)]
    api: Option<platform_contracts_agent::LlmApi>,
    #[serde(default)]
    capabilities: Option<platform_contracts_agent::LlmCapabilities>,
    #[serde(default)]
    api_key: Option<String>,
    credential_source: String,
}

impl std::fmt::Debug for PiLlmConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PiLlmConfig")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("api_key", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl PiLlmConfig {
    fn from_deployment(
        model: &platform_contracts_agent::ResolvedModel,
    ) -> Result<Self, RuntimeHostError> {
        if model.provider.trim().is_empty() || model.model.trim().is_empty() {
            return Err(RuntimeHostError::InvalidRequest {
                message: "Pi model provider and name are required".into(),
            });
        }
        if let Some(capabilities) = &model.capabilities {
            validate_capabilities(capabilities).map_err(|message| {
                RuntimeHostError::InvalidRequest {
                    message: message.into(),
                }
            })?;
        }
        let key = model
            .credential
            .as_str()
            .ok()
            .filter(|key| !key.is_empty())
            .ok_or_else(|| RuntimeHostError::InvalidRequest {
                message: "Invalid deployment model credential".into(),
            })?;
        Ok(Self {
            provider: model.provider.clone(),
            model: model.model.clone(),
            api: Some(model.api),
            capabilities: model.capabilities.clone(),
            api_base: Some(model.api_base.clone()),
            api_key: Some(key.to_owned()),
            credential_source: "deployment".into(),
        })
    }

    fn descriptor(&self) -> ResolvedLlmDescriptor {
        ResolvedLlmDescriptor {
            provider: self.provider.clone(),
            model: self.model.clone(),
            api_base: self.api_base.clone(),
            api: self.api,
            capabilities: self.capabilities.clone(),
            credential_source: self.credential_source.clone(),
        }
    }
}

async fn private_write(path: &std::path::Path, bytes: &[u8]) -> Result<(), RuntimeHostError> {
    platform_agent_support::process::write_private_file(path, bytes)
        .await
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!("private configuration write failed: {error}"),
        })
}

fn deployment_model(
    model: Option<&platform_contracts_agent::ResolvedModel>,
) -> Result<Option<PiLlmConfig>, RuntimeHostError> {
    model.map(PiLlmConfig::from_deployment).transpose()
}

async fn persist_llm_config(
    session_dir: &std::path::Path,
    config: &PiLlmConfig,
) -> Result<(), RuntimeHostError> {
    if config.credential_source == "deployment" {
        return Ok(());
    }
    let mut stored = config.clone();
    if stored.credential_source.starts_with("env:") {
        stored.api_key = None;
    }
    let bytes = serde_json::to_vec(&stored).expect("PiLlmConfig always serializes");
    private_write(&session_dir.join(PI_LLM_STATE_FILE), &bytes).await
}

async fn load_llm_config(
    session_dir: &std::path::Path,
) -> Result<Option<PiLlmConfig>, RuntimeHostError> {
    let path = session_dir.join(PI_LLM_STATE_FILE);
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(RuntimeHostError::Unavailable {
                message: format!("failed to read pi session llm configuration: {error}"),
            })
        }
    };
    serde_json::from_slice::<PiLlmConfig>(&bytes)
        .map(|mut config| {
            if let Some(name) = config.credential_source.strip_prefix("env:") {
                config.api_key = std::env::var(name).ok();
            }
            Some(config)
        })
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!(
                "pi session llm configuration '{}' is corrupt: {error}",
                path.display()
            ),
        })
}

async fn configure_pi_launch(
    command: &mut Command,
    session_dir: &std::path::Path,
    config: Option<&PiLlmConfig>,
    select_model: bool,
    limits: Option<AgentLimits>,
) -> Result<(), RuntimeHostError> {
    if config.is_none() && limits.is_none() {
        return Ok(());
    }
    let agent_dir = session_dir.join(".pi-agent");
    match platform_agent_support::process::create_private_dir(&agent_dir).await {
        Ok(()) => {}
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && tokio::fs::symlink_metadata(&agent_dir)
                    .await
                    .is_ok_and(|metadata| metadata.is_dir()) => {}
        Err(error) => {
            return Err(RuntimeHostError::Unavailable {
                message: format!("could not prepare Pi agent configuration directory: {error}"),
            });
        }
    }
    command.env("PI_CODING_AGENT_DIR", &agent_dir);
    if let Some(limits) = limits {
        // Give the provider transport a single retry allowance. The outer
        // Pi agent retry loop would otherwise retry an exhausted allowance.
        let limits = limits
            .with_retry_environment()
            .map_err(|message| RuntimeHostError::InvalidRequest { message })?;
        let mut provider = json!({"maxRetries": limits.retries()});
        if let Some(seconds) = limits.model_timeout_s {
            provider["timeoutMs"] = json!(u64::from(seconds) * 1000);
        }
        private_write(
            &agent_dir.join("settings.json"),
            &serde_json::to_vec(&json!({"retry": {"enabled": false, "provider": provider}}))
                .unwrap(),
        )
        .await?;
        if let Some(ms) = limits.command_timeout_ms(None) {
            command.env("XGOVERNOR_PI_COMMAND_TIMEOUT_MS", ms.to_string());
        }
        command.env(
            "XGOVERNOR_PI_TOOL_LIMITS",
            serde_json::to_string(&limits).expect("serialize agent limits"),
        );
    }
    let Some(config) = config else { return Ok(()) };
    if select_model {
        command
            .arg("--provider")
            .arg(&config.provider)
            .arg("--model")
            .arg(&config.model);
    }
    // Pi resolves apiKey strings through its environment. Never put credentials
    // in argv or models.json, including when the caller used an inline override.
    if config.api_key.is_some() || config.api_base.is_some() {
        command.env(
            "XGOVERNOR_PI_MODEL_API_KEY",
            config.api_key.as_deref().unwrap_or("xgovernor-keyless"),
        );
    } else {
        command.env_remove("XGOVERNOR_PI_MODEL_API_KEY");
    }
    let mut provider = json!({});
    if config.api_key.is_some() || config.api_base.is_some() {
        provider["apiKey"] = json!("${XGOVERNOR_PI_MODEL_API_KEY}");
    }
    if let Some(base) = &config.api_base {
        provider["baseUrl"] = json!(base);
        provider["api"] = json!(config
            .api
            .unwrap_or(platform_contracts_agent::LlmApi::OpenaiCompletions));
        provider["models"] = json!([{"id":config.model}]);
    }
    let models = if provider.as_object().is_some_and(|p| p.is_empty()) {
        json!({"providers":{}})
    } else {
        json!({"providers":{config.provider.clone():provider}})
    };
    private_write(
        &agent_dir.join("models.json"),
        &serde_json::to_vec_pretty(&models).unwrap(),
    )
    .await?;
    persist_llm_config(session_dir, config).await?;
    // Private bootstrap input for the shared extension model resolver. Environment
    // credentials stay out of this file and are supplied through the child env.
    if config.credential_source != "deployment" {
        command.env(
            "XGOVERNOR_PI_LLM_CONFIG",
            session_dir.join(PI_LLM_STATE_FILE),
        );
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct GitWorkspaceMetadata {
    url: String,
    #[serde(default)]
    reference: Option<String>,
    #[serde(default)]
    subdirectory: Option<String>,
}

/// `PiRuntime`'s private shape for the `state` blob it writes into
/// `SessionRecord.runtime` (`RuntimeStateSnapshot.state`) — see
/// `platform/docs/pi_session_restore_plan.md` §1.1. Nothing outside this crate ever
/// interprets this shape; `application.rs` only ever handles the opaque
/// `RuntimeStateSnapshot` wrapper produced by [`PiPersistedState::into_opaque`].
///
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct PiPersistedState {
    #[serde(default)]
    binding: Option<platform_contracts_agent::DeploymentBinding>,
    backend_id: String,
    /// Absolute path of the per-`runtime_id` `--session-dir` this instance's
    /// `pi` process was (or, on restore, will be) spawned with.
    pi_session_dir: String,
    #[serde(default)]
    runtime_id: Option<String>,
    /// The `WorkspaceFacts.metadata` blob this session opened with (e.g. git
    /// clone parameters), stashed verbatim for a future explicit-rebuild path
    /// (`platform/docs/pi_session_restore_plan.md` §4.3 / risk #3). Phase 1 only
    /// stores this; nothing reads it back yet.
    #[serde(default)]
    workspace_metadata: Value,
    /// Embedded immutable history only for checkpoint exports; never a live path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint: Option<PiCheckpoint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct PiCheckpoint {
    session_jsonl: Option<String>,
    llm_config_ref: Option<String>,
    llm_config: Option<PiLlmConfig>,
    role: PiRoleConfig,
}

/// Bump whenever [`PiPersistedState`]'s shape changes. `from_opaque` fails
/// closed on any version it doesn't recognize (`platform/docs/pi_session_restore_plan.md`
/// §1.1) rather than guessing at a shape it was never told about.
const PI_PERSISTED_STATE_SCHEMA_VERSION: u32 = 2;

fn verify_pi_binding(
    stored: Option<&platform_contracts_agent::DeploymentBinding>,
    current: &platform_contracts_agent::DeploymentBinding,
) -> Result<(), RuntimeHostError> {
    if stored.is_some() || current.version != 0 {
        verify_binding(stored, current).map_err(|error| RuntimeHostError::Conflict {
            message: error.to_string(),
        })?;
    }
    Ok(())
}

impl PiPersistedState {
    fn into_opaque(self) -> RuntimeStateSnapshot {
        RuntimeStateSnapshot {
            runtime_kind: "pi".to_string(),
            schema_version: PI_PERSISTED_STATE_SCHEMA_VERSION,
            state: serde_json::to_value(self)
                .expect("PiPersistedState is plain data and always serializes"),
        }
    }

    fn from_opaque(opaque: &RuntimeStateSnapshot) -> Result<Self, RuntimeHostError> {
        if ["executable", "extension_dir"].iter().any(|field| {
            opaque
                .state
                .get(field)
                .is_some_and(|value| !value.is_null())
        }) {
            return Err(RuntimeHostError::Conflict {
                message: "Stored Pi launch configuration cannot be reused".into(),
            });
        }
        if opaque.runtime_kind != "pi" {
            return Err(RuntimeHostError::Internal {
                message: format!(
                    "PiRuntime received persisted state for runtime_kind {:?}, not \"pi\"; \
                     refusing to interpret another runtime's state",
                    opaque.runtime_kind
                ),
            });
        }
        if opaque.schema_version != 1 && opaque.schema_version != PI_PERSISTED_STATE_SCHEMA_VERSION
        {
            return Err(RuntimeHostError::Internal {
                message: format!(
                    "PiRuntime does not recognize persisted state schema_version {} (expected \
                     {}); refusing to guess at its shape rather than risk misreading it (see \
                     platform/docs/pi_session_restore_plan.md §1.1)",
                    opaque.schema_version, PI_PERSISTED_STATE_SCHEMA_VERSION
                ),
            });
        }
        serde_json::from_value(opaque.state.clone()).map_err(|error| RuntimeHostError::Internal {
            message: format!("PiRuntime persisted state failed to parse: {error}"),
        })
    }
}

fn read_pi_runtime_ext(ext: &RuntimeExtensions) -> Result<PiRuntimeExt, RuntimeHostError> {
    let value = ext
        .get(EXT_NAMESPACE)
        .ok_or_else(|| RuntimeHostError::InvalidRequest {
            message: format!("missing required '{EXT_NAMESPACE}' ext payload (backend_id)"),
        })?;
    reject_launch_overrides(value)?;
    let parsed: PiRuntimeExt = serde_json::from_value(value.clone()).map_err(|error| {
        RuntimeHostError::InvalidRequest {
            message: format!("invalid '{EXT_NAMESPACE}' ext payload: {error}"),
        }
    })?;
    parsed.role.validate()?;
    if parsed.backend_id.trim().is_empty() {
        return Err(RuntimeHostError::InvalidRequest {
            message: format!("'{EXT_NAMESPACE}.backend_id' must not be empty"),
        });
    }
    Ok(parsed)
}

/// Environment facts for PI sessions. The selected tool backend is part of
/// PI's namespaced open extension, so the same `backend_id` that `PiRuntime`
/// later uses to provision the sandbox must also drive admission and the
/// isolation facts returned by `open`.
pub struct PiEnvironment {
    default_local_root: String,
    configured_backends: BTreeSet<String>,
    docker_snapshots: bool,
}

impl PiEnvironment {
    pub fn with_docker_snapshots(mut self, enabled: bool) -> Self {
        self.docker_snapshots = enabled;
        self
    }
    pub fn new(
        default_local_root: impl Into<String>,
        configured_backends: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            default_local_root: default_local_root.into(),
            configured_backends: configured_backends.into_iter().collect(),
            docker_snapshots: false,
        }
    }
}

impl ExecutionEnvironmentNormalizer for PiEnvironment {
    fn normalize(
        &self,
        request: &ExecutionEnvironmentRequest<'_>,
    ) -> Result<ExecutionEnvironment, RuntimeError> {
        self.resolve(request).map_err(Into::into)
    }
}

impl PiEnvironment {
    fn resolve(
        &self,
        request: &ExecutionEnvironmentRequest<'_>,
    ) -> Result<ExecutionEnvironment, RuntimeHostError> {
        let ext = read_pi_runtime_ext(request.ext)?;
        if !self.configured_backends.contains(&ext.backend_id) {
            return Err(RuntimeHostError::InvalidRequest {
                message: format!(
                    "no PI backend configured for backend_id '{}'; configured backends: {:?}",
                    ext.backend_id, self.configured_backends
                ),
            });
        }

        let docker_options = if ext.backend_id == DOCKER_BACKEND_ID {
            Some(
                platform_agent_support::docker_workspace(request.provider_options).map_err(
                    |error| RuntimeHostError::InvalidRequest {
                        message: error.to_string(),
                    },
                )?,
            )
        } else {
            None
        };
        if let WorkspaceSource::Git {
            url, subdirectory, ..
        } = &request.workspace
        {
            platform_agent_support::git::validate_git_workspace(url, subdirectory.as_deref())?;
        }
        let sandbox_root = if let Some(options) = &docker_options {
            options.root.as_str()
        } else {
            E2B_WORKSPACE_ROOT
        };
        if !matches!(
            ext.backend_id.as_str(),
            LOCAL_BACKEND_ID | E2B_BACKEND_ID | DOCKER_BACKEND_ID
        ) {
            return Err(RuntimeHostError::InvalidRequest {
                message: format!(
                    "backend_id '{}' has no declared PI isolation profile",
                    ext.backend_id
                ),
            });
        }
        let (root, revision, metadata) = match (&request.workspace, ext.backend_id.as_str()) {
            (WorkspaceSource::DaemonDefault, LOCAL_BACKEND_ID) => {
                (self.default_local_root.clone(), None, Value::Null)
            }
            (WorkspaceSource::LocalPath { path }, LOCAL_BACKEND_ID) => {
                (path.clone(), None, Value::Null)
            }
            (WorkspaceSource::DaemonDefault, E2B_BACKEND_ID | DOCKER_BACKEND_ID) => {
                (sandbox_root.to_string(), None, Value::Null)
            }
            (
                WorkspaceSource::Git {
                    url,
                    reference,
                    subdirectory,
                },
                E2B_BACKEND_ID | DOCKER_BACKEND_ID,
            ) => {
                let metadata = serde_json::to_value(GitWorkspaceMetadata {
                    url: url.clone(),
                    reference: reference.clone(),
                    subdirectory: subdirectory.clone(),
                })
                .expect("GitWorkspaceMetadata serialization is infallible");
                (sandbox_root.to_string(), reference.clone(), metadata)
            }
            (workspace, backend_id) => {
                return Err(RuntimeHostError::InvalidRequest {
                    message: format!(
                    "workspace kind {workspace:?} is not supported by PI backend_id '{backend_id}'"
                ),
                })
            }
        };

        let (boundary, network, mut capabilities): (_, _, BTreeSet<SandboxCapability>) =
            match ext.backend_id.as_str() {
                LOCAL_BACKEND_ID => (
                    IsolationBoundary::Host,
                    NetworkIsolation::None,
                    [
                        SandboxCapability::Exec,
                        SandboxCapability::FileRead,
                        SandboxCapability::FileWrite,
                        SandboxCapability::Network,
                    ]
                    .into_iter()
                    .collect(),
                ),
                E2B_BACKEND_ID => (
                    IsolationBoundary::Remote,
                    platform_agent_support::e2b_network_isolation(request.provider_options),
                    [
                        SandboxCapability::Exec,
                        SandboxCapability::FileRead,
                        SandboxCapability::FileWrite,
                        SandboxCapability::Snapshot,
                    ]
                    .into_iter()
                    .collect(),
                ),
                DOCKER_BACKEND_ID => {
                    let isolated = docker_options
                        .as_ref()
                        .is_some_and(|options| options.network_isolated);
                    let mut capabilities = BTreeSet::from([
                        SandboxCapability::Exec,
                        SandboxCapability::FileRead,
                        SandboxCapability::FileWrite,
                    ]);
                    if !isolated {
                        capabilities.insert(SandboxCapability::Network);
                    }
                    (
                        IsolationBoundary::Container,
                        if isolated {
                            NetworkIsolation::Isolated
                        } else {
                            NetworkIsolation::None
                        },
                        capabilities,
                    )
                }
                _ => unreachable!("backend profile checked above"),
            };

        if ext.backend_id == E2B_BACKEND_ID && network != NetworkIsolation::Isolated {
            capabilities.insert(SandboxCapability::Network);
        }

        if ext.backend_id == DOCKER_BACKEND_ID && self.docker_snapshots {
            capabilities.insert(SandboxCapability::Snapshot);
        }

        Ok(ExecutionEnvironment {
            workspace: RuntimeWorkspace {
                workspace_id: request.conversation_id.to_owned(),
                root,
                access: RuntimeWorkspaceAccess::ReadWrite,
                revision,
                metadata,
            },
            isolation: IsolationFacts {
                boundary,
                workspace_access: RuntimeWorkspaceAccess::ReadWrite,
                network,
                metadata: json!({
                    "runtime": "pi",
                    "tool_backend_id": ext.backend_id,
                    "controller_boundary": "host"
                }),
            },
            sandbox_capabilities: capabilities,
            llm: None,
        })
    }
}

/// Supervisor-side metadata for the single turn currently owned by a worker.
/// Pi-native state and event sequencing live exclusively in `pi-worker`.
struct CurrentTurn {
    turn_id: String,
    pending_interactions: HashMap<String, String>,
    finishing: bool,
    cancel_requested: bool,
}

/// One running `pi-worker` subprocess. The worker owns the nested
/// `pi --mode rpc` process and translates its native protocol.
struct PiInstance {
    stdin: Mutex<ChildStdin>,
    child: Mutex<ControlledChild>,
    stdout: Mutex<BufReader<ChildStdout>>,
    current_turn: Mutex<Option<CurrentTurn>>,
    backend: Arc<dyn OperationBackend>,
    completion: Mutex<()>,
    poisoned: AtomicBool,
    /// Bearer token this instance's backend is registered under on the
    /// shared [`Bridge`]. `stop()` unregisters it so a dangling token can't
    /// keep proxying to a backend whose sandbox is about to be torn down.
    bridge_token: String,
    /// Everything needed to reconstruct this instance's `start()` call after
    /// a restart — see [`PiPersistedState`]. Immutable snapshot taken at
    /// `start()` time; `export_state()` just clones and re-wraps it.
    persisted_state: PiPersistedState,
    launch_model: Option<PiLlmConfig>,
    /// Latest turn id whose forwarding task reached a terminal state (or
    /// whose event stream closed). Retaining the value, instead of using a
    /// bare `Notify`, means the cancel watchdog cannot miss a finish that
    /// happened while it was being spawned.
    turn_finished: watch::Sender<Option<String>>,
    force_killed_turn: Mutex<Option<String>>,
}

/// `AgentRuntime` backed by one `pi-worker` subprocess per `runtime_id`.
/// Each worker owns one nested `pi --mode rpc` process. A shared [`Bridge`]
/// proxies Pi's tool calls to the operation backend injected by the host.
pub struct PiRuntime {
    limits: AgentLimits,
    bridge: Arc<Bridge>,
    instances: RwLock<HashMap<String, Arc<PiInstance>>>,
    pi_session_root: PathBuf,
    worker_executable: PathBuf,
    pi_executable: PathBuf,
    extension_dir: PathBuf,
    node_bin: Option<tempfile::TempDir>,
    /// Cooperative `cancel` grace before the worker is force-killed.
    cancel_grace: Duration,
    /// Serializes lazy restarts (and `stop`) so a restarted worker cannot be
    /// inserted after the same runtime was removed by a concurrent close.
    lifecycle: Mutex<()>,
}

impl PiInstance {
    fn require_reusable(&self) -> Result<(), RuntimeHostError> {
        if self.poisoned.load(Ordering::Acquire) {
            return Err(RuntimeHostError::Conflict {
                message: "Pi workspace requires replacement after unconfirmed turn cleanup".into(),
            });
        }
        Ok(())
    }

    async fn is_alive(&self) -> bool {
        let mut child = self.child.lock().await;
        matches!(child.try_wait(), Ok(None))
    }
}

impl PiRuntime {
    /// `pi_session_root` is where each started session's `--session-dir`
    /// subdirectory (named after its `runtime_id`) is created — see the
    /// field doc on [`PiRuntime::pi_session_root`].
    ///
    /// Binds the bridge's HTTP listener synchronously as part of
    /// construction (`Bridge::spawn`), hence the `std::io::Result` return —
    /// this is the one fallible step in bringing up a `PiRuntime`.
    pub fn new(pi_session_root: PathBuf) -> std::io::Result<Self> {
        let worker_executable = match deployment_path(PI_WORKER_ENV)? {
            Some(path) => path,
            None => std::env::current_exe()?,
        };
        Self::new_with_worker(pi_session_root, worker_executable)
    }

    /// Constructs a supervisor with an explicit worker binary. Integration
    /// tests use this to launch Cargo's standalone `pi-worker` artifact.
    pub fn new_with_worker(
        pi_session_root: PathBuf,
        worker_executable: PathBuf,
    ) -> std::io::Result<Self> {
        let pi_executable = deployment_path(PI_EXECUTABLE_ENV)?
            .or_else(|| {
                platform_agent_support::process::launcher_executable(DEFAULT_PI_EXECUTABLE.as_ref())
            })
            .unwrap_or_else(|| PathBuf::from(DEFAULT_PI_EXECUTABLE));
        let extension_dir = match deployment_path(PI_EXTENSION_DIR_ENV)? {
            Some(path) => path,
            None => installed_extension_dir(&std::env::current_exe()?)?,
        };
        let bridge = Bridge::spawn()?;
        Ok(Self {
            limits: AgentLimits::default(),
            bridge,
            instances: RwLock::new(HashMap::new()),
            pi_session_root,
            worker_executable,
            pi_executable,
            extension_dir,
            node_bin: installed_node()?,
            cancel_grace: DEFAULT_CANCEL_GRACE,
            lifecycle: Mutex::new(()),
        })
    }

    pub fn with_limits(mut self, limits: AgentLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Supply trusted native Pi installation paths from the host.
    pub fn with_pi_installation(
        mut self,
        executable: impl Into<PathBuf>,
        extension_dir: impl Into<PathBuf>,
    ) -> Self {
        self.pi_executable = executable.into();
        self.extension_dir = extension_dir.into();
        self
    }

    /// Overrides the cooperative-cancel grace period. Integration tests use a
    /// short grace so the forced-kill path can be exercised without waiting
    /// the production five seconds.
    pub fn with_cancel_grace(mut self, grace: Duration) -> Self {
        self.cancel_grace = grace;
        self
    }

    async fn instance_for(&self, runtime_id: &str) -> Result<Arc<PiInstance>, RuntimeHostError> {
        self.instances
            .read()
            .await
            .get(runtime_id)
            .cloned()
            .ok_or_else(|| RuntimeHostError::NotFound {
                runtime_id: runtime_id.to_string(),
            })
    }

    /// Returns a live worker for `runtime_id`, lazily spawning a replacement
    /// if the previous one was force-killed by the cancel watchdog. The
    /// `lifecycle` lock makes concurrent submissions (or a submit racing a
    /// close) agree on exactly one replacement.
    async fn ensure_live_instance(
        &self,
        runtime_id: &str,
        binding: &platform_contracts_agent::DeploymentBinding,
        selected: Option<&PiLlmConfig>,
    ) -> Result<Arc<PiInstance>, RuntimeHostError> {
        let managed = binding.version == 1 || selected.is_some();
        let stale = self.instance_for(runtime_id).await?;
        stale.require_reusable()?;
        verify_pi_binding(stale.persisted_state.binding.as_ref(), binding)?;
        if (!managed || stale.launch_model.as_ref() == selected) && stale.is_alive().await {
            return Ok(stale);
        }

        let _guard = self.lifecycle.lock().await;
        // Re-check: another request may have restarted it before we got here.
        let stale = self.instance_for(runtime_id).await?;
        stale.require_reusable()?;
        verify_pi_binding(stale.persisted_state.binding.as_ref(), binding)?;
        if (!managed || stale.launch_model.as_ref() == selected) && stale.is_alive().await {
            return Ok(stale);
        }
        if stale.current_turn.lock().await.is_some() {
            // The reader has not observed the old worker's EOF yet. The turn
            // gate is still held in that case, so surfacing Conflict is more
            // honest than starting a second worker behind the old turn.
            return Err(RuntimeHostError::Conflict {
                message: format!("runtime '{runtime_id}' still has an active turn"),
            });
        }
        self.restart_instance(runtime_id, stale, managed.then_some(selected))
            .await
    }

    /// Reaps `stale` and starts a fresh worker on the same backend/session
    /// directory. Called with `lifecycle` held. The session file is repaired
    /// only when this process killed the worker mid-turn (otherwise the
    /// normal fail-closed restore contract applies).
    async fn restart_instance(
        &self,
        runtime_id: &str,
        stale: Arc<PiInstance>,
        selection: Option<Option<&PiLlmConfig>>,
    ) -> Result<Arc<PiInstance>, RuntimeHostError> {
        let persisted = stale.persisted_state.clone();
        let session_dir = self.live_session_dir(runtime_id, &persisted).await?;
        if persisted.binding.is_some() {
            Self::verify_live_model_state(&session_dir).await?;
        }
        let backend = Arc::clone(&stale.backend);
        stale.child.lock().await.terminate().await;
        self.bridge.unregister(&stale.bridge_token);

        process_reaper::clear_worker_pgid(&session_dir).await;
        let resume_session_file = self.restart_session_file(&session_dir).await?;
        let llm = match selection {
            Some(selection) => selection.cloned(),
            None if stale
                .launch_model
                .as_ref()
                .is_some_and(|config| config.credential_source == "deployment") =>
            {
                stale.launch_model.clone()
            }
            None => load_llm_config(&session_dir).await?,
        };
        let workspace_root = backend.paths().workspace_root().clone();
        let bridge_token = Uuid::new_v4().to_string();
        let activity = Arc::new(tokio::sync::RwLock::new(()));
        self.bridge.register(
            bridge_token.clone(),
            Arc::clone(&backend),
            workspace_root.clone(),
            activity,
        );

        let worker_config = worker::PiWorkerConfig {
            limits: Some(self.limits),
            runtime_id: runtime_id.to_string(),
            executable: self.pi_executable.clone(),
            extension_dir: self.extension_dir.clone(),
            node_bin: self.node_bin.as_ref().map(|dir| dir.path().to_owned()),
            session_dir: session_dir.clone(),
            resume_session_file,
            bridge_url: self.bridge.base_url(),
            bridge_token: bridge_token.clone(),
            workspace_root: workspace_root.0.clone(),
            llm: llm.clone(),
        };
        let (child, stdin, stdout) =
            match worker::spawn_worker_process(&self.worker_executable, &worker_config, None).await
            {
                Ok(parts) => parts,
                Err(error) => {
                    self.bridge.unregister(&bridge_token);
                    return Err(error);
                }
            };
        let (turn_finished, _) = watch::channel(None);
        process_reaper::record_worker_pgid(&session_dir, child.pgid()).await;
        let instance = Arc::new(PiInstance {
            stdin: Mutex::new(stdin),
            child: Mutex::new(child),
            stdout: Mutex::new(stdout),
            current_turn: Mutex::new(None),
            backend,
            completion: Mutex::new(()),
            poisoned: AtomicBool::new(false),
            bridge_token,
            persisted_state: persisted,
            launch_model: llm,
            turn_finished,
            force_killed_turn: Mutex::new(None),
        });
        self.instances
            .write()
            .await
            .insert(runtime_id.to_string(), Arc::clone(&instance));
        tracing::info!(%runtime_id, "restarted Pi worker after forced cancel");
        Ok(instance)
    }

    /// Picks the session file a restarted worker should resume. The previous
    /// worker is already dead (its process group was reaped before this
    /// call), so a crash-truncated tail can be safely trimmed back to the
    /// last completed turn; non-tail corruption still fails closed.
    async fn restart_session_file(
        &self,
        session_dir: &Path,
    ) -> Result<Option<PathBuf>, RuntimeHostError> {
        session_file::latest_complete_turn_file_repairing_crash_tail(session_dir).map_err(|error| {
            RuntimeHostError::Unavailable {
                message: format!("pi_session_state_lost: {error}"),
            }
        })
    }

    /// Cold-start branch of `start()` (`request.state == None`): provisions a
    /// brand-new sandbox via `InstanceManager::start_instance`, optionally
    /// git-clones a workspace into it, and creates a fresh per-`runtime_id`
    /// session directory. Any failure inside here rolls back the sandbox it
    /// just created — nothing outside this call has taken ownership of it
    /// yet.
    async fn prepare_cold_start(
        &self,
        request: &RuntimeStartRequest,
        backend: Arc<dyn OperationBackend>,
    ) -> Result<PreparedStart, RuntimeHostError> {
        let ext = read_pi_runtime_ext(&request.ext)?;
        // Stashed verbatim into `PiPersistedState.workspace_metadata` (§1.1)
        // for a possible future explicit-rebuild path; Phase 1/2 only store
        // it, nothing reads it back yet.
        let workspace_metadata_snapshot = request.workspace.metadata.clone();

        // Materialize the workspace before attaching the worker's tool bridge.
        if request.workspace.metadata != Value::Null {
            let git: GitWorkspaceMetadata =
                serde_json::from_value(request.workspace.metadata.clone()).map_err(|error| {
                    RuntimeHostError::InvalidRequest {
                        message: format!("invalid workspace_metadata for git clone: {error}"),
                    }
                })?;
            platform_agent_support::git::materialize_git_workspace(
                backend.as_ref(),
                &git.url,
                git.reference.as_deref(),
                git.subdirectory.as_deref(),
            )
            .await?;
        }

        let session_dir =
            session_directory::create(&self.pi_session_root, &request.runtime_id, false).await?;
        // A re-opened runtime id can inherit a stale marker from a previous
        // closed/crashed instance; reap it before writing anything new.
        process_reaper::reap_orphan_worker_group(&session_dir).await?;

        write_role(&session_dir, &ext.role).await?;
        let persisted_state = PiPersistedState {
            binding: (request.binding.version == 1).then(|| request.binding.clone()),
            backend_id: ext.backend_id.clone(),
            pi_session_dir: session_dir.to_string_lossy().into_owned(),
            runtime_id: Some(request.runtime_id.clone()),
            workspace_metadata: workspace_metadata_snapshot,
            checkpoint: None,
        };

        Ok(PreparedStart {
            backend,
            session_dir,
            resume_session_file: None,
            persisted_state,
        })
    }

    async fn live_session_dir(
        &self,
        runtime_id: &str,
        state: &PiPersistedState,
    ) -> Result<PathBuf, RuntimeHostError> {
        session_directory::reopen(
            &self.pi_session_root,
            runtime_id,
            Path::new(&state.pi_session_dir),
            state.runtime_id.as_deref(),
        )
        .await
    }

    async fn verify_live_model_state(dir: &Path) -> Result<(), RuntimeHostError> {
        match tokio::fs::symlink_metadata(dir.join(PI_LLM_STATE_FILE)).await {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            _ => Err(RuntimeHostError::Conflict {
                message: BindingMismatch.to_string(),
            }),
        }
    }

    /// Restoration branch of `start()` (`request.state == Some(..)`,
    /// `platform/docs/pi_session_restore_plan.md` §1.2): reuses an existing sandbox —
    /// still tracked by its `InstanceManager`'s post-`reconcile()` registry —
    /// instead of provisioning a new one, and re-attaches `pi` to whatever
    /// session file it left behind rather than cloning a workspace again.
    ///
    /// Deliberately does **not** call `stop_instance` on failure: unlike
    /// `prepare_cold_start`, the sandbox here predates this call and is not
    /// this call's to destroy just because `pi` itself failed to come back
    /// up (see `PreparedStart::destroy_sandbox_on_spawn_failure`'s doc).
    async fn prepare_resume(
        &self,
        request: &RuntimeStartRequest,
        mut state: PiPersistedState,
        backend: Arc<dyn OperationBackend>,
        admitted: bool,
    ) -> Result<PreparedStart, RuntimeHostError> {
        verify_pi_binding(state.binding.as_ref(), &request.binding)?;
        if state.binding.is_some()
            && state.checkpoint.as_ref().is_some_and(|checkpoint| {
                checkpoint.llm_config.is_some() || checkpoint.llm_config_ref.is_some()
            })
        {
            return Err(RuntimeHostError::Conflict {
                message: BindingMismatch.to_string(),
            });
        }

        let (session_dir, resume_session_file) = if let Some(snapshot) = state.checkpoint.take() {
            // Each load/fork owns a distinct copy of the checkpoint history.
            let dir =
                session_directory::create(&self.pi_session_root, &request.runtime_id, true).await?;
            let result = async {
                let history = if let Some(jsonl) = snapshot.session_jsonl {
                    let path = dir.join("session.jsonl");
                    tokio::fs::write(&path, jsonl).await.map_err(|e| {
                        RuntimeHostError::Unavailable {
                            message: e.to_string(),
                        }
                    })?;
                    Some(path)
                } else {
                    None
                };
                if !admitted {
                    if let Some(reference) = snapshot.llm_config_ref.as_ref() {
                        let bytes = session_directory::checkpoint_credentials::read(
                            &self.pi_session_root,
                            reference,
                        )
                        .map_err(|_| RuntimeHostError::Conflict {
                            message: "checkpoint credential unavailable".into(),
                        })?;
                        let config: PiLlmConfig = serde_json::from_slice(&bytes).map_err(|e| {
                            RuntimeHostError::InvalidRequest {
                                message: e.to_string(),
                            }
                        })?;
                        persist_llm_config(&dir, &config).await?;
                    }
                    if let Some(mut config) = snapshot.llm_config {
                        if let Some(name) = config.credential_source.strip_prefix("env:") {
                            config.api_key = Some(std::env::var(name).map_err(|_| {
                                RuntimeHostError::InvalidRequest {
                                    message: format!(
                                        "checkpoint requires environment credential {name}"
                                    ),
                                }
                            })?);
                        }
                        persist_llm_config(&dir, &config).await?;
                    }
                }
                write_role(&dir, &snapshot.role).await?;
                Ok::<_, RuntimeHostError>(history)
            }
            .await;
            match result {
                Ok(history) => (dir, history),
                Err(error) => {
                    let _ = tokio::fs::remove_dir_all(dir).await;
                    return Err(error);
                }
            }
        } else {
            let dir = self.live_session_dir(&request.runtime_id, &state).await?;
            if state.binding.is_some() {
                Self::verify_live_model_state(&dir).await?;
            }
            process_reaper::reap_orphan_worker_group(&dir).await?;
            let history = session_file::latest_complete_turn_file_repairing_crash_tail(&dir)
                .map_err(|error| RuntimeHostError::Unavailable {
                    message: format!("pi_session_state_lost: {error}"),
                })?;
            (dir, history)
        };
        state.pi_session_dir = session_dir.to_string_lossy().into_owned();
        state.runtime_id = Some(request.runtime_id.clone());

        Ok(PreparedStart {
            backend,
            session_dir,
            resume_session_file,
            persisted_state: state,
        })
    }
}

/// Everything `start()` needs to spawn `pi` and register the resulting
/// `PiInstance`, produced by either `prepare_cold_start` or `prepare_resume`
/// so the rest of `start()` — bridge registration, `Command` construction,
/// bookkeeping — is shared between the two branches instead of duplicated.
struct PreparedStart {
    backend: Arc<dyn OperationBackend>,
    session_dir: PathBuf,
    /// `Some(path)` on a restoration start: passed to `pi` as `--session
    /// <path>` in addition to `--session-dir`. `None` on a cold start.
    resume_session_file: Option<PathBuf>,
    persisted_state: PiPersistedState,
}

async fn send_worker_request(
    instance: &PiInstance,
    request: WorkerRequest,
) -> Result<(), RuntimeHostError> {
    let mut line = serde_json::to_string(&request).map_err(|_| RuntimeHostError::Internal {
        message: "failed to encode Pi worker request".into(),
    })?;
    line.push('\n');
    let mut stdin = instance.stdin.lock().await;
    stdin
        .write_all(line.as_bytes())
        .await
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!("Pi worker write failed: {error}"),
        })?;
    stdin
        .flush()
        .await
        .map_err(|error| RuntimeHostError::Unavailable {
            message: format!("Pi worker flush failed: {error}"),
        })
}

fn map_answer_to_pi_value(
    method: &str,
    answer: &RuntimeInteractionAnswer,
) -> Result<Value, RuntimeHostError> {
    use RuntimeInteractionAnswer as Answer;
    match (method, answer) {
        // A dismissed/cancelled dialog maps to `null` regardless of method —
        // there is no per-method "cancelled" shape documented in Pi's RPC
        // protocol, and `null` is the conventional "no value" sentinel.
        (_, Answer::Cancelled) => Ok(Value::Null),
        ("confirm", Answer::Confirm(value)) => Ok(Value::Bool(*value)),
        ("select", Answer::Selection(values)) => Ok(match values.as_slice() {
            [single] => Value::String(single.clone()),
            _ => Value::Array(values.iter().cloned().map(Value::String).collect()),
        }),
        ("input", Answer::Text(text)) | ("editor", Answer::Text(text)) => {
            let value = text
                .value
                .clone()
                .ok_or_else(|| RuntimeHostError::InvalidRequest {
                    message: format!(
                        "text answer for pi dialog method '{method}' must carry a value"
                    ),
                })?;
            Ok(Value::String(value))
        }
        (other_method, other_answer) => Err(RuntimeHostError::InvalidRequest {
            message: format!(
                "answer kind does not match pi dialog method '{other_method}': {other_answer:?}"
            ),
        }),
    }
}

fn extract_usage(message: &Value) -> Option<RuntimeUsage> {
    let usage = &message["usage"];
    let tokens = |key: &str| usage[key].as_u64();
    let input_tokens = tokens("input").or_else(|| tokens("inputTokens"))?;
    let output_tokens = tokens("output").or_else(|| tokens("outputTokens"))?;
    let total_tokens = match tokens("totalTokens") {
        Some(total) => total,
        None => input_tokens
            .saturating_add(output_tokens)
            .saturating_add(tokens("cacheRead")?)
            .saturating_add(tokens("cacheWrite")?),
    };
    Some(RuntimeUsage {
        input_tokens,
        output_tokens,
        total_tokens,
    })
}

fn worker_turn_failure(error: RuntimeError) -> RuntimeEvent {
    let mut event = worker_error_event(error);
    if let RuntimeEvent::Failed { error, .. } = &mut event {
        error.details = json!({"usage_complete": false});
    }
    event
}

/// A worker reporting an infrastructure failure is no longer safe to reuse.
/// Reap its entire process tree before exposing the terminal event, so a new
/// turn can lazily restore a fresh worker without consuming stale RPC output.
async fn retire_failed_worker(instance: &PiInstance) {
    let mut child = instance.child.lock().await;
    child.start_terminate();
    let _ = tokio::time::timeout(TURN_CLEANUP_LIMIT, child.wait()).await;
}

async fn finish_backend_turn(instance: &PiInstance, turn_id: &str) -> bool {
    let cleanup = tokio::time::timeout(TURN_CLEANUP_LIMIT, async {
        instance.backend.block_turn(turn_id)?;
        instance.backend.finish_turn(turn_id).await
    })
    .await;
    matches!(cleanup, Ok(Ok(())))
}

async fn read_worker_turn(
    instance: Arc<PiInstance>,
    turn_id: String,
    output: mpsc::Sender<RuntimeEvent>,
) {
    let mut terminal_sent = false;
    while !terminal_sent {
        let mut line = String::new();
        let read = instance.stdout.lock().await.read_line(&mut line).await;
        let stream_closed = !matches!(read, Ok(count) if count > 0);
        let response = match read {
            Ok(0) => Err(RuntimeError::WorkerUnavailable {
                message: "Pi worker event stream closed".into(),
                retryable: true,
            }),
            Ok(_) => {
                decode_worker_response(&line).map_err(|error| RuntimeError::WorkerUnavailable {
                    message: format!("invalid Pi worker response: {error}"),
                    retryable: true,
                })
            }
            Err(error) => Err(RuntimeError::WorkerUnavailable {
                message: format!("failed to read Pi worker response: {error}"),
                retryable: true,
            }),
        };

        let event = match response {
            Ok(WorkerResponse::Event { event }) => Some(event),
            Ok(WorkerResponse::Error { error }) => {
                if matches!(&error, RuntimeError::WorkerUnavailable { .. }) {
                    retire_failed_worker(&instance).await;
                }
                Some(worker_turn_failure(error))
            }
            Ok(WorkerResponse::Ready | WorkerResponse::State { .. } | WorkerResponse::Unknown) => {
                None
            }
            Err(error) => {
                let force_killed =
                    instance.force_killed_turn.lock().await.as_deref() == Some(turn_id.as_str());
                if force_killed {
                    // The cancel watchdog killed this worker because the
                    // cooperative abort did not land. The worker will never
                    // emit its own terminal event, so synthesize the one the
                    // caller is waiting for instead of surfacing the kill as
                    // a generic worker failure.
                    Some(RuntimeEvent::Failed {
                        error: RuntimeFailure {
                            code: "cancelled".into(),
                            message: "Pi worker was killed before reporting final usage".into(),
                            retryable: false,
                            details: json!({"usage_complete": false}),
                        },
                        usage: RuntimeUsage::default(),
                        trace: None,
                    })
                } else {
                    retire_failed_worker(&instance).await;
                    Some(worker_turn_failure(error))
                }
            }
        };

        if let Some(mut event) = event {
            if let RuntimeEvent::InteractionRequested {
                interaction_id,
                interaction_kind,
                ..
            } = &event
            {
                let mut current = instance.current_turn.lock().await;
                if let Some(turn) = current
                    .as_mut()
                    .filter(|current| current.turn_id == turn_id)
                {
                    turn.pending_interactions
                        .insert(interaction_id.clone(), interaction_kind.clone());
                }
            }
            terminal_sent = event.is_terminal();
            if terminal_sent {
                {
                    let _completion = instance.completion.lock().await;
                    if let Some(turn) = instance.current_turn.lock().await.as_mut() {
                        turn.finishing = true;
                    }
                }
                let confirmed = finish_backend_turn(&instance, &turn_id).await;
                let _completion = instance.completion.lock().await;
                let mut current = instance.current_turn.lock().await;
                if !confirmed {
                    if current.as_ref().is_some_and(|turn| turn.cancel_requested) {
                        instance.poisoned.store(true, Ordering::Release);
                    }
                    let trace = event.take_trace();
                    let (usage, details) = match event {
                        RuntimeEvent::Completed { usage, outcome, .. } => {
                            (usage, json!({"observed_outcome": outcome}))
                        }
                        RuntimeEvent::Failed { usage, error, .. } => {
                            instance.poisoned.store(true, Ordering::Release);
                            let mut details =
                                error.details.as_object().cloned().unwrap_or_default();
                            details.insert(
                                "observed_error".into(),
                                json!({
                                    "code": error.code,
                                    "message": error.message,
                                }),
                            );
                            (usage, Value::Object(details))
                        }
                        _ => unreachable!("terminal event checked above"),
                    };
                    event = RuntimeEvent::Failed {
                        error: RuntimeFailure {
                            code: "operation_result_unknown".into(),
                            message: "Pi sandbox turn cleanup could not be confirmed".into(),
                            retryable: false,
                            details,
                        },
                        usage,
                        trace: None,
                    };
                    if let Some(trace) = trace {
                        event.set_trace(trace);
                    }
                }
                if current
                    .as_ref()
                    .is_some_and(|value| value.turn_id == turn_id)
                {
                    current.take();
                }
                drop(current);
                // Wake the cancel watchdog before handing the terminal event
                // to a possibly slow consumer.
                instance.turn_finished.send_replace(Some(turn_id.clone()));
            }
            let _ = output.send(event).await;
        }

        if stream_closed {
            break;
        }
    }

    let mut current = instance.current_turn.lock().await;
    if current
        .as_ref()
        .is_some_and(|current| current.turn_id == turn_id)
    {
        current.take();
    }
    drop(current);
    instance.turn_finished.send_replace(Some(turn_id));
}

#[async_trait]
impl AgentRuntime for PiRuntime {
    fn agent_driver(
        &self,
    ) -> Result<Box<dyn platform_contracts_agent::AgentDriver + '_>, RuntimeError> {
        Ok(Box::new(admission::PiDriver(self)))
    }

    fn runtime_kind(&self) -> &str {
        "pi"
    }

    fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
        BTreeSet::from([
            RuntimeCapability::Interaction,
            RuntimeCapability::StateExport,
            RuntimeCapability::ModelOverride,
        ])
    }

    fn capabilities_for_context(
        &self,
        _context: &RuntimeCapabilityContext,
    ) -> BTreeSet<RuntimeCapability> {
        self.capabilities()
    }

    async fn start(
        &self,
        request: RuntimeStartRequest,
        context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let restore = request
            .state
            .as_ref()
            .map(PiPersistedState::from_opaque)
            .transpose()?;
        let model = deployment_model(request.model.as_ref())?;
        self.start_prepared(request, context.operation_backend, restore, model, false)
            .await
            .map_err(RuntimeError::from)
    }

    async fn verify_restore_state(
        &self,
        runtime_id: &str,
        snapshot: &RuntimeStateSnapshot,
        binding: &platform_contracts_agent::DeploymentBinding,
    ) -> Result<(), RuntimeError> {
        let state = PiPersistedState::from_opaque(snapshot)?;
        verify_pi_binding(state.binding.as_ref(), binding)?;
        if state.checkpoint.is_none() {
            let dir = self.live_session_dir(runtime_id, &state).await?;
            Self::verify_live_model_state(&dir).await?;
        }
        Ok(())
    }

    async fn stop(&self, runtime_id: &str) -> Result<(), RuntimeError> {
        self.stop_inner(runtime_id)
            .await
            .map_err(RuntimeError::from)
    }

    async fn attach(
        &self,
        runtime_id: &str,
        _context: RuntimeExecutionContext,
    ) -> Result<(), RuntimeError> {
        let instance = self.instance_for(runtime_id).await?;
        instance.require_reusable()?;
        self.live_session_dir(runtime_id, &instance.persisted_state)
            .await?;
        Ok(())
    }

    async fn check_alive(&self, runtime_id: &str) -> Result<bool, RuntimeError> {
        let instance = self.instance_for(runtime_id).await?;
        if instance.poisoned.load(Ordering::Acquire) {
            return Ok(false);
        }
        self.live_session_dir(runtime_id, &instance.persisted_state)
            .await?;
        let alive = instance
            .child
            .lock()
            .await
            .try_wait()
            .map_err(|error| RuntimeError::WorkerUnavailable {
                message: error.to_string(),
                retryable: true,
            })?
            .is_none();
        if alive {
            return Ok(true);
        }
        // A worker we killed for cancelling is intentionally replaced on the
        // next turn. Report the session as alive so the reclaim sweeper does
        // not tear down its provider in the window before that turn arrives.
        let recoverable = instance.force_killed_turn.lock().await.is_some();
        Ok(recoverable)
    }

    async fn submit_turn(
        &self,
        input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeError> {
        self.submit_turn_inner(input)
            .await
            .map_err(RuntimeError::from)
    }

    async fn answer_interaction(&self, input: RuntimeInteractionInput) -> Result<(), RuntimeError> {
        self.answer_interaction_inner(input)
            .await
            .map_err(RuntimeError::from)
    }

    async fn cancel(&self, request: RuntimeCancelRequest) -> Result<(), RuntimeError> {
        self.cancel_inner(&request.runtime_id, request.turn_id.as_deref())
            .await
            .map_err(RuntimeError::from)
    }

    async fn describe_llm(
        &self,
        runtime_id: &str,
    ) -> Result<Option<platform_contracts_agent::ResolvedLlmDescriptor>, RuntimeError> {
        let instance = self
            .instance_for(runtime_id)
            .await
            .map_err(RuntimeError::from)?;
        if instance.persisted_state.binding.is_some()
            || instance
                .launch_model
                .as_ref()
                .is_some_and(|config| config.credential_source == "deployment")
        {
            return Ok(instance.launch_model.as_ref().map(PiLlmConfig::descriptor));
        }
        let config = load_llm_config(std::path::Path::new(
            &instance.persisted_state.pi_session_dir,
        ))
        .await
        .map_err(RuntimeError::from)?;
        Ok(
            config.map(|config| platform_contracts_agent::ResolvedLlmDescriptor {
                provider: config.provider,
                model: config.model,
                api_base: config.api_base,
                api: config.api,
                capabilities: config.capabilities,
                credential_source: config.credential_source,
            }),
        )
    }

    async fn recent_turn_texts(
        &self,
        runtime_id: &str,
        limit: usize,
    ) -> Result<Vec<RecentTurnText>, RuntimeError> {
        let instance = self
            .instance_for(runtime_id)
            .await
            .map_err(RuntimeError::from)?;
        let dir = PathBuf::from(&instance.persisted_state.pi_session_dir);
        let texts = session_file::recent_turn_texts(&dir, limit).map_err(|error| {
            RuntimeError::StateCorrupt {
                message: format!("cannot read Pi conversation history: {error}"),
            }
        })?;
        Ok(texts
            .into_iter()
            .map(|(role, text)| RecentTurnText { role, text })
            .collect())
    }

    async fn export_state(&self, runtime_id: &str) -> Result<RuntimeStateSnapshot, RuntimeError> {
        let instance = self
            .instance_for(runtime_id)
            .await
            .map_err(RuntimeError::from)?;
        let mut state = instance.persisted_state.clone().into_opaque();
        if instance.poisoned.load(Ordering::Acquire) {
            // The session can persist this terminal event without leaving
            // the unconfirmed workspace eligible for cold reattachment.
            state.state = Value::Null;
        }
        Ok(state)
    }

    async fn export_checkpoint_state(
        &self,
        runtime_id: &str,
    ) -> Result<RuntimeStateSnapshot, RuntimeError> {
        let instance = self
            .instance_for(runtime_id)
            .await
            .map_err(RuntimeError::from)?;
        {
            let active = instance.current_turn.lock().await;
            instance.require_reusable()?;
            if active.is_some() {
                return Err(RuntimeError::Conflict {
                    code: "active_turn".into(),
                    message: "cannot checkpoint an active Pi turn".into(),
                });
            }
        }
        let mut state = instance.persisted_state.clone();
        let dir = PathBuf::from(&state.pi_session_dir);
        let session_jsonl =
            match session_file::latest_complete_turn_file(&dir) {
                Ok(path) => Some(tokio::fs::read_to_string(path).await.map_err(|e| {
                    RuntimeError::Internal {
                        message: e.to_string(),
                    }
                })?),
                Err(session_file::SessionFileError::NoSessionFiles(_)) => None,
                Err(error) => {
                    return Err(RuntimeError::StateCorrupt {
                        message: format!("cannot checkpoint Pi history: {error}"),
                    })
                }
            };
        let role = read_role(&dir).await.map_err(RuntimeError::from)?;
        let mut llm_config = if state.binding.is_some() {
            None
        } else {
            load_llm_config(&dir).await.map_err(RuntimeError::from)?
        };
        if let Some(config) = llm_config.as_mut() {
            if config.credential_source.starts_with("env:") {
                config.api_key = None;
            }
        }
        let llm_config_ref = if let Some(config) = llm_config
            .as_ref()
            .filter(|config| config.api_key.is_some())
        {
            // Keep credentials out of opaque state/SQLite. The immutable private
            // sidecar survives source-session cleanup and is deleted with the checkpoint.
            let id = format!("{}.json", Uuid::new_v4());
            let bytes = serde_json::to_vec(&config).expect("LLM config serializes");
            session_directory::checkpoint_credentials::write(&self.pi_session_root, &id, &bytes)
                .map_err(|_| RuntimeError::Conflict {
                    code: "conflict".into(),
                    message: "checkpoint credential directory unavailable".into(),
                })?;
            Some(id)
        } else {
            None
        };
        if llm_config_ref.is_some() {
            llm_config = None;
        }
        state.checkpoint = Some(PiCheckpoint {
            session_jsonl,
            llm_config_ref,
            llm_config,
            role,
        });
        Ok(state.into_opaque())
    }

    async fn delete_checkpoint_state(
        &self,
        opaque: &RuntimeStateSnapshot,
    ) -> Result<(), RuntimeError> {
        let state = PiPersistedState::from_opaque(opaque).map_err(RuntimeError::from)?;
        if let Some(reference) = state
            .checkpoint
            .and_then(|snapshot| snapshot.llm_config_ref)
        {
            match session_directory::checkpoint_credentials::delete(
                &self.pi_session_root,
                &reference,
            ) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(RuntimeError::Internal {
                        message: e.to_string(),
                    })
                }
            }
        }
        Ok(())
    }
}

impl PiRuntime {
    async fn start_prepared(
        &self,
        request: RuntimeStartRequest,
        backend: Arc<dyn OperationBackend>,
        restore: Option<PiPersistedState>,
        requested_llm: Option<PiLlmConfig>,
        admitted: bool,
    ) -> Result<(), RuntimeHostError> {
        session_directory::validate_runtime_id(&request.runtime_id)?;
        // Registry conflict check up front, shared by both branches — this
        // is what naturally prevents concurrent double-restoration (plan
        // §2 Phase 2 item 2: "先到者 insert，后到者 attach 命中").
        {
            let registry = self.instances.read().await;
            if registry.contains_key(&request.runtime_id) {
                return Err(RuntimeHostError::Conflict {
                    message: format!("runtime '{}' is already started", request.runtime_id),
                });
            }
        }

        if let Some(value) = request.ext.get(EXT_NAMESPACE) {
            reject_launch_overrides(value)?;
        }

        let created_branch = restore
            .as_ref()
            .is_some_and(|state| state.checkpoint.is_some());
        let plan = match restore {
            None => self.prepare_cold_start(&request, backend).await?,
            Some(state) => {
                self.prepare_resume(&request, state, backend, admitted)
                    .await?
            }
        };
        let PreparedStart {
            backend,
            session_dir,
            resume_session_file,
            persisted_state,
        } = plan;
        let llm = match requested_llm {
            Some(config) => Some(config),
            None if admitted || request.binding.version == 1 => None,
            None => load_llm_config(&session_dir).await?,
        };

        let workspace_root = backend.paths().workspace_root().clone();
        let bridge_token = Uuid::new_v4().to_string();
        let activity = Arc::new(tokio::sync::RwLock::new(()));
        self.bridge.register(
            bridge_token.clone(),
            Arc::clone(&backend),
            workspace_root.clone(),
            Arc::clone(&activity),
        );

        let worker_config = worker::PiWorkerConfig {
            limits: Some(self.limits),
            runtime_id: request.runtime_id.clone(),
            executable: self.pi_executable.clone(),
            extension_dir: self.extension_dir.clone(),
            node_bin: self.node_bin.as_ref().map(|dir| dir.path().to_owned()),
            session_dir: session_dir.clone(),
            resume_session_file,
            bridge_url: self.bridge.base_url(),
            bridge_token: bridge_token.clone(),
            workspace_root: workspace_root.0.clone(),
            llm: llm.clone(),
        };
        let (child, stdin, stdout) =
            match worker::spawn_worker_process(&self.worker_executable, &worker_config, None).await
            {
                Ok(parts) => parts,
                Err(error) => {
                    self.bridge.unregister(&bridge_token);
                    if created_branch {
                        let _ = tokio::fs::remove_dir_all(&session_dir).await;
                    }
                    return Err(error);
                }
            };

        let (turn_finished, _) = watch::channel(None);
        process_reaper::record_worker_pgid(&session_dir, child.pgid()).await;
        let instance = Arc::new(PiInstance {
            stdin: Mutex::new(stdin),
            child: Mutex::new(child),
            stdout: Mutex::new(stdout),
            current_turn: Mutex::new(None),
            backend,
            completion: Mutex::new(()),
            poisoned: AtomicBool::new(false),
            bridge_token,
            persisted_state,
            launch_model: llm,
            turn_finished,
            force_killed_turn: Mutex::new(None),
        });

        self.instances
            .write()
            .await
            .insert(request.runtime_id, instance);
        Ok(())
    }

    async fn stop_inner(&self, runtime_id: &str) -> Result<(), RuntimeHostError> {
        let _guard = self.lifecycle.lock().await;
        let instance = {
            let mut registry = self.instances.write().await;
            registry.remove(runtime_id)
        };
        let Some(instance) = instance else {
            return Err(RuntimeHostError::NotFound {
                runtime_id: runtime_id.to_string(),
            });
        };
        let _ = send_worker_request(&instance, WorkerRequest::Shutdown).await;
        {
            let mut child = instance.child.lock().await;
            // Let the worker reap native Pi before closing its RPC pipes.
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            child.terminate().await;
        }
        if let Ok(dir) = self
            .live_session_dir(runtime_id, &instance.persisted_state)
            .await
        {
            process_reaper::clear_worker_pgid(&dir).await;
        }
        self.bridge.unregister(&instance.bridge_token);
        Ok(())
    }

    async fn submit_turn_inner(
        &self,
        input: RuntimeTurnInput,
    ) -> Result<RuntimeEventReceiver, RuntimeHostError> {
        // Resolve before sending control to a worker with no host environment.
        let llm = deployment_model(input.model.as_ref())?;
        if let Some(value) = input.ext.get(EXT_NAMESPACE) {
            reject_launch_overrides(value)?;
            let role: PiRoleConfig = serde_json::from_value(value.clone()).map_err(|e| {
                RuntimeHostError::InvalidRequest {
                    message: e.to_string(),
                }
            })?;
            role.validate()?;
        }
        let instance = self
            .ensure_live_instance(&input.runtime_id, &input.binding, llm.as_ref())
            .await?;
        *instance.force_killed_turn.lock().await = None;
        let (tx, rx) = mpsc::channel(32);

        {
            let mut guard = instance.current_turn.lock().await;
            instance.require_reusable()?;
            if let Some(existing) = guard.as_ref() {
                return Err(RuntimeHostError::Conflict {
                    message: format!(
                        "runtime '{}' already has an active turn '{}'",
                        input.runtime_id, existing.turn_id
                    ),
                });
            }
            *guard = Some(CurrentTurn {
                turn_id: input.turn_id.clone(),
                pending_interactions: HashMap::new(),
                finishing: false,
                cancel_requested: false,
            });
        }

        if let Err(error) = instance.backend.begin_turn(&input.turn_id).await {
            instance.current_turn.lock().await.take();
            return Err(RuntimeHostError::Unavailable {
                message: error.to_string(),
            });
        }
        if let Err(error) =
            send_worker_request(&instance, WorkerRequest::SubmitTurn(input.clone())).await
        {
            if !finish_backend_turn(&instance, &input.turn_id).await {
                instance.poisoned.store(true, Ordering::Release);
            }
            instance.current_turn.lock().await.take();
            return Err(error);
        }
        tokio::spawn(read_worker_turn(Arc::clone(&instance), input.turn_id, tx));

        Ok(rx)
    }

    async fn answer_interaction_inner(
        &self,
        input: RuntimeInteractionInput,
    ) -> Result<(), RuntimeHostError> {
        let instance = self.instance_for(&input.runtime_id).await?;
        {
            let mut current = instance.current_turn.lock().await;
            let turn = current.as_mut().ok_or_else(|| RuntimeHostError::Conflict {
                message: format!("runtime '{}' has no active turn", input.runtime_id),
            })?;
            if turn.turn_id != input.turn_id {
                return Err(RuntimeHostError::Conflict {
                    message: format!(
                        "interaction '{}' belongs to active turn '{}', not '{}'",
                        input.interaction_id, turn.turn_id, input.turn_id
                    ),
                });
            }
            let method = turn
                .pending_interactions
                .get(&input.interaction_id)
                .ok_or_else(|| RuntimeHostError::Conflict {
                    message: format!("interaction '{}' is not pending", input.interaction_id),
                })?;
            // Reject a malformed answer while the interaction stays pending so
            // the caller can retry with a valid one.
            map_answer_to_pi_value(method, &input.answer)?;
            turn.pending_interactions.remove(&input.interaction_id);
        }
        send_worker_request(&instance, WorkerRequest::AnswerInteraction(input)).await
    }

    async fn cancel_inner(
        &self,
        runtime_id: &str,
        turn_id: Option<&str>,
    ) -> Result<(), RuntimeHostError> {
        let instance = self.instance_for(runtime_id).await?;
        let completion = instance.completion.lock().await;
        let mut active = instance.current_turn.lock().await;
        let selected = active
            .as_mut()
            .filter(|active| turn_id.is_none() || turn_id == Some(active.turn_id.as_str()))
            .map(|active| {
                active.cancel_requested = true;
                (active.turn_id.clone(), active.finishing)
            });
        drop(active);
        let Some((selected, finishing)) = selected else {
            return Ok(());
        };
        // Subscribe before asking Pi to abort so the watchdog can observe a
        // terminal that lands immediately after the abort write.
        let mut finished = instance.turn_finished.subscribe();
        // Mark the backend scope cancelled before asking Pi to abort. Concurrent
        // terminal delivery waits for this same completion lock.
        instance
            .backend
            .block_turn(&selected)
            .map_err(|error| RuntimeHostError::Unavailable {
                message: error.to_string(),
            })?;
        drop(completion);

        let cancel_backend = async {
            tokio::time::timeout(TURN_CLEANUP_LIMIT, instance.backend.cancel_turn(&selected))
                .await
                .map_err(|_| RuntimeHostError::Unavailable {
                    message: "Pi sandbox cancellation deadline elapsed".into(),
                })?
                .map_err(|error| RuntimeHostError::Unavailable {
                    message: error.to_string(),
                })
        };
        if finishing {
            return cancel_backend.await;
        }
        let grace = self.cancel_grace;
        let watched = Arc::clone(&instance);
        let watched_turn = selected.clone();
        let watched_runtime = runtime_id.to_string();
        tokio::spawn(async move {
            if finished.borrow().as_deref() == Some(watched_turn.as_str()) {
                return;
            }
            if tokio::time::timeout(grace, finished.changed())
                .await
                .is_ok()
            {
                return;
            }
            // The native worker has finished once backend cleanup starts.
            let completion = watched.completion.lock().await;
            let still_active = watched
                .current_turn
                .lock()
                .await
                .as_ref()
                .is_some_and(|turn| turn.turn_id == watched_turn && !turn.finishing);
            if !still_active {
                return;
            }
            let mut child = watched.child.lock().await;
            // `try_wait` returning `Some` means the worker already exited on
            // its own; the reader will report that failure honestly instead
            // of this watchdog painting it as a cancellation.
            if matches!(child.try_wait(), Ok(Some(_))) {
                return;
            }
            *watched.force_killed_turn.lock().await = Some(watched_turn.clone());
            tracing::warn!(
                runtime_id = %watched_runtime,
                turn_id = %watched_turn,
                "Pi worker did not finish within the cancellation grace period; killing it"
            );
            child.start_terminate();
            drop(completion);
            let _ = tokio::time::timeout(TURN_CLEANUP_LIMIT, child.wait()).await;
        });

        let abort = send_worker_request(
            &instance,
            WorkerRequest::Cancel(RuntimeCancelRequest {
                runtime_id: runtime_id.into(),
                turn_id: Some(selected.clone()),
            }),
        );
        let (cancelled, abort) = tokio::join!(cancel_backend, tokio::time::timeout(grace, abort));
        cancelled?;
        abort.map_err(|_| RuntimeHostError::Unavailable {
            message: "Pi worker cancellation deadline elapsed".into(),
        })?
    }
}

#[cfg(test)]
mod checkpoint_format_tests {
    use super::*;

    #[test]
    fn reads_pi_schema_one_live_state_and_schema_two_checkpoint() {
        let live: RuntimeStateSnapshot = serde_json::from_str(
            r#"{
            "runtime_kind":"pi","schema_version":1,
            "state":{"backend_id":"local","pi_session_dir":"/sessions/session-1"}
        }"#,
        )
        .unwrap();
        let live = PiPersistedState::from_opaque(&live).unwrap();
        assert_eq!(live.pi_session_dir, "/sessions/session-1");
        assert!(live.checkpoint.is_none());

        let checkpoint: RuntimeStateSnapshot = serde_json::from_str(r#"{
            "runtime_kind":"pi","schema_version":2,"state":{
                "backend_id":"local","runtime_id":"session-1","pi_session_dir":"/sessions/session-1",
                "checkpoint":{"role":{},"session_jsonl":null,"llm_config_ref":null,"llm_config":null}
            }
        }"#).unwrap();
        let checkpoint = PiPersistedState::from_opaque(&checkpoint).unwrap();
        assert_eq!(checkpoint.runtime_id.as_deref(), Some("session-1"));
        assert!(checkpoint.checkpoint.unwrap().session_jsonl.is_none());
    }
}
