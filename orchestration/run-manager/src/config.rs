//! File configuration contains descriptors, never model credentials.
use std::collections::BTreeMap;
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::process::Command;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_contract::execution::{
    BackendCapabilities, Capability, EnvironmentRef, Isolation, NetworkPolicy, RootDescription,
    WorkspaceSource,
};
use orchestration_contract::run::{
    BackendKind, BackendSelection, CodeSource, ExecutionRequirements, RunError, RunErrorCode,
    StartRequest, WorkspaceApproval,
};
use orchestration_workspace_pack::{BackendTarget, Confirmation, PreparedPack};
use platform_contracts_agent::ResolvedModel;
use platform_deployment::model::resolve_model;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use platform_deployment::model::ModelEntry as ModelDescriptor;

use crate::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub runs_dir: PathBuf,
    pub algorithms_dir: PathBuf,
    #[serde(
        default,
        deserialize_with = "deserialize_algorithm_parameters",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub algorithm_parameters: BTreeMap<String, BTreeMap<String, Value>>,
    #[serde(default = "default_python")]
    pub python_executable: PathBuf,
    #[serde(default)]
    pub swebench_python: Option<PathBuf>,
    #[serde(default)]
    pub zsoft_tasks_dir: Option<PathBuf>,
    /// Private signing key for local workspace approvals (file:/absolute/path).
    #[serde(default)]
    pub workspace_approval_key_ref: Option<String>,
    #[serde(default)]
    pub models: BTreeMap<String, ModelDescriptor>,
    /// Save a private execution recording in the run directory.
    #[serde(default)]
    pub record_execution: bool,
    #[serde(default)]
    pub backends: Vec<BackendDescriptor>,
    #[serde(default = "default_tasks")]
    pub tasks: BTreeMap<String, TaskDescriptor>,
    #[serde(default = "default_lease")]
    pub lease_ttl_ms: u64,
    #[serde(default)]
    pub limits: crate::limits::Limits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_max_bytes: Option<u64>,
    /// Distribution root containing plugins/opencode and skills/xg-go.
    pub package_directory: Option<PathBuf>,
}

impl Configuration {
    pub fn resolve_model(&self, name: &str) -> Result<ResolvedModel> {
        let entry = self
            .models
            .get(name)
            .ok_or("configured backend model is missing")?;
        Ok(resolve_model(name, entry)?)
    }

    /// Explicit path; no legacy environment or config.env fallback.
    pub fn load(path: &Path) -> Result<Self> {
        let mut config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        let parent = std::fs::canonicalize(path)?
            .parent()
            .ok_or("configuration has no parent")?
            .to_path_buf();
        for entry in [&mut config.runs_dir, &mut config.algorithms_dir] {
            if entry.is_relative() {
                *entry = parent.join(&entry);
            }
        }
        if config.python_executable.is_relative()
            && config.python_executable.components().count() > 1
        {
            config.python_executable = parent.join(&config.python_executable);
        }
        for directory in [&mut config.package_directory, &mut config.zsoft_tasks_dir]
            .into_iter()
            .flatten()
        {
            if directory.is_relative() {
                *directory = parent.join(&directory);
            }
        }
        config.limits.apply_environment()?;
        if config.export_max_bytes == Some(0) {
            return Err("export_max_bytes=0 must be positive when configured".into());
        }
        if config.lease_ttl_ms < 300 {
            return Err("lease ttl must be at least 300ms".into());
        }
        config
            .validate_algorithm_parameters()
            .map_err(|error| format!("{}: {error}", path.display()))?;
        Ok(config)
    }

    fn validate_algorithm_parameters(&self) -> Result<()> {
        if self.algorithm_parameters.is_empty() {
            return Ok(());
        }

        let mut entries = Vec::new();
        for (name, parameters) in &self.algorithm_parameters {
            let location = format!("algorithm_parameters.{name}");
            let entry = self
                .algorithm_entry(name)
                .map_err(|error| format!("{location}: {error}"))?;
            if !entry.is_file() {
                return Err(format!("{location}: algorithm is not installed").into());
            }
            let schema = entry
                .with_file_name("resources")
                .join("run-config-v1.schema.json");
            let schema = match std::fs::read_to_string(&schema) {
                Ok(schema) => schema,
                Err(error) if name == "mcts" && error.kind() == std::io::ErrorKind::NotFound => {
                    include_str!("../../algorithms/mcts/resources/run-config-v1.schema.json").into()
                }
                Err(error) => {
                    return Err(
                        format!("{location}: cannot read {}: {error}", schema.display()).into(),
                    );
                }
            };
            entries.push((location, schema, parameters));
        }

        let mut input = tempfile::tempfile()?;
        serde_json::to_writer(&mut input, &entries)?;
        input.rewind()?;
        let output = Command::new(&self.python_executable)
            .args(["-B", "-c", VALIDATE_ALGORITHM_PARAMETERS])
            .stdin(input)
            .output()
            .map_err(|error| format!("algorithm_parameters: cannot start Python: {error}"))?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr)
                .trim()
                .to_owned()
                .into());
        }
        Ok(())
    }

    pub(crate) fn zsoft_directory_for(&self, request: &StartRequest) -> Result<Option<PathBuf>> {
        let algorithm = &request.config.algorithm;
        let zsoft_source =
            matches!(&request.code_source, CodeSource::Task { task, .. } if task == "zsoft");
        let zsoft_mode = algorithm.namespace == "mcts"
            && algorithm
                .parameters
                .get("task")
                .and_then(|task| task["mode"].as_str())
                == Some("zsoft");
        if !zsoft_source && !zsoft_mode {
            return Ok(None);
        }
        let directory = self.zsoft_tasks_dir.as_ref().ok_or_else(|| {
            RunError::new(
                RunErrorCode::InvalidRequest,
                "ZSoft requires zsoft_tasks_dir in the xg-go configuration",
            )
        })?;
        let invalid = |_| {
            RunError::new(
                RunErrorCode::InvalidRequest,
                "zsoft_tasks_dir must point to a readable ZSoft tasks directory",
            )
        };
        let directory = directory.canonicalize().map_err(invalid)?;
        std::fs::read_dir(&directory).map_err(invalid)?;
        Ok(Some(directory))
    }

    pub fn algorithm_entry(&self, namespace: &str) -> Result<PathBuf> {
        if namespace.is_empty()
            || !namespace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            return Err("invalid algorithm namespace".into());
        }
        Ok(self.algorithms_dir.join(namespace).join("__main__.py"))
    }
}

fn deserialize_algorithm_parameters<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, BTreeMap<String, Value>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;
    let groups = BTreeMap::<String, Value>::deserialize(deserializer)
        .map_err(|error| D::Error::custom(format!("algorithm_parameters: {error}")))?;
    groups
        .into_iter()
        .map(|(name, value)| {
            let Value::Object(parameters) = value else {
                return Err(D::Error::custom(format!(
                    "algorithm_parameters.{name}: expected an object"
                )));
            };
            Ok((name, parameters.into_iter().collect()))
        })
        .collect()
}

const VALIDATE_ALGORITHM_PARAMETERS: &str = r#"
import json
import sys

import jsonschema

for location, source, parameters in json.load(sys.stdin):
    try:
        schema = json.loads(source)
        # Each file entry supplies only overrides, so top-level fields are optional.
        if isinstance(schema, dict):
            schema.pop("required", None)
        jsonschema.validate(parameters, schema)
    except jsonschema.ValidationError as error:
        field = "".join(f".{part}" for part in error.absolute_path)
        sys.exit(f"{location}{field}: {error.message}")
    except (json.JSONDecodeError, jsonschema.SchemaError) as error:
        sys.exit(f"{location}: invalid parameter schema: {error}")
"#;

/// Names that can be exposed as installed algorithm commands.
pub fn installed_algorithms(config: &Configuration) -> Result<Vec<String>> {
    let entries = match std::fs::read_dir(&config.algorithms_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.path().join("__main__.py").is_file() {
            continue;
        }
        let file_name = entry.file_name();
        if let Some(name) = file_name.to_str().filter(|name| {
            let valid_start = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
            name.as_bytes().first().copied().is_some_and(valid_start)
                && name.bytes().all(|b| valid_start(b) || b == b'-')
                && *name != "xg-go"
        }) {
            names.push(name.to_owned());
        } else {
            eprintln!("Skipping algorithm with invalid or reserved name: {file_name:?}");
        }
    }
    names.sort_unstable();
    Ok(names)
}

/// Actual provider/Agent capabilities supplied by the configured backend.
/// External backends must supply their own declaration; the host does not
/// invent guarantees on their behalf.
#[derive(Debug, Clone)]
pub struct BackendRegistration {
    pub kind: BackendKind,
    pub capabilities: BackendCapabilities,
}

pub fn select_backend(
    request: &StartRequest,
    backends: &[BackendRegistration],
) -> Result<BackendKind> {
    let selected = preferred_backend(&request.config.backend, backends, |backend| backend.kind)?;
    let caps = &selected.capabilities;
    let needs = &request.config.requirements;
    if !needs.capabilities.is_subset(&caps.capabilities)
        || !caps
            .network_policies
            .contains(&request.config.network_policy)
        || !caps.isolation.satisfies(needs.isolation)
        || (needs.joint_snapshots && !caps.joint_snapshots)
        || (needs.independent_branches && !caps.independent_branches)
        || (needs.can_reset_history && !caps.can_reset_history)
    {
        return Err(RunError::new(
            RunErrorCode::CapabilityMismatch,
            "selected backend cannot satisfy run requirements",
        )
        .into());
    }
    Ok(selected.kind)
}

/// Resolve the configured backend before performing live admission checks.
pub fn configured_backend<'a>(
    config: &'a Configuration,
    selection: &BackendSelection,
) -> Result<&'a BackendDescriptor> {
    let backend = preferred_backend(selection, &config.backends, |backend| backend.kind)?;
    if config
        .backends
        .iter()
        .filter(|entry| entry.kind == backend.kind)
        .count()
        != 1
    {
        return Err("duplicate backend registration".into());
    }
    Ok(backend)
}

fn preferred_backend<'a, T>(
    selection: &BackendSelection,
    backends: &'a [T],
    kind: impl Fn(&T) -> BackendKind,
) -> Result<&'a T> {
    match selection {
        BackendSelection::Explicit(selected) => backends.iter().find(|b| kind(b) == *selected),
        BackendSelection::Auto => [
            BackendKind::Thinkprocess,
            BackendKind::E2b,
            BackendKind::Docker,
            BackendKind::Worktree,
        ]
        .into_iter()
        .find_map(|selected| backends.iter().find(|b| kind(b) == selected)),
    }
    .ok_or_else(|| {
        RunError::new(
            RunErrorCode::BackendUnavailable,
            "requested backend is not configured",
        )
        .into()
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendDescriptor {
    pub kind: BackendKind,
    pub driver: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub e2b: Option<E2bDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker: Option<DockerDescriptor>,
}

/// Connection settings for the own-backend assembly; contains no credential.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct E2bDescriptor {
    pub api_url: String,
    pub domain: String,
    pub envd_scheme: String,
    pub credential_ref: String,
    pub timeout_secs: u64,
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_opencode")]
    pub opencode_executable: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub solver_agent: Option<SolverAgent>,
    #[serde(default)]
    pub image_templates: BTreeMap<String, String>,
}

/// Host-selected local image and model configuration for the Docker backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerDescriptor {
    pub image: String,
    #[serde(default = "default_docker_socket")]
    pub socket: String,
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_opencode")]
    pub opencode_executable: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub solver_agent: Option<SolverAgent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SolverAgentKind {
    Opencode,
    Xiaoo,
}

impl SolverAgentKind {
    pub(crate) fn uses_deployment_model(self) -> bool {
        self == Self::Xiaoo
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SolverAgent {
    pub kind: SolverAgentKind,
    pub executable: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SolverIdentity {
    pub kind: SolverAgentKind,
    pub executable: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_commit: Option<String>,
}

fn default_docker_socket() -> String {
    "/var/run/docker.sock".into()
}

fn default_model() -> String {
    "solver".into()
}
fn default_opencode() -> PathBuf {
    "/usr/local/bin/opencode".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDescriptor {
    /// Image naming pattern with {reference} replaced by the task instance ID.
    pub image: String,
    pub working_directory: String,
    #[serde(rename = "default_network_policy", default = "default_network_policy")]
    pub(crate) network: NetworkPolicy,
    #[serde(default)]
    pub instances: BTreeMap<String, GitWorkspace>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitWorkspace {
    pub repository: String,
    pub commit: String,
}

fn default_network_policy() -> NetworkPolicy {
    NetworkPolicy::AllowInternet
}

fn default_lease() -> u64 {
    30_000
}
fn default_python() -> PathBuf {
    "python3".into()
}
pub(crate) struct TaskRegistration {
    aliases: &'static [&'static str],
    pub mode: &'static str,
    pub reference_argument: Option<&'static str>,
    pub network: NetworkPolicy,
    image: Option<&'static str>,
}

impl TaskRegistration {
    pub fn requirements(&self, isolation: Isolation) -> ExecutionRequirements {
        use Capability::*;
        ExecutionRequirements {
            capabilities: [PrepareRoot, Snapshot, Fork, AgentTurn, Exec, Diff].into(),
            isolation,
            joint_snapshots: true,
            independent_branches: true,
            can_reset_history: true,
        }
    }
}

const TASKS: &[TaskRegistration] = &[
    TaskRegistration {
        aliases: &["generic"],
        mode: "generic",
        reference_argument: None,
        network: NetworkPolicy::AllowInternet,
        image: None,
    },
    TaskRegistration {
        aliases: &["swe_bench", "swe-bench", "sweverified"],
        mode: "sweverified",
        reference_argument: Some("instance_id"),
        network: NetworkPolicy::AllowInternet,
        image: Some("swebench/sweb.eval.x86_64.{reference}:latest"),
    },
    TaskRegistration {
        aliases: &["deepswe", "deep_swe"],
        mode: "deepswe",
        reference_argument: Some("task_id"),
        network: NetworkPolicy::AllowInternet,
        image: Some("deepswe/{reference}:latest"),
    },
    TaskRegistration {
        aliases: &["zsoft"],
        mode: "zsoft",
        reference_argument: Some("task_id"),
        network: NetworkPolicy::AllowInternet,
        image: None,
    },
];

pub(crate) fn task_registration(name: &str) -> Option<&'static TaskRegistration> {
    TASKS.iter().find(|task| task.aliases.contains(&name))
}

fn default_tasks() -> BTreeMap<String, TaskDescriptor> {
    TASKS
        .iter()
        .filter_map(|task| {
            Some((
                task.aliases[0].into(),
                TaskDescriptor {
                    image: task.image?.into(),
                    working_directory: "/testbed".into(),
                    network: task.network,
                    instances: BTreeMap::new(),
                },
            ))
        })
        .collect()
}

pub(crate) const PACKAGE_TEMPLATE: &str = "base";
pub(crate) const PACKAGE_ROOT: &str = "/home/user/workspace/repo";

impl Configuration {
    pub(crate) fn task(&self, name: &str) -> Option<&TaskDescriptor> {
        self.tasks.get(name).or_else(|| {
            let task = task_registration(name)?;
            self.tasks.get(task.aliases[0])
        })
    }

    /// Prepare a content fixture for an injected execution backend. Live uploads
    /// use the signed approval path in entry.
    pub fn prepare_local_workspace(
        &self,
        path: &Path,
        kind: BackendKind,
        policy: NetworkPolicy,
    ) -> Result<PreparedPack> {
        let backend = self
            .backends
            .iter()
            .find(|backend| backend.kind == kind)
            .ok_or_else(|| {
                RunError::new(
                    RunErrorCode::BackendUnavailable,
                    "workspace backend is not configured",
                )
            })?;
        let e2b = backend
            .e2b
            .as_ref()
            .filter(|_| kind == BackendKind::E2b && backend.driver == "own")
            .ok_or_else(|| {
                RunError::new(
                    RunErrorCode::WorkspaceUnsupported,
                    "selected backend does not support workspace upload",
                )
            })?;
        let target = BackendTarget {
            provider: "e2b".into(),
            configuration_fingerprint: orchestration_workspace_pack::digest(&serde_json::to_vec(
                &(
                    &e2b.api_url,
                    &e2b.domain,
                    &e2b.envd_scheme,
                    &e2b.credential_ref,
                    PACKAGE_TEMPLATE,
                    PACKAGE_ROOT,
                    policy,
                ),
            )?),
        };
        let path = std::path::absolute(path)?;
        orchestration_workspace_pack::prepare_with_limits(
            &path,
            &path,
            None,
            target,
            &[],
            self.limits.workspace,
        )
        .map_err(|error| RunError::new(RunErrorCode::InvalidRequest, error.to_string()).into())
    }

    /// A managed SWE solve and its official evaluation share one instance.
    pub(crate) fn swebench_identity<'a>(
        &'a self,
        request: &'a StartRequest,
    ) -> Result<Option<(&'a str, &'a GitWorkspace)>> {
        let algorithm = &request.config.algorithm;
        if algorithm.namespace != "mcts"
            || algorithm
                .parameters
                .get("task")
                .and_then(|task| task["mode"].as_str())
                != Some("sweverified")
        {
            return Ok(None);
        }
        let mismatch = |message| RunError::new(RunErrorCode::InvalidRequest, message);
        let CodeSource::Task { task, reference } = &request.code_source else {
            return Err(mismatch(
                "SWE-bench requires a task code source with an instance reference",
            )
            .into());
        };
        let requested = algorithm
            .parameters
            .get("task")
            .and_then(|task| task["arguments"]["instance_id"].as_str());
        if !task_registration(task).is_some_and(|task| task.mode == "sweverified")
            || requested != Some(reference.as_str())
        {
            return Err(mismatch(
                "SWE-bench code_source.reference must match task.arguments.instance_id",
            )
            .into());
        }
        let source = self
            .task(task)
            .and_then(|task| task.instances.get(reference))
            .ok_or_else(|| {
                mismatch("SWE-bench instance repository and base commit are not configured")
            })?;
        Ok(Some((reference, source)))
    }

    pub fn root_description(&self, request: &StartRequest) -> Result<RootDescription> {
        let (environment, workspace, working_directory) = match &request.code_source {
            CodeSource::Snapshot { state_id } => (
                EnvironmentRef::Template("existing-snapshot".into()),
                WorkspaceSource::Snapshot {
                    state_id: state_id.clone(),
                },
                "/testbed".into(),
            ),
            CodeSource::Task { task, reference } => {
                let task = self
                    .task(task)
                    .ok_or("task description is not configured")?;
                let source = task
                    .instances
                    .get(reference)
                    .ok_or("task repository and immutable commit are not configured")?;
                if source.commit.len() != 40
                    || !source.commit.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err("task commit must be a full immutable Git SHA".into());
                }
                (
                    EnvironmentRef::Image(task.image.replace("{reference}", reference)),
                    WorkspaceSource::Git {
                        repository: source.repository.clone(),
                        commit: source.commit.clone(),
                    },
                    task.working_directory.clone(),
                )
            }
            CodeSource::LocalRepository { path } => {
                let mismatch = || {
                    RunError::new(
                    RunErrorCode::WorkspaceApprovalMismatch,
                    "workspace contents or upload target changed; review and confirm the new manifest",
                )
                };
                let BackendSelection::Explicit(kind) = request.config.backend else {
                    return Err(mismatch().into());
                };
                let Some(WorkspaceApproval {
                    backend,
                    digest,
                    manifest_ref,
                }) = &request.approval.workspace
                else {
                    return Err(mismatch().into());
                };
                if kind != *backend {
                    return Err(mismatch().into());
                }
                let pack =
                    self.prepare_local_workspace(path, kind, request.config.network_policy)?;
                let manifest = pack.manifest();
                if digest != &manifest.archive_sha256 {
                    return Err(mismatch().into());
                }
                let confirmation = Confirmation {
                    binding_sha256: manifest_ref.clone(),
                };
                let bytes = pack
                    .validated_bytes(&confirmation, &manifest.target)
                    .map_err(|_| mismatch())?;
                (
                    EnvironmentRef::Template(PACKAGE_TEMPLATE.into()),
                    WorkspaceSource::Package {
                        content_base64: STANDARD.encode(bytes),
                        manifest: serde_json::to_value(manifest)?,
                        confirmation: manifest_ref.clone(),
                    },
                    PACKAGE_ROOT.into(),
                )
            }
            CodeSource::WorkspacePackage { .. } => {
                return Err("workspace upload is unsupported".into())
            }
        };
        Ok(RootDescription {
            environment,
            workspace,
            working_directory,
            network_policy: request.config.network_policy,
        })
    }
}
