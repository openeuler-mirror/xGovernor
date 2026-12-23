//! Run configuration loaded from a JSON file.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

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
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Result;
pub use platform_sandbox::worktree::WorktreeIsolation;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub runs_dir: PathBuf,
    #[serde(skip)]
    config_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub prompt_profiles: BTreeMap<String, PromptProfile>,
    pub algorithms_dir: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<SolverAgentKind>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub algorithm_parameters: BTreeMap<String, Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "algorithm_name"
    )]
    pub algorithm: Option<String>,
    #[serde(default = "default_python")]
    pub python_executable: PathBuf,
    /// Private signing key for local workspace approvals (file:/absolute/path).
    #[serde(default)]
    pub workspace_approval_key_ref: Option<String>,
    /// Save a private execution recording in the run directory.
    #[serde(default)]
    pub record_execution: bool,
    #[serde(default)]
    pub backends: Vec<BackendDescriptor>,
    #[serde(default)]
    pub tasks: BTreeMap<String, TaskDescriptor>,
    #[serde(default = "default_lease")]
    pub lease_ttl_ms: u64,
    #[serde(default)]
    pub limits: crate::limits::Limits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_archive_max_bytes: Option<u64>,
    /// Distribution root containing plugins/opencode and skills/xg-go.
    pub package_directory: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptProfile {
    pub directory: PathBuf,
    #[serde(default)]
    pub fallback: Option<String>,
}

pub(crate) fn profile_metadata(snapshot: &Value) -> Value {
    use sha2::{Digest, Sha256};
    let roles = |key: &str| {
        snapshot[key]
            .as_object()
            .into_iter()
            .flat_map(|items| items.keys().cloned())
            .collect::<Vec<_>>()
    };
    serde_json::json!({
        "name":snapshot["name"], "roles":roles("templates"), "turns":roles("turn_templates"),
        "sha256":format!("{:x}",Sha256::digest(snapshot.to_string().as_bytes()))
    })
}

impl PromptProfile {
    pub(crate) fn snapshot(&self, name: &str) -> std::result::Result<Value, String> {
        if self.fallback.as_deref().is_some_and(|v| v != "generic") {
            return Err("prompt profile fallback must be generic".into());
        }
        if !self.directory.is_dir() {
            return Err(format!("prompt profile {name}: directory not found"));
        }
        use std::io::Read;
        const FILE_LIMIT: u64 = 64 * 1024;
        const TOTAL_LIMIT: usize = 256 * 1024;
        let mut total = 0;
        let mut templates = BTreeMap::new();
        let mut turns = BTreeMap::new();
        for (role, &has_turn) in &orchestration_contract::CATALOG.profile_roles {
            for (prefix, target) in [("prompt", &mut templates), ("turn", &mut turns)] {
                if prefix == "turn" && !has_turn {
                    continue;
                }
                let file = format!("{prefix}_{}.txt", role.replace('-', "_"));
                let path = self.directory.join(&file);
                let meta = match path.symlink_metadata() {
                    Ok(meta) => meta,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(format!("{file}: {e}")),
                };
                if !meta.is_file() {
                    return Err(format!("{file}: expected a regular file"));
                }
                let mut text = String::new();
                std::fs::File::open(path)
                    .and_then(|input| input.take(FILE_LIMIT + 1).read_to_string(&mut text))
                    .map_err(|e| format!("{file}: {e}"))?;
                total += text.len();
                if text.len() > FILE_LIMIT as usize || total > TOTAL_LIMIT {
                    return Err(format!(
                        "{file}: prompt size exceeds 64 KiB per file or 256 KiB per profile"
                    ));
                }
                if text.trim().is_empty() || text.contains('\0') {
                    return Err(format!("{file}: expected non-empty UTF-8 text without NUL"));
                }
                target.insert(role, text);
            }
        }
        if templates.is_empty() && turns.is_empty() {
            return Err(format!("prompt profile {name}: no role templates found"));
        }
        let mut snapshot = serde_json::json!({"name": name, "templates":templates});
        if !turns.is_empty() {
            snapshot["turn_templates"] = serde_json::json!(turns);
        }
        Ok(snapshot)
    }
}

fn algorithm_name<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

impl Configuration {
    pub fn default_algorithm(&self) -> &str {
        self.algorithm
            .as_deref()
            .unwrap_or(orchestration_contract::DEFAULT_ALGORITHM)
    }

    /// Explicit path; no legacy environment or config.env fallback.
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_inner(path, false)
    }

    /// Load only for reap and usage settlement. A broken mount list must not strand a run.
    pub fn load_for_recovery(path: &Path) -> Result<Self> {
        Self::load_inner(path, true)
    }

    fn load_inner(path: &Path, recovery: bool) -> Result<Self> {
        let bytes = std::fs::read(path)?;
        let orchestration_query::UniqueJson(mut value) = serde_json::from_slice(&bytes)?;
        if recovery {
            if let Some(backends) = value.get_mut("backends").and_then(Value::as_array_mut) {
                for backend in backends {
                    if let Some(settings) =
                        backend.get_mut("worktree").and_then(Value::as_object_mut)
                    {
                        settings.remove("read_only_paths");
                    }
                }
            }
        }
        let mut config: Self = serde_json::from_value(value)?;
        for backend in &config.backends {
            if let Some(policy) = &backend.worktree {
                policy
                    .isolation
                    .validate_read_only_paths(&policy.read_only_paths)?;
            }
            if backend.worktree.is_some() && backend.kind != BackendKind::Worktree {
                return Err("worktree settings require a worktree backend".into());
            }
            if backend.kind == BackendKind::Worktree
                && (backend.driver != "own" || backend.e2b.is_some() || backend.docker.is_some())
            {
                return Err("worktree requires the own driver and matching settings".into());
            }
        }
        let file = std::fs::canonicalize(path)?;
        config.config_file = Some(file.clone());
        let parent = file
            .parent()
            .ok_or("configuration has no parent")?
            .to_path_buf();
        for profile in config.prompt_profiles.values_mut() {
            if profile.directory.is_relative() {
                profile.directory = parent.join(&profile.directory);
            }
        }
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
        if let Some(directory) = &mut config.package_directory {
            if directory.is_relative() {
                *directory = parent.join(&directory);
            }
        }
        config.limits.apply_environment()?;
        if config.candidate_archive_max_bytes == Some(0) {
            return Err("candidate_archive_max_bytes must be positive when configured".into());
        }
        if config.export_max_bytes == Some(0) {
            return Err("export_max_bytes=0 must be positive when configured".into());
        }
        if config.lease_ttl_ms < 300 {
            return Err("lease ttl must be at least 300ms".into());
        }
        Ok(config)
    }

    pub fn check_worktree(&self, backend: &BackendDescriptor) -> Result<()> {
        let mode = backend
            .worktree_isolation()
            .ok_or("missing worktree policy")?;
        mode.check(
            &self.runs_dir,
            &self.worktree_protected_paths(mode),
            backend.read_only_paths(),
        )?;
        Ok(())
    }

    pub(crate) fn worktree_protected_paths(&self, mode: WorktreeIsolation) -> Vec<PathBuf> {
        use platform_deployment::credential::{parse_credential_ref, CredentialRef};
        if mode == WorktreeIsolation::None {
            return vec![];
        }
        let mut paths: Vec<_> = self.config_file.iter().cloned().collect();
        let credentials = self
            .backends
            .iter()
            .filter_map(|b| b.e2b.as_ref().map(|e| &e.credential_ref));
        for reference in self.workspace_approval_key_ref.iter().chain(credentials) {
            if let Ok(CredentialRef::File(path)) = parse_credential_ref(reference) {
                paths.push(path.to_owned());
            }
        }
        paths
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
    // A source checkout can contain entry scripts for optional, uninstalled wheels.
    if config
        .algorithms_dir
        .join("common/resources/catalog.json")
        .is_file()
    {
        let packages = names
            .iter()
            .filter_map(|name| orchestration_contract::algorithm(name).map(|s| &s.package));
        let output = std::process::Command::new(&config.python_executable)
            .args([
                "-IB",
                "-c",
                "from importlib.util import find_spec
import sys
for package in sys.argv[1:]:
    if find_spec(package) is None: print(package)",
            ])
            .args(packages)
            .output()?;
        if !output.status.success() {
            return Err("cannot inspect installed Python packages".into());
        }
        let missing = String::from_utf8(output.stdout)?;
        names.retain(|name| {
            !orchestration_contract::algorithm(name)
                .is_some_and(|s| missing.lines().any(|package| package == s.package))
        });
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeDescriptor>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorktreeDescriptor {
    pub isolation: WorktreeIsolation,
    pub read_only_paths: Vec<PathBuf>,
}

impl BackendDescriptor {
    pub fn worktree_isolation(&self) -> Option<WorktreeIsolation> {
        (self.kind == BackendKind::Worktree).then(|| {
            self.worktree
                .as_ref()
                .map(|w| w.isolation)
                .unwrap_or_default()
        })
    }

    pub(crate) fn read_only_paths(&self) -> &[PathBuf] {
        self.worktree.as_ref().map_or(&[], |w| &w.read_only_paths)
    }

    pub(crate) fn with_resolved_worktree_paths(&self) -> Result<Self> {
        let mut backend = self.clone();
        if let Some(policy) = &mut backend.worktree {
            policy.read_only_paths = policy
                .isolation
                .resolve_read_only_paths(&policy.read_only_paths)
                .map_err(|e| {
                    RunError::new(
                        RunErrorCode::BackendUnavailable,
                        format!("Worktree admission failed: {e}"),
                    )
                })?;
        }
        Ok(backend)
    }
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
    #[serde(default)]
    pub image_templates: BTreeMap<String, String>,
}

/// Host-selected local image and socket for the Docker backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerDescriptor {
    pub image: String,
    #[serde(default = "default_docker_socket")]
    pub socket: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_user: Option<String>,
    #[serde(flatten)]
    pub limits: platform_deployment::limits::DockerLimitOverrides,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SolverAgentKind {
    Opencode,
    Xiaoo,
}

impl SolverAgentKind {
    pub(crate) fn uses_run_directory(self, backend: BackendKind) -> bool {
        self == Self::Opencode && matches!(backend, BackendKind::E2b | BackendKind::Worktree)
    }

    pub fn command(self) -> &'static str {
        match self {
            Self::Opencode => "opencode",
            Self::Xiaoo => "xiaoo",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Opencode => "OpenCode",
            Self::Xiaoo => "xiaoO",
        }
    }
}

impl std::str::FromStr for SolverAgentKind {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "opencode" => Ok(Self::Opencode),
            "xiaoo" => Ok(Self::Xiaoo),
            _ => Err("choose opencode or xiaoo"),
        }
    }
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
pub(crate) fn task_requirements(isolation: Isolation) -> ExecutionRequirements {
    use Capability::*;
    ExecutionRequirements {
        capabilities: [PrepareRoot, Snapshot, Fork, AgentTurn, Exec, Diff].into(),
        isolation,
        joint_snapshots: true,
        independent_branches: true,
        can_reset_history: true,
    }
}

pub(crate) const PACKAGE_TEMPLATE: &str = "base";
pub(crate) const PACKAGE_ROOT: &str = "/home/user/workspace/repo";

impl Configuration {
    pub(crate) fn task(&self, name: &str) -> Option<&TaskDescriptor> {
        self.tasks.get(name)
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

    pub(crate) fn generic_docker(&self, request: &StartRequest) -> Option<&DockerDescriptor> {
        if !matches!(&request.code_source, CodeSource::Task { task, .. } if task == "generic") {
            return None;
        }
        let backend = configured_backend(self, &request.config.backend).ok()?;
        if backend.kind != BackendKind::Docker {
            return None;
        }
        backend.docker.as_ref()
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
                    // Mirror the image selected by the host's Docker provider.
                    EnvironmentRef::Image(self.generic_docker(request).map_or_else(
                        || task.image.replace("{reference}", reference),
                        |docker| docker.image.clone(),
                    )),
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

#[cfg(test)]
mod docker_settings_tests {
    use super::DockerDescriptor;
    use platform_sandbox::docker::{DockerConfig, DEFAULT_TOOL_USER};
    use serde_json::json;

    #[test]
    fn rejects_unknown_and_mistyped_settings() {
        for value in [
            json!({"image":"fixture","cpu":4}),
            json!({"image":"fixture","cpus":"4"}),
            json!({"image":"fixture","pids":-1}),
        ] {
            assert!(serde_json::from_value::<DockerDescriptor>(value).is_err());
        }
    }

    #[test]
    fn file_overrides_env_per_field() {
        // Do not mutate process-wide environment while other tests run.
        if std::env::var_os("XG_TEST_DOCKER_OVERRIDES").is_none() {
            for scenario in ["defaults", "mixed", "environment", "root"] {
                let mut child = std::process::Command::new(std::env::current_exe().unwrap());
                child
                    .arg("docker_settings_tests::file_overrides_env_per_field")
                    .env_clear()
                    .env("XG_TEST_DOCKER_OVERRIDES", scenario);
                if scenario != "defaults" {
                    child
                        .env(
                            "XGOVERNOR_DOCKER_TOOL_USER",
                            if scenario == "root" {
                                "0:1000"
                            } else {
                                "2000:2001"
                            },
                        )
                        .env(
                            "XGOVERNOR_DOCKER_CPUS",
                            if scenario == "mixed" { "bad" } else { "3" },
                        )
                        .env("XGOVERNOR_DOCKER_MEMORY_MB", "4096")
                        .env("XGOVERNOR_DOCKER_MAX_TIMEOUT_MS", "3000");
                }
                let output = child.output().unwrap();
                assert!(
                    output.status.success(),
                    "{} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }
        let resolve = |value| {
            let settings: DockerDescriptor = serde_json::from_value(value).unwrap();
            DockerConfig::from_env_with_overrides(settings.tool_user.as_deref(), &settings.limits)
        };
        let minimal = json!({"image":"fixture"});
        match std::env::var("XG_TEST_DOCKER_OVERRIDES").unwrap().as_str() {
            "root" => assert!(resolve(minimal).is_err()),
            "defaults" => {
                let cfg = resolve(minimal).unwrap();
                assert_eq!(cfg.tool_user, DEFAULT_TOOL_USER);
                assert_eq!(cfg.limits, Default::default());
                for invalid in [
                    json!({"image":"fixture","tool_user":"abc"}),
                    json!({"image":"fixture","tool_user":"1000:0"}),
                    json!({"image":"fixture","tool_user":"0:1000"}),
                    json!({"image":"fixture","memory_mb":0}),
                    json!({"image":"fixture","snapshot_max_bytes":0}),
                ] {
                    assert!(resolve(invalid).is_err());
                }
            }
            "environment" => {
                let cfg = resolve(minimal).unwrap();
                assert_eq!(cfg.tool_user, "2000:2001");
                assert_eq!(cfg.limits.cpus, 3);
                assert_eq!(cfg.limits, DockerConfig::from_env().unwrap().limits);
            }
            "mixed" => {
                let cfg=resolve(json!({"image":"fixture","tool_user":"1000:1001","cpus":4,"max_containers":6,"timeout_ms":2000,"tool_file_bytes":12345,"snapshot_max_count":42})).unwrap();
                assert_eq!(cfg.tool_user, "1000:1001");
                assert_eq!(cfg.limits.cpus, 4);
                assert_eq!(cfg.limits.memory_mb, 4096);
                assert_eq!(cfg.limits.max_containers, 6);
                assert_eq!(cfg.limits.file_bytes, Some(12345));
                assert_eq!(cfg.limits.snapshot_max_count, 42);
                assert_eq!(cfg.limits.timeout_ms, Some(2000));
                assert_eq!(cfg.limits.max_timeout_ms, Some(3000));
                assert!(resolve(json!({"image":"fixture","cpus":4,"timeout_ms":4000})).is_err());
                assert!(resolve(minimal).is_err());
            }
            _ => unreachable!(),
        }
    }
}
