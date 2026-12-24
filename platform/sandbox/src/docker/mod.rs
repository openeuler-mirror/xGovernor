//! Host-managed Docker environments with filesystem snapshots and no host mounts.
mod bootstrap;
mod operations;
use bootstrap::{bootstrapped, BOOTSTRAP, BOOTSTRAP_USER};
#[cfg(test)]
mod release_tests;
mod snapshots;

use crate::OperationAttach;
use async_trait::async_trait;
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::*;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) const KIND: &str = "docker";
pub(crate) struct Policy;

impl crate::policy::ProviderPolicy for Policy {
    fn remote_workspace(&self) -> bool {
        true
    }

    fn workspace_options(&self) -> &'static [&'static str] {
        &["image", "bootstrap"]
    }

    fn supervised_execution(&self) -> bool {
        true
    }

    fn checkpoint_fence(&self) -> crate::policy::CheckpointFence {
        crate::policy::CheckpointFence::Provider
    }

    fn independent_snapshot_expiry(&self) -> bool {
        true
    }

    fn inspect_registered(&self) -> bool {
        true
    }

    fn matches_deployment(&self, instance: &ProviderInstance, options: &Value) -> bool {
        ["network_mode", "workspace_root"]
            .iter()
            .all(|field| instance.metadata[*field] == options[*field])
    }

    fn owner<'a>(&self, instance: &'a ProviderInstance) -> Option<&'a str> {
        instance.metadata["owner_ref"].as_str()
    }

    fn inventory_request<'a>(&self, instance: &'a ProviderInstance, _: &str) -> Option<&'a str> {
        instance.metadata["request_id"].as_str()
    }
}

const LABEL: &str = "io.xgovernor.docker-prototype";
const OWNER: &str = "io.xgovernor.owner";
const REQUEST: &str = "io.xgovernor.request";
const EXPIRES: &str = "io.xgovernor.expires-at-ms";
const WORKSPACE: &str = "/workspace";

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DockerNetworkMode {
    None,
    Default,
    Bridge,
}

impl Default for DockerNetworkMode {
    fn default() -> Self {
        Self::Default
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerProviderOptions {
    #[serde(default)]
    pub workspace_root: Option<String>,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub network_mode: DockerNetworkMode,
    #[serde(default)]
    pub isolate_peers: bool,
    /// Install the bundled helper and prepare workspace ownership in the container.
    #[serde(default)]
    pub bootstrap: bool,
}

impl DockerProviderOptions {
    /// Parse session-facing options. Image selection belongs to trusted hosts.
    pub fn parse(value: &Value) -> Result<Self, ProviderControlError> {
        if value.get("image").is_some() {
            return Err(invalid("Docker image selection requires host admission"));
        }
        Self::parse_host(value)
    }

    /// Paths refer to the container and remain unchanged through attach and restore.
    pub fn parse_host(value: &Value) -> Result<Self, ProviderControlError> {
        let options: Self = serde_json::from_value(if value.is_null() {
            json!({})
        } else {
            value.clone()
        })
        .map_err(|error| invalid(format!("invalid Docker provider_options: {error}")))?;
        validate_workspace_root(options.workspace_root())?;
        if options.image.as_deref().is_some_and(|image| {
            image.is_empty() || image.starts_with('-') || image.chars().any(char::is_whitespace)
        }) {
            return Err(invalid("invalid Docker image reference"));
        }
        if options.bootstrap && options.workspace_root() == "/" {
            return Err(invalid("Docker bootstrap cannot use / as workspace_root"));
        }
        Ok(options)
    }

    pub fn workspace_root(&self) -> &str {
        self.workspace_root.as_deref().unwrap_or(WORKSPACE)
    }
}

fn validate_workspace_root(root: &str) -> Result<(), ProviderControlError> {
    if !root.starts_with('/')
        || root.chars().any(char::is_control)
        || (root != "/"
            && root[1..]
                .split('/')
                .any(|part| matches!(part, "" | "." | "..")))
    {
        return Err(invalid(
            "Docker workspace_root must be a normalized absolute container directory",
        ));
    }
    Ok(())
}

fn validate_requested_workspace(value: &Value, root: &str) -> Result<(), ProviderControlError> {
    if value["Config"]["WorkingDir"].as_str() != Some(root) {
        return Err(invalid(
            "existing container workspace differs from the requested Docker workspace_root",
        ));
    }
    Ok(())
}

mod config;
mod control;
pub(super) const HELPER_PROTOCOL: u64 = 4;

pub use config::{DockerConfig, DockerLimits, DEFAULT_TOOL_USER};
use control::{Control, Journal};

fn invalid(message: impl ToString) -> ProviderControlError {
    ProviderControlError::InvalidRequest {
        message: message.to_string(),
    }
}
fn transport(message: impl ToString) -> ProviderControlError {
    ProviderControlError::Transport {
        message: message.to_string(),
    }
}
fn conflict(message: &str) -> ProviderControlError {
    ProviderControlError::Conflict {
        message: message.into(),
    }
}
fn unsupported(capability: &str) -> ProviderControlError {
    ProviderControlError::UnsupportedCapability {
        provider: ProviderKind(KIND.into()),
        capability: capability.into(),
    }
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn args(values: &[&str]) -> Vec<String> {
    values.iter().map(|s| s.to_string()).collect()
}

fn capabilities(snapshots: bool) -> ProviderCapabilities {
    ProviderCapabilities {
        lifecycle: [ProviderCapability::ResourceLimits]
            .into_iter()
            .chain(snapshots.then_some(ProviderCapability::Snapshot))
            .chain(snapshots.then_some(ProviderCapability::Pause))
            .collect(),
        operation_plane: ProviderOperationCapabilities {
            exec: true,
            file_read: true,
            file_write: true,
            search: true,
            export_file: true,
            network: true,
            ..Default::default()
        },
    }
}

#[derive(Clone)]
pub struct DockerProvider {
    config: Arc<DockerConfig>,
    bootstrap_dir: std::path::PathBuf,
    kind: ProviderKind,
    creation_lock: Arc<tokio::sync::Mutex<()>>,
    journal: Arc<Journal>,
    snapshots: Arc<snapshots::SnapshotStore>,
    snapshot_lock: Arc<tokio::sync::Mutex<()>>,
    controls: Arc<std::sync::Mutex<std::collections::HashMap<String, Arc<Control>>>>,
}
impl DockerProvider {
    pub fn new(config: DockerConfig) -> Result<Self, ProviderControlError> {
        config.validate()?;
        let journal = Arc::new(Journal::open(&config)?);
        Ok(Self {
            bootstrap_dir: bootstrap::deployment_bootstrap_dir()?,
            snapshots: Arc::new(snapshots::SnapshotStore::open(&config)?),
            snapshot_lock: Default::default(),
            journal,
            controls: Default::default(),
            config: Arc::new(config),
            kind: ProviderKind(KIND.into()),
            creation_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    pub fn snapshot_ttl(&self) -> Option<std::time::Duration> {
        self.config
            .limits
            .snapshot_enabled
            .then(|| std::time::Duration::from_secs(self.config.limits.snapshot_ttl_secs))
    }

    fn control(&self, id: &str) -> Result<Arc<Control>, ProviderControlError> {
        let mut controls = self.controls.lock().unwrap();
        if let Some(control) = controls.get(id) {
            return Ok(control.clone());
        }
        let control = Arc::new(Control::new(self.journal.clone(), id.into())?);
        controls.insert(id.into(), control.clone());
        Ok(control)
    }

    fn validate_container(
        &self,
        value: &Value,
        expected_image: Option<&Value>,
    ) -> Result<(), ProviderControlError> {
        validate_workspace_root(value["Config"]["WorkingDir"].as_str().unwrap_or(""))?;
        let h = &value["HostConfig"];
        let c = &value["Config"];
        let l = &self.config.limits;
        let expected_mounts = if c["Labels"][BOOTSTRAP] == "v3" {
            bootstrap::mount_sources(&self.bootstrap_dir)?.to_vec()
        } else {
            Vec::new()
        };
        let has = |v: &Value, s: &str| v.as_array().is_some_and(|a| a.iter().any(|x| x == s));
        if expected_image.is_some_and(|image| image != &value["Image"])
            || c["User"]
                != if matches!(c["Labels"][BOOTSTRAP].as_str(), Some("v2" | "v3")) {
                    BOOTSTRAP_USER
                } else {
                    self.config.tool_user.as_str()
                }
            || h["Privileged"] != false
            || h["Init"] != true
            || !has(&h["CapDrop"], "ALL")
            || !has(&h["SecurityOpt"], "no-new-privileges:true")
            || if bootstrapped(value) {
                h["CapAdd"] != json!(["CHOWN"])
            } else {
                h["CapAdd"].as_array().is_some_and(|a| !a.is_empty())
            }
            || !bootstrap::valid_mounts(&value["Mounts"], &expected_mounts)
            || h["PortBindings"].as_object().is_some_and(|a| !a.is_empty())
            || !matches!(
                h["NetworkMode"].as_str(),
                Some("none" | "default" | "bridge")
            )
            || h["PidMode"] != ""
            || h["IpcMode"] != "private"
            || h["Devices"].as_array().is_some_and(|a| !a.is_empty())
            || h["DeviceRequests"]
                .as_array()
                .is_some_and(|a| !a.is_empty())
            || l.cgroup_parent
                .as_ref()
                .is_some_and(|parent| h["CgroupParent"] != parent.as_str())
            || h["NanoCpus"].as_u64() != Some(l.cpus as u64 * 1_000_000_000)
            || h["Memory"].as_u64() != Some(l.memory_mb * 1024 * 1024)
            || h["MemorySwap"] != h["Memory"]
            || h["PidsLimit"].as_u64() != Some(l.pids as u64)
            || h["LogConfig"]["Type"] != "local"
            || h["LogConfig"]["Config"]["max-size"] != "5m"
            || h["LogConfig"]["Config"]["max-file"] != "2"
        {
            return Err(invalid(
                "container configuration differs from the controlled Docker policy",
            ));
        }
        Ok(())
    }

    /// Called by the assembly layer every monitor interval. Never touches another deployment.
    pub async fn maintenance(&self) -> Result<(), ProviderControlError> {
        let instances = self.list_instances().await?;
        self.maintain_instances(instances).await?;
        self.reconcile_snapshots().await
    }

    /// Apply maintenance to instances already verified against the deployment.
    pub async fn maintain_instances(
        &self,
        instances: Vec<ProviderInstance>,
    ) -> Result<(), ProviderControlError> {
        let low_disk = self.config.free_bytes().await? < self.config.limits.reserve_bytes;
        let instances = self.reclaim_expired_containers(instances).await?;
        for instance in instances {
            let id = &instance.instance_id.0;
            let control = self.control(id)?;
            let state = control.state()?;
            if state == "closed" {
                // The instance list may predate a completed release.
                continue;
            }
            if state == "closing" {
                // A live release owns the gate. Only take over abandoned closes.
                if let Ok(_guard) = control.gate.try_lock() {
                    if control.state()? == "closing" {
                        self.remove_if_present(id).await?;
                        control.set("closed")?;
                    }
                }
                continue;
            }
            let output = self
                .config
                .checked(args(&["container", "inspect", "--size", id]))
                .await?;
            let values: Vec<Value> = serde_json::from_slice(&output.stdout).map_err(transport)?;
            let value = &values[0];
            self.validate_container(value, instance.metadata.get("image_id"))?;
            if low_disk
                || value["SizeRw"].as_u64().unwrap_or(u64::MAX) > self.config.limits.disk_bytes
            {
                control.set("resource_stopped")?;
                control.invalidate();
                let _guard = control.gate.lock().await;
                self.config
                    .checked(args(&["stop", "--time", "0", id]))
                    .await?;
                continue;
            }
            if state == "resource_stopped" {
                continue;
            }
            if state == "ready" && value["State"]["Running"] != true {
                let _guard = control.gate.lock().await;
                if control.state()? == "ready" {
                    if value["HostConfig"]["NetworkMode"] != "none" {
                        self.preflight_isolated_bridge().await?;
                    }
                    self.config.checked(args(&["start", id])).await?;
                }
            }
            if matches!(state.as_str(), "executing" | "cleanup")
                && value["State"]["Running"] == false
            {
                let _guard = control.gate.lock().await;
                if matches!(control.state()?.as_str(), "executing" | "cleanup")
                    && self.raw_inspect(id).await?["State"]["Running"] == false
                {
                    control.invalidate();
                    control.set("resource_stopped")?;
                }
            }
        }
        Ok(())
    }

    async fn reclaim_expired_containers(
        &self,
        instances: Vec<ProviderInstance>,
    ) -> Result<Vec<ProviderInstance>, ProviderControlError> {
        let _creation = self.creation_lock.lock().await;
        let mut remaining = Vec::with_capacity(instances.len());
        for instance in instances {
            let expired = instance.metadata["container_name"]
                .as_str()
                .map(|name| {
                    let name = name.trim_start_matches('/');
                    self.journal
                        .expired_container_intent(&instance, name)
                        .map(|intent| intent.map(|intent| (name.to_owned(), intent)))
                })
                .transpose()?
                .flatten();
            let Some((name, intent)) = expired else {
                remaining.push(instance);
                continue;
            };
            self.delete(ProviderDeleteRequest {
                backend_id: instance.backend_id,
                instance_id: Some(instance.instance_id),
                snapshot_id: None,
                reason: ProviderLifecycleReason::ErrorCleanup,
                correlation: Value::Null,
            })
            .await?;
            self.journal.close_expired_container(&name, &intent)?;
        }
        Ok(remaining)
    }

    /// Only reclaim an old, journalled create if the authoritative provider ledger
    /// has no owner for it. Never infer deletion from a Docker transport error.
    pub async fn cleanup_unbound(&self, bound: &[String]) -> Result<(), ProviderControlError> {
        let _creation = self.creation_lock.lock().await;
        for instance in self.list_instances().await? {
            if bound.contains(&instance.instance_id.0) {
                continue;
            }
            let name = instance.metadata["container_name"]
                .as_str()
                .unwrap_or("")
                .trim_start_matches('/');
            if self
                .journal
                .abandoned_create(name, now_ms().saturating_sub(300_000))?
            {
                self.delete(ProviderDeleteRequest {
                    backend_id: instance.backend_id,
                    instance_id: Some(instance.instance_id),
                    snapshot_id: None,
                    reason: ProviderLifecycleReason::ErrorCleanup,
                    correlation: json!(null),
                })
                .await?;
                self.journal.set(name, "closed", 0, json!({}))?;
            }
        }
        Ok(())
    }

    pub async fn preflight(&self) -> Result<(), ProviderControlError> {
        if self.config.limits.snapshot_enabled
            && !std::path::Path::new("/usr/bin/python3").is_file()
        {
            return Err(invalid(
                "Docker snapshots require host /usr/bin/python3 (Linux Python 3)",
            ));
        }
        let out = self
            .config
            .checked(args(&["info", "--format", "{{json .}}"]))
            .await?;
        let info: Value = serde_json::from_slice(&out.stdout).map_err(transport)?;
        if info["OSType"] != "linux"
            || info["CgroupVersion"] != "2"
            || info["MemoryLimit"] != true
            || info["SwapLimit"] != true
            || info["PidsLimit"] != true
            || info["CpuCfsQuota"] != true
        {
            return Err(invalid(
                "Docker requires Linux, cgroup v2, CPU, memory, swap and PID limits",
            ));
        }
        self.image_info(&self.config.image).await?;
        Ok(())
    }

    pub async fn preflight_isolated_bridge(&self) -> Result<(), ProviderControlError> {
        let output = self
            .config
            .run(
                &args(&[
                    "network",
                    "inspect",
                    "bridge",
                    "--format",
                    "{{json .Options}}",
                ]),
                None,
                30_000,
            )
            .await?;
        let unavailable =
            || unsupported("Docker bridge requires inter-container communication disabled");
        if !output.status.success() {
            let message = String::from_utf8_lossy(&output.stderr);
            if message.contains("No such network") || message.contains("network bridge not found") {
                return Err(unavailable());
            }
            return Err(transport(message));
        }
        let options: Value = serde_json::from_slice(&output.stdout).map_err(transport)?;
        if options["com.docker.network.bridge.enable_icc"] != "false" {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn ensure_network_isolation(
        &self,
        mode: DockerNetworkMode,
    ) -> Result<(), ProviderControlError> {
        if mode != DockerNetworkMode::None {
            self.preflight_isolated_bridge().await?;
        }
        Ok(())
    }

    fn expiry(value: &Value) -> Option<u64> {
        value["Config"]["Labels"][EXPIRES].as_str()?.parse().ok()
    }

    fn ensure_live(value: &Value) -> Result<(), ProviderControlError> {
        if Self::expiry(value).is_some_and(|expires| now_ms() >= expires) {
            return Err(ProviderControlError::NotFound {
                resource_ref: value["Id"].as_str().unwrap_or("expired container").into(),
            });
        }
        Ok(())
    }

    // Caller holds the instance gate. Another process may still remove the
    // container after inspect, so confirm absence before accepting a conflict.
    async fn remove_if_present(&self, id: &str) -> Result<bool, ProviderControlError> {
        match self.raw_inspect(id).await {
            Ok(_) => {}
            Err(ProviderControlError::NotFound { .. }) => return Ok(false),
            Err(error) => return Err(error),
        }
        let output = self
            .config
            .run(&args(&["rm", "-f", id]), None, 30_000)
            .await?;
        if !output.status.success() {
            let message = String::from_utf8_lossy(&output.stderr);
            if !(message.contains("No such container:")
                || (message.contains("removal of container ")
                    && message.contains(" is already in progress")))
            {
                return Err(transport(message));
            }
            self.wait_removed(id, crate::exec_control::CLEANUP_WAIT)
                .await?;
        }
        Ok(true)
    }

    async fn wait_removed(
        &self,
        id: &str,
        limit: std::time::Duration,
    ) -> Result<(), ProviderControlError> {
        tokio::time::timeout(limit, async {
            loop {
                match self.raw_inspect(id).await {
                    Err(ProviderControlError::NotFound { .. }) => return Ok(()),
                    Err(error) => return Err(error),
                    Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(200)).await,
                }
            }
        })
        .await
        .map_err(|_| ProviderControlError::Timeout {
            operation: "confirm Docker container removal".into(),
            timeout_ms: limit.as_millis() as u64,
        })?
    }

    async fn raw_inspect(&self, id: &str) -> Result<Value, ProviderControlError> {
        if id.is_empty() || id.starts_with('-') {
            return Err(invalid("invalid container identity"));
        }
        let out = self
            .config
            .run(&args(&["container", "inspect", id]), None, 30_000)
            .await?;
        if !out.status.success() {
            let message = String::from_utf8_lossy(&out.stderr);
            if message.contains("No such container:") || message.contains("No such object:") {
                return Err(ProviderControlError::NotFound {
                    resource_ref: id.into(),
                });
            }
            return Err(transport(message));
        }
        let values: Vec<Value> = serde_json::from_slice(&out.stdout).map_err(transport)?;
        let value = values
            .into_iter()
            .next()
            .ok_or_else(|| transport("empty Docker inspect"))?;
        if value["Config"]["Labels"][LABEL].as_str() != Some(&self.config.deployment) {
            return Err(invalid("container belongs to another deployment"));
        }
        Ok(value)
    }

    fn instance(&self, value: &Value) -> Result<ProviderInstance, ProviderControlError> {
        let id = value["Id"]
            .as_str()
            .ok_or_else(|| transport("missing container ID"))?;
        Ok(ProviderInstance {
            backend_id: BackendId("docker".into()),
            provider: self.kind.clone(),
            instance_id: ProviderInstanceId(id.into()),
            state: if value["State"]["Running"] == true {
                ProviderLifecycleState::Active
            } else if self.control(id)?.state()? == "paused" {
                ProviderLifecycleState::Paused
            } else {
                ProviderLifecycleState::Failed
            },
            endpoint: None,
            snapshot: None,
            capabilities: capabilities(self.config.limits.snapshot_enabled),
            resources: ProviderResourceAllocation {
                vcpu_count: Some(self.config.limits.cpus),
                memory_mb: Some(self.config.limits.memory_mb),
                disk_mb: None,
            },
            metadata: json!({"workspace_root": value["Config"]["WorkingDir"], "image_id": value["Image"], "deployment": self.config.deployment,
                "owner_ref": value["Config"]["Labels"][OWNER], "request_id": value["Config"]["Labels"][REQUEST],
                "expires_at_ms": Self::expiry(value), "network_mode": value["HostConfig"]["NetworkMode"],
                "pids_limit": self.config.limits.pids, "container_name": value["Name"], "effective_limits": self.config.limits, "helper_protocol": HELPER_PROTOCOL}),
            created_at_ms: now_ms(),
            updated_at_ms: now_ms(),
        })
    }
}

impl DockerProvider {
    fn validate_request_options(
        provider_options: &Value,
        resource_limits: &ProviderResourceLimits,
    ) -> Result<DockerProviderOptions, ProviderControlError> {
        let options = DockerProviderOptions::parse_host(provider_options)?;
        if *resource_limits != ProviderResourceLimits::default() {
            return Err(invalid("Docker resources are fixed by the host"));
        }
        Ok(options)
    }
    async fn create_container(
        &self,
        request: ProviderCreateRequest,
        source_image: Option<&str>,
    ) -> Result<ProviderInstance, ProviderControlError> {
        if request.backend_id.0 != "docker" {
            return Err(invalid("Docker backend_id must be docker"));
        }
        let options =
            Self::validate_request_options(&request.provider_options, &request.resource_limits)?;
        let network_mode = options.network_mode;
        let bootstrap = options.bootstrap && source_image.is_none();
        let mounts = if bootstrap {
            bootstrap::mount_sources(&self.bootstrap_dir)?.to_vec()
        } else {
            Vec::new()
        };
        self.ensure_network_isolation(network_mode).await?;
        let reference = source_image
            .or(options.image.as_deref())
            .unwrap_or(&self.config.image);
        let image = self.image_info(reference).await?;
        if image["Config"]["Volumes"]
            .as_object()
            .is_some_and(|volumes| !volumes.is_empty())
        {
            return Err(invalid("Docker image declares volumes"));
        }
        let image_id = image["Id"]
            .as_str()
            .ok_or_else(|| transport("missing Docker image ID"))?;
        let workspace = options.workspace_root();
        if self.config.free_bytes().await? < self.config.limits.reserve_bytes {
            return Err(transport("Docker filesystem reserve exhausted"));
        }
        let request_id = request
            .correlation
            .get("request_id")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("stable request_id required"))?;
        let hash = format!(
            "{:x}",
            Sha256::digest(format!(
                "{}:{}:{}",
                self.config.deployment, request.owner_ref, request_id
            ))
        );
        let name = format!("xg-{}-{}", self.config.deployment, &hash[..24]);
        match self.raw_inspect(&name).await {
            Ok(value) => {
                if value["Config"]["Labels"][OWNER] != request.owner_ref
                    || value["Config"]["Labels"][REQUEST] != request_id
                {
                    return Err(invalid("creation identity mismatch"));
                }
                Self::ensure_live(&value)?;
                self.validate_container(&value, Some(&image["Id"]))?;
                validate_requested_network_mode(&value, network_mode)?;
                validate_requested_workspace(&value, workspace)?;
                if bootstrapped(&value) != bootstrap {
                    return Err(invalid("existing container bootstrap differs from request"));
                }
                let id = value["Id"]
                    .as_str()
                    .ok_or_else(|| transport("missing container ID"))?;
                if matches!(
                    self.control(id)?.state()?.as_str(),
                    "resource_stopped" | "closing" | "closed" | "paused" | "snapshotting"
                ) {
                    return Err(transport("container is stopped by lifecycle protection"));
                }
                if value["State"]["Running"] != true {
                    self.config.checked(args(&["start", &name])).await?;
                }
                if self.journal.state(&name)? == "creating" {
                    if bootstrap {
                        if value["Config"]["Labels"][BOOTSTRAP] != "v3" {
                            return Err(invalid(
                                "unfinished Docker bootstrap requires the installed initializer",
                            ));
                        }
                        self.bootstrap_container(id, workspace).await?;
                    }
                    self.journal.created(&name, id, Self::expiry(&value))?;
                }
                return self.instance(&self.raw_inspect(&name).await?);
            }
            Err(ProviderControlError::NotFound { .. }) => {}
            Err(error) => return Err(error),
        }
        let existing = self.list_instances().await?;
        if existing.len() >= self.config.limits.max_containers {
            return Err(ProviderControlError::ResourceLimitExceeded {
                provider: self.kind.clone(),
                owner_ref: request.owner_ref,
                current: existing.len(),
                max: self.config.limits.max_containers,
            });
        }
        let expires = self.journal.create_intent(
            &name,
            &request.owner_ref,
            request_id,
            image_id,
            now_ms().saturating_add(self.config.limits.resource_ttl_secs * 1000),
        )?;
        if now_ms() >= expires {
            return Err(conflict("Docker creation intent has expired"));
        }
        let mut create = args(&[
            "create",
            "--pull=never",
            "--name",
            &name,
            "--label",
            &format!("{LABEL}={}", self.config.deployment),
            "--label",
            &format!("{OWNER}={}", request.owner_ref),
            "--label",
            &format!("{REQUEST}={request_id}"),
            "--label",
            &format!("{EXPIRES}={expires}"),
            "--label",
            &format!("{BOOTSTRAP}={}", if bootstrap { "v3" } else { "none" }),
            "--cpus",
            &self.config.limits.cpus.to_string(),
            "--memory",
            &format!("{}m", self.config.limits.memory_mb),
            "--memory-swap",
            &format!("{}m", self.config.limits.memory_mb),
            "--pids-limit",
            &self.config.limits.pids.to_string(),
            "--init",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--user",
            if bootstrap {
                BOOTSTRAP_USER
            } else {
                self.config.tool_user.as_str()
            },
            "--workdir",
            workspace,
            "--log-driver",
            "local",
            "--log-opt",
            "max-size=5m",
            "--log-opt",
            "max-file=2",
            "--entrypoint",
            "/usr/bin/sleep",
            "--env",
            "HOME=/home/agent",
            image_id,
            "infinity",
        ]);
        let insert_at = create.iter().position(|arg| arg == "--cpus").unwrap();
        if bootstrap {
            create.splice(insert_at..insert_at, ["--cap-add".into(), "CHOWN".into()]);
            for (source, target) in mounts {
                create.splice(
                    insert_at..insert_at,
                    [
                        "--mount".into(),
                        format!("type=bind,source={source},target={target},readonly"),
                    ],
                );
            }
        }
        let network_arg = match network_mode {
            DockerNetworkMode::None => "none",
            DockerNetworkMode::Default | DockerNetworkMode::Bridge => "bridge",
        };
        create.splice(
            insert_at..insert_at,
            ["--network".into(), network_arg.into()],
        );
        if let Some(parent) = &self.config.limits.cgroup_parent {
            create.splice(1..1, ["--cgroup-parent".into(), parent.clone()]);
        }
        if let Err(error) = self.config.checked(create).await {
            // A lost create response is resolved by the same stable name on retry.
            match self.raw_inspect(&name).await {
                Ok(_) => {}
                Err(_) => return Err(error),
            }
        }
        let value = self.raw_inspect(&name).await?;
        let id = value["Id"]
            .as_str()
            .ok_or_else(|| transport("missing container ID"))?;
        if value["Config"]["Labels"][OWNER] != request.owner_ref
            || value["Config"]["Labels"][REQUEST] != request_id
            || Self::expiry(&value) != Some(expires)
        {
            return Err(invalid("creation identity mismatch"));
        }
        self.validate_container(&value, Some(&image["Id"]))?;
        validate_requested_network_mode(&value, network_mode)?;
        validate_requested_workspace(&value, workspace)?;
        let result = async {
            self.config.checked(args(&["start", id])).await?;
            if bootstrap {
                self.bootstrap_container(id, workspace).await?;
            }
            Self::ensure_live(&value)?;
            self.journal.created(&name, id, Some(expires))
        }
        .await;
        if let Err(error) = result {
            // Identify by full container ID after checking the create labels.
            let _ = self.config.checked(args(&["rm", "-f", id])).await;
            return Err(error);
        }
        let value = self.raw_inspect(id).await?;
        self.instance(&value)
    }
}

fn validate_requested_network_mode(
    value: &Value,
    requested: DockerNetworkMode,
) -> Result<(), ProviderControlError> {
    let actual = value["HostConfig"]["NetworkMode"].as_str();
    let matches = match requested {
        DockerNetworkMode::None => actual == Some("none"),
        // Docker's daemon default is represented as `default` or `bridge`
        // depending on the engine version and API path.
        DockerNetworkMode::Default => matches!(actual, Some("default" | "bridge")),
        DockerNetworkMode::Bridge => actual == Some("bridge"),
    };
    if matches {
        Ok(())
    } else {
        Err(invalid(
            "existing container network mode differs from the requested Docker network_mode",
        ))
    }
}

impl Provider for DockerProvider {
    fn kind(&self) -> &ProviderKind {
        &self.kind
    }
    fn lifecycle(&self) -> &dyn ProviderLifecycle {
        self
    }
}

#[async_trait]
impl ProviderLifecycle for DockerProvider {
    async fn create(
        &self,
        request: ProviderCreateRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        let _creation = self.creation_lock.lock().await;
        self.create_container(request, None).await
    }
    async fn load(
        &self,
        request: ProviderLoadRequest,
    ) -> Result<ProviderInstance, ProviderControlError> {
        self.load_snapshot(request).await
    }
    async fn pause(
        &self,
        request: ProviderPauseRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        if request.mode != ProviderPauseMode::Snapshot {
            return Err(unsupported("Suspend"));
        }
        self.capture_snapshot(
            request.backend_id,
            request.instance_id,
            request.correlation,
            true,
        )
        .await
    }
    async fn checkpoint(
        &self,
        request: ProviderCheckpointRequest,
    ) -> Result<ProviderSnapshot, ProviderControlError> {
        self.capture_snapshot(
            request.backend_id,
            request.instance_id,
            request.correlation,
            false,
        )
        .await
    }
    async fn delete(
        &self,
        request: ProviderDeleteRequest,
    ) -> Result<ProviderDeleteOutcome, ProviderControlError> {
        if request.instance_id.is_none() && request.snapshot_id.is_none() {
            if let Some(id) = request.correlation["abort_load_request"].as_str() {
                self.abort_snapshot_load(id).await?;
                return Ok(ProviderDeleteOutcome {
                    backend_id: request.backend_id,
                    provider: self.kind.clone(),
                    instance_id: None,
                    deleted: true,
                    retained_snapshots: vec![],
                    deleted_snapshots: vec![],
                    correlation: request.correlation,
                });
            }
        }
        if let Some(snapshot) = &request.snapshot_id {
            if request.instance_id.is_some() {
                return Err(invalid("delete one resource at a time"));
            }
            self.retire_snapshot(&snapshot.0).await?;
            return Ok(ProviderDeleteOutcome {
                backend_id: request.backend_id,
                provider: self.kind.clone(),
                instance_id: None,
                deleted: true,
                retained_snapshots: vec![],
                deleted_snapshots: vec![snapshot.clone()],
                correlation: request.correlation,
            });
        }
        let id = request
            .instance_id
            .as_ref()
            .ok_or_else(|| invalid("instance_id required"))?;
        let control = self.control(&id.0)?;
        control.set("closing")?;
        control.invalidate();
        let _guard = control.gate.lock().await;
        let deleted = self.remove_if_present(&id.0).await?;
        control.set("closed")?;
        Ok(ProviderDeleteOutcome {
            backend_id: request.backend_id,
            provider: self.kind.clone(),
            instance_id: request.instance_id,
            deleted,
            retained_snapshots: vec![],
            deleted_snapshots: vec![],
            correlation: request.correlation,
        })
    }
    async fn inspect(
        &self,
        request: ProviderInspectRequest,
    ) -> Result<ProviderInstanceStatus, ProviderControlError> {
        let id = request
            .instance_id
            .ok_or_else(|| invalid("instance_id required"))?;
        let i = self.instance(&self.raw_inspect(&id.0).await?)?;
        Ok(ProviderInstanceStatus {
            backend_id: i.backend_id,
            provider: i.provider,
            instance_id: Some(i.instance_id),
            state: i.state,
            endpoint: i.endpoint,
            snapshot: i.snapshot,
            capabilities: i.capabilities,
            resources: i.resources,
            last_error: None,
            metadata: i.metadata,
            updated_at_ms: now_ms(),
        })
    }
    async fn list_instances(&self) -> Result<Vec<ProviderInstance>, ProviderControlError> {
        let out = self
            .config
            .checked(args(&[
                "ps",
                "-aq",
                "--filter",
                &format!("label={LABEL}={}", self.config.deployment),
            ]))
            .await?;
        let mut result = vec![];
        for id in String::from_utf8_lossy(&out.stdout).lines() {
            match self.raw_inspect(id).await {
                Ok(value) => result.push(self.instance(&value)?),
                Err(ProviderControlError::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(result)
    }
}

#[async_trait]
impl OperationAttach for DockerProvider {
    async fn attach(
        &self,
        instance: &ProviderInstance,
    ) -> Result<Arc<dyn OperationBackend>, ProviderControlError> {
        let value = self.raw_inspect(&instance.instance_id.0).await?;
        Self::ensure_live(&value)?;
        self.validate_container(&value, instance.metadata.get("image_id"))?;
        if value["HostConfig"]["NetworkMode"] != "none" {
            self.preflight_isolated_bridge().await?;
        }
        let workspace = instance.metadata["workspace_root"]
            .as_str()
            .unwrap_or(WORKSPACE);
        validate_requested_workspace(&value, workspace)?;
        let control = self.control(&instance.instance_id.0)?;
        let _guard = control.gate.lock().await;
        let state = control.state()?;
        if matches!(
            state.as_str(),
            "closing" | "closed" | "resource_stopped" | "paused" | "snapshotting"
        ) {
            return Err(transport(format!("container is {state}")));
        }
        if matches!(state.as_str(), "executing" | "cleanup") {
            return Err(transport(
                "Docker command cleanup unconfirmed on this container",
            ));
        }
        if value["State"]["Running"] != true {
            self.config
                .checked(args(&["start", &instance.instance_id.0]))
                .await?;
        }
        drop(_guard);
        let backend = operations::DockerBackend::new(
            self.config.clone(),
            instance.instance_id.0.clone(),
            workspace.into(),
            Self::expiry(&value),
            control,
        );
        backend.health().await.map_err(transport)?;
        Ok(Arc::new(backend))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cold_attach_preserves_the_container_with_unconfirmed_cleanup() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::Ordering;
        let directory = tempfile::tempdir().unwrap();
        let cli = directory.path().join("docker");
        std::fs::write(&cli, r#"#!/bin/sh
set -eu
cd "$(dirname "$0")"
shift 2
echo "$*" >> calls
case "$1" in
  container) cat inspect ;;
  stop|start) : ;;
  exec) request=$(cat)
        case "$request" in
          *'"op":"hello"'*) echo '{"ok":true,"value":{"protocol":4,"uid":10001,"exec_stdin":true}}' ;;
          *'"op":"stat"'*) echo '{"ok":true,"value":{"exists":true,"kind":"directory"}}' ;;
          *) exit 1 ;;
        esac ;;
  *) exit 1 ;;
esac
"#).unwrap();
        std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = DockerConfig {
            executable: cli.to_string_lossy().into_owned(),
            socket: "/unused".into(),
            image: "tool".into(),
            deployment: "fixture".into(),
            tool_user: DEFAULT_TOOL_USER.into(),
            state_dir: directory.path().into(),
            limits: Default::default(),
        };
        let memory = config.limits.memory_mb * 1024 * 1024;
        let inspected = json!({
            "Id":"fixture", "Image":"tool", "State":{"Running":true}, "Mounts":[],
            "Config":{"WorkingDir":"/workspace", "User":config.tool_user, "Labels":{(LABEL):"fixture"}},
            "HostConfig":{"Privileged":false,"Init":true,"CapDrop":["ALL"],"SecurityOpt":["no-new-privileges:true"],
                "PidMode":"","IpcMode":"private","NetworkMode":"none","NanoCpus":u64::from(config.limits.cpus)*1_000_000_000,
                "Memory":memory,"MemorySwap":memory,"PidsLimit":config.limits.pids,
                "LogConfig":{"Type":"local","Config":{"max-size":"5m","max-file":"2"}}}
        });
        std::fs::write(
            directory.path().join("inspect"),
            json!([inspected]).to_string(),
        )
        .unwrap();
        let owner = DockerProvider::new(config.clone()).unwrap();
        let instance = owner.instance(&inspected).unwrap();
        let generation = {
            let dirty = owner.control("fixture").unwrap();
            dirty.set("cleanup").unwrap();
            dirty.generation.load(Ordering::SeqCst)
        };
        drop(owner);
        let cold = DockerProvider::new(config).unwrap();
        let Err(error) = cold.attach(&instance).await else {
            panic!("dirty container was reattached")
        };
        assert!(error.to_string().contains("cleanup unconfirmed"));
        let control = cold.control("fixture").unwrap();
        assert_eq!(control.state().unwrap(), "cleanup");
        assert_eq!(control.generation.load(Ordering::SeqCst), generation);
        let current = control.generation.load(Ordering::SeqCst);
        let notification = control.watch_generation(current).unwrap();
        control.invalidate();
        assert!(futures::FutureExt::now_or_never(notification).is_some());
        assert!(control.watch_generation(current).is_err());
        let calls = std::fs::read_to_string(directory.path().join("calls")).unwrap();
        assert_eq!(calls, "container inspect fixture\n");
    }

    #[tokio::test]
    async fn docker_search_and_cancelled_read_leave_the_container_available() {
        use platform_contracts_operation::{
            capability::{exec::ExecRequest, search::GlobRequest},
            BackendPath, ExecutionState, OperationContext, OperationError,
        };
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let cli = dir.join("docker");
        let helper = concat!(env!("CARGO_MANIFEST_DIR"), "/src/docker/image");
        std::fs::write(
            &cli,
            format!(
                r#"#!/usr/bin/python3
import json, pathlib, sys, time
sys.dont_write_bytecode = True
sys.path.insert(0, {helper:?})
import helper
request = json.loads(sys.stdin.buffer.readline())
if request.get("path") == {delayed:?}:
    pathlib.Path({started:?}).touch()
    time.sleep(30)
print(json.dumps(dict(ok=True, value=helper.handle(request))))
"#,
                delayed = dir.join("delayed").to_string_lossy(),
                started = dir.join("started").to_string_lossy()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o700)).unwrap();
        for index in 0..1001 {
            std::fs::File::create(dir.join(format!("{index}.txt"))).unwrap();
        }
        let mut config = DockerConfig {
            executable: cli.to_string_lossy().into_owned(),
            socket: "/unused".into(),
            image: "tool".into(),
            deployment: "fixture".into(),
            tool_user: DEFAULT_TOOL_USER.into(),
            limits: Default::default(),
            state_dir: dir.into(),
        };
        let provider = DockerProvider::new(config.clone()).unwrap();
        let control = provider.control("container").unwrap();
        let attach = |config| {
            operations::DockerBackend::new(
                Arc::new(config),
                "container".into(),
                dir.to_string_lossy().into_owned(),
                None,
                control.clone(),
            )
        };
        let backend = attach(config.clone());
        let path = BackendPath(dir.join("delayed").to_string_lossy().into_owned());
        let reading = tokio::spawn({
            let backend = backend.clone();
            async move { backend.files().stat(&path).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !dir.join("started").exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        reading.abort();
        let request = GlobRequest {
            pattern: "*.txt".into(),
            base_dir: None,
            limit: None,
        };
        assert_eq!(
            backend.search().glob(request.clone()).await.unwrap().len(),
            1001
        );
        config.limits.search_entries = Some(2);
        let error = attach(config).search().glob(request).await.unwrap_err();
        assert!(matches!(error, OperationError::SearchTruncated { .. }));
        assert!(error
            .to_string()
            .contains("XGOVERNOR_DOCKER_SEARCH_ENTRIES=2, actual=1001"));
        assert_eq!(control.state().unwrap(), "ready");
        let output = backend
            .exec()
            .exec(ExecRequest {
                command: "printf done; kill -TERM $$".into(),
                shell: Some("/bin/sh".into()),
                timeout_ms: Some(0),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(output.exit_code, Some(128 + libc::SIGTERM));
        assert_eq!(output.stdout, b"done");
        assert!(!output.timed_out);

        let request = ExecRequest {
            command: dir.join("missing-command").to_string_lossy().into_owned(),
            ..Default::default()
        };
        let invalid_context = OperationContext {
            turn_id: "stale".into(),
            operation_id: "tool".into(),
        };
        let rejected = crate::execution::OPERATION_CONTEXT
            .scope(invalid_context, backend.exec().exec(request.clone()))
            .await
            .unwrap_err();
        let unlaunched = backend.exec().exec(request).await.unwrap_err();
        for error in [rejected, unlaunched] {
            assert!(matches!(
                error,
                OperationError::ExecutionInterrupted {
                    state: ExecutionState::NotStarted,
                    ..
                }
            ));
        }
        assert_eq!(control.state().unwrap(), "ready");
    }

    #[test]
    fn workspace_options_validate_container_paths_and_keep_default() {
        assert_eq!(
            DockerProviderOptions::parse(&Value::Null)
                .unwrap()
                .workspace_root(),
            "/workspace"
        );
        for root in ["/", "/testbed", "/opt/project with spaces", "/代码"] {
            let options = DockerProviderOptions::parse(
                &json!({"workspace_root": root, "network_mode": "none"}),
            )
            .unwrap();
            assert_eq!(options.workspace_root(), root);
            assert_eq!(options.network_mode, DockerNetworkMode::None);
        }
        for root in [
            "",
            "relative",
            "~/code",
            "/tmp/../code",
            "/tmp/./code",
            "//code",
            "/code/",
            "/code\n",
            "/code\0",
        ] {
            assert!(
                DockerProviderOptions::parse(&json!({"workspace_root":root})).is_err(),
                "{root:?}"
            );
        }
        for options in [
            json!({"workspace_root":1}),
            json!({"privileged":true}),
            json!({"network_mode":false}),
        ] {
            assert!(DockerProviderOptions::parse(&options).is_err());
        }
        assert!(
            DockerProviderOptions::parse(&json!({"workspace_root":"/", "bootstrap":true})).is_err()
        );
        assert!(DockerProviderOptions::parse(&json!({"bootstrap":"true"})).is_err());
        assert!(!DockerProviderOptions::parse(&json!({})).unwrap().bootstrap);
        assert!(
            DockerProviderOptions::parse(&json!({"bootstrap":true}))
                .unwrap()
                .bootstrap
        );
        let value = json!({"Config":{"WorkingDir":"/testbed"}});
        assert!(validate_requested_workspace(&value, "/testbed").is_ok());
        assert!(validate_requested_workspace(&value, "/workspace").is_err());
    }

    #[test]
    fn rejects_remote_socket_and_unsafe_deployment() {
        let mut c = DockerConfig {
            executable: "docker".into(),
            socket: "tcp://host".into(),
            image: "test:v1".into(),
            deployment: "test".into(),
            tool_user: DEFAULT_TOOL_USER.into(),
            limits: DockerLimits::default(),
            state_dir: std::env::temp_dir().join("xg-config-test"),
        };
        assert!(c.validate().is_err());
        c.socket = "/var/run/docker.sock".into();
        assert!(c.validate().is_ok());
        c.deployment = "../other".into();
        assert!(c.validate().is_err());
    }
}

#[cfg(test)]
mod live_tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a local Linux Docker daemon and the tool image"]
    async fn docker_large_tools_and_export_keep_the_original_container() {
        use futures::FutureExt;
        use platform_contracts_operation::{
            capability::{
                exec::ExecRequest,
                export::ExportFileRequest,
                filesystem::{ReadBytesRequest, WriteBytesRequest, WriteMode},
            },
            BackendPath, OperationBackend,
        };
        use tokio::io::AsyncReadExt;

        let state = tempfile::tempdir().unwrap();
        let mut config = DockerConfig::from_env().unwrap();
        config.state_dir = state.path().into();
        config.deployment = format!("test-{}", uuid::Uuid::new_v4().simple());
        let name = config.deployment.clone();
        let mut run = args(&[
            "run",
            "-d",
            "--init",
            "--network",
            "none",
            "--cpus",
            "1",
            "--memory",
            "1g",
            "--memory-swap",
            "1g",
            "--pids-limit",
            "128",
        ]);
        if let Some(parent) = &config.limits.cgroup_parent {
            run.extend(["--cgroup-parent".into(), parent.clone()]);
        }
        run.extend(["--name".into(), name.clone(), config.image.clone()]);
        let container = String::from_utf8(config.checked(run).await.unwrap().stdout).unwrap();
        let container = container.trim().to_string();
        let control = std::sync::Arc::new(
            Control::new(
                std::sync::Arc::new(control::Journal::open(&config).unwrap()),
                container.clone(),
            )
            .unwrap(),
        );
        let attach = |config: DockerConfig| {
            operations::DockerBackend::new(
                std::sync::Arc::new(config),
                container.clone(),
                "/workspace".into(),
                None,
                control.clone(),
            )
        };
        let started_at = || {
            config.checked(args(&[
                "inspect",
                "--format",
                "{{.State.StartedAt}}",
                &container,
            ]))
        };
        let result = std::panic::AssertUnwindSafe(async {
            let backend = attach(config.clone());
            backend.health().await?;
            let original_start = started_at().await?.stdout;
            let path = BackendPath("/workspace/archive.tar".into());
            let mut large = vec![0; 5 * 1024 * 1024];
            large.extend_from_slice(b"file tail");
            backend.files().write_bytes(WriteBytesRequest {
                path: path.clone(), content: large.clone(), mode: WriteMode::AtomicOverwrite,
            }).await?;
            assert_eq!(backend.files().read_bytes(ReadBytesRequest { path: path.clone() }).await?, large);

            let exec = backend.exec().exec(ExecRequest {
                command: "sleep 6 & head -c 5242880 /dev/zero; printf end; printf diagnostic >&2; exit 124".into(),
                shell: Some("/bin/bash".into()), timeout_ms: Some(5000), ..Default::default()
            }).await?;
            assert_eq!(exec.stdout.len(), 5 * 1024 * 1024 + 3);
            assert!(exec.stdout.ends_with(b"end"));
            assert_eq!(exec.stderr, b"diagnostic");
            assert_eq!(exec.exit_code, Some(124));
            assert!(!exec.timed_out);

            let mut limited = config.clone();
            limited.limits.file_bytes = Some(4);
            limited.limits.output_bytes = Some(6);
            let capped = attach(limited);
            let clipped = capped.exec().exec(ExecRequest {
                command: "printf 123456789; exit 7".into(), shell: Some("/bin/bash".into()),
                ..Default::default()
            }).await?;
            assert_eq!(clipped.stdout, b"123456");
            assert_eq!(clipped.exit_code, Some(7));
            assert!(String::from_utf8_lossy(&clipped.stderr).contains("XGOVERNOR_DOCKER_OUTPUT_BYTES=6, actual=9 bytes"));
            let error = capped.files().read_bytes(ReadBytesRequest { path: path.clone() }).await.unwrap_err();
            assert!(error.to_string().contains(&format!("XGOVERNOR_DOCKER_TOOL_FILE_BYTES=4, actual={}", large.len())));

            let export = capped.export().export_file(ExportFileRequest { path, preferred_name: None }).await?;
            let mut reader = export.open_read().await?;
            let mut content = vec![];
            reader.read_to_end(&mut content).await?;
            assert_eq!(content, large);
            assert_eq!(started_at().await?.stdout, original_start);
            let next = capped.exec().exec(ExecRequest { command: "true".into(), ..Default::default() }).await?;
            assert_eq!(next.exit_code, Some(0));
            Ok::<(), Box<dyn std::error::Error>>(())
        }).catch_unwind().await;
        config
            .checked(args(&["rm", "-f", &container]))
            .await
            .unwrap();
        result.unwrap().unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a local Docker daemon whose bridge allows inter-container communication"]
    async fn bridge_requires_peer_isolation_without_caller_opt_in() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = DockerConfig::from_env().unwrap();
        config.state_dir = dir.path().to_owned();
        let provider = DockerProvider::new(config).unwrap();
        for mode in ["default", "bridge"] {
            let result = provider
                .create(ProviderCreateRequest {
                    backend_id: BackendId("docker".into()),
                    owner_ref: "bridge-probe".into(),
                    reason: ProviderLifecycleReason::Acquire,
                    resource_limits: Default::default(),
                    provider_options: json!({"network_mode":mode}),
                    correlation: json!({"request_id":mode}),
                })
                .await;
            assert!(
                matches!(
                    result,
                    Err(ProviderControlError::UnsupportedCapability { .. })
                ),
                "{result:?}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires a local Docker daemon and snapshot-enabled image"]
    async fn host_expiry_sweep_uses_persisted_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = DockerConfig::from_env().unwrap();
        config.state_dir = dir.path().to_owned();
        config.limits.resource_ttl_secs = 45;
        config.limits.snapshot_ttl_secs = 30;
        let provider = DockerProvider::new(config.clone()).unwrap();
        provider.preflight().await.unwrap();
        let request = ProviderCreateRequest {
            backend_id: BackendId("docker".into()),
            owner_ref: "expiry-probe".into(),
            reason: ProviderLifecycleReason::Acquire,
            resource_limits: Default::default(),
            provider_options: json!({"network_mode":"none","bootstrap":true}),
            correlation: json!({"request_id":"expires"}),
        };
        let instance = provider.create(request.clone()).await.unwrap();
        let saved = provider
            .checkpoint(ProviderCheckpointRequest {
                backend_id: instance.backend_id.clone(),
                instance_id: instance.instance_id.clone(),
                reason: ProviderLifecycleReason::UserRequested,
                correlation: json!({"request_id":"expires"}),
            })
            .await
            .unwrap();
        let deadline = instance.metadata["expires_at_ms"]
            .as_u64()
            .unwrap()
            .max(saved.metadata["expires_at_ms"].as_u64().unwrap());
        let mut live = config.clone();
        live.limits.resource_ttl_secs = 120;
        let live_provider = DockerProvider::new(live).unwrap();
        let live_instance = live_provider
            .create(ProviderCreateRequest {
                correlation: json!({"request_id":"still-live"}),
                ..request.clone()
            })
            .await
            .unwrap();
        drop(provider);
        drop(live_provider);
        tokio::time::sleep(std::time::Duration::from_millis(
            deadline.saturating_sub(now_ms()).saturating_add(100),
        ))
        .await;
        let output = tokio::process::Command::new("/usr/bin/python3")
            .args(["-I", "-c", include_str!("reap_expired.py"), "--state-dir"])
            .arg(&config.state_dir)
            .args([
                "--deployment",
                &config.deployment,
                "--socket",
                &config.socket,
                "--cli",
                &config.executable,
            ])
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        print!("{}", String::from_utf8_lossy(&output.stdout));
        let provider = DockerProvider::new(config).unwrap();
        assert!(matches!(
            provider.raw_inspect(&instance.instance_id.0).await,
            Err(ProviderControlError::NotFound { .. })
        ));
        assert!(matches!(
            provider
                .image_info(saved.metadata["image_id"].as_str().unwrap())
                .await,
            Err(ProviderControlError::NotFound { .. })
        ));
        assert!(provider
            .raw_inspect(&live_instance.instance_id.0)
            .await
            .is_ok());
        let name = instance.metadata["container_name"].as_str().unwrap();
        assert_eq!(
            provider
                .journal
                .state(name.trim_start_matches('/'))
                .unwrap(),
            "closed"
        );
        let replacement = provider.create(request).await.unwrap();
        assert_ne!(replacement.instance_id, instance.instance_id);
        assert_eq!(replacement.metadata["container_name"], name);
        println!("expired name closed and reused with a new container ID");
        for current in [live_instance, replacement] {
            provider
                .delete(ProviderDeleteRequest {
                    backend_id: current.backend_id,
                    instance_id: Some(current.instance_id),
                    snapshot_id: None,
                    reason: ProviderLifecycleReason::Release,
                    correlation: Value::Null,
                })
                .await
                .unwrap();
        }
    }
}
