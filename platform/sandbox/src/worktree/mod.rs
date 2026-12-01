//! Run-private Git worktrees with host-local operations.

mod git;
mod ledger;
mod operations;

use std::collections::HashMap;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::*;
use serde::Deserialize;
use serde_json::{json, Value};

use self::git::Repository;
use self::ledger::{Ledger, Phase, Record, Resource};
use crate::{
    local::{build_local_backend, LocalOperationBackend},
    OperationAttach,
};

type Result<T> = std::result::Result<T, ProviderControlError>;
type Id = uuid::Uuid;
const KIND: &str = "worktree";

/// Facts supplied by the administrator of the enclosing execution environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorktreeDeployment {
    pub container_isolated: bool,
    pub network_isolated: bool,
}

#[derive(Debug, Clone)]
pub struct WorktreeConfig {
    /// Existing private directory for this run, outside the source checkout.
    pub state_dir: PathBuf,
    /// Local checkout or Git repository from which to import immutable roots.
    pub source_repository: PathBuf,
    pub instance_ttl: Duration,
    pub snapshot_ttl: Duration,
    pub deployment: WorktreeDeployment,
    /// Trusted options accepted by the local operation backend.
    pub path_isolation: Option<Value>,
}

#[derive(Clone)]
pub struct WorktreeProvider {
    kind: ProviderKind,
    config: Arc<WorktreeConfig>,
    operations: Arc<Mutex<HashMap<Id, Weak<operations::WorktreeOperations>>>>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Options {
    commit: Option<String>,
    offline: Option<bool>,
    workspace_root: Option<PathBuf>,
    #[serde(rename = "metadata")]
    _metadata: Option<Value>,
}

impl WorktreeProvider {
    pub fn open(mut config: WorktreeConfig) -> Result<Self> {
        if !cfg!(target_os = "linux") {
            return Err(unsupported("host process supervision requires Linux"));
        }
        if !config.state_dir.is_absolute() || !config.source_repository.is_absolute() {
            return Err(invalid("state and source paths must be absolute"));
        }
        if config.instance_ttl.as_millis() == 0 || config.snapshot_ttl.as_millis() == 0 {
            return Err(invalid("positive instance and snapshot TTLs are required"));
        }
        config.state_dir = std::fs::canonicalize(&config.state_dir).map_err(io)?;
        let source_exists = match std::fs::canonicalize(&config.source_repository) {
            Ok(source) => {
                config.source_repository = source;
                true
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => return Err(io(error)),
        };
        if config.deployment.container_isolated {
            require_unmounted(&config.state_dir)?;
            require_unmounted(&config.source_repository)?;
        }
        let git_dir = source_exists
            .then(|| git::common_dir(&config.source_repository))
            .transpose()?;
        if let Some(git_dir) = git_dir
            .as_ref()
            .filter(|_| config.deployment.container_isolated)
        {
            require_unmounted(git_dir)?;
        }
        if overlaps(&config.state_dir, &config.source_repository)
            || git_dir
                .as_ref()
                .is_some_and(|git_dir| overlaps(&config.state_dir, git_dir))
            || (source_exists
                && git::worktree_paths(&config.source_repository)?
                    .iter()
                    .any(|workspace| overlaps(&config.state_dir, workspace)))
        {
            return Err(invalid("state directory and Git source must be separate"));
        }
        config.state_dir = config.state_dir.join("worktree");
        ensure_private_directory(&config.state_dir)?;
        let ledger = Ledger::open(&config.state_dir)?;
        ledger.initialize(&config.source_repository, source_exists)?;
        for part in ["repository", "worktrees", "scratch"] {
            ensure_directory(&config.state_dir.join(part))?;
        }
        let provider = Self {
            kind: ProviderKind(KIND.into()),
            config: Arc::new(config),
            operations: Default::default(),
        };
        provider
            .repository()
            .initialize(&provider.config.source_repository)?;
        Ok(provider)
    }

    /// Directory shared by the run owner and the out-of-process reaper.
    pub fn run_directory(&self) -> &Path {
        self.config
            .state_dir
            .parent()
            .expect("worktree run directory")
    }

    pub fn deployment(&self) -> WorktreeDeployment {
        self.config.deployment
    }

    pub fn snapshot_ttl(&self) -> Duration {
        self.config.snapshot_ttl
    }

    /// Sweep an existing run journal without consulting its Git source or starting a worker.
    pub async fn reap_expired_in(run_dir: &Path, owner: &str) -> Result<Option<usize>> {
        let root = run_dir.join("worktree");
        let owner = owner.to_owned();
        tokio::task::spawn_blocking(move || {
            if !is_directory(&root)? {
                return Ok(None);
            }
            validate_private_directory(&root)?;
            let root = std::fs::canonicalize(root).map_err(io)?;
            let Some(ledger) = Ledger::open_existing(&root)? else {
                return Ok(None);
            };
            reap(&root, &ledger, &owner, now_ms()).map(Some)
        })
        .await
        .map_err(io)?
    }

    async fn with_ledger<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self, &Ledger) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let provider = self.clone();
        tokio::task::spawn_blocking(move || {
            let ledger = Ledger::open(&provider.config.state_dir)?;
            operation(&provider, &ledger)
        })
        .await
        .map_err(io)?
    }

    fn repository(&self) -> Repository {
        repository(&self.config.state_dir)
    }

    fn workspace(&self, id: Id) -> PathBuf {
        self.config.state_dir.join("worktrees").join(id.to_string())
    }

    fn scratch(&self, id: Id) -> PathBuf {
        self.config.state_dir.join("scratch").join(id.to_string())
    }

    fn options(&self, value: Value, limits: ProviderResourceLimits) -> Result<Options> {
        let options: Options = if value.is_null() {
            Options::default()
        } else {
            serde_json::from_value(value).map_err(|error| invalid(error.to_string()))?
        };
        if options.workspace_root.as_ref().is_some_and(|path| {
            !path.is_absolute()
                || path == Path::new("/")
                || path
                    .components()
                    .any(|part| matches!(part, std::path::Component::ParentDir))
        }) {
            return Err(invalid("an absolute non-root workspace path is required"));
        }
        if options.workspace_root.is_some()
            && self.deployment().container_isolated
            && self.config.path_isolation.is_some()
        {
            return Err(unsupported(
                "a mounted workspace with a separate local path policy",
            ));
        }
        if options
            .offline
            .is_some_and(|offline| offline != self.deployment().network_isolated)
        {
            return Err(unsupported("requested network policy"));
        }
        if limits.vcpu_count.is_some() || limits.memory_mb.is_some() || limits.disk_mb.is_some() {
            return Err(unsupported("per-worktree CPU, memory or disk limits"));
        }
        if limits.timeout_ms == Some(0) {
            return Err(invalid("timeout_ms must be positive"));
        }
        Ok(options)
    }

    fn local(&self, id: Id) -> Result<Arc<LocalOperationBackend>> {
        let scratch = self.scratch(id);
        let policy = self.config.path_isolation.as_ref().map(|options| {
            let mut options = options.clone();
            let workspace = self.workspace(id);
            if options["kind"] == "workspace" {
                options["kind"] = json!("linux_bubblewrap");
            }
            if options["kind"] == "linux_bubblewrap" {
                if options["writable_roots"].is_null() || options["writable_roots"] == json!([]) {
                    options["writable_roots"] = json!([workspace]);
                }
                if let Some(roots) = options["writable_roots"].as_array_mut() {
                    roots.push(json!(scratch));
                }
            }
            options
        });
        self.local_with_policy(id, policy)
    }

    fn local_with_policy(
        &self,
        id: Id,
        policy: Option<Value>,
    ) -> Result<Arc<LocalOperationBackend>> {
        let scratch = self.scratch(id);
        build_local_backend(
            self.workspace(id),
            Some(scratch.join("home")),
            Some(scratch.join("tmp")),
            Some("/bin/bash".into()),
            policy,
        )
        .map_err(failure)
    }

    fn instance(&self, record: &Record) -> ProviderInstance {
        let isolated = self.deployment().network_isolated;
        let mut lifecycle = std::collections::BTreeSet::from([ProviderCapability::Snapshot]);
        if isolated {
            lifecycle.insert(ProviderCapability::NetworkIsolation);
        }
        ProviderInstance {
            backend_id: record.backend.clone(),
            provider: self.kind.clone(),
            instance_id: ProviderInstanceId(record.id.to_string()),
            state: match record.phase {
                Phase::Creating => ProviderLifecycleState::Creating,
                Phase::Ready => ProviderLifecycleState::Active,
                Phase::Deleting => ProviderLifecycleState::Deleting,
            },
            endpoint: Some(ProviderEndpoint::Local),
            snapshot: None,
            capabilities: ProviderCapabilities {
                lifecycle,
                operation_plane: ProviderOperationCapabilities {
                    exec: true,
                    file_read: true,
                    file_write: true,
                    search: true,
                    export_file: true,
                    lsp: true,
                    network: !isolated,
                },
            },
            resources: Default::default(),
            metadata: json!({
                "workspace_root": self.workspace(record.id),
                "owner_ref": record.owner,
                "request_id": record.request,
                "expires_at_ms": record.expires_at_ms,
                "container_isolated": self.deployment().container_isolated,
                "network_isolated": isolated,
            }),
            created_at_ms: record.created_at_ms,
            updated_at_ms: record.created_at_ms,
        }
    }

    fn snapshot(&self, record: &Record, source: Id) -> ProviderSnapshot {
        ProviderSnapshot {
            snapshot_id: ProviderSnapshotId(record.id.to_string()),
            provider: self.kind.clone(),
            source_instance_id: Some(ProviderInstanceId(source.to_string())),
            serialized_handle: None,
            metadata: json!({
                "git_commit": record.commit,
                "expires_at_ms": record.expires_at_ms,
                "filesystem_only": true,
            }),
            created_at_ms: record.created_at_ms,
        }
    }

    fn verify_ready(&self, record: &Record) -> Result<()> {
        if record.phase != Phase::Ready || record.expires_at_ms <= now_ms() {
            return Err(conflict(
                "worktree resource is pending removal, incomplete, or expired",
            ));
        }
        let commit = record
            .commit
            .as_deref()
            .ok_or_else(|| conflict("missing Git commit in ledger"))?;
        self.repository().verify(&record.git_ref(), commit)?;
        if let Some(home) = &record.home_commit {
            self.repository().verify(&record.home_ref(), home)?;
        }
        if is_instance(record)
            && (!is_directory(&self.workspace(record.id))?
                || !self
                    .repository()
                    .owns_worktree(&self.workspace(record.id))?)
        {
            return Err(conflict("Git worktree does not match its ledger record"));
        }
        Ok(())
    }

    fn provision(&self, ledger: &Ledger, mut record: Record) -> Result<ProviderInstance> {
        if let Some(old) = correlated(ledger, &record)? {
            if old.resource != record.resource
                || old.commit != record.commit
                || old.logical_root != record.logical_root
                || old.home_commit != record.home_commit
            {
                return Err(conflict("worktree request reused with different arguments"));
            }
            self.verify_ready(&old)?;
            return Ok(self.instance(&old));
        }
        let commit = record
            .commit
            .clone()
            .ok_or_else(|| invalid("a root commit is required"))?;
        if record.resource
            == (Resource::Instance {
                restored_from: None,
            })
        {
            self.repository()
                .import(&self.config.source_repository, &commit)?;
        }
        ledger.put(&record)?;
        let result = (|| {
            self.repository().publish(&record.git_ref(), &commit)?;
            self.repository()
                .add_worktree(&self.workspace(record.id), &commit)?;
            ensure_directory(&self.scratch(record.id))?;
            let home = self.scratch(record.id).join("home");
            ensure_directory(&home)?;
            if let Some(commit) = &record.home_commit {
                self.repository().publish(&record.home_ref(), commit)?;
                let scratch = self.config.state_dir.join("scratch");
                let index = scratch.join(format!("{}.index", record.id));
                self.repository().restore_home(&home, &index, commit)?;
                git::remove_index(&scratch, &record.id)?;
            }
            ensure_directory(&self.scratch(record.id).join("tmp"))?;
            let _lease = operations::branch_lease(&self.scratch(record.id))?;
            self.local(record.id)?;
            record.phase = Phase::Ready;
            ledger.put(&record)?;
            Ok(self.instance(&record))
        })();
        self.rollback_on_error(ledger, record, result)
    }

    fn capture(
        &self,
        ledger: &Ledger,
        branch: Record,
        correlation: Value,
    ) -> Result<ProviderSnapshot> {
        self.verify_ready(&branch)?;
        let _lease =
            operations::branch_lease(&self.scratch(branch.id)).map_err(|error| match error {
                ProviderControlError::Conflict { .. } => {
                    unsupported("checkpoint with an active command")
                }
                other => other,
            })?;
        let mut record = new_record(
            branch.backend,
            branch.owner,
            correlation,
            Resource::Snapshot { source: branch.id },
            None,
            millis(self.config.snapshot_ttl),
            branch.logical_root,
        );
        if let Some(old) = correlated(ledger, &record)? {
            if old.resource != record.resource {
                return Err(conflict("snapshot request reused for a different worktree"));
            }
            self.verify_ready(&old)?;
            return Ok(self.snapshot(&old, branch.id));
        }
        ledger.put(&record)?;
        let scratch = self.config.state_dir.join("scratch");
        let result = (|| {
            let parent = branch
                .commit
                .as_deref()
                .ok_or_else(|| conflict("missing worktree commit"))?;
            let index = scratch.join(format!("{}.index", record.id));
            let commit =
                self.repository()
                    .commit(&self.workspace(branch.id), &index, Some(parent))?;
            git::remove_index(&scratch, &record.id)?;
            let home_commit =
                self.repository()
                    .commit(&self.scratch(branch.id).join("home"), &index, None)?;
            record.commit = Some(commit.clone());
            record.home_commit = Some(home_commit.clone());
            ledger.put(&record)?;
            self.repository().publish(&record.git_ref(), &commit)?;
            self.repository()
                .publish(&record.home_ref(), &home_commit)?;
            git::remove_index(&scratch, &record.id)?;
            record.phase = Phase::Ready;
            ledger.put(&record)?;
            Ok(self.snapshot(&record, branch.id))
        })();
        self.rollback_on_error(ledger, record, result)
    }

    fn rollback_on_error<T>(
        &self,
        ledger: &Ledger,
        record: Record,
        result: Result<T>,
    ) -> Result<T> {
        if result.is_err() {
            if let Err(error) = retire(&self.config.state_dir, ledger, record) {
                tracing::warn!(%error, "worktree resource cleanup will be retried");
            }
        }
        result
    }
}

fn repository(root: &Path) -> Repository {
    Repository {
        directory: root.join("repository"),
    }
}

fn retire(root: &Path, ledger: &Ledger, mut record: Record) -> Result<()> {
    let scratch = root.join("scratch").join(record.id.to_string());
    let repository = repository(root);
    if !is_directory(&repository.directory)? {
        return Err(conflict("private worktree repository is missing"));
    }
    let _lease = if is_instance(&record) && is_directory(&scratch)? {
        Some(operations::branch_lease(&scratch)?)
    } else {
        None
    };
    record.phase = Phase::Deleting;
    ledger.put(&record)?;
    if let Some(commit) = record.commit.as_deref() {
        repository.retire(&record.git_ref(), commit)?;
    }
    if let Some(home) = &record.home_commit {
        repository.retire(&record.home_ref(), home)?;
    }
    if is_instance(&record) {
        repository.remove_worktree(&root.join("worktrees").join(record.id.to_string()))?;
        remove_directory(&scratch)?;
    }
    git::remove_index(&root.join("scratch"), &record.id)?;
    ledger.remove(record.id)
}

fn reap(root: &Path, ledger: &Ledger, owner: &str, at: u64) -> Result<usize> {
    let mut removed = 0;
    let mut failed = None;
    for record in ledger.list()? {
        if record.phase == Phase::Deleting || record.expires_at_ms <= at {
            let result = (|| {
                if record.owner != owner || record.backend.0 != KIND {
                    return Err(conflict(
                        "worktree resource belongs to a different run owner",
                    ));
                }
                let workspace = root.join("worktrees").join(record.id.to_string());
                if is_instance(&record)
                    && is_directory(&workspace)?
                    && !repository(root).owns_worktree(&workspace)?
                {
                    return Err(conflict(
                        "worktree directory has no matching private Git registration",
                    ));
                }
                retire(root, ledger, record)
            })();
            match result {
                Ok(()) => removed += 1,
                Err(error) => failed = Some(error),
            }
        }
    }
    failed.map_or(Ok(removed), Err)
}

impl Provider for WorktreeProvider {
    fn kind(&self) -> &ProviderKind {
        &self.kind
    }

    fn lifecycle(&self) -> &dyn ProviderLifecycle {
        self
    }
}

#[async_trait]
impl ProviderLifecycle for WorktreeProvider {
    async fn create(&self, request: ProviderCreateRequest) -> Result<ProviderInstance> {
        let options = self.options(request.provider_options, request.resource_limits)?;
        let commit = options
            .commit
            .ok_or_else(|| invalid("a root commit is required"))?
            .to_ascii_lowercase();
        let ttl = instance_ttl(&self.config, request.resource_limits);
        self.with_ledger(move |provider, ledger| {
            let record = new_record(
                request.backend_id,
                request.owner_ref,
                request.correlation,
                Resource::Instance {
                    restored_from: None,
                },
                Some(commit),
                ttl,
                options.workspace_root,
            );
            provider.provision(ledger, record)
        })
        .await
    }

    async fn load(&self, request: ProviderLoadRequest) -> Result<ProviderInstance> {
        let options = self.options(request.provider_options, request.resource_limits)?;
        if options.commit.is_some() {
            return Err(invalid("restore takes its commit from the snapshot"));
        }
        let ProviderLoadSource::Snapshot(snapshot) = request.source else {
            return Err(unsupported("load without a worktree snapshot"));
        };
        let ttl = instance_ttl(&self.config, request.resource_limits);
        self.with_ledger(move |provider, ledger| {
            let source = lookup(ledger, &snapshot.0, &request.backend_id, false)?;
            if source.owner != request.owner_ref {
                return Err(conflict("snapshot belongs to a different owner"));
            }
            provider.verify_ready(&source)?;
            if options
                .workspace_root
                .as_ref()
                .is_some_and(|path| Some(path) != source.logical_root.as_ref())
            {
                return Err(conflict("restore workspace path differs from its snapshot"));
            }
            let mut branch = new_record(
                request.backend_id,
                request.owner_ref,
                request.correlation,
                Resource::Instance {
                    restored_from: Some(source.id),
                },
                source.commit,
                ttl,
                source.logical_root,
            );
            branch.home_commit = source.home_commit;
            provider.provision(ledger, branch)
        })
        .await
    }

    async fn pause(&self, _request: ProviderPauseRequest) -> Result<ProviderSnapshot> {
        Err(unsupported("pause"))
    }

    async fn checkpoint(&self, request: ProviderCheckpointRequest) -> Result<ProviderSnapshot> {
        self.with_ledger(move |provider, ledger| {
            let branch = lookup(ledger, &request.instance_id.0, &request.backend_id, true)?;
            provider.capture(ledger, branch, request.correlation)
        })
        .await
    }

    async fn delete(&self, request: ProviderDeleteRequest) -> Result<ProviderDeleteOutcome> {
        let (resource, instance) = match (&request.instance_id, &request.snapshot_id) {
            (Some(id), None) => (id.0.clone(), true),
            (None, Some(id)) => (id.0.clone(), false),
            _ => return Err(invalid("delete requires one instance or snapshot")),
        };
        self.with_ledger(move |provider, ledger| {
            let record = match lookup(ledger, &resource, &request.backend_id, instance) {
                Ok(record) => Some(record),
                Err(ProviderControlError::NotFound { .. }) => None,
                Err(error) => return Err(error),
            };
            let deleted = record.is_some();
            let mut deleted_snapshots = Vec::new();
            if let Some(record) = record {
                if !instance {
                    deleted_snapshots.push(ProviderSnapshotId(record.id.to_string()));
                }
                retire(&provider.config.state_dir, ledger, record)?;
            }
            Ok(ProviderDeleteOutcome {
                backend_id: request.backend_id,
                provider: provider.kind.clone(),
                instance_id: request.instance_id,
                deleted,
                retained_snapshots: vec![],
                deleted_snapshots,
                correlation: request.correlation,
            })
        })
        .await
    }

    async fn inspect(&self, request: ProviderInspectRequest) -> Result<ProviderInstanceStatus> {
        let id = request
            .instance_id
            .ok_or_else(|| invalid("instance_id is required"))?;
        self.with_ledger(move |provider, ledger| {
            let record = lookup(ledger, &id.0, &request.backend_id, true)?;
            provider.verify_ready(&record)?;
            let instance = provider.instance(&record);
            Ok(ProviderInstanceStatus {
                backend_id: instance.backend_id,
                provider: instance.provider,
                instance_id: Some(instance.instance_id),
                state: instance.state,
                endpoint: instance.endpoint,
                snapshot: instance.snapshot,
                capabilities: instance.capabilities,
                resources: instance.resources,
                last_error: None,
                metadata: instance.metadata,
                updated_at_ms: now_ms(),
            })
        })
        .await
    }

    async fn list_instances(&self) -> Result<Vec<ProviderInstance>> {
        self.with_ledger(|provider, ledger| {
            Ok(ledger
                .list()?
                .iter()
                .filter(|record| is_instance(record))
                .map(|record| provider.instance(record))
                .collect())
        })
        .await
    }
}

#[async_trait]
impl OperationAttach for WorktreeProvider {
    async fn attach(&self, instance: &ProviderInstance) -> Result<Arc<dyn OperationBackend>> {
        if instance.provider != self.kind {
            return Err(conflict("instance belongs to a different provider"));
        }
        let id = instance.instance_id.clone();
        let backend = instance.backend_id.clone();
        self.with_ledger(move |provider, ledger| {
            let record = lookup(ledger, &id.0, &backend, true)?;
            provider.verify_ready(&record)?;
            let mut operations = provider.operations.lock().unwrap();
            if let Some(operation) = operations.get(&record.id).and_then(Weak::upgrade) {
                return Ok(operation as Arc<dyn OperationBackend>);
            }
            operations.retain(|_, operation| operation.strong_count() != 0);
            let scratch = provider.scratch(record.id);
            ensure_directory(&scratch.join("tmp"))?;
            let executor = provider.local(record.id)?;
            let files = if record.logical_root.is_some() && provider.deployment().container_isolated
            {
                // Mount aliases are applied to commands; direct file APIs
                // must enforce the matching private workspace and home scope.
                provider.local_with_policy(
                    record.id,
                    Some(json!({
                        "kind": "linux_bubblewrap",
                        "allow_network": !provider.deployment().network_isolated,
                        "writable_roots": [
                            provider.workspace(record.id),
                            scratch.join("home"),
                            scratch.join("tmp"),
                        ],
                    })),
                )?
            } else {
                executor.clone()
            };
            let operation = Arc::new(operations::WorktreeOperations::new(
                files,
                executor,
                scratch,
                record.logical_root,
                provider.deployment(),
            ));
            operations.insert(record.id, Arc::downgrade(&operation));
            Ok(operation as Arc<dyn OperationBackend>)
        })
        .await
    }
}

fn is_instance(record: &Record) -> bool {
    matches!(record.resource, Resource::Instance { .. })
}

fn lookup(ledger: &Ledger, id: &str, backend: &BackendId, instance: bool) -> Result<Record> {
    let record = if let Some(request) = id.strip_prefix("request:").filter(|_| !instance) {
        ledger.list()?.into_iter().find(|record| {
            !is_instance(record)
                && record.backend == *backend
                && record.request.as_deref() == Some(request)
        })
    } else {
        let id = Id::parse_str(id).map_err(|_| invalid("invalid worktree resource ID"))?;
        ledger.get(id)?
    };
    let record = record.ok_or_else(|| ProviderControlError::NotFound {
        resource_ref: id.into(),
    })?;
    if record.backend != *backend || is_instance(&record) != instance {
        return Err(conflict(
            "worktree resource belongs to a different backend or resource kind",
        ));
    }
    Ok(record)
}

fn correlated(ledger: &Ledger, record: &Record) -> Result<Option<Record>> {
    let Some(request) = &record.request else {
        return Ok(None);
    };
    let old = ledger.list()?.into_iter().find(|entry| {
        is_instance(entry) == is_instance(record)
            && entry.backend == record.backend
            && entry.request.as_ref() == Some(request)
    });
    if old
        .as_ref()
        .is_some_and(|entry| entry.owner != record.owner)
    {
        return Err(conflict("worktree request belongs to a different owner"));
    }
    Ok(old)
}

fn new_record(
    backend: BackendId,
    owner: String,
    correlation: Value,
    resource: Resource,
    commit: Option<String>,
    ttl_ms: u64,
    logical_root: Option<PathBuf>,
) -> Record {
    let now = now_ms();
    Record {
        id: Id::new_v4(),
        backend,
        owner,
        request: correlation["request_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned),
        resource,
        logical_root,
        home_commit: None,
        phase: Phase::Creating,
        commit,
        created_at_ms: now,
        expires_at_ms: now.saturating_add(ttl_ms),
    }
}

fn now_ms() -> u64 {
    millis(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn instance_ttl(config: &WorktreeConfig, limits: ProviderResourceLimits) -> u64 {
    millis(config.instance_ttl).min(limits.timeout_ms.unwrap_or(u64::MAX))
}

fn overlaps(left: &Path, right: &Path) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn require_unmounted(path: &Path) -> Result<()> {
    for mount in operations::SYSTEM_MOUNTS {
        let root = Path::new(mount);
        if path.starts_with(root)
            || std::fs::canonicalize(root).is_ok_and(|root| path.starts_with(root))
        {
            return Err(invalid(format!(
                "worktree state and Git source must be outside system mount {mount}"
            )));
        }
    }
    Ok(())
}

fn ensure_private_directory(path: &Path) -> Result<()> {
    match std::fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(io(error)),
    }
    validate_private_directory(path)
}

fn validate_private_directory(path: &Path) -> Result<()> {
    let metadata = std::fs::symlink_metadata(path).map_err(io)?;
    if !metadata.is_dir()
        || metadata.mode() & 0o077 != 0
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return Err(invalid(
            "worktree state must be a private directory owned by the provider user",
        ));
    }
    Ok(())
}

fn is_directory(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(conflict("worktree state path is not a regular directory")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io(error)),
    }
}

fn ensure_directory(path: &Path) -> Result<()> {
    if !is_directory(path)? {
        std::fs::create_dir(path).map_err(io)?;
    }
    Ok(())
}

fn remove_directory(path: &Path) -> Result<()> {
    if is_directory(path)? {
        std::fs::remove_dir_all(path).map_err(io)?;
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> ProviderControlError {
    ProviderControlError::InvalidRequest {
        message: message.into(),
    }
}

fn conflict(message: &str) -> ProviderControlError {
    ProviderControlError::Conflict {
        message: message.into(),
    }
}

fn failure(error: impl ToString) -> ProviderControlError {
    ProviderControlError::ProviderFailure {
        provider: ProviderKind(KIND.into()),
        message: error.to_string(),
        details: Value::Null,
    }
}

fn io(error: impl ToString) -> ProviderControlError {
    ProviderControlError::Transport {
        message: error.to_string(),
    }
}

fn unsupported(capability: &str) -> ProviderControlError {
    ProviderControlError::UnsupportedCapability {
        provider: ProviderKind(KIND.into()),
        capability: capability.into(),
    }
}

#[cfg(test)]
mod tests;
