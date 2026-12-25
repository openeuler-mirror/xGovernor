//! Run-private Git worktrees with host-local operations.

mod git;
mod isolation;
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
use crate::OperationAttach;

type Result<T> = std::result::Result<T, ProviderControlError>;
type Id = uuid::Uuid;
pub(crate) const KIND: &str = "worktree";
pub(crate) struct Policy;

impl crate::policy::ProviderPolicy for Policy {
    fn provisioning(&self) -> crate::policy::Provisioning {
        crate::policy::Provisioning::Serialized
    }

    fn workspace_options(&self) -> &'static [&'static str] {
        &["commit"]
    }

    fn supervised_execution(&self) -> bool {
        true
    }

    fn checkpoint_fence(&self) -> crate::policy::CheckpointFence {
        crate::policy::CheckpointFence::Turn(|error| {
            platform_contracts_operation::OperationError::Unsupported {
                message: format!("worktree checkpoint requires an idle execution: {error}"),
            }
        })
    }

    fn owner<'a>(&self, instance: &'a ProviderInstance) -> Option<&'a str> {
        instance.metadata["owner_ref"].as_str()
    }

    fn inventory_request<'a>(&self, instance: &'a ProviderInstance, _: &str) -> Option<&'a str> {
        instance.metadata["request_id"].as_str()
    }
}

const SOURCE_REF: &str = "refs/xg/source";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorktreeIsolation {
    #[cfg_attr(target_os = "linux", default)]
    #[cfg_attr(not(target_os = "linux"), serde(skip_deserializing))]
    Bwrap,
    #[cfg_attr(not(target_os = "linux"), default)]
    None,
}

impl WorktreeIsolation {
    pub fn python_environment(self) -> (&'static str, std::ffi::OsString) {
        match self {
            Self::Bwrap => (isolation::PYTHON, isolation::HOST_PATH.into()),
            Self::None => ("python3", std::env::var_os("PATH").unwrap_or_default()),
        }
    }

    /// Check the configured filesystem without creating a persistent runs directory.
    pub fn check(self, runs: &Path, protected: &[PathBuf], read_only: &[PathBuf]) -> Result<()> {
        let read_only = self.resolve_read_only_paths(read_only)?;
        if self == Self::None {
            return Ok(());
        }
        let mut parent = runs;
        while !parent.try_exists().map_err(io)? {
            parent = parent
                .parent()
                .ok_or_else(|| invalid("missing runs parent"))?;
        }
        let probe = tempfile::tempdir_in(parent.canonicalize().map_err(io)?).map_err(io)?;
        let root = if parent == runs { runs } else { probe.path() };
        self.prepare(root, probe.path(), protected, &read_only)?;
        Ok(())
    }

    fn prepare(
        self,
        runs: &Path,
        state: &Path,
        protected: &[PathBuf],
        read_only: &[PathBuf],
    ) -> Result<Option<Arc<isolation::Bwrap>>> {
        self.validate_read_only_paths(read_only)?;
        if self == Self::None {
            return Ok(None);
        }
        if !cfg!(target_os = "linux") {
            return Err(unsupported("bubblewrap requires Linux"));
        }
        let bwrap = isolation::Bwrap::new(runs, protected, read_only)?;
        bwrap.probe(state)?;
        Ok(Some(Arc::new(bwrap)))
    }
}

#[derive(Debug, Clone)]
pub struct WorktreeConfig {
    /// Existing private directory for this run, outside the source checkout.
    pub state_dir: PathBuf,
    /// Local checkout or Git repository from which to import immutable roots.
    pub source_repository: PathBuf,
}

#[derive(Clone)]
pub struct WorktreeProvider {
    kind: ProviderKind,
    config: Arc<WorktreeConfig>,
    bwrap: Option<Arc<isolation::Bwrap>>,
    recovery_only: bool,
    operations: Arc<Mutex<HashMap<Id, Weak<operations::WorktreeOperations>>>>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Options {
    commit: Option<String>,
    offline: Option<bool>,
    #[serde(rename = "metadata")]
    _metadata: Option<Value>,
}

impl WorktreeProvider {
    pub fn source_checkout(path: &Path) -> Result<(PathBuf, String)> {
        git::source_checkout(path)
    }

    pub fn uninitialized_submodules(path: &Path) -> Result<Vec<String>> {
        git::uninitialized_submodules(path)
    }

    pub async fn snapshot_checkout(&self, head: String) -> Result<String> {
        self.with_ledger(move |provider, _| {
            let source = &provider.config.source_repository;
            let repository = provider.repository();
            let id = Id::new_v4();
            let index = provider.config.state_dir.join(format!("{id}.index"));
            repository.import(source, &head)?;
            let commit = repository.commit(source, &index, &head, true);
            git::remove_index(&provider.config.state_dir, &id)?;
            let (commit, _) = commit?;
            repository.publish(SOURCE_REF, &commit)?;
            Ok(commit)
        })
        .await
    }

    pub fn open(
        config: WorktreeConfig,
        isolation: WorktreeIsolation,
        protected: &[PathBuf],
    ) -> Result<Self> {
        Self::open_with_paths(config, isolation, protected, &[])
    }

    /// Bind the canonical read-only paths resolved for this run.
    pub fn open_with_paths(
        mut config: WorktreeConfig,
        isolation: WorktreeIsolation,
        protected: &[PathBuf],
        read_only: &[PathBuf],
    ) -> Result<Self> {
        if !cfg!(any(target_os = "linux", target_os = "macos")) {
            return Err(unsupported(
                "host process supervision requires Linux or macOS",
            ));
        }
        if !config.state_dir.is_absolute() || !config.source_repository.is_absolute() {
            return Err(invalid("state and source paths must be absolute"));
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
        if source_exists {
            let git_dir = git::common_dir(&config.source_repository)?;
            let checkout = git::checkout_root(&config.source_repository, &git_dir)?;
            if overlaps(&config.state_dir, &git_dir)
                || checkout
                    .as_ref()
                    .is_some_and(|root| overlaps(&config.state_dir, root))
            {
                return Err(invalid("state directory and Git source must be separate"));
            }
        }
        let runs = config
            .state_dir
            .parent()
            .ok_or_else(|| invalid("missing runs directory"))?;
        let bwrap = isolation.prepare(runs, &config.state_dir, protected, read_only)?;
        config.state_dir = config.state_dir.join("worktree");
        ensure_private_directory(&config.state_dir)?;
        let ledger = Ledger::open(&config.state_dir)?;
        ledger.initialize(&config.source_repository, source_exists)?;
        for part in ["repository", "worktrees", "scratch"] {
            ensure_directory(&config.state_dir.join(part))?;
        }
        let mut provider = Self::from_config(config);
        provider.bwrap = bwrap;
        provider.recovery_only = false;
        provider
            .repository()
            .initialize(&provider.config.source_repository)?;
        Ok(provider)
    }

    fn from_config(config: WorktreeConfig) -> Self {
        Self {
            kind: ProviderKind(KIND.into()),
            config: Arc::new(config),
            bwrap: None,
            recovery_only: true,
            operations: Default::default(),
        }
    }

    /// Open the existing journal for run recovery without consulting the source repository.
    pub fn open_for_recovery(run_dir: &Path, owner: &str) -> Result<Self> {
        let root = run_dir.join("worktree");
        validate_private_directory(&root)?;
        let root = std::fs::canonicalize(root).map_err(io)?;
        let ledger = Ledger::open_existing(&root)?
            .ok_or_else(|| conflict("worktree resource ledger is missing"))?;
        if ledger
            .list()?
            .iter()
            .any(|record| record.owner != owner || record.backend.0 != KIND)
        {
            return Err(conflict(
                "worktree resource belongs to a different run owner",
            ));
        }
        Ok(Self::from_config(WorktreeConfig {
            state_dir: root,
            source_repository: ledger.source()?,
        }))
    }

    pub fn has_repository(&self) -> Result<bool> {
        is_directory(&self.repository().directory)
    }

    pub fn temporary_directory(&self, instance: &ProviderInstanceId) -> Result<PathBuf> {
        let id = Id::parse_str(&instance.0).map_err(|_| invalid("invalid worktree instance ID"))?;
        Ok(self.scratch(id).join("tmp"))
    }

    pub fn command_temporary_directory(&self, instance: &ProviderInstanceId) -> Result<PathBuf> {
        let directory = self.temporary_directory(instance)?;
        Ok(if self.bwrap.is_some() {
            isolation::TMP.into()
        } else {
            directory
        })
    }

    /// Directory shared by the run owner and the out-of-process reaper.
    pub fn run_directory(&self) -> &Path {
        self.config
            .state_dir
            .parent()
            .expect("worktree run directory")
    }

    /// Remove private Git resources after the caller has locked the run for cleanup.
    pub async fn cleanup_run(run_dir: &Path, owner: &str) -> Result<bool> {
        let root = run_dir.join("worktree");
        let owner = owner.to_owned();
        tokio::task::spawn_blocking(move || {
            if !is_directory(&root)? {
                return Ok(false);
            }
            validate_private_directory(&root)?;
            let root = std::fs::canonicalize(root).map_err(io)?;
            let Some(ledger) = Ledger::open_existing(&root)? else {
                return Ok(false);
            };
            validate_layout(&root)?;
            cleanup(&root, &ledger, &owner)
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
            validate_layout(&provider.config.state_dir)?;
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

    fn options(value: Value, limits: ProviderResourceLimits) -> Result<Options> {
        let options: Options = if value.is_null() {
            Options::default()
        } else {
            serde_json::from_value(value).map_err(|error| invalid(error.to_string()))?
        };
        if options.offline == Some(true) {
            return Err(unsupported("offline worktree execution"));
        }
        if limits.vcpu_count.is_some()
            || limits.memory_mb.is_some()
            || limits.disk_mb.is_some()
            || limits.timeout_ms.is_some()
        {
            return Err(unsupported("per-worktree resource limits"));
        }
        Ok(options)
    }

    fn instance(&self, record: &Record) -> ProviderInstance {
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
                lifecycle: [ProviderCapability::Snapshot].into(),
                operation_plane: ProviderOperationCapabilities {
                    exec: true,
                    file_read: true,
                    file_write: true,
                    search: true,
                    export_file: true,
                    lsp: true,
                    network: true,
                },
            },
            resources: Default::default(),
            metadata: json!({
                "workspace_root": self.workspace(record.id),
                "owner_ref": record.owner,
                "request_id": record.request,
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
                "filesystem_only": true,
            }),
            created_at_ms: record.created_at_ms,
        }
    }

    fn verify_ready(&self, record: &Record) -> Result<()> {
        if record.phase != Phase::Ready {
            return Err(conflict(
                "worktree resource is incomplete or pending removal",
            ));
        }
        let commit = record
            .commit
            .as_deref()
            .ok_or_else(|| conflict("missing Git commit in ledger"))?;
        self.repository().verify(&record.git_ref(), commit)?;
        if is_instance(record)
            && (!is_directory(&self.workspace(record.id))?
                || self
                    .repository()
                    .worktree_registration(&self.workspace(record.id))?
                    .is_none())
        {
            return Err(conflict("Git worktree does not match its ledger record"));
        }
        Ok(())
    }

    fn provision(&self, ledger: &Ledger, mut record: Record) -> Result<ProviderInstance> {
        if let Some(old) = correlated(ledger, &record)? {
            if old.resource != record.resource || old.commit != record.commit {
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
            && !self.repository().has_ref(SOURCE_REF, &commit)?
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
            ensure_directory(&self.scratch(record.id).join("tmp"))?;
            ensure_directory(&self.scratch(record.id).join("home"))?;
            let _lease = operations::branch_lease(&self.scratch(record.id))?;

            record.phase = Phase::Ready;
            ledger.put(&record)?;
            Ok(self.instance(&record))
        })();
        self.rollback_on_error(ledger, record, result)
    }

    fn attached(&self, id: Id) -> Option<Arc<operations::WorktreeOperations>> {
        self.operations
            .lock()
            .unwrap()
            .get(&id)
            .and_then(Weak::upgrade)
    }

    fn capture(
        &self,
        ledger: &Ledger,
        branch: Record,
        correlation: Value,
    ) -> Result<ProviderSnapshot> {
        self.verify_ready(&branch)?;
        let operation = self.attached(branch.id);
        let _lease =
            idle_lease(&self.scratch(branch.id), operation).map_err(|error| match error {
                ProviderControlError::Conflict { .. } => {
                    unsupported("checkpoint while the worktree is busy")
                }
                other => other,
            })?;
        let mut record = new_record(
            branch.backend,
            branch.owner,
            correlation,
            Resource::Snapshot { source: branch.id },
            None,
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
            let (commit, _) =
                self.repository()
                    .commit(&self.workspace(branch.id), &index, parent, false)?;
            git::remove_index(&scratch, &record.id)?;
            record.commit = Some(commit.clone());
            ledger.put(&record)?;
            self.repository().publish(&record.git_ref(), &commit)?;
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
            if let Err(error) = retire(&self.config.state_dir, ledger, record, None) {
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

fn idle_lease(
    scratch: &Path,
    operation: Option<Arc<operations::WorktreeOperations>>,
) -> Result<operations::HostLease> {
    match operation {
        Some(operation) => operation.checkpoint_lease(),
        None => operations::branch_lease(scratch),
    }
}

fn retire(
    root: &Path,
    ledger: &Ledger,
    mut record: Record,
    operation: Option<Arc<operations::WorktreeOperations>>,
) -> Result<()> {
    let scratch = root.join("scratch").join(record.id.to_string());
    let repository = repository(root);
    if !is_directory(&repository.directory)? {
        return Err(conflict("private worktree repository is missing"));
    }
    let _lease = if is_instance(&record) && is_directory(&scratch)? {
        Some(idle_lease(&scratch, operation)?)
    } else {
        None
    };
    let workspace = root.join("worktrees").join(record.id.to_string());
    let registration = if is_instance(&record) {
        let registration = repository.worktree_registration(&workspace)?;
        if is_directory(&workspace)? && registration.is_none() {
            return Err(conflict(
                "worktree directory has no matching private Git registration",
            ));
        }
        registration
    } else {
        None
    };
    record.phase = Phase::Deleting;
    ledger.put(&record)?;
    if let Some(commit) = record.commit.as_deref() {
        repository.retire(&record.git_ref(), commit)?;
    }
    if let Some(registration) = registration {
        // The branch may have created its own .git. Keep the private registration
        // until the checkout is gone so an interrupted removal can be retried.
        remove_directory(&workspace)?;
        remove_directory(&registration)?;
    }
    if is_instance(&record) {
        remove_directory(&scratch)?;
    }
    git::remove_index(&root.join("scratch"), &record.id)?;
    ledger.remove(record.id)
}

fn cleanup(root: &Path, ledger: &Ledger, owner: &str) -> Result<bool> {
    for record in ledger.list()? {
        if record.owner != owner || record.backend.0 != KIND {
            return Err(conflict(
                "worktree resource belongs to a different run owner",
            ));
        }
        retire(root, ledger, record, None)?;
    }
    let directory = repository(root).directory;
    let removed = is_directory(&directory)?;
    remove_directory(&directory)?;
    Ok(removed)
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
        let options = Self::options(request.provider_options, request.resource_limits)?;
        let commit = options
            .commit
            .ok_or_else(|| invalid("a root commit is required"))?
            .to_ascii_lowercase();
        self.with_ledger(move |provider, ledger| {
            let record = new_record(
                request.backend_id,
                request.owner_ref,
                request.correlation,
                Resource::Instance {
                    restored_from: None,
                },
                Some(commit),
            );
            provider.provision(ledger, record)
        })
        .await
    }

    async fn load(&self, request: ProviderLoadRequest) -> Result<ProviderInstance> {
        let options = Self::options(request.provider_options, request.resource_limits)?;
        if options.commit.is_some() {
            return Err(invalid("restore takes its commit from the snapshot"));
        }
        let ProviderLoadSource::Snapshot(snapshot) = request.source else {
            return Err(unsupported("load without a worktree snapshot"));
        };
        self.with_ledger(move |provider, ledger| {
            let source = lookup(ledger, &snapshot.0, &request.backend_id, false)?;
            if source.owner != request.owner_ref {
                return Err(conflict("snapshot belongs to a different owner"));
            }
            provider.verify_ready(&source)?;
            let branch = new_record(
                request.backend_id,
                request.owner_ref,
                request.correlation,
                Resource::Instance {
                    restored_from: Some(source.id),
                },
                source.commit,
            );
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
                let operation = provider.attached(record.id);
                retire(&provider.config.state_dir, ledger, record, operation)?;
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
        if self.recovery_only {
            return Err(unsupported(
                "cannot execute commands during worktree recovery",
            ));
        }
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
            ensure_directory(&scratch.join("home"))?;
            let operation = Arc::new(operations::WorktreeOperations::new(
                provider.workspace(record.id),
                scratch,
                provider.bwrap.clone(),
            )?);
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
    let matching = ledger.list()?.into_iter().filter(|entry| {
        is_instance(entry) == is_instance(record) && entry.request.as_ref() == Some(request)
    });
    fn identity(record: &Record) -> crate::quota::ProvisionOwner<'_> {
        crate::quota::ProvisionOwner {
            provider: KIND,
            backend: &record.backend.0,
            owner: &record.owner,
        }
    }
    crate::quota::InstanceManager::unique_provision(matching, identity(record), |entry| {
        Some(identity(entry))
    })
}

fn new_record(
    backend: BackendId,
    owner: String,
    correlation: Value,
    resource: Resource,
    commit: Option<String>,
) -> Record {
    Record {
        id: Id::new_v4(),
        backend,
        owner,
        request: correlation["request_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned),
        resource,
        phase: Phase::Creating,
        commit,
        created_at_ms: now_ms(),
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

fn overlaps(left: &Path, right: &Path) -> bool {
    left.starts_with(right) || right.starts_with(left)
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

fn validate_layout(root: &Path) -> Result<()> {
    // Reject redirected parents before resolving any ledger-derived child.
    validate_private_directory(root)?;
    for part in ["repository", "worktrees", "scratch"] {
        is_directory(&root.join(part))?;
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
    if !is_directory(path)? {
        return Ok(());
    }
    match std::fs::remove_dir_all(path) {
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            // Git object directories and build caches can be read-only. Change
            // only open directories, never symlinks or hard-linked files.
            let repair = r#"
import os, sys
for _, _, _, fd in os.fwalk(sys.argv[1], follow_symlinks=False):
    os.fchmod(fd, 0o700)
"#;
            let status = std::process::Command::new("python3")
                .args(["-I", "-S", "-c", repair])
                .arg(path)
                .status()
                .map_err(io)?;
            if !status.success() {
                return Err(io(error));
            }
            std::fs::remove_dir_all(path).map_err(io)
        }
        result => result.map_err(io),
    }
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
