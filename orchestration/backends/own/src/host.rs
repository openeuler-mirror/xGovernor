use super::*;
use platform_contracts_operation::{
    capability::{exec::ExecRequest as OperationExecRequest, export::ExportFileRequest},
    BackendPath,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct LeaseRecord {
    pub(super) expires_at: String,
    pub(super) reclaiming: bool,
}
impl OwnBackend {
    pub(super) fn run_live(&self) -> BackendResult<bool> {
        Ok(self
            .0
            .store
            .get::<LeaseRecord>("lease", "run")?
            .is_some_and(|l| {
                !l.reclaiming
                    && chrono::DateTime::parse_from_rfc3339(&l.expires_at)
                        .is_ok_and(|expiry| expiry > chrono::Utc::now())
            }))
    }
    pub(super) fn run_lease_expiry(&self) -> BackendResult<String> {
        self.0
            .store
            .get::<LeaseRecord>("lease", "run")?
            .map(|lease| lease.expires_at)
            .ok_or_else(|| error(ErrorCode::RunNotFound, "run lease missing"))
    }

    pub(super) fn require_live(&self) -> BackendResult<()> {
        if self.run_live()? {
            Ok(())
        } else {
            Err(error(
                ErrorCode::RunNotFound,
                "run lease missing, expired or reclaiming",
            ))
        }
    }
    pub(super) fn start_reaper(&self) {
        let weak = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            let mut next_maintenance = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let backend = OwnBackend(inner, Default::default());
                if tokio::time::Instant::now() >= next_maintenance
                    && matches!(backend.run_live(), Ok(true))
                {
                    next_maintenance = tokio::time::Instant::now() + Duration::from_secs(5);
                    let _ = backend.heartbeat().await;
                }
                if backend
                    .0
                    .store
                    .get::<LeaseRecord>("lease", "run")
                    .ok()
                    .flatten()
                    .is_some()
                    && matches!(backend.run_live(), Ok(false))
                {
                    if backend
                        .reclaim_resources(Duration::from_secs(30), true, &[])
                        .await
                        .is_ok_and(|r| r.status == ReclaimStatus::Complete)
                    {
                        break;
                    }
                }
            }
        });
    }
    /// Register an administrator-resolved OCI image to an E2B template. Building
    /// and publishing the template is a host provisioning action, never an
    /// algorithm-supplied shell command or a silent substitute environment.
    pub fn register_image_template(&self, image: &str, template: &str) -> BackendResult<()> {
        if image.is_empty() || template.is_empty() {
            return Err(error(
                ErrorCode::InvalidParams,
                "image and template required",
            ));
        }
        if let Some(old) = self.0.store.get::<String>("image", image)? {
            if old != template {
                return Err(error(
                    ErrorCode::IdempotencyConflict,
                    "image mapping changed",
                ));
            }
        }
        self.0.store.put("image", image, &template)
    }
    pub(super) async fn renew_run_lease_impl(
        &self,
        r: RenewRunLeaseRequest,
    ) -> BackendResult<RunLease> {
        self.check(&r.context.call, Some(Capability::RenewRunLease))?;
        if r.ttl_ms == 0 || r.ttl_ms > 86_400_000 {
            return Err(error(
                ErrorCode::InvalidParams,
                "lease ttl must be 1..86400000 ms",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        match self
            .mutation(&r.context, "host.renew_run_lease", &r, async move {
                if b.0.store.get::<LeaseRecord>("lease", "run")?.is_some() {
                    b.require_live()?;
                }
                let lease = RunLease {
                    expires_at: (chrono::Utc::now()
                        + chrono::Duration::milliseconds(request.ttl_ms as i64))
                    .to_rfc3339(),
                };
                b.0.store.put(
                    "lease",
                    "run",
                    &LeaseRecord {
                        expires_at: lease.expires_at.clone(),
                        reclaiming: false,
                    },
                )?;
                Ok(MutationResult::RenewRunLease(lease))
            })
            .await?
        {
            MutationResult::RenewRunLease(v) => Ok(v),
            _ => Err(internal("invalid lease result")),
        }
    }
    pub(super) async fn prepare_root_impl(
        &self,
        mut r: PrepareRootRequest,
    ) -> BackendResult<Snapshot> {
        let deadline = startup_deadline(&r.context.call);
        self.check(&r.context.call, Some(Capability::PrepareRoot))?;
        if r.root.network_policy != self.0.policy {
            return Err(error(
                ErrorCode::CapabilityDenied,
                "root policy differs from run admission",
            ));
        }
        if let Some(seed) = self.0.borrowed_root.get() {
            if !matches!(&r.root.workspace, WorkspaceSource::Snapshot { state_id } if state_id == &seed.state_id)
            {
                return Err(error(
                    ErrorCode::CapabilityDenied,
                    "root does not match the admitted checkpoint",
                ));
            }
            r.root
                .working_directory
                .clone_from(&seed.manifest.workspace.root);
        }
        let cwd = Path::new(&r.root.working_directory);
        if !cwd.is_absolute()
            || cwd
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(error(
                ErrorCode::InvalidParams,
                "absolute normalized working directory required",
            ));
        }
        if matches!(&r.root.workspace, WorkspaceSource::Package { .. }) {
            return self.prepare_package(r, deadline).await;
        }
        let b = self.clone();
        let request = r.clone();
        match self.mutation(&r.context, "host.prepare_root", &r, async move {
            let branch = id();
            let borrowed = b.0.borrowed_root.get();
            match &request.root.workspace {
                WorkspaceSource::Package { .. } => unreachable!(),
                WorkspaceSource::Snapshot { state_id } => {
                    if let Some(seed) = borrowed {
                        b.restore_manifest(
                            seed.manifest.clone(),
                            &branch,
                            false,
                            platform_contracts_agent::AdmissionPurpose::BorrowedRootStart,
                            deadline,
                        ).await?;
                        b.verify_root_instance(&branch).await?;
                    } else {
                        let state = b.state(state_id)?;
                        if state.manifest.workspace.root != request.root.working_directory {
                            return Err(error(ErrorCode::InvalidParams, "snapshot working directory differs").into());
                        }
                        b.load(state_id, &branch, true, deadline).await?;
                    }
                }
                WorkspaceSource::Git { repository, commit } => {
                    if let Some(source) = &b.0.worktree {
                        if repository != &source.repository {
                            return Err(error(ErrorCode::CapabilityDenied, "requested repository differs from the configured worktree source").into());
                        }
                    }
                    if b.0.worktree.is_none() || !Path::new(repository).is_absolute() {
                        execution::validate_git_workspace(repository, None)
                            .map_err(|_| error(ErrorCode::InvalidParams, "HTTPS repository required"))?;
                    }
                    if !matches!(commit.len(), 40 | 64) || !commit.bytes().all(|c| c.is_ascii_hexdigit()) {
                        return Err(error(ErrorCode::InvalidParams, "HTTPS repository and immutable Git commit required").into());
                    }
                    let mut options = json!({});
                    match b.0.environment {
                        Environment::E2b => {
                            let template = match &request.root.environment {
                                EnvironmentRef::Template(t) => t.clone(),
                                EnvironmentRef::Image(image) => b.0.store.get::<String>("image", image)?
                                    .ok_or_else(|| error(ErrorCode::Unsupported, "image must first be built as a registered E2B template"))?,
                            };
                            if template.is_empty() { return Err(error(ErrorCode::InvalidParams, "template required").into()); }
                            options["template_id"] = json!(template);
                        }
                        Environment::Docker => {
                            // The provider resolves the image from host configuration.
                            options["bootstrap"] = json!(true);
                        }
                        Environment::Worktree => {
                            let source = b.0.worktree.as_ref().expect("worktree source");
                            let start = if Path::new(repository).is_absolute() {
                                source.provider.snapshot_checkout(commit.clone()).await
                                    .map_err(internal)?
                            } else {
                                commit.clone()
                            };
                            options["commit"] = json!(start);
                        }
                    }
                    b.provision_root_inner(
                        &branch, &request.root.working_directory, options, b.0.llm.clone(), deadline,
                    ).await?;
                    if b.0.worktree.is_none() {
                    // An offline template contains the repository and dependencies.
                    // Missing objects fail offline; only an admitted online root may fetch.
                    let backend = b.0.manager.backend_for(&branch).map_err(internal)?;
                    let script = r#"import os,shutil,subprocess,sys
repo,commit,online=sys.argv[1:]
def git(*args): return subprocess.run(['git',*args],capture_output=True)
if git('cat-file','-e',commit+'^{commit}').returncode:
 if online!='true' or git('fetch','--no-tags',repo,commit).returncode: raise SystemExit(2)
if git('checkout','--detach','--force',commit).returncode: raise SystemExit(3)
if git('rev-parse','HEAD').stdout.decode().strip().lower()!=commit.lower(): raise SystemExit(4)
def fail(error): raise error
for parent, dirs, files in os.walk('.', onerror=fail):
 if '.git' in dirs:
  dirs.remove('.git')
  path=os.path.join(parent,'.git')
  if os.path.islink(path): os.unlink(path)
  else: shutil.rmtree(path)
 if '.git' in files: os.unlink(os.path.join(parent,'.git'))

"#;
                    let result = backend.exec().exec(OperationExecRequest { command: "python3".into(), args: vec!["-c".into(), script.into(), repository.clone(), commit.clone(), (b.0.policy == NetworkPolicy::AllowInternet).to_string()], cwd: Some(BackendPath(request.root.working_directory.clone())), timeout_ms: request.context.call.timeout_ms, ..Default::default() }).await.map_err(internal)?;
                    if result.exit_code != Some(0) || result.timed_out { return Err(error(ErrorCode::InvalidParams, "environment Git commit preparation failed").into()); }
                    }
                }
            }
            b.0.store.put("branch", &branch, &BranchRecord { released: false, output: String::new(), root: true })?;
            let snapshot = b.capture_prepared_root(&branch, b.save_snapshot(&branch)).await?;
            b.stop_branch(&branch).await?;
            if let Some(seed) = borrowed {
                b.0.store.put("root_handoff", &seed.digest, &snapshot.state_id)?;
            }
            Ok(MutationResult::PrepareRoot(snapshot))
        }).await? { MutationResult::PrepareRoot(v) => Ok(v), _ => Err(internal("invalid prepared root result")) }
    }
    pub(super) async fn remaining_resources(&self) -> BackendResult<Vec<ResourceIdentity>> {
        let mut remaining = Vec::new();
        let protect = |kind, ids: Vec<String>| {
            ids.into_iter().map(move |id| ResourceIdentity {
                kind: "quarantined".into(),
                id: format!("{kind}:{id}"),
            })
        };
        let (records, damaged) = self.0.store.scan::<BranchRecord>("branch")?;
        remaining.extend(protect("branch", damaged));
        for (id, branch) in records {
            if !branch.released {
                remaining.push(ResourceIdentity {
                    kind: "branch".into(),
                    id,
                });
            }
        }
        let (records, damaged) = self.0.store.scan::<StateRecord>("state")?;
        remaining.extend(protect("state", damaged));
        for (id, _) in records {
            remaining.push(ResourceIdentity {
                kind: "snapshot".into(),
                id,
            });
        }
        let (records, damaged) = self.0.store.scan::<runtime::CaptureIntent>("capture")?;
        remaining.extend(protect("capture", damaged));
        for (id, _) in records {
            remaining.push(ResourceIdentity {
                kind: "intent".into(),
                id,
            });
        }
        let (records, damaged) = self.0.store.scan::<runtime::ProvisionIntent>("provision")?;
        remaining.extend(protect("provision", damaged));
        for (id, _) in records {
            remaining.push(ResourceIdentity {
                kind: "intent".into(),
                id,
            });
        }
        let (records, damaged) = self.0.store.scan::<JobRecord>("job")?;
        remaining.extend(protect("job", damaged));
        for (job, record) in records {
            if !matches!(record.state, JobState::Completed(_) | JobState::Failed(_)) {
                remaining.push(ResourceIdentity {
                    kind: "job".into(),
                    id: job,
                });
            }
        }
        remaining.extend(
            self.0
                .store
                .unresolved()?
                .into_iter()
                .map(|id| ResourceIdentity {
                    kind: "operation".into(),
                    id,
                }),
        );
        Ok(remaining)
    }
    pub(super) async fn reclaim_resources(
        &self,
        budget: Duration,
        expired_only: bool,
        unverified_capacity: &[String],
    ) -> BackendResult<RunReclaimed> {
        let retained = || {
            unverified_capacity
                .iter()
                .cloned()
                .map(|id| ResourceIdentity {
                    kind: "quarantined".into(),
                    id,
                })
        };
        let _serial = self.0.reclaim_gate.lock().await;
        let lease = self
            .0
            .store
            .get::<LeaseRecord>("lease", "run")?
            .unwrap_or(LeaseRecord {
                expires_at: chrono::Utc::now().to_rfc3339(),
                reclaiming: true,
            });
        if expired_only && self.run_live()? {
            return Ok(RunReclaimed {
                status: ReclaimStatus::Unknown,
                remaining: self
                    .remaining_resources()
                    .await?
                    .into_iter()
                    .chain(retained())
                    .collect(),
                message: "run lease was renewed".into(),
            });
        }
        let deadline = tokio::time::Instant::now() + budget;
        let Some(_gate) = lock_reclamation(
            &self.0.store,
            &self.0.run_gate,
            &lease,
            expired_only,
            deadline,
        )
        .await?
        else {
            return Ok(RunReclaimed {
                status: ReclaimStatus::Unknown,
                remaining: self
                    .remaining_resources()
                    .await?
                    .into_iter()
                    .chain(retained())
                    .collect(),
                message: "in-flight mutations have not stopped or run lease changed".into(),
            });
        };
        let mut message = String::new();
        let mut cleanup_confirmed = false;
        loop {
            let cleanup = if expired_only && budget.is_zero() {
                Ok(self.cleanup_except(unverified_capacity).await)
            } else {
                tokio::time::timeout_at(deadline, self.cleanup_except(unverified_capacity)).await
            };
            match cleanup {
                Ok(Ok(())) => {
                    cleanup_confirmed = true;
                    message.clear();
                    break;
                }
                Ok(Err(e)) => {
                    message = e.to_string();
                    if self.0.environment == Environment::E2b
                        && matches!(
                            e,
                            BackendError::Rejected {
                                code: ErrorCode::Internal,
                                ..
                            }
                        )
                    {
                        // Retain the inventory or deletion failure for the next
                        // recovery pass instead of repeatedly calling a failing API.
                        break;
                    }
                }
                Err(_) => {
                    message = "reclamation deadline expired".into();
                    break;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep_until(
                deadline.min(tokio::time::Instant::now() + Duration::from_millis(100)),
            )
            .await;
        }
        let remaining = self.remaining_resources().await?;
        if cleanup_confirmed
            && unverified_capacity.is_empty()
            && remaining.iter().all(|r| r.kind == "operation")
        {
            let proof = async {
                if self
                    .0
                    .store
                    .list::<BranchRecord>("branch")?
                    .iter()
                    .all(|(_, branch)| branch.released)
                {
                    Ok(())
                } else {
                    Err(error(
                        ErrorCode::BranchBusy,
                        "provisioned branch absence is unconfirmed",
                    ))
                }
            };
            if let Err(e) = settle_reclaimed_operations(
                &self.0.store,
                (self.0.environment == Environment::E2b).then_some(self.0.manager.as_ref()),
                proof,
            )
            .await
            {
                message = e.to_string();
            }
        }
        let mut remaining = self.remaining_resources().await?;
        remaining.extend(retained());
        if self.0.environment == Environment::Worktree && !cleanup_confirmed && remaining.is_empty()
        {
            remaining.push(ResourceIdentity {
                kind: "worktree".into(),
                id: self.0.context.run_id.clone(),
            });
        }
        Ok(RunReclaimed {
            status: if remaining.is_empty() {
                ReclaimStatus::Complete
            } else {
                ReclaimStatus::Unknown
            },
            remaining,
            message,
        })
    }
    pub(super) async fn reclaim_run_impl(
        &self,
        r: ReclaimRunRequest,
    ) -> BackendResult<RunReclaimed> {
        self.check(&r.context.call, Some(Capability::ReclaimRun))?;
        let b = self.clone();
        let budget = Duration::from_millis(
            r.context
                .call
                .timeout_ms
                .unwrap_or(120_000)
                .saturating_sub(100),
        );
        match self
            .mutation(&r.context, "host.reclaim_run", &r, async move {
                b.reclaim_resources(budget, false, &[])
                    .await
                    .map(MutationResult::ReclaimRun)
                    .map_err(Into::into)
            })
            .await?
        {
            MutationResult::ReclaimRun(v) => Ok(v),
            _ => Err(internal("invalid reclaim result")),
        }
    }
    pub(super) async fn export_workspace_impl(
        &self,
        r: ExportWorkspaceRequest,
    ) -> BackendResult<WorkspaceExported> {
        let deadline = startup_deadline(&r.context.call);
        self.check(&r.context.call, Some(Capability::ExportWorkspace))?;
        if r.max_bytes == Some(0) {
            return Err(error(
                ErrorCode::InvalidParams,
                "positive export limit required",
            ));
        }
        let b = self.clone();
        let request = r.clone();
        match self
            .mutation(&r.context, "host.export_workspace", &r, async move {
                let (branch, temporary) = match &request.source {
                    WorkspaceRef::Branch(branch) => {
                        b.branch(branch)?;
                        (branch.clone(), false)
                    }
                    WorkspaceRef::Snapshot(state) => {
                        let branch = id();
                        b.load(state, &branch, true, deadline).await?;
                        (branch, true)
                    }
                };
                let _guard = b.lock(&branch)?;
                let result = b.export_tar(&branch, &request).await;
                if temporary {
                    b.stop_branch(&branch).await?;
                }
                result
                    .map(MutationResult::ExportWorkspace)
                    .map_err(Into::into)
            })
            .await?
        {
            MutationResult::ExportWorkspace(v) => Ok(v),
            _ => Err(internal("invalid export result")),
        }
    }
    async fn export_tar(
        &self,
        branch: &str,
        request: &ExportWorkspaceRequest,
    ) -> BackendResult<WorkspaceExported> {
        let backend = self.0.manager.backend_for(branch).map_err(internal)?;
        let archive = if let Some(source) = &self.0.worktree {
            let instance = self
                .0
                .manager
                .recorded_instance(branch)
                .await
                .map_err(internal)?
                .ok_or_else(|| internal("worktree archive instance is missing"))?;
            let directory = source
                .provider
                .temporary_directory(&instance.instance_id)
                .map_err(internal)?;
            Some(LocalArchive::new(
                directory.join(format!("workspace-{}.tar", id())),
            )?)
        } else {
            None
        };
        let script = concat!(
            include_str!("../../../tasks/common/workspace_paths.py"),
            "\n",
            include_str!("workspace_tar.py"),
        );
        let result = backend
            .exec()
            .exec(OperationExecRequest {
                command: "python3".into(),
                args: [
                    "-I".into(),
                    "-B".into(),
                    "-c".into(),
                    script.into(),
                    request
                        .max_bytes
                        .map(|limit| limit.to_string())
                        .unwrap_or_default(),
                    request.include_vcs_metadata.to_string(),
                ]
                .into_iter()
                .chain(
                    archive
                        .as_ref()
                        .map(|archive| archive.path.to_string_lossy().into_owned()),
                )
                .collect(),
                cwd: Some(backend.paths().workspace_root().clone()),
                timeout_ms: request.context.call.timeout_ms,
                ..Default::default()
            })
            .await
            .map_err(internal)?;
        if result.exit_code == Some(42) {
            return Err(error(
                ErrorCode::ExportTooLarge,
                "complete workspace archive exceeds limit",
            ));
        }
        if result.exit_code != Some(0) || result.timed_out {
            return Err(internal("workspace archive failed"));
        }
        let manifest: serde_json::Value =
            serde_json::from_slice(&result.stdout).map_err(internal)?;
        let path = manifest["path"]
            .as_str()
            .ok_or_else(|| internal("missing archive path"))?;
        let result = async {
            let mut reader: platform_contracts_operation::ExportedFileReader =
                if let Some(archive) = &archive {
                    Box::new(tokio::fs::File::from_std(
                        archive.file.try_clone().map_err(internal)?,
                    ))
                } else {
                    let handle = backend
                        .export()
                        .export_file(ExportFileRequest {
                            path: BackendPath(path.into()),
                            preferred_name: None,
                        })
                        .await
                        .map_err(internal)?;
                    handle.open_read().await.map_err(internal)?
                };
            let mut destination =
                Destination::new(Path::new(&request.run_directory), Path::new(&request.path))?;
            let mut size = 0;
            let mut hash = Sha256::new();
            let mut buffer = [0u8; 65536];
            loop {
                let count = reader.read(&mut buffer).await.map_err(internal)?;
                if count == 0 {
                    break;
                }
                size += count as u64;
                if request.max_bytes.is_some_and(|limit| size > limit) {
                    return Err(error(
                        ErrorCode::ExportTooLarge,
                        "complete workspace archive exceeds limit",
                    ));
                }
                use std::io::Write;
                destination
                    .file
                    .write_all(&buffer[..count])
                    .map_err(internal)?;
                hash.update(&buffer[..count]);
            }
            if manifest["size"].as_u64() != Some(size) {
                return Err(internal("incomplete workspace transfer"));
            }
            destination.publish()?;
            Ok(WorkspaceExported {
                size_bytes: size,
                file_count: manifest["files"]
                    .as_u64()
                    .ok_or_else(|| internal("missing file count"))?,
                sha256: format!("{:x}", hash.finalize()),
            })
        }
        .await;
        if archive.is_none() {
            let _ = backend
                .exec()
                .exec(OperationExecRequest {
                    command: "rm".into(),
                    args: vec!["-f".into(), "--".into(), path.into()],
                    timeout_ms: Some(10000),
                    ..Default::default()
                })
                .await;
        }
        result
    }
}

struct LocalArchive {
    path: std::path::PathBuf,
    file: std::fs::File,
}

impl LocalArchive {
    fn new(path: std::path::PathBuf) -> BackendResult<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(internal)?;
        Ok(Self { path, file })
    }
}

impl Drop for LocalArchive {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Descriptor-relative publication pins every directory and refuses symlink
/// traversal, including destination changes between validation and publication.
struct Destination {
    directory: std::fs::File,
    temporary: std::ffi::CString,
    name: std::ffi::CString,
    file: std::fs::File,
}
impl Destination {
    fn new(root: &Path, relative: &Path) -> BackendResult<Self> {
        use std::{
            ffi::CString,
            os::{
                fd::{AsRawFd, FromRawFd},
                unix::ffi::OsStrExt,
            },
        };
        let parts: Vec<_> = relative.components().collect();
        if parts.is_empty()
            || parts
                .iter()
                .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            return Err(error(
                ErrorCode::InvalidParams,
                "export path must be relative without traversal",
            ));
        }
        if !root.is_absolute() {
            return Err(error(
                ErrorCode::InvalidParams,
                "absolute export root required",
            ));
        }
        let root_parts: Vec<_> = root
            .components()
            .filter(|c| !matches!(c, std::path::Component::RootDir))
            .collect();
        if root_parts
            .iter()
            .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            return Err(error(
                ErrorCode::InvalidParams,
                "normalized export root required",
            ));
        }
        let root = CString::new("/").unwrap();
        let fd = unsafe {
            libc::open(
                root.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(error(
                ErrorCode::InvalidParams,
                "export root is not a real directory",
            ));
        }
        let mut directory = unsafe { std::fs::File::from_raw_fd(fd) };
        for (index, part) in root_parts
            .iter()
            .chain(parts[..parts.len() - 1].iter())
            .enumerate()
        {
            let name = CString::new(part.as_os_str().as_bytes()).map_err(internal)?;
            if index >= root_parts.len() {
                unsafe {
                    libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), 0o700);
                }
            }
            let fd = unsafe {
                libc::openat(
                    directory.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                return Err(error(
                    ErrorCode::InvalidParams,
                    "export path traverses a symlink or invalid directory",
                ));
            }
            directory = unsafe { std::fs::File::from_raw_fd(fd) };
        }
        let temporary = CString::new(format!(".workspace-{}", id())).unwrap();
        let name = CString::new(parts.last().unwrap().as_os_str().as_bytes()).map_err(internal)?;
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                temporary.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                0o600,
            )
        };
        if fd < 0 {
            return Err(internal(std::io::Error::last_os_error()));
        }
        Ok(Self {
            directory,
            temporary,
            name,
            file: unsafe { std::fs::File::from_raw_fd(fd) },
        })
    }
    fn publish(&mut self) -> BackendResult<()> {
        use std::os::fd::AsRawFd;
        self.file.sync_all().map_err(internal)?;
        if unsafe {
            libc::linkat(
                self.directory.as_raw_fd(),
                self.temporary.as_ptr(),
                self.directory.as_raw_fd(),
                self.name.as_ptr(),
                0,
            )
        } != 0
        {
            return Err(error(
                ErrorCode::InvalidParams,
                "export destination already exists or cannot be published",
            ));
        }
        self.directory.sync_all().map_err(internal)
    }
}
impl Drop for Destination {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        unsafe {
            libc::unlinkat(self.directory.as_raw_fd(), self.temporary.as_ptr(), 0);
        }
    }
}

// Renewals hold a read guard through their durable write. Check only after all
// admitted mutations have stopped, and mark reclamation under the same gate.
async fn lock_reclamation<'a>(
    store: &store::Store,
    gate: &'a RwLock<()>,
    expected: &LeaseRecord,
    expired_only: bool,
    deadline: tokio::time::Instant,
) -> BackendResult<Option<tokio::sync::RwLockWriteGuard<'a, ()>>> {
    let Ok(guard) = tokio::time::timeout_at(deadline, gate.write()).await else {
        return Ok(None);
    };
    if let Some(current) = store.get::<LeaseRecord>("lease", "run")? {
        if current.reclaiming != expected.reclaiming
            || current.expires_at != expected.expires_at
            || (expired_only
                && !current.reclaiming
                && chrono::DateTime::parse_from_rfc3339(&current.expires_at)
                    .is_ok_and(|expiry| expiry > chrono::Utc::now()))
        {
            return Ok(None);
        }
    }
    store.put(
        "lease",
        "run",
        &LeaseRecord {
            expires_at: expected.expires_at.clone(),
            reclaiming: true,
        },
    )?;
    Ok(Some(guard))
}

// Resource reclamation does not establish whether the original mutation succeeded.
// Keep its idempotent result and resolution intact; persist only cleanup proof.
async fn settle_reclaimed_operations(
    store: &store::Store,
    e2b_manager: Option<&InstanceManager>,
    proof: impl Future<Output = BackendResult<()>>,
) -> BackendResult<()> {
    let operations: Vec<_> = store
        .unresolved()?
        .into_iter()
        .filter(|identity| {
            identity.split_once(':').is_some_and(|(method, _)| {
                store::accepts_reclamation_receipt(method, e2b_manager.is_some())
            })
        })
        .collect();
    if !operations.is_empty() {
        proof.await?;
        for identity in operations {
            if let (Some(manager), Some(key)) =
                (e2b_manager, identity.strip_prefix("host.release:"))
            {
                let Some(branch) = store.release_branch(key)? else {
                    continue;
                };
                if !store
                    .get::<BranchRecord>("branch", &branch)?
                    .is_some_and(|b| b.released)
                {
                    continue;
                }
                let target = manager.cleanup_target(&branch).await.map_err(internal)?;
                if target.reservation_generation().is_some()
                    || target.instance().is_some_and(|i| {
                        i.state != platform_contracts_sandbox::ProviderLifecycleState::Deleted
                    })
                {
                    continue;
                }
            }
            store.put("reclaimed_operation", &identity, &true)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn renewal_while_reclamation_waits_cancels_stale_cleanup() {
        let store = store::Store::open(Path::new(":memory:")).unwrap();
        let gate = RwLock::new(());
        let expired = LeaseRecord {
            expires_at: (chrono::Utc::now() - chrono::Duration::seconds(1)).to_rfc3339(),
            reclaiming: false,
        };
        store.put("lease", "run", &expired).unwrap();
        let held = gate.read().await;
        let mut reclaim = Box::pin(lock_reclamation(
            &store,
            &gate,
            &expired,
            true,
            tokio::time::Instant::now() + Duration::from_secs(1),
        ));
        std::future::poll_fn(|cx| {
            assert!(reclaim.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let renewed = LeaseRecord {
            expires_at: (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
            reclaiming: false,
        };
        store.put("lease", "run", &renewed).unwrap();
        drop(held);
        assert!(
            reclaim.await.unwrap().is_none(),
            "stale reclamation must not enter cleanup"
        );
        assert!(
            !store
                .get::<LeaseRecord>("lease", "run")
                .unwrap()
                .unwrap()
                .reclaiming
        );
    }
    #[tokio::test]
    async fn prepare_root_settles_confirmed_provider_rejection() {
        use platform_contracts_sandbox::ProviderKind;
        use platform_sandbox::{
            e2b::E2bProvider, quota::InstanceManagerConfig, SqliteProviderInstanceLedger,
        };
        use tokio::{
            io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_base = format!("http://{}", listener.local_addr().unwrap());
        let response = tokio::spawn(async move {
            for (path, timeout, status, body) in [
                (
                    "POST /sandboxes ",
                    Some(900),
                    "201 Created",
                    r#"{"sandboxID":"fixture","templateID":"template"}"#,
                ),
                (
                    "POST /sandboxes/fixture/timeout ",
                    Some(3601),
                    "400 Bad Request",
                    r#"{"message":"Timeout cannot be greater than 1 hours"}"#,
                ),
                ("DELETE /sandboxes/fixture ", None, "204 No Content", ""),
            ] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut request = BufReader::new(stream);
                let mut line = String::new();
                request.read_line(&mut line).await.unwrap();
                assert!(line.starts_with(path), "{line}");
                let mut content_length = 0;
                loop {
                    line.clear();
                    assert_ne!(request.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            content_length = value.trim().parse().unwrap();
                        }
                    }
                }
                let mut request_body = vec![0; content_length];
                request.read_exact(&mut request_body).await.unwrap();
                if let Some(timeout) = timeout {
                    let request_body: serde_json::Value =
                        serde_json::from_slice(&request_body).unwrap();
                    assert_eq!(request_body["timeout"], timeout);
                }
                request.get_mut().write_all(format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()).as_bytes()).await.unwrap();
            }
        });
        let provider = Arc::new(E2bProvider::new());
        let ledger = Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap());
        let manager = Arc::new(InstanceManager::new(
            provider.clone(),
            provider,
            ledger,
            ProviderKind("e2b".into()),
            InstanceManagerConfig::new(1),
        ));
        let call = CallContext {
            plugin_id: "test".into(),
            run_id: "run".into(),
            timeout_ms: Some(5000),
        };
        let backend = OwnBackend::open(
            Path::new(":memory:"),
            crate::runtime::tests::provider_fixture_runtime(true),
            manager,
            json!({"api_base": api_base, "api_key":"local-test", "timeout_secs":3601}),
            "owner".into(),
            call.clone(),
            [Capability::PrepareRoot, Capability::ReclaimRun].into(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )
        .unwrap();
        let context = |key: &str| MutationContext {
            call: call.clone(),
            idempotency_key: key.into(),
        };
        backend
            .0
            .store
            .put(
                "lease",
                "run",
                &LeaseRecord {
                    expires_at: (chrono::Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
                    reclaiming: false,
                },
            )
            .unwrap();
        let request = PrepareRootRequest {
            context: context("root"),
            root: RootDescription {
                environment: EnvironmentRef::Template("template".into()),
                workspace: WorkspaceSource::Git {
                    repository: "https://example.com/repository".into(),
                    commit: "a".repeat(40),
                },
                working_directory: "/testbed".into(),
                network_policy: NetworkPolicy::Offline,
            },
        };
        let rejected = backend.prepare_root(request.clone()).await;
        assert!(
            matches!(&rejected, Err(BackendError::Rejected { message, .. })
            if message.contains("3601 seconds") && message.contains("Timeout cannot be greater")),
            "{rejected:?}"
        );
        tokio::time::timeout(Duration::from_secs(3), response)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(backend.prepare_root(request).await, rejected);
        let reclaimed = backend
            .reclaim_run(ReclaimRunRequest {
                context: context("reclaim"),
            })
            .await
            .unwrap();
        assert_eq!(reclaimed.status, ReclaimStatus::Complete);
        assert!(reclaimed.remaining.is_empty());
    }

    #[tokio::test]
    async fn reclaimed_fork_requires_platform_proof_and_preserves_unknown_result() {
        let path = std::env::temp_dir().join(format!("own-reclamation-{}.sqlite", id()));
        let op = OperationIdentity {
            run_id: "run".into(),
            method: "host.fork".into(),
            idempotency_key: "author".into(),
        };
        let original = Err(unknown(&op));
        {
            let store = store::Store::open(&path).unwrap();
            store
                .begin(&op.method, &op.idempotency_key, json!({}))
                .unwrap();
            store.finish(&op, &original).unwrap();
            store
                .begin("host.snapshot", "unresolved", json!({}))
                .unwrap();
        }
        let store = store::Store::open(&path).unwrap();
        assert!(settle_reclaimed_operations(&store, None, async {
            Err(internal("platform query failed"))
        })
        .await
        .is_err());
        assert!(store
            .unresolved()
            .unwrap()
            .contains(&"host.fork:author".into()));
        settle_reclaimed_operations(&store, None, async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(
            store.unresolved().unwrap(),
            vec!["host.snapshot:unresolved"]
        );
        assert!(matches!(
            store.resolution(&op).unwrap(),
            OperationResolution::Unknown
        ));
        assert_eq!(
            store
                .begin(&op.method, &op.idempotency_key, json!({}))
                .unwrap(),
            Some(original)
        );
        drop(store);
        let reopened = store::Store::open(&path).unwrap();
        assert_eq!(
            reopened.unresolved().unwrap(),
            vec!["host.snapshot:unresolved"]
        );
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }
}
