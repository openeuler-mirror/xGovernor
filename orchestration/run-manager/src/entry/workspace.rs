use crate::{
    config::{Configuration, E2bDescriptor, PACKAGE_ROOT, PACKAGE_TEMPLATE},
    store::atomic_json,
    Result,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use orchestration_backend_own::WorkspaceUpload;
use orchestration_contract::{execution::*, run::*};
use orchestration_workspace_pack::{
    BackendTarget, GitMetadataOutsideAllowedRoot, Manifest, PreparedPack, RootIdentity,
};
use platform_deployment::credential::{
    read_private_file, resolve_credential_ref, CredentialPurpose,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{DirBuilder, File},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const PREVIEW_DOMAIN: &[u8] = b"xgovernor/workspace-preview/v1";
const CREDENTIAL_DOMAIN: &[u8] = b"xgovernor/workspace-e2b-credential/v1";

#[derive(Deserialize, Serialize)]
struct Preview {
    allowed: PathBuf,
    root: RootIdentity,
    target: BackendTarget,
    archive: String,
    manifest: String,
    auto_apply: bool,
}

struct ResolvedTarget {
    api_base: String,
    domain: String,
    envd_scheme: String,
    credential: String,
    target: BackendTarget,
}

pub(super) struct Upload {
    pub(super) root: RootDescription,
    pub(super) provider_options: Value,
    pub(super) expected: WorkspaceUpload,
}

pub(super) enum Admission {
    Preview(Value, WorkspaceApproval),
    Confirmed(WorkspaceApproval, bool),
}

fn mismatch() -> RunError {
    RunError::new(
        RunErrorCode::WorkspaceApprovalMismatch,
        "workspace contents or upload target changed; review and confirm the new manifest",
    )
}

fn invalid_root() -> RunError {
    RunError::new(
        RunErrorCode::InvalidRequest,
        "repository is not an allowed workspace or could not be packaged safely",
    )
}

/// Validate local upload inputs without creating a manifest or exposing credentials.
pub fn upload_errors(config: &Configuration, e2b: &E2bDescriptor) -> Vec<String> {
    [
        endpoint(e2b).err(),
        signing_key(config).err(),
        resolve_credential_ref(&e2b.credential_ref, CredentialPurpose::E2b)
            .map_err(Into::into)
            .err(),
    ]
    .into_iter()
    .flatten()
    .map(|error| error.to_string())
    .collect()
}

fn signing_key(config: &Configuration) -> Result<Vec<u8>> {
    let unavailable = || {
        RunError::new(
            RunErrorCode::InvalidRequest,
            "workspace_approval_key_ref requires a private signing key owned by this user (0600 or 0400)",
        )
    };
    let path = config
        .workspace_approval_key_ref
        .as_deref()
        .and_then(|reference| reference.strip_prefix("file:"))
        .map(Path::new)
        .filter(|path| path.is_absolute())
        .ok_or_else(unavailable)?;
    let bytes = read_private_file(path, 4096).map_err(|_| unavailable())?;
    if bytes.len() < 32 {
        return Err(unavailable().into());
    }
    Ok(bytes)
}

fn mac(key: &[u8], domain: &[u8], value: &[u8]) -> String {
    // HMAC-SHA256, using the digest already shared by the packaging code.
    let mut block = [0; 64];
    if key.len() > block.len() {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    inner.update(domain);
    inner.update([0]);
    inner.update(value);
    let mut outer = Sha256::new();
    outer.update(block.map(|byte| byte ^ 0x5c));
    outer.update(inner.finalize());
    format!("{:x}", outer.finalize())
}

fn token_matches(token: &str, expected: &str) -> bool {
    token.len() == expected.len()
        && token
            .bytes()
            .zip(expected.bytes())
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
}

fn endpoint(e2b: &E2bDescriptor) -> Result<(&str, &str, String)> {
    let api_base = e2b.api_url.trim().trim_end_matches('/');
    let domain = e2b.domain.trim().trim_end_matches('.');
    let scheme = e2b.envd_scheme.trim().to_ascii_lowercase();
    let authority = api_base
        .split_once("://")
        .filter(|(scheme, value)| matches!(*scheme, "https" | "http") && !value.is_empty());
    if authority.is_none()
        || api_base.contains(['@', '?', '#'])
        || domain.is_empty()
        || !domain
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        || !matches!(scheme.as_str(), "https" | "http")
    {
        return Err(RunError::new(
            RunErrorCode::InvalidRequest,
            "invalid configured E2B upload endpoint",
        )
        .into());
    }
    Ok((api_base, domain, scheme))
}

impl ResolvedTarget {
    fn resolve(e2b: &E2bDescriptor, policy: NetworkPolicy, key: &[u8]) -> Result<Self> {
        let (api_base, domain, envd_scheme) = endpoint(e2b)?;
        let credential = resolve_credential_ref(&e2b.credential_ref, CredentialPurpose::E2b)?;
        let version = mac(key, CREDENTIAL_DOMAIN, credential.as_bytes());
        let target = BackendTarget {
            provider: "e2b".into(),
            configuration_fingerprint: orchestration_workspace_pack::digest(&serde_json::to_vec(
                &(
                    api_base,
                    domain,
                    &envd_scheme,
                    PACKAGE_TEMPLATE,
                    PACKAGE_ROOT,
                    policy,
                    version,
                ),
            )?),
        };
        Ok(Self {
            api_base: api_base.into(),
            domain: domain.into(),
            envd_scheme,
            credential: credential.as_str()?.to_owned(),
            target,
        })
    }
}

fn descriptor(config: &Configuration, kind: BackendKind) -> Result<&E2bDescriptor> {
    config
        .backends
        .iter()
        .find(|backend| backend.kind == kind && kind == BackendKind::E2b && backend.driver == "own")
        .and_then(|backend| backend.e2b.as_ref())
        .ok_or_else(|| {
            RunError::new(
                RunErrorCode::WorkspaceUnsupported,
                "selected backend does not support workspace upload",
            )
            .into()
        })
}

fn allowed_roots(path: &Path) -> Result<(PathBuf, Vec<PathBuf>)> {
    // HTTP deployments require this setting at admission. A direct local
    // invocation can select its own checkout when no restriction is configured.
    let Some(configured) = std::env::var_os("XG_GO_WORKSPACE_ROOTS") else {
        return Ok((path.into(), vec![]));
    };
    let roots: Vec<_> = std::env::split_paths(&configured)
        .filter(|root| root.is_absolute())
        .collect();
    let workspace_root = roots
        .iter()
        .filter(|root| path.starts_with(root))
        .max_by_key(|root| root.components().count())
        .cloned()
        .ok_or_else(invalid_root)?;
    Ok((workspace_root, roots))
}

fn package_error(
    error: &(dyn std::error::Error + 'static),
    fallback: impl FnOnce() -> RunError,
) -> RunError {
    if let Some(outside) = error.downcast_ref::<GitMetadataOutsideAllowedRoot>() {
        return RunError::new(RunErrorCode::InvalidRequest, outside.to_string());
    }
    if let Some(limit) =
        error.downcast_ref::<orchestration_workspace_pack::limits::WorkspaceLimitExceeded>()
    {
        return RunError::new(RunErrorCode::InvalidRequest, limit.to_string());
    }
    fallback()
}

fn proof_directory(config: &Configuration) -> Result<PathBuf> {
    let directory = config.runs_dir.join(".workspace-approvals");
    match DirBuilder::new().mode(0o700).create(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let metadata = directory.symlink_metadata()?;
    if !metadata.is_dir()
        || metadata.mode() & 0o7777 != 0o700
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return Err("workspace approval directory must be private (0700)".into());
    }
    Ok(directory)
}

fn sign(key: &[u8], preview: &Preview, request: &StartRequest) -> Result<String> {
    let bytes = serde_json::to_vec(&(
        preview,
        &request.start_key,
        &request.code_source,
        &request.source_session,
    ))?;
    Ok(mac(key, PREVIEW_DOMAIN, &bytes))
}

fn load_preview(
    config: &Configuration,
    request: &StartRequest,
    key: &[u8],
    token: &str,
    allowed: &Path,
    target: &BackendTarget,
) -> Result<Preview> {
    if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(mismatch().into());
    }
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(proof_directory(config)?.join(token))
        .map_err(|_| mismatch())?;
    if !file.metadata()?.is_file() {
        return Err(mismatch().into());
    }
    let preview: Preview = serde_json::from_reader(file.take(64 * 1024)).map_err(|_| mismatch())?;
    if !token_matches(token, &sign(key, &preview, request)?)
        || preview.allowed != allowed
        || &preview.target != target
    {
        return Err(mismatch().into());
    }
    Ok(preview)
}

fn pack_existing(
    allowed: &Path,
    path: &Path,
    preview: &Preview,
    git_roots: &[PathBuf],
    limits: orchestration_workspace_pack::limits::WorkspaceLimits,
) -> Result<PreparedPack> {
    let pack = orchestration_workspace_pack::prepare_with_limits(
        allowed,
        path,
        Some(&preview.root),
        preview.target.clone(),
        git_roots,
        limits,
    )
    .map_err(|error| package_error(error.as_ref(), mismatch))?;
    if pack.manifest().archive_sha256 != preview.archive
        || pack.binding_sha256()? != preview.manifest
    {
        return Err(mismatch().into());
    }
    Ok(pack)
}

pub(super) fn admit(
    config: &Configuration,
    request: &StartRequest,
    path: &Path,
    kind: BackendKind,
    manifest: Option<&str>,
    local_entry: bool,
) -> Result<Admission> {
    let (allowed, git_roots) = allowed_roots(path)?;
    let key = signing_key(config)?;
    let target = ResolvedTarget::resolve(
        descriptor(config, kind)?,
        request.config.network_policy,
        &key,
    )?
    .target;
    let auto_apply = || local_entry && crate::application::check_checkout_root(path).is_ok();
    if let Some(token) = manifest {
        let preview = load_preview(config, request, &key, token, &allowed, &target)?;
        let approval = WorkspaceApproval {
            digest: preview.archive.clone(),
            manifest_ref: token.into(),
            backend: kind,
        };
        pack_existing(
            &allowed,
            path,
            &preview,
            &git_roots,
            config.limits.workspace,
        )?;
        if preview.auto_apply != auto_apply() {
            return Err(mismatch().into());
        }
        return Ok(Admission::Confirmed(approval, preview.auto_apply));
    }

    let package = orchestration_workspace_pack::prepare_with_limits(
        &allowed,
        path,
        None,
        target.clone(),
        &git_roots,
        config.limits.workspace,
    )
    .map_err(|error| package_error(error.as_ref(), invalid_root))?;
    let preview = Preview {
        allowed,
        root: package.root_identity().clone(),
        target,
        archive: package.manifest().archive_sha256.clone(),
        manifest: package.binding_sha256()?,
        auto_apply: auto_apply(),
    };
    let approval = WorkspaceApproval {
        digest: preview.archive.clone(),
        manifest_ref: sign(&key, &preview, request)?,
        backend: kind,
    };
    atomic_json(
        &proof_directory(config)?.join(&approval.manifest_ref),
        &preview,
    )?;
    let mut response = json!({
        "backend": kind,
        "patch": if preview.auto_apply {
            format!("On success, apply the selected patch to {} without committing.", path.display())
        } else {
            "Save the selected patch for manual application.".into()
        },
        "message": "The selected provider will receive all included files. Path exclusions do not scan file contents for secrets.",
        "manifest": package.manifest(),
    });
    if !package.manifest().uninitialized_submodules.is_empty() {
        response["submodule_hint"] = json!(super::SUBMODULE_HINT);
    }
    Ok(Admission::Preview(response, approval))
}

pub(super) fn worker_upload(
    config: &Configuration,
    request: &StartRequest,
) -> Result<Option<Upload>> {
    let CodeSource::LocalRepository { path } = &request.code_source else {
        return Ok(None);
    };
    let Some(approval) = &request.approval.workspace else {
        return Err(mismatch().into());
    };
    if request.config.backend != BackendSelection::Explicit(approval.backend) {
        return Err(mismatch().into());
    }
    let (allowed, git_roots) = allowed_roots(path).map_err(|_| mismatch())?;
    let key = signing_key(config)?;
    let descriptor = descriptor(config, approval.backend)?;
    let policy = request.config.network_policy;
    let target = ResolvedTarget::resolve(descriptor, policy, &key)?;
    let preview = load_preview(
        config,
        request,
        &key,
        &approval.manifest_ref,
        &allowed,
        &target.target,
    )?;
    if approval.digest != preview.archive {
        return Err(mismatch().into());
    }
    let pack = pack_existing(
        &allowed,
        path,
        &preview,
        &git_roots,
        config.limits.workspace,
    )?;
    let manifest: &Manifest = pack.manifest();
    let expected = WorkspaceUpload {
        api_base: target.api_base.clone(),
        domain: target.domain.clone(),
        envd_scheme: target.envd_scheme.clone(),
        template: PACKAGE_TEMPLATE.into(),
        working_directory: PACKAGE_ROOT.into(),
        policy,
        target: target.target,
        archive_sha256: preview.archive,
        manifest_sha256: preview.manifest.clone(),
    };
    let provider_options = json!({
        "api_base": target.api_base,
        "domain": target.domain,
        "envd_scheme": target.envd_scheme,
        "api_key": target.credential,
        "timeout_secs": descriptor.timeout_secs,
    });
    Ok(Some(Upload {
        root: RootDescription {
            environment: EnvironmentRef::Template(PACKAGE_TEMPLATE.into()),
            workspace: WorkspaceSource::Package {
                content_base64: STANDARD.encode(pack.archive()),
                manifest: serde_json::to_value(manifest)?,
                confirmation: preview.manifest,
            },
            working_directory: PACKAGE_ROOT.into(),
            network_policy: policy,
        },
        provider_options,
        expected,
    }))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::{
        ffi::CString,
        fs,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::{
                ffi::OsStrExt,
                fs::{symlink, PermissionsExt},
            },
        },
        process::Command,
    };

    fn write_key(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        repo: PathBuf,
        config: Configuration,
        request: StartRequest,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let repo = dir.path().join("repo");
            fs::create_dir(&repo).unwrap();
            assert!(Command::new("git")
                .args(["init", "-q"])
                .arg(&repo)
                .status()
                .unwrap()
                .success());
            fs::write(repo.join("source"), "fixture").unwrap();
            let key = dir.path().join("approval.key");
            write_key(&key, &[7; 32]);
            let credential = dir.path().join("e2b.key");
            write_key(&credential, b"credential-before");
            let config = serde_json::from_value(json!({
                "runs_dir":dir.path(), "algorithms_dir":dir.path(),
                "workspace_approval_key_ref":format!("file:{}", key.display()),
                "backends":[{"kind":"e2b","driver":"own","e2b":{
                    "api_url":"https://control.invalid", "domain":"data.invalid", "envd_scheme":"https",
                    "credential_ref":format!("file:{}", credential.display()), "timeout_secs":60
                }}]
            })).unwrap();
            let mut request: StartRequest =
                serde_json::from_str(include_str!("../../../tests/replay/scenario.json")).unwrap();
            request.code_source = CodeSource::LocalRepository { path: repo.clone() };
            request.config.backend = BackendSelection::Explicit(BackendKind::E2b);
            request.approval.workspace = None;
            Self {
                _dir: dir,
                repo,
                config,
                request,
            }
        }

        fn admit(&self, local: bool) -> Result<Admission> {
            admit(
                &self.config,
                &self.request,
                &self.repo,
                BackendKind::E2b,
                self.request
                    .approval
                    .workspace
                    .as_ref()
                    .map(|value| value.manifest_ref.as_str()),
                local,
            )
        }

        fn preview(&self) -> WorkspaceApproval {
            let Admission::Preview(_, approval) = self.admit(true).unwrap() else {
                panic!("expected preview");
            };
            approval
        }

        fn assert_mismatch(result: Result<impl Sized>) {
            let error = result.err().expect("approval must be rejected");
            assert_eq!(
                error.downcast_ref::<RunError>().map(|error| error.code),
                Some(RunErrorCode::WorkspaceApprovalMismatch)
            );
        }
    }

    struct Opens(File);

    impl Opens {
        fn watch(path: &Path) -> Self {
            let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
            assert!(fd >= 0);
            let file = unsafe { File::from_raw_fd(fd) };
            let path = CString::new(path.as_os_str().as_bytes()).unwrap();
            assert!(
                unsafe { libc::inotify_add_watch(file.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) }
                    >= 0
            );
            Self(file)
        }

        fn count(&mut self) -> usize {
            let mut buffer = [0; 4096];
            match self.0.read(&mut buffer) {
                // File watches have no appended names. The kernel may merge
                // identical unread notifications, so only zero is exact.
                Ok(size) => size / std::mem::size_of::<libc::inotify_event>(),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => 0,
                Err(error) => panic!("{error}"),
            }
        }
    }

    fn manager(f: &Fixture) -> crate::RunManager {
        crate::RunManager::open(
            &f.config.runs_dir,
            vec![crate::config::BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: BackendCapabilities {
                    capabilities: f
                        .request
                        .config
                        .requirements
                        .capabilities
                        .iter()
                        .copied()
                        .chain([Capability::PrepareWorkspacePackage])
                        .collect(),
                    network_policies: [f.request.config.network_policy].into(),
                    isolation: Isolation::Sandbox,
                    joint_snapshots: false,
                    independent_branches: false,
                    can_reset_history: false,
                },
            }],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn approval_binds_signing_key_credential_and_actual_upload_options() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut f = Fixture::new();
        f.request.approval.workspace = Some(f.preview());
        f.config.backends[0].e2b.as_mut().unwrap().api_url =
            format!("http://{}", listener.local_addr().unwrap());

        let manager = manager(&f);
        let id = manager.start_run(f.request.clone()).unwrap().run_id;
        super::super::run_worker(&manager, &f.config, &id)
            .await
            .unwrap();
        let rejected = manager.result_run(ResultRequest { run_id: id }).unwrap();
        assert_eq!(rejected.run.status, RunStatus::Failed);
        assert_eq!(rejected.run.cleanup, CleanupStatus::Complete);
        assert_eq!(
            rejected.failure.unwrap().code,
            "workspace_approval_mismatch"
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }

    fn confirmed_upload(local: bool) -> Result<(Fixture, String)> {
        let mut f = Fixture::new();
        assert!(Command::new("git")
            .current_dir(&f.repo)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid"
            ])
            .args(["commit", "--allow-empty", "-qm", "base"])
            .status()?
            .success());
        let Admission::Preview(_, proof) = f.admit(local)? else {
            panic!("expected preview");
        };
        f.request.approval.workspace = Some(proof);
        Fixture::assert_mismatch(f.admit(!local));
        let Admission::Confirmed(approval, auto_apply) = f.admit(local)? else {
            panic!("expected confirmation");
        };
        f.request.approval.workspace = Some(approval);
        let id = manager(&f)
            .start_repository(f.request.clone(), &[], auto_apply)?
            .run_id;
        Ok((f, id))
    }

    #[test]
    fn only_local_uploads_apply_once_on_completion() -> Result<()> {
        use PatchApplication::{Applied, NotAttempted};
        for local in [true, false] {
            let (f, id) = confirmed_upload(local)?;
            let worker = manager(&f).with_run_configuration(&f.config, &id)?;
            worker.claim(&id)?;
            let path = f.repo.join("created");
            fs::write(
                worker.run_directory(&id)?.join("selected.patch"),
                "--- /dev/null\n+++ b/created\n@@ -0,0 +1 @@\n+applied\n",
            )?;
            let finish = || {
                let result = serde_json::from_value(json!({
                    "summary":"done", "answer":"", "stop_reason":"completed", "limitations":[],
                    "artifacts":[{"artifact_id":"selected.patch","kind":"patch","media_type":"text/x-diff"}]
                }))?;
                worker.finish(
                    &id,
                    RunStatus::Completed,
                    CleanupStatus::Complete,
                    Some(result),
                )
            };
            finish()?;
            assert_eq!(path.exists(), local);
            if local {
                fs::remove_file(&path)?;
            }
            finish()?;
            let run = manager(&f).result_run(ResultRequest { run_id: id })?.run;
            let expected = if local {
                Applied {
                    repository: f.repo.display().to_string(),
                }
            } else {
                NotAttempted
            };
            assert_eq!(run.patch_application, Some(expected));
            assert!(!path.exists());
        }
        Ok(())
    }

    #[test]
    fn git_delivery_releases_the_sqlite_writer_and_serializes_cancellation() -> Result<()> {
        let (f, id) = confirmed_upload(true)?;
        let worker = manager(&f);
        worker.claim(&id)?;
        fs::write(
            worker.run_directory(&id)?.join("selected.patch"),
            "--- /dev/null\n+++ b/created\n@@ -0,0 +1 @@\n+applied\n",
        )?;
        // Block the first Git command on a repository-local config include.
        let gate = f.repo.join(".git/gate");
        assert!(Command::new("mkfifo").arg(&gate).status()?.success());
        assert!(Command::new("git")
            .current_dir(&f.repo)
            .args(["config", "include.path", "gate"])
            .status()?
            .success());
        let result = serde_json::from_value(json!({
            "summary":"done", "answer":"", "stop_reason":"completed", "limitations":[],
            "artifacts":[{"artifact_id":"selected.patch","kind":"patch","media_type":"text/x-diff"}]
        }))?;
        let run = id.clone();
        let finish = std::thread::spawn(move || {
            worker.finish(
                &run,
                RunStatus::Completed,
                CleanupStatus::Complete,
                Some(result),
            )
        });
        let writer = loop {
            match fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&gate)
            {
                Ok(file) => break file,
                Err(e) if e.raw_os_error() == Some(libc::ENXIO) && !finish.is_finished() => {
                    std::thread::sleep(std::time::Duration::from_millis(10))
                }
                Err(e) => return Err(e.into()),
            }
        };
        fs::remove_file(gate)?;
        let db = rusqlite::Connection::open(f.config.runs_dir.join("runs.sqlite"))?;
        db.busy_timeout(std::time::Duration::ZERO)?;
        let write = db.execute_batch("BEGIN IMMEDIATE; COMMIT");
        let client = manager(&f);
        let cancel = std::thread::spawn(move || {
            client.cancel_run(CancelRequest {
                run_id: id,
                reason: "stop".into(),
            })
        });
        drop(writer);
        finish.join().unwrap()?;
        write?;
        assert_eq!(cancel.join().unwrap()?.status, RunStatus::Completed);
        assert!(f.repo.join("created").exists());
        Ok(())
    }

    #[test]
    fn interruption_leaves_application_unknown_only_for_eligible_uploads() -> Result<()> {
        for local in [true, false] {
            let (f, id) = confirmed_upload(local)?;
            let worker = manager(&f);
            worker.worker_exited(&id)?;
            let run = worker.result_run(ResultRequest { run_id: id })?.run;
            assert_eq!(run.status, RunStatus::Interrupted);
            assert_eq!(
                run.patch_application,
                (!local).then_some(PatchApplication::NotAttempted)
            );
        }
        Ok(())
    }

    #[test]
    fn replaced_repository_is_rejected_before_the_replacement_is_read() {
        let mut f = Fixture::new();
        let outside = f._dir.path().join("outside");
        fs::create_dir(&outside).unwrap();
        let marker = outside.join("source");
        fs::write(&marker, "outside fixture").unwrap();
        let mut outside_opens = Opens::watch(&marker);
        let original = f._dir.path().join("original");
        fs::rename(&f.repo, &original).unwrap();
        symlink(&outside, &f.repo).unwrap();
        assert!(f.admit(true).is_err());
        assert_eq!(outside_opens.count(), 0);

        fs::remove_file(&f.repo).unwrap();
        fs::rename(&original, &f.repo).unwrap();
        f.request.approval.workspace = Some(f.preview());
        assert!(matches!(f.admit(true).unwrap(), Admission::Confirmed(..)));
        fs::rename(&f.repo, &original).unwrap();
        fs::rename(&outside, &f.repo).unwrap();
        assert!(Command::new("git")
            .args(["init", "-q"])
            .arg(&f.repo)
            .status()
            .unwrap()
            .success());
        Fixture::assert_mismatch(f.admit(true));
        Fixture::assert_mismatch(worker_upload(&f.config, &f.request));
        assert_eq!(outside_opens.count(), 0);
    }
}
