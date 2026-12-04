use super::WorkspaceConsent;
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
    Preview(Value),
    Confirmed(WorkspaceApproval),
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
    consent: WorkspaceConsent<'_>,
) -> Result<Admission> {
    let (allowed, git_roots) = allowed_roots(path)?;
    let key = signing_key(config)?;
    let target = ResolvedTarget::resolve(
        descriptor(config, kind)?,
        request.config.network_policy,
        &key,
    )?
    .target;
    let prior = request.approval.workspace.as_ref();
    let explicit = match consent {
        WorkspaceConsent::Binding(token) => Some(token),
        _ => None,
    };
    if let Some(token) = explicit.or_else(|| prior.map(|approval| approval.manifest_ref.as_str())) {
        let preview = load_preview(config, request, &key, token, &allowed, &target)?;
        let approval = WorkspaceApproval {
            digest: preview.archive.clone(),
            manifest_ref: token.into(),
            backend: kind,
        };
        if prior.is_some_and(|prior| prior != &approval) {
            return Err(mismatch().into());
        }
        pack_existing(
            &allowed,
            path,
            &preview,
            &git_roots,
            config.limits.workspace,
        )?;
        return Ok(Admission::Confirmed(approval));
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
    let response = json!({
        "status": "workspace_confirmation_required",
        "message": "The selected provider will receive all included files. Path exclusions do not scan file contents for secrets.",
        "manifest": package.manifest(),
        "workspace_approval": approval,
    });
    if let WorkspaceConsent::Prompt(prompt) = consent {
        drop(package);
        prompt(&super::confirmation_view(
            &response,
            config,
            &request.config.backend,
        ))?;
        return admit(
            config,
            request,
            path,
            kind,
            WorkspaceConsent::Binding(&approval.manifest_ref),
        );
    }
    Ok(Admission::Preview(response))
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
        key: PathBuf,
        credential: PathBuf,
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
                "runs_dir":dir.path(), "algorithms_dir":dir.path(), "models":{},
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
                key,
                credential,
                config,
                request,
            }
        }

        fn admit(&self) -> Result<Admission> {
            admit(
                &self.config,
                &self.request,
                &self.repo,
                BackendKind::E2b,
                WorkspaceConsent::Preview,
            )
        }

        fn preview(&self) -> WorkspaceApproval {
            let Admission::Preview(value) = self.admit().unwrap() else {
                panic!("expected preview");
            };
            serde_json::from_value(value["workspace_approval"].clone()).unwrap()
        }

        fn assert_mismatch(result: Result<impl Sized>) {
            let err = result.err().expect("approval must be rejected");
            assert_eq!(
                err.downcast_ref::<RunError>().map(|error| error.code),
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

    #[tokio::test]
    async fn approval_binds_signing_key_credential_and_actual_upload_options() {
        use orchestration_backend_own::OwnBackend;
        use platform_agent_xiaoo::{XiaooRuntime, SUPPORTED_BUILD_COMMIT, SUPPORTED_VERSION};
        use platform_contracts_agent::{LlmApi, ModelCredential, ResolvedModel};
        use platform_sandbox::{
            e2b::E2bProvider,
            quota::{InstanceManager, InstanceManagerConfig},
            SqliteProviderInstanceLedger,
        };
        use std::{net::TcpListener, sync::Arc, time::Duration};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let wrong = TcpListener::bind("127.0.0.1:0").unwrap();
        wrong.set_nonblocking(true).unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let wrong_address = format!("http://{}", wrong.local_addr().unwrap());
        let mut f = Fixture::new();
        f.config.backends[0].e2b.as_mut().unwrap().api_url = address;
        let mut source = Opens::watch(&f.repo.join("source"));
        fs::set_permissions(&f.key, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(f.admit().is_err());
        assert_eq!(source.count(), 0);
        write_key(&f.key, &[7; 32]);
        let approval = f.preview();
        f.request.approval.workspace = Some(approval);
        fs::write(f.repo.join("source"), "changed").unwrap();
        Fixture::assert_mismatch(f.admit());
        fs::write(f.repo.join("source"), "fixture").unwrap();
        assert!(matches!(f.admit().unwrap(), Admission::Confirmed(_)));
        assert!(source.count() > 0);

        // Confirmed by the caller, then the worker owns the exact credential.
        let upload = worker_upload(&f.config, &f.request).unwrap().unwrap();
        assert!(source.count() > 0);
        let original = f._dir.path().join("verified-repo");
        fs::rename(&f.repo, &original).unwrap();
        write_key(&f.credential, b"credential-after");
        assert_eq!(upload.provider_options["api_key"], "credential-before");
        Fixture::assert_mismatch(worker_upload(&f.config, &f.request));
        assert_eq!(source.count(), 0);

        let manager = crate::RunManager::open(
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
        .unwrap();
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

        let context = CallContext {
            plugin_id: "fixture".into(),
            run_id: "run".into(),
            timeout_ms: Some(1000),
        };
        let executable = f._dir.path().join("fixture-xiaoo");
        fs::write(
            &executable,
            r#"#!/usr/bin/python3
import json
import os
import sys

def send(**message):
    print(json.dumps(dict(jsonrpc="2.0", **message)), flush=True)

for line in sys.stdin:
    request = json.loads(line)
    params = request["params"]
    if request["method"] == "initialize":
        coding = params["clientCapabilities"].get("terminal")
        result = {
            "protocolVersion": 1,
            "agentInfo": {"name": "xiaoo", "version": "@VERSION@"},
            "_meta": {"org.openeuler.xiaoo/build": {"commit": "@BUILD@"}},
            "agentCapabilities": {"loadSession": True, "_meta": {"org.openeuler.xiaoo/acp": {
                "version": 1, "mode": "controlled-coding" if coding else "controlled-text",
                "turnToolPolicy": True,
                "state": {"format": "xiaoo-acp-conversation", "version": 1, "readVersions": [1]},
            }}},
        }
    elif request["method"] == "session/new":
        result = {"sessionId": "fixture"}
    else:
        assert request["method"] == "session/prompt" and params["sessionId"] == "fixture"
        assert os.environ["XGOVERNOR_ACP_MODEL_KEY"] == "fixture-model-key"
        send(method="session/update", params={"sessionId": "fixture", "update": {
            "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "OK"},
        }})
        result = {"stopReason": "end_turn"}
    send(id=request["id"], result=result)
"#
            .replace("@VERSION@", SUPPORTED_VERSION)
            .replace("@BUILD@", SUPPORTED_BUILD_COMMIT),
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let model = ResolvedModel {
            profile: "fixture".into(),
            revision: 1,
            provider: "openai".into(),
            model: "fixture".into(),
            api: LlmApi::OpenaiCompletions,
            api_base: "https://models.invalid/v1".into(),
            capabilities: None,
            credential: ModelCredential::new(b"fixture-model-key".to_vec()),
        };
        let backend = |options: Value| {
            let provider = Arc::new(E2bProvider::new());
            let manager = Arc::new(InstanceManager::new(
                provider.clone(),
                provider,
                Arc::new(SqliteProviderInstanceLedger::open_in_memory().unwrap()),
                platform_contracts_sandbox::ProviderKind("e2b".into()),
                InstanceManagerConfig::new(1),
            ));
            let own = OwnBackend::open(
                Path::new(":memory:"),
                Arc::new(XiaooRuntime::with_caller_deadline(&executable)),
                manager,
                options,
                "fixture".into(),
                context.clone(),
                [
                    Capability::PrepareRoot,
                    Capability::PrepareWorkspacePackage,
                    Capability::RenewRunLease,
                ]
                .into(),
                f.request.config.network_policy,
                Some(model.clone()),
                Default::default(),
            )
            .unwrap();
            own.accept_workspace_upload(upload.expected.clone())
                .unwrap();
            own
        };
        let mutation = |key: &str| MutationContext {
            call: context.clone(),
            idempotency_key: key.into(),
        };
        let root = PrepareRootRequest {
            root: upload.root,
            context: mutation("root"),
        };
        let lease = RenewRunLeaseRequest {
            context: mutation("lease"),
            ttl_ms: 10_000,
        };

        let mut wrong_options = upload.provider_options.clone();
        wrong_options["api_base"] = json!(wrong_address);
        let wrong_backend = backend(wrong_options);
        wrong_backend.renew_run_lease(lease.clone()).await.unwrap();
        assert!(matches!(
            wrong_backend.prepare_root(root.clone()).await,
            Err(BackendError::Rejected {
                code: ErrorCode::InvalidParams,
                ..
            })
        ));
        assert_eq!(
            wrong.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        let right_backend = backend(upload.provider_options);
        right_backend.renew_run_lease(lease).await.unwrap();
        let mut wrong_digest = root.clone();
        let WorkspaceSource::Package { content_base64, .. } = &mut wrong_digest.root.workspace
        else {
            unreachable!()
        };
        *content_base64 = STANDARD.encode(b"different bytes");
        assert!(matches!(
            right_backend.prepare_root(wrong_digest).await,
            Err(BackendError::Rejected {
                code: ErrorCode::InvalidParams,
                ..
            })
        ));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        // Receive an actual control-plane request. Reject creation locally
        // after observing its header, before any sandbox exists.
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        let receive = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert!(line.starts_with("POST /sandboxes "));
            let mut key = None;
            let mut length = 0;
            loop {
                line.clear();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("x-api-key") {
                    key = Some(value.trim().to_owned());
                }
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["templateID"], PACKAGE_TEMPLATE);
            stream
                .get_mut()
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            key
        };
        let (response, key) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(right_backend.prepare_root(root), receive)
        })
        .await
        .unwrap();
        assert!(response.is_err());
        assert_eq!(key.as_deref(), Some("credential-before"));
        assert_eq!(
            wrong.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        fs::rename(original, &f.repo).unwrap();
        write_key(&f.credential, b"credential-before");
        write_key(&f.key, &[8; 32]);
        Fixture::assert_mismatch(f.admit());
        assert_eq!(source.count(), 0);
        write_key(&f.key, &[7; 32]);
        f.config.backends[0].e2b.as_mut().unwrap().domain = "other-data.invalid".into();
        Fixture::assert_mismatch(worker_upload(&f.config, &f.request));
        assert_eq!(source.count(), 0);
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
        assert!(f.admit().is_err());
        assert_eq!(outside_opens.count(), 0);

        fs::remove_file(&f.repo).unwrap();
        fs::rename(&original, &f.repo).unwrap();
        f.request.approval.workspace = Some(f.preview());
        assert!(matches!(f.admit().unwrap(), Admission::Confirmed(_)));
        fs::rename(&f.repo, &original).unwrap();
        fs::rename(&outside, &f.repo).unwrap();
        assert!(Command::new("git")
            .args(["init", "-q"])
            .arg(&f.repo)
            .status()
            .unwrap()
            .success());
        Fixture::assert_mismatch(f.admit());
        Fixture::assert_mismatch(worker_upload(&f.config, &f.request));
        assert_eq!(outside_opens.count(), 0);
    }
}
