use std::path::{Component, Path};

use orchestration_backend_own::{borrowed_root_ready, BorrowedRoot};
use orchestration_contract::{execution::NetworkPolicy, run::*};
use platform_execution::SnapshotManifest;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::admitted_service;
use crate::{
    config::{configured_backend, BackendDescriptor, Configuration, E2bDescriptor},
    service::Service,
    Result, RunManager,
};

/// Connection facts from the source host's provider ledger. This reference is
/// resolved on the host and never supplied by an algorithm or entry request.
pub struct E2bSnapshotOrigin {
    pub api_url: String,
    pub domain: String,
    pub envd_scheme: String,
    pub credential_env: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Deployment {
    api_url: String,
    domain: String,
    envd_scheme: String,
    credential_sha256: String,
}

impl Deployment {
    fn new(api_url: &str, domain: &str, scheme: &str, credential: &str) -> Result<Self> {
        let api_url = api_url.trim().trim_end_matches('/');
        let domain = domain.trim().trim_end_matches('.');
        let scheme = scheme.trim().to_ascii_lowercase();
        if api_url.is_empty()
            || domain.is_empty()
            || !matches!(scheme.as_str(), "http" | "https")
            || credential.is_empty()
        {
            return Err(invalid("checkpoint provider deployment is incomplete"));
        }
        Ok(Self {
            api_url: api_url.into(),
            domain: domain.into(),
            envd_scheme: scheme,
            credential_sha256: format!("{:x}", Sha256::digest(credential)),
        })
    }

    fn configured(settings: &E2bDescriptor) -> Result<Self> {
        let credential = if let Some(env) = settings.credential_ref.strip_prefix("env:") {
            std::env::var(env).map_err(|_| invalid("E2B credential is unavailable"))?
        } else if let Some(file) = settings.credential_ref.strip_prefix("file:") {
            if !Path::new(file).is_absolute() {
                return Err(invalid("E2B credential path must be absolute"));
            }
            std::fs::read_to_string(file)
                .map_err(|_| invalid("E2B credential is unavailable"))?
                .trim()
                .to_owned()
        } else {
            return Err(invalid("E2B credential reference is invalid"));
        };
        Self::new(
            &settings.api_url,
            &settings.domain,
            &settings.envd_scheme,
            &credential,
        )
    }
}

/// In-process input from a host that has already authorized and pinned its
/// checkpoint. The StartRequest wire has no equivalent of this input.
pub struct HostedSnapshot {
    pub checkpoint_id: String,
    pub source: SourceSession,
    pub source_instance_id: String,
    pub source_allows_internet: bool,
    pub origin: E2bSnapshotOrigin,
    pub manifest: SnapshotManifest,
}

#[derive(Clone, Serialize, Deserialize)]
struct Binding {
    version: u32,
    checkpoint_id: String,
    source: SourceSession,
    source_instance_id: String,
    source_allows_internet: bool,
    start_key: String,
    policy: NetworkPolicy,
    deployment: Deployment,
    manifest: SnapshotManifest,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct HostedRoot {
    digest: String,
    binding: Binding,
}

impl HostedRoot {
    fn from_checkpoint(request: &StartRequest, snapshot: HostedSnapshot) -> Result<Self> {
        let origin = snapshot.origin;
        let credential = std::env::var(&origin.credential_env)
            .map_err(|_| invalid("checkpoint E2B credential is unavailable"))?;
        let binding = Binding {
            version: 1,
            checkpoint_id: snapshot.checkpoint_id,
            source: snapshot.source,
            source_instance_id: snapshot.source_instance_id,
            source_allows_internet: snapshot.source_allows_internet,
            start_key: request.start_key.clone(),
            policy: request.config.network_policy,
            deployment: Deployment::new(
                &origin.api_url,
                &origin.domain,
                &origin.envd_scheme,
                &credential,
            )?,
            manifest: snapshot.manifest,
        };
        Ok(Self {
            digest: digest(&binding)?,
            binding,
        })
    }

    pub(crate) fn digest(&self) -> &str {
        &self.digest
    }

    pub(crate) fn borrow_seed(
        &self,
        request: &StartRequest,
        descriptor: &BackendDescriptor,
    ) -> Result<BorrowedRoot> {
        let binding = &self.binding;
        if binding.version != 1 || self.digest != digest(binding)? {
            return Err(invalid("checkpoint handoff digest or version is invalid"));
        }
        let root = Path::new(&binding.manifest.workspace.root);
        if binding.source.session_id.is_empty()
            || binding.checkpoint_id.is_empty()
            || binding.source_instance_id.is_empty()
            || binding.manifest.snapshot_id.0.is_empty()
            || !root.is_absolute()
            || root.components().any(|part| part == Component::ParentDir)
            || request.source_session.as_ref() != Some(&binding.source)
            || request.start_key != binding.start_key
            || request.config.network_policy != binding.policy
            || !matches!(&request.code_source, CodeSource::Snapshot { state_id } if state_id == &binding.checkpoint_id)
        {
            return Err(invalid(
                "checkpoint does not match the admitted source and request",
            ));
        }
        let e2b = descriptor
            .e2b
            .as_ref()
            .filter(|_| descriptor.kind == BackendKind::E2b && descriptor.driver == "own")
            .ok_or_else(|| invalid("hosted checkpoints require the own E2B backend"))?;
        if binding.manifest.backend_id.0 != "e2b"
            || binding.deployment != Deployment::configured(e2b)?
        {
            return Err(invalid(
                "checkpoint E2B deployment differs from run admission",
            ));
        }
        if !binding.source_allows_internet && binding.policy == NetworkPolicy::AllowInternet {
            return Err(invalid(
                "run network policy would widen checkpoint source access",
            ));
        }
        Ok(BorrowedRoot {
            state_id: binding.checkpoint_id.clone(),
            digest: self.digest.clone(),
            manifest: binding.manifest.clone(),
        })
    }
}

fn invalid(message: &'static str) -> Box<dyn std::error::Error + Send + Sync> {
    RunError::new(RunErrorCode::InvalidRequest, message).into()
}

fn digest(binding: &Binding) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(binding)?)
    ))
}

/// A rejected attempt did not reach the admission commit. An uncertain one
/// may already own a run, so its source checkpoint must remain pinned.
#[derive(Debug)]
pub enum HostedStartError {
    Rejected(Box<dyn std::error::Error + Send + Sync>),
    Uncertain(Box<dyn std::error::Error + Send + Sync>),
}

impl HostedStartError {
    pub(crate) fn cause(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        match self {
            Self::Rejected(error) | Self::Uncertain(error) => error.as_ref(),
        }
    }
}

impl std::fmt::Display for HostedStartError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.cause(), formatter)
    }
}

impl std::error::Error for HostedStartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for HostedStartError {
    fn from(error: Box<dyn std::error::Error + Send + Sync>) -> Self {
        Self::Rejected(error)
    }
}

/// Accept a run and its private checkpoint binding in the same transaction.
/// An error starting the worker can follow durable acceptance. The caller
/// retains the pin and can retry using the same start key.
pub async fn start_hosted(
    service: &Service,
    config: &Configuration,
    mut request: StartRequest,
    snapshot: HostedSnapshot,
) -> std::result::Result<StartResponse, HostedStartError> {
    if !service.executable.is_absolute() || !service.configuration.is_absolute() {
        return Err(invalid("hosted runs require absolute worker and configuration paths").into());
    }
    if request
        .source_session
        .as_ref()
        .is_some_and(|source| source != &snapshot.source)
    {
        return Err(invalid("request source differs from the verified session").into());
    }
    request.source_session = Some(snapshot.source.clone());
    let descriptor = configured_backend(config, &request.config.backend)?;
    let root = HostedRoot::from_checkpoint(&request, snapshot)?;
    root.borrow_seed(&request, descriptor)?;
    let service = admitted_service(service, config, &request).await?;
    let response = service.manager.accept(request, Some(root))?;
    service
        .spawn_accepted(response)
        .map_err(HostedStartError::Uncertain)
}

/// Reconcile admission committed before the source host saved its receipt.
pub fn resume_hosted(
    service: &Service,
    runtime_id: &str,
    checkpoint_id: &str,
    start_key: &str,
) -> Result<Option<StartResponse>> {
    let Some(receipt) = service.manager.find_start(start_key)? else {
        return Ok(None);
    };
    service
        .manager
        .verify_hosted_root(&receipt.run_id, runtime_id, checkpoint_id, start_key)?;
    service.spawn_accepted(receipt).map(Some)
}

#[derive(Debug, PartialEq, Eq)]
pub enum HostedRootStatus {
    /// Restore may still be in progress or its outcome may be unknown.
    Retain,
    /// The worker published its own root, or reached a confirmed clean terminal state.
    Release,
}

impl RunManager {
    /// Export only the registered selected patch for session feedback. The
    /// workspace archive remains a run artifact.
    pub fn hosted_selected_patch(&self, response: &ResultResponse) -> Result<Option<Vec<u8>>> {
        use std::{fs, io::Read, os::unix::fs::OpenOptionsExt};

        const LIMIT: u64 = 256 * 1024;
        let has_patch = response.result.as_ref().is_some_and(|result| {
            result.artifacts.iter().any(|artifact| {
                artifact.artifact_id == "selected.patch"
                    && artifact.kind == "patch"
                    && artifact.media_type == "text/x-diff"
            })
        });
        if !has_patch {
            return Ok(None);
        }
        let run_id = &response.run.run_id;
        if uuid::Uuid::parse_str(run_id).is_err() {
            return Err("invalid run identity for patch export".into());
        }
        let directory = self.run_directory(run_id)?;
        if !fs::symlink_metadata(&directory)?.file_type().is_dir() {
            return Err("run directory is not an ordinary directory".into());
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(directory.join("selected.patch"))?;
        let metadata = file.metadata()?;
        if !metadata.file_type().is_file() || metadata.len() > LIMIT {
            return Err(
                "selected patch is not a regular file within the feedback size limit".into(),
            );
        }
        let mut bytes = Vec::new();
        file.take(LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > LIMIT {
            return Err("selected patch exceeded the feedback size limit".into());
        }
        Ok(Some(bytes))
    }

    fn verify_hosted_root(
        &self,
        run_id: &str,
        source_session: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<HostedRoot> {
        let root = self
            .hosted_root(run_id)?
            .ok_or_else(|| invalid("run has no hosted checkpoint"))?;
        if root.binding.source.session_id != source_session
            || root.binding.checkpoint_id != checkpoint_id
            || root.binding.start_key != start_key
        {
            return Err(invalid("run checkpoint differs from the source pin"));
        }
        Ok(root)
    }

    /// A host may release its pin only for the same admitted handoff.
    pub fn hosted_root_status(
        &self,
        run_id: &str,
        source_session: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<HostedRootStatus> {
        let root = self.verify_hosted_root(run_id, source_session, checkpoint_id, start_key)?;
        let directory = self.run_directory(run_id)?;
        if borrowed_root_ready(&directory.join("backend.sqlite"), root.digest())? {
            return Ok(HostedRootStatus::Release);
        }
        let result = self.result_run(ResultRequest {
            run_id: run_id.into(),
        })?;
        let clean = result.run.cleanup == CleanupStatus::Complete
            && matches!(
                result.run.status,
                RunStatus::Completed
                    | RunStatus::Cancelled
                    | RunStatus::Failed
                    | RunStatus::Interrupted
            );
        Ok(if clean {
            HostedRootStatus::Release
        } else {
            HostedRootStatus::Retain
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackendRegistration;
    use orchestration_contract::execution::{BackendCapabilities, Isolation};
    use platform_contracts_agent::{
        RuntimeStateSnapshot, RuntimeWorkspace, RuntimeWorkspaceAccess,
    };
    use platform_contracts_sandbox::{BackendId, ProviderSnapshotId};
    use serde_json::json;

    #[test]
    fn trusted_checkpoint_is_bound_to_admission_and_hidden_from_projection() {
        const KEY_ENV: &str = "XG_TEST_HOSTED_E2B_CREDENTIAL";
        std::env::set_var(KEY_ENV, "synthetic-hosted-checkpoint-test");
        let directory = tempfile::tempdir().unwrap();
        let source = SourceSession {
            session_id: "source".into(),
            turn_id: None,
        };
        let mut request: StartRequest = serde_json::from_value(json!({
            "start_key":"start", "goal":"goal", "content":"",
            "code_source":{"kind":"snapshot","state_id":"checkpoint"},
            "source_session":source,
            "config":{"budget":{"max_tokens":1,"max_time_ms":90000},"network_policy":"offline",
                "backend":{"selection":"explicit","backend":"e2b"},
                "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
                "algorithm":{"namespace":"probe","version":"1","schema":"v1","parameters":{}}},
            "approval":{"budget":{"max_tokens":1,"max_time_ms":90000}}
        })).unwrap();
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":directory.path(), "algorithms_dir":directory.path(), "models":{},
            "backends":[{"kind":"e2b","driver":"own","e2b":{
                "api_url":"https://api.custom.example", "domain":"custom.example",
                "envd_scheme":"https", "credential_ref":format!("env:{KEY_ENV}"), "timeout_secs":600
            }}],
        }))
        .unwrap();
        let registration = BackendRegistration {
            kind: BackendKind::E2b,
            capabilities: BackendCapabilities {
                capabilities: Default::default(),
                network_policies: [NetworkPolicy::Offline].into(),
                isolation: Isolation::None,
                joint_snapshots: false,
                independent_branches: false,
                can_reset_history: false,
            },
        };
        let manager = RunManager::open(directory.path(), vec![registration]).unwrap();
        let manifest = SnapshotManifest::new(
            BackendId("e2b".into()),
            ProviderSnapshotId("private-provider-id".into()),
            RuntimeWorkspace {
                workspace_id: "source".into(),
                root: "/home/user/workspace".into(),
                access: RuntimeWorkspaceAccess::ReadWrite,
                revision: None,
                metadata: serde_json::Value::Null,
            },
            RuntimeStateSnapshot::try_new("pi", 1, &"private-source-history").unwrap(),
        )
        .unwrap();
        let snapshot = |instance: &str| HostedSnapshot {
            checkpoint_id: "checkpoint".into(),
            source: source.clone(),
            source_instance_id: instance.into(),
            source_allows_internet: false,
            origin: E2bSnapshotOrigin {
                api_url: "https://api.custom.example/".into(),
                domain: "custom.example.".into(),
                envd_scheme: "https".into(),
                credential_env: KEY_ENV.into(),
            },
            manifest: manifest.clone(),
        };
        let root = HostedRoot::from_checkpoint(&request, snapshot("generation")).unwrap();
        let seed = root.borrow_seed(&request, &config.backends[0]).unwrap();
        assert_eq!(seed.manifest.workspace.root, "/home/user/workspace");
        let mut foreign = config.backends[0].clone();
        foreign.e2b.as_mut().unwrap().api_url = "https://api.other.example".into();
        assert!(root.borrow_seed(&request, &foreign).is_err());
        request.config.network_policy = NetworkPolicy::AllowInternet;
        let widened = HostedRoot::from_checkpoint(&request, snapshot("generation")).unwrap();
        assert!(widened.borrow_seed(&request, &config.backends[0]).is_err());
        request.config.network_policy = NetworkPolicy::Offline;

        let receipt = manager.accept(request.clone(), Some(root.clone())).unwrap();
        assert_eq!(
            manager.accept(request.clone(), Some(root.clone())).unwrap(),
            receipt
        );
        let changed = HostedRoot::from_checkpoint(&request, snapshot("other-generation")).unwrap();
        assert!(matches!(
            manager.accept(request.clone(), Some(changed)),
            Err(HostedStartError::Rejected(_))
        ));
        assert!(manager.start_run(request.clone()).is_err());
        let projection = std::fs::read_to_string(
            manager
                .run_directory(&receipt.run_id)
                .unwrap()
                .join("config.json"),
        )
        .unwrap();
        assert!(!projection.contains("private-provider-id"));
        assert!(!projection.contains("private-source-history"));
        assert_eq!(
            manager
                .hosted_root_status(&receipt.run_id, "source", "checkpoint", "start")
                .unwrap(),
            HostedRootStatus::Retain,
        );
        assert!(manager
            .hosted_root_status(&receipt.run_id, "other", "checkpoint", "start")
            .is_err());
        let path = manager.run_directory(&receipt.run_id).unwrap();
        std::fs::remove_dir_all(&path).unwrap();
        std::fs::write(&path, "projection is unavailable").unwrap();
        assert!(matches!(
            manager.accept(request, Some(root)),
            Err(HostedStartError::Uncertain(_))
        ));
        std::env::remove_var(KEY_ENV);
    }
}
