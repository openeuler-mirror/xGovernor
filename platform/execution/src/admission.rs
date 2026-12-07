use platform_contracts_agent::{
    AdmissionPurpose, AdmissionRequest, AgentDriver, AgentNetworkPolicy, CheckpointCapability,
    DeploymentBinding, DriverExecutionContext, ExecutableIdentity, ExecutableProbe,
    ExecutionFailure, ExecutionFailureKind as FailureKind, LlmApi, ModelProbeKey, ModelProbeResult,
    ModelProbeTarget, PreparedAgentStart, ProbeRejection, ProbeTransient, ProtocolCode,
    RestoreMode, RuntimeCapabilities, RuntimeCapability, RuntimeError, StartCredential,
};
use platform_contracts_operation::OperationBackend;
use platform_contracts_sandbox::{
    BackendId, ProviderCapabilities, ProviderCapability, ProviderSnapshotId,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering as VersionOrdering,
    collections::{BTreeSet, HashMap},
    fs::Metadata,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, LazyLock, Mutex, Weak,
    },
    time::{Duration, Instant},
};

pub use platform_contracts_agent::{TurnDeadlineView, TurnPolicy};

pub const EXECUTABLE_PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionRequirement {
    Exact(String),
    AtLeast(String),
}

impl VersionRequirement {
    pub fn satisfied_by(&self, version: &str) -> bool {
        match self {
            Self::Exact(expected) => version == expected,
            Self::AtLeast(minimum) => {
                compare_versions(version, minimum).is_some_and(|order| !order.is_lt())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutableRequirement {
    pub version: VersionRequirement,
    pub build_commit: Option<String>,
}

/// Compare release versions by numeric precedence. Build metadata has no effect.
pub fn compare_versions(left: &str, right: &str) -> Option<VersionOrdering> {
    fn parse(version: &str) -> Option<[u64; 3]> {
        let version = version.strip_prefix('v').unwrap_or(version);
        let (core, build) = version.split_once('+').unwrap_or((version, "0"));
        if build.split('.').any(|part| {
            part.is_empty()
                || !part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        }) {
            return None;
        }
        let mut parts = core.split('.');
        let mut numbers = [0; 3];
        for number in &mut numbers {
            let part = parts.next()?;
            if (part.len() > 1 && part.starts_with('0'))
                || !part.bytes().all(|byte| byte.is_ascii_digit())
            {
                return None;
            }
            *number = part.parse().ok()?;
        }
        parts.next().is_none().then_some(numbers)
    }
    Some(parse(left)?.cmp(&parse(right)?))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedExecutable {
    pub path: PathBuf,
    pub identity: ExecutableIdentity,
    fingerprint: ExecutableFingerprint,
}

/// Check an adapter's configured installation without allocating an environment.
pub async fn admit_executable<'a>(
    probe: &dyn ExecutableProbe,
    expected: impl Into<Option<&'a ExecutableRequirement>>,
    deadline: Instant,
) -> Result<AdmittedExecutable, ExecutionFailure> {
    check_executable(probe, expected.into(), deadline).await
}

async fn check_executable(
    probe: &dyn ExecutableProbe,
    expected: Option<&ExecutableRequirement>,
    deadline: Instant,
) -> Result<AdmittedExecutable, ExecutionFailure> {
    let now = Instant::now();
    let deadline = deadline.min(now + EXECUTABLE_PROBE_TIMEOUT);
    let timed_out = || {
        failure(
            FailureKind::DeadlineExceeded,
            "deadline_exceeded",
            "Agent executable version probe timed out",
        )
    };
    if now >= deadline {
        return Err(timed_out());
    }
    let result = tokio::time::timeout_at(deadline.into(), async {
        let configured = probe.executable_path();
        let (path, metadata) = resolve_executable(configured).await?;
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let identity = probe
            .probe_executable(deadline)
            .await
            .map_err(probe_failure)?;
        if let Some(expected) = expected.filter(|expected| !expected.version.satisfied_by(&identity.version)) {
            let message = match &expected.version {
                VersionRequirement::Exact(_) => "Agent executable version mismatch".into(),
                VersionRequirement::AtLeast(minimum) => format!("Agent executable version must be {minimum} or later"),
            };
            return Err(failure(FailureKind::BindingConflict, "executable_version_mismatch", message));
        }
        if expected.is_some_and(|expected| identity.build_commit != expected.build_commit) {
            return Err(failure(
                FailureKind::BindingConflict,
                "executable_build_mismatch",
                "Agent executable build commit mismatch. Check the required release or preview build.",
            ));
        }
        let (current, current_metadata) = resolve_executable(configured).await?;
        if path != current || fingerprint(&metadata) != fingerprint(&current_metadata) {
            return Err(failure(
                FailureKind::BindingConflict,
                "executable_changed",
                "Agent executable changed during the version probe",
            ));
        }
        Ok(AdmittedExecutable { path, identity, fingerprint: fingerprint(&metadata) })
    })
    .await;
    if Instant::now() >= deadline {
        return Err(timed_out());
    }
    result.map_err(|_| timed_out())?
}

async fn resolve_executable(configured: &Path) -> Result<(PathBuf, Metadata), ExecutionFailure> {
    if !configured.is_absolute() {
        return Err(failure(
            FailureKind::InvalidRequest,
            "invalid_executable_path",
            "Agent executable path must be absolute",
        ));
    }

    let path = tokio::fs::canonicalize(configured)
        .await
        .map_err(executable_io_error)?;
    let metadata = tokio::fs::metadata(&path)
        .await
        .map_err(executable_io_error)?;
    if !metadata.is_file() {
        return Err(failure(
            FailureKind::InvalidRequest,
            "invalid_executable_path",
            "Agent executable path must resolve to a regular file",
        ));
    }
    Ok((path, metadata))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExecutableFingerprint {
    len: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    file_identity: (u64, u64, i64, i64),
}

fn fingerprint(metadata: &Metadata) -> ExecutableFingerprint {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    ExecutableFingerprint {
        len: metadata.len(),
        modified: metadata.modified().ok(),
        #[cfg(unix)]
        file_identity: (
            metadata.dev(),
            metadata.ino(),
            metadata.ctime(),
            metadata.ctime_nsec(),
        ),
    }
}

fn executable_io_error(error: std::io::Error) -> ExecutionFailure {
    use std::io::ErrorKind;
    match error.kind() {
        ErrorKind::NotFound => failure(
            FailureKind::NotFound,
            "executable_not_found",
            "Configured Agent executable was not found",
        ),
        ErrorKind::PermissionDenied => failure(
            FailureKind::PolicyDenied,
            "executable_access_denied",
            "Access to the configured Agent executable was denied",
        ),
        kind => failure(
            FailureKind::WorkerUnavailable,
            "executable_path_unavailable",
            format!("Cannot resolve the configured Agent executable ({kind})"),
        ),
    }
}

fn probe_failure(error: RuntimeError) -> ExecutionFailure {
    match error {
        RuntimeError::InvalidRequest { code, message } => {
            failure(FailureKind::InvalidRequest, code, message)
        }
        RuntimeError::Conflict { code, message } => {
            failure(FailureKind::BindingConflict, code, message)
        }
        RuntimeError::UnsupportedCapability { capability } => failure(
            FailureKind::Unsupported,
            "unsupported_capability",
            format!("Agent does not support {capability}"),
        ),
        RuntimeError::WorkerUnavailable { message, .. } => failure(
            FailureKind::WorkerUnavailable,
            "worker_unavailable",
            message,
        ),
        RuntimeError::DeadlineExceeded { message } => {
            failure(FailureKind::DeadlineExceeded, "deadline_exceeded", message)
        }
        RuntimeError::Protocol { code, message } => {
            let code = match code {
                ProtocolCode::InvalidFrame => "invalid_frame",
                ProtocolCode::FrameTooLarge => "frame_too_large",
                ProtocolCode::UnexpectedMessage => "unexpected_message",
                ProtocolCode::IdentityMismatch => "identity_mismatch",
            };
            failure(FailureKind::Protocol, code, message)
        }
        RuntimeError::OperationResultUnknown { code, message } => {
            failure(FailureKind::ResultUnknown, code, message)
        }
        RuntimeError::Internal { message } => failure(FailureKind::Internal, "internal", message),
        RuntimeError::StateCorrupt { message } => {
            failure(FailureKind::StateCorrupt, "state_corrupt", message)
        }
        RuntimeError::NotFound { .. } => failure(
            FailureKind::NotFound,
            "executable_not_found",
            "Configured Agent executable was not found",
        ),
    }
}

fn failure(
    kind: FailureKind,
    code: impl Into<String>,
    message: impl Into<String>,
) -> ExecutionFailure {
    ExecutionFailure {
        kind,
        code: code.into(),
        message: message.into(),
        retryable: false,
        details: Value::Null,
    }
}

pub struct AdmissionProvider {
    pub backend: BackendId,
    pub options: Value,
    pub capabilities: ProviderCapabilities,
    pub supports_restore: bool,
    pub supports_supervised_execution: bool,
    pub supports_quiescence: bool,
}

pub struct InstanceAdmission<'a, Expected = &'a ExecutableIdentity> {
    pub request: AdmissionRequest<'a>,
    pub required_capabilities: &'a BTreeSet<RuntimeCapability>,
    pub provider: AdmissionProvider,
    pub binding: &'a DeploymentBinding,
    pub agent_network_policy: AgentNetworkPolicy,
    pub restore_source: Option<ProviderSnapshotId>,
    /// An explicit installation pin, or None for a driver that checks its own installed pin.
    pub expected_installation: Expected,
    pub startup_reserve: Duration,
    pub deadline: Option<Instant>,
}

/// Build a probe identity from the adapter's resolved configuration.
pub fn model_probe_key(
    binding: &DeploymentBinding,
    (endpoint, model, protocol): (&str, &str, LlmApi),
    configuration: impl serde::Serialize,
    (source, credential): (&str, &[u8]),
) -> Option<ModelProbeKey> {
    if endpoint.contains(|c: char| c == '\\' || c.is_whitespace() || c.is_control()) {
        return None;
    }
    let endpoint = url::Url::parse(endpoint).ok()?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return None;
    }
    let config = serde_json::to_vec(&configuration).ok()?;
    Some(ModelProbeKey {
        normalized_endpoint: endpoint.into(),
        model: model.into(),
        protocol,
        mode_and_config_identity: format!("{:x}", Sha256::digest(config)),
        deployment_revision: format!(
            "{}:{:?}:{}",
            binding.version, binding.model_revision, binding.deployment_digest
        ),
        credential_source: source.into(),
        credential_generation: format!("{:x}", Sha256::digest(credential)),
    })
}

#[derive(Clone)]
#[non_exhaustive]
pub struct ModelProbeProof {
    pub key: ModelProbeKey,
    pub installation: AdmittedExecutable,
    pub expires_at: Instant,
}

#[non_exhaustive]
pub struct AdmittedStart<'a> {
    material: Box<dyn PreparedAgentStart>,
    pub installation: AdmittedExecutable,
    pub purpose: AdmissionPurpose,
    pub provider: AdmissionProvider,
    pub restore_source: Option<ProviderSnapshotId>,
    pub deadline: Option<Instant>,
    pub effective_capabilities: RuntimeCapabilities,
    pub probe_proof: Option<ModelProbeProof>,
    agent_network_policy: AgentNetworkPolicy,
    reservation: StartReservation,
    driver: &'a dyn AgentDriver,
}

const ADMISSION_TIMEOUT: Duration = Duration::from_secs(150);
const MODEL_PROBE_TIMEOUT: Duration = Duration::from_secs(60);
const MIN_PROBE_RETRY_DELAY: Duration = Duration::from_secs(1);
// Cover repeated forks across ~60-second rate-limit windows. Real model turns
// still report provider failures.
const MODEL_PROOF_TTL: Duration = Duration::from_secs(15 * 60);
static MODEL_PROOFS: Mutex<Vec<ModelProbeProof>> = Mutex::new(Vec::new());

/// Prepare a start and establish model availability before any provider mutation.
pub async fn admit_instance<'a, 'r>(
    driver: &'a dyn AgentDriver,
    admission: InstanceAdmission<'r, impl Into<Option<&'r ExecutableIdentity>>>,
) -> Result<AdmittedStart<'a>, ExecutionFailure> {
    let request = &admission.request;
    let start = request.start;
    let now = Instant::now();
    let business_deadline = admission
        .deadline
        .map(|deadline| {
            deadline
                .checked_sub(admission.startup_reserve)
                .filter(|deadline| *deadline > now)
                .ok_or_else(admission_timeout)
        })
        .transpose()?;
    if start.runtime_id.is_empty()
        || start.workspace.root.contains('\0')
        || !Path::new(&start.workspace.root).is_absolute()
        || admission.binding != &start.binding
    {
        return Err(failure(
            FailureKind::InvalidRequest,
            "invalid_start",
            "Invalid instance identity, workspace or deployment binding",
        ));
    }
    let needs_state = matches!(
        request.restore_mode,
        Some(RestoreMode::Resume | RestoreMode::InheritHistory),
    );
    if needs_state != start.state.is_some() {
        return Err(failure(
            FailureKind::InvalidRequest,
            "invalid_restore_mode",
            "Restore mode and Agent state must agree",
        ));
    }
    if start.state.is_none() {
        let metadata = &start.workspace.metadata;
        if let Some(url) = metadata.get("url") {
            let url = url.as_str().ok_or_else(|| {
                failure(
                    FailureKind::InvalidRequest,
                    "invalid_git_workspace",
                    "Git workspace URL is missing",
                )
            })?;
            let subdirectory = metadata
                .get("subdirectory")
                .filter(|value| !value.is_null());
            crate::validate_git_workspace(
                url,
                subdirectory.map(|value| value.as_str().unwrap_or_default()),
            )
            .map_err(probe_failure)?;
        }
    }
    let reservation = reserve_start_until(&start.runtime_id, business_deadline).await?;
    // Drivers accept a concrete Instant. Use the furthest representable
    // value for preparation when no business deadline was supplied.
    let preparation_deadline =
        business_deadline.unwrap_or_else(|| now + Duration::from_secs(i64::MAX as u64 / 2));
    let preparation = async {
        let state = if let Some(snapshot) = &start.state {
            if snapshot.state.is_null() || snapshot.runtime_kind != driver.runtime_kind() {
                return Err(RuntimeError::StateCorrupt {
                    message: "Missing Agent state or mismatched runtime kind".into(),
                });
            }
            Some(
                driver
                    .verify_restore_state(request, snapshot, preparation_deadline)
                    .await?,
            )
        } else {
            None
        };
        driver
            .prepare_start(request, state, preparation_deadline)
            .await
    };
    let prepared = match business_deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), preparation)
            .await
            .map_err(|_| admission_timeout())?,
        None => preparation.await,
    }
    .map_err(probe_failure)?;
    let probe_deadline = Instant::now() + ADMISSION_TIMEOUT;
    let deadline = business_deadline.map_or(probe_deadline, |end| end.min(probe_deadline));

    let mut effective = prepared.features;
    let installed = driver.capabilities();
    effective
        .features
        .retain(|feature| installed.features.contains(feature));
    if !admission
        .required_capabilities
        .is_subset(&effective.features)
    {
        return Err(failure(
            FailureKind::Unsupported,
            "unsupported_capability",
            "Agent cannot supply the requested runtime capabilities",
        ));
    }
    if !admission.required_capabilities.is_empty() {
        effective
            .features
            .retain(|feature| admission.required_capabilities.contains(feature));
    }
    if !effective.features.contains(&RuntimeCapability::StateExport)
        || !admission.provider.supports_restore
        || !admission.provider.supports_quiescence
        || !admission
            .provider
            .capabilities
            .lifecycle
            .contains(&ProviderCapability::Snapshot)
        || effective.checkpoint != installed.checkpoint
    {
        effective.checkpoint = CheckpointCapability::Unsupported;
    }
    if Instant::now() >= deadline {
        return Err(admission_timeout());
    }
    if prepared.model_probe == ModelProbeTarget::Unconfigured
        && !(start.model.is_none()
            && (request.purpose == AdmissionPurpose::SessionOpen
                || request.purpose == AdmissionPurpose::Restore
                    && matches!(
                        request.restore_mode,
                        Some(
                            RestoreMode::Resume
                                | RestoreMode::InheritHistory
                                | RestoreMode::FilesystemOnly
                        )
                    )))
    {
        return Err(failure(
            FailureKind::InvalidRequest,
            "model_required",
            "This start requires a configured model",
        ));
    }
    let expected = admission
        .expected_installation
        .into()
        .map(|pin| ExecutableRequirement {
            version: VersionRequirement::Exact(pin.version.clone()),
            build_commit: pin.build_commit.clone(),
        });
    let installation = check_executable(driver, expected.as_ref(), deadline).await?;
    let probe_proof = if prepared.model_probe == ModelProbeTarget::Configured {
        let verify = verify_model(driver, prepared.material.as_ref(), deadline);
        prove_model(&MODEL_PROOFS, &installation, prepared.probe_key, verify).await?
    } else {
        None
    };
    if Instant::now() >= deadline {
        return Err(admission_timeout());
    }
    Ok(AdmittedStart {
        material: prepared.material,
        installation,
        purpose: request.purpose,
        provider: admission.provider,
        restore_source: admission.restore_source,
        deadline: admission.deadline,
        effective_capabilities: effective,
        probe_proof,
        agent_network_policy: admission.agent_network_policy,
        reservation,
        driver,
    })
}

impl AdmittedStart<'_> {
    /// Consume a prepared start against an already-authorized operation backend.
    /// The owner retains responsibility for the environment and its acquisition.
    pub async fn start(
        self,
        backend: Arc<dyn OperationBackend>,
    ) -> Result<RuntimeCapabilities, ExecutionFailure> {
        let conflict = || {
            failure(
                FailureKind::BindingConflict,
                "start_binding_changed",
                "Admitted start does not match its adapter, installation or backend",
            )
        };
        if backend.backend_id() != self.provider.backend.0
            || (self.provider.supports_supervised_execution
                && backend.execution_control().is_none())
        {
            return Err(conflict());
        }
        let result = crate::with_deadline(self.deadline, async {
            let (path, metadata) = resolve_executable(self.driver.executable_path()).await?;
            if path != self.installation.path
                || fingerprint(&metadata) != self.installation.fingerprint
            {
                return Err(conflict());
            }
            if self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                return Err(admission_timeout());
            }
            self.driver
                .start(
                    self.material,
                    DriverExecutionContext {
                        operation_backend: backend,
                        network_policy: self.agent_network_policy,
                        startup_deadline: self.deadline,
                        generation: self.reservation.generation(),
                        credential: self.reservation.credential()?,
                    },
                )
                .await
                .map_err(probe_failure)?;
            Ok(self.effective_capabilities)
        })
        .await;
        result.map_err(|_| {
            failure(
                FailureKind::ResultUnknown,
                "operation_result_unknown",
                "Agent startup did not confirm its result by the deadline",
            )
        })?
    }
}

async fn prove_model(
    cache: &Mutex<Vec<ModelProbeProof>>,
    installation: &AdmittedExecutable,
    key: Option<ModelProbeKey>,
    verify: impl std::future::Future<Output = Result<(), ExecutionFailure>>,
) -> Result<Option<ModelProbeProof>, ExecutionFailure> {
    let Some(key) = key else {
        verify.await?;
        return Ok(None);
    };
    let matches = |proof: &ModelProbeProof| proof.key == key && &proof.installation == installation;
    {
        let mut entries = cache.lock().unwrap();
        let now = Instant::now();
        entries.retain(|proof| proof.expires_at > now);
        if let Some(proof) = entries.iter().find(|proof| matches(proof)) {
            return Ok(Some(proof.clone()));
        }
    }
    verify.await?;
    let proof = ModelProbeProof {
        key: key.clone(),
        installation: installation.clone(),
        expires_at: Instant::now() + MODEL_PROOF_TTL,
    };
    let mut entries = cache.lock().unwrap();
    entries.retain(|entry| !matches(entry));
    entries.push(proof.clone());
    Ok(Some(proof))
}

async fn verify_model(
    driver: &dyn AgentDriver,
    material: &dyn PreparedAgentStart,
    deadline: Instant,
) -> Result<(), ExecutionFailure> {
    for attempt in 0..2 {
        let now = Instant::now();
        if now >= deadline {
            return Err(admission_timeout());
        }
        let attempt_deadline = deadline.min(now + MODEL_PROBE_TIMEOUT);
        let result = tokio::time::timeout_at(
            attempt_deadline.into(),
            driver.probe_model(material, attempt_deadline),
        )
        .await
        .map_err(|_| {
            failure(
                FailureKind::ResultUnknown,
                "operation_result_unknown",
                "Agent model probe did not confirm cleanup by its deadline",
            )
        })?;
        match result {
            ModelProbeResult::Verified => {
                return if Instant::now() >= attempt_deadline {
                    Err(admission_timeout())
                } else {
                    Ok(())
                };
            }
            ModelProbeResult::Rejected { kind, error } => {
                let mut error = probe_failure(error);
                if error.kind == FailureKind::ResultUnknown {
                    return Err(error);
                }
                error.kind = match kind {
                    ProbeRejection::Configuration => FailureKind::InvalidRequest,
                    ProbeRejection::Authentication => FailureKind::Authentication,
                    ProbeRejection::ModelUnavailable => FailureKind::ModelUnavailable,
                    ProbeRejection::Unsupported => FailureKind::Unsupported,
                    ProbeRejection::Protocol => FailureKind::Protocol,
                    ProbeRejection::Unclassified => error.kind,
                };
                return Err(error);
            }
            ModelProbeResult::Transient {
                kind,
                error,
                retry_after,
            } => {
                let mut error = probe_failure(error);
                if error.kind == FailureKind::ResultUnknown {
                    return Err(error);
                }
                error.kind = match kind {
                    ProbeTransient::Deadline => FailureKind::DeadlineExceeded,
                    _ => FailureKind::WorkerUnavailable,
                };
                let not_before = Instant::now()
                    .checked_add(retry_after.unwrap_or_default().max(MIN_PROBE_RETRY_DELAY));
                match not_before {
                    Some(ready) if attempt == 0 && ready < deadline => {
                        tokio::time::sleep_until(ready.into()).await;
                    }
                    _ => return Err(error),
                }
            }
        }
    }
    Err(admission_timeout())
}

fn admission_timeout() -> ExecutionFailure {
    failure(
        FailureKind::DeadlineExceeded,
        "deadline_exceeded",
        "Agent instance admission timed out",
    )
}

static STARTS: LazyLock<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);

struct ReservationLease {
    runtime_id: String,
    generation: u64,
    _guard: tokio::sync::OwnedMutexGuard<()>,
    issued: AtomicBool,
}

struct ReservationCredential(Weak<ReservationLease>);
impl StartCredential for ReservationCredential {}

/// Exclusive right to prepare, start and publish one generation of a runtime.
pub struct StartReservation(Arc<ReservationLease>);

impl StartReservation {
    pub fn runtime_id(&self) -> &str {
        &self.0.runtime_id
    }

    pub fn generation(&self) -> u64 {
        self.0.generation
    }

    pub fn credential(&self) -> Result<Box<dyn StartCredential>, ExecutionFailure> {
        if self.0.issued.swap(true, Ordering::AcqRel) {
            return Err(failure(
                FailureKind::BindingConflict,
                "startup_reservation",
                "Startup credential was already issued",
            ));
        }
        Ok(Box::new(ReservationCredential(Arc::downgrade(&self.0))))
    }
}

pub fn validate_start_credential(
    credential: &dyn StartCredential,
    runtime_id: &str,
    generation: u64,
) -> Result<(), RuntimeError> {
    let lease = (credential as &dyn std::any::Any)
        .downcast_ref::<ReservationCredential>()
        .and_then(|credential| credential.0.upgrade());
    if !lease.is_some_and(|lease| lease.runtime_id == runtime_id && lease.generation == generation)
    {
        return Err(RuntimeError::Conflict {
            code: "startup_reservation".into(),
            message: "Startup credential is expired or belongs to a different instance".into(),
        });
    }
    Ok(())
}

pub async fn reserve_start(
    runtime_id: &str,
    deadline: Instant,
) -> Result<StartReservation, ExecutionFailure> {
    reserve_start_until(runtime_id, Some(deadline)).await
}

async fn reserve_start_until(
    runtime_id: &str,
    deadline: Option<Instant>,
) -> Result<StartReservation, ExecutionFailure> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(admission_timeout());
    }
    let slot = {
        let mut starts = STARTS.lock().expect("runtime startup registry poisoned");
        starts.retain(|_, slot| slot.strong_count() != 0);
        if let Some(slot) = starts.get(runtime_id).and_then(Weak::upgrade) {
            slot
        } else {
            let slot = Arc::new(tokio::sync::Mutex::new(()));
            starts.insert(runtime_id.into(), Arc::downgrade(&slot));
            slot
        }
    };
    let guard = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), slot.lock_owned())
            .await
            .map_err(|_| admission_timeout())?,
        None => slot.lock_owned().await,
    };
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(admission_timeout());
    }
    Ok(StartReservation(Arc::new(ReservationLease {
        runtime_id: runtime_id.into(),
        generation: NEXT_GENERATION.fetch_add(1, Ordering::Relaxed),
        _guard: guard,
        issued: AtomicBool::new(false),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn model_proofs_reuse_only_matching_unexpired_successes() {
        let cache = Mutex::new(Vec::new());
        let path = std::env::current_exe().unwrap();
        let installation = AdmittedExecutable {
            fingerprint: fingerprint(&std::fs::metadata(&path).unwrap()),
            path,
            identity: ExecutableIdentity {
                version: "1".into(),
                build_commit: None,
            },
        };
        let key = ModelProbeKey {
            normalized_endpoint: "https://example.test/v1".into(),
            model: "fixture".into(),
            protocol: LlmApi::OpenaiCompletions,
            mode_and_config_identity: "fixture".into(),
            deployment_revision: "1".into(),
            credential_source: "deployment".into(),
            credential_generation: "first".into(),
        };
        let calls = std::cell::Cell::new(0);
        let admit = async |key, installation: &AdmittedExecutable, success: bool| {
            prove_model(&cache, installation, key, async {
                calls.set(calls.get() + 1);
                success.then_some(()).ok_or_else(admission_timeout)
            })
            .await
        };
        let probe = async |success| admit(Some(key.clone()), &installation, success).await;
        assert!(probe(false).await.is_err());
        let proof = probe(true).await.unwrap().unwrap();
        let reused = probe(false).await.unwrap().unwrap();
        assert_eq!(reused.expires_at, proof.expires_at);
        assert_eq!(calls.get(), 2);

        let mut endpoint = key.clone();
        endpoint.normalized_endpoint.push_str("/other");
        let mut model = key.clone();
        model.model.push_str("-other");
        let mut credential = key.clone();
        credential.credential_generation.push_str("-other");
        for changed in [endpoint, model, credential] {
            assert!(admit(Some(changed), &installation, false).await.is_err());
        }
        let mut changed = installation.clone();
        changed.fingerprint.len += 1;
        assert!(admit(Some(key.clone()), &changed, false).await.is_err());
        cache.lock().unwrap()[0].expires_at = Instant::now();
        assert!(probe(false).await.is_err());
        for _ in 0..2 {
            assert!(admit(None, &installation, true).await.unwrap().is_none());
        }
        assert_eq!(calls.get(), 9);
    }

    #[tokio::test]
    async fn startup_reservations_serialize_an_identity_and_issue_one_credential() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let first = reserve_start("reservation-test", deadline).await.unwrap();
        let credential = first.credential().unwrap();
        let generation = first.generation();
        assert!(first.credential().is_err());
        assert!(validate_start_credential(&*credential, "reservation-test", generation).is_ok());
        assert!(reserve_start(
            "reservation-test",
            Instant::now() + Duration::from_millis(20)
        )
        .await
        .is_err());
        drop(first);
        assert!(validate_start_credential(&*credential, "reservation-test", generation).is_err());
        let next = reserve_start("reservation-test", deadline).await.unwrap();
        assert!(next.generation() > generation);
    }
}
