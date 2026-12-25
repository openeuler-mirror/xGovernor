//! Run-owned stdio algorithm process and execution dispatch.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::os::fd::AsRawFd;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orchestration_contract::event::{EventPayload, EventSource};
use orchestration_contract::execution::*;
use orchestration_contract::rpc::*;
use orchestration_contract::run::*;
use platform_deployment::credential::{resolve_credential_ref, CredentialPurpose};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};

use crate::config::Configuration;
use crate::export::PendingCapture;
use crate::lease::Heartbeat;
use crate::recording::RecordingBackend;
use crate::stdio::{receive, Writer};
use crate::store::{atomic_write, cleanup_status, redacted_json, ExecutionOutcome};
use crate::{Result, RunManager, Usage};

fn terminate_algorithm_group(pid: Option<u32>) {
    if let Some(pid) = pid {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
}

fn set_algorithm_environment(command: &mut Command) {
    command.env_clear();
    command.env("PATH", "/usr/local/bin:/usr/bin:/bin");
    for name in [
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "NO_PROXY",
        "ALL_PROXY",
        "https_proxy",
        "http_proxy",
        "no_proxy",
        "all_proxy",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
}

const CALL_MS: u64 = 1000;
const CONTROL_POLL_INTERVAL: Duration = Duration::from_millis(100);
const CANCELLATION_GRACE: Duration = Duration::from_secs(2);
const STDERR_TAIL_BYTES: usize = 2048;

#[derive(Default)]
struct StderrTail {
    text: String,
    truncated: bool,
}

impl StderrTail {
    fn push(&mut self, safe: &str) {
        self.text.push_str(safe);
        let mut start = self.text.len().saturating_sub(STDERR_TAIL_BYTES);
        while !self.text.is_char_boundary(start) {
            start += 1;
        }
        self.text.drain(..start);
        self.truncated |= start > 0;
    }

    async fn read(
        mut pipe: impl tokio::io::AsyncRead + Unpin,
        secrets: &[String],
    ) -> std::io::Result<Self> {
        let mut tail = Self::default();
        let mut redactor = crate::redaction::Stream::default();
        let mut chunk = [0; 4096];
        loop {
            let size = pipe.read(&mut chunk).await?;
            let (safe, truncated) =
                redactor.push_bounded(&chunk[..size], secrets, 4 * STDERR_TAIL_BYTES);
            tail.push(&safe);
            tail.truncated |= truncated;
            if size == 0 {
                return Ok(tail);
            }
        }
    }
}

pub(crate) fn configured_secrets(config: &Configuration) -> Vec<String> {
    let refs = config
        .backends
        .iter()
        .filter_map(|backend| backend.e2b.as_ref());
    let raw_secrets: Vec<_> = refs
        .filter_map(|backend| {
            let value =
                resolve_credential_ref(&backend.credential_ref, CredentialPurpose::E2b).ok()?;
            Some(value.as_str().ok()?.to_owned())
        })
        .chain(std::env::var("MCTS_OWN_E2B_KEY").ok())
        .collect();
    let mut secrets: Vec<_> = raw_secrets
        .into_iter()
        .map(|s| s.trim_ascii().to_owned())
        .filter(|s| !s.is_empty())
        .collect();
    secrets.sort_unstable_by_key(|value| std::cmp::Reverse(value.len()));
    secrets.dedup();
    secrets
}

use crate::redaction::text as redact_text;

#[derive(Default, Serialize)]
pub(crate) struct StderrDiagnostic {
    path: &'static str,
    bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    writer_open: bool,
}

// Only promote a complete bundled import diagnostic. Never copy arbitrary stderr
// or an interpreter path supplied by a plugin into the failure message.
fn dependency_error(stderr: &str, python: &std::path::Path) -> Option<String> {
    let line = stderr.lines().last()?.strip_prefix("Cannot load ")?;
    let (name, path) = line
        .strip_suffix(". Run xg-go check.")?
        .split_once(" using ")?;
    let known = "sqlite3 ctypes hashlib uuid zlib fcntl math binascii _socket _struct _ssl _hashlib
                 array _posixsubprocess _multiprocessing select mmap _decimal _uuid _json _queue
                 jsonschema jsonschema_specifications referencing rpds attrs attr typing_extensions";
    let module = match name {
        "sqlite3 (_sqlite3)" | "ctypes (_ctypes)" => name,
        other => known.split_whitespace().find(|&s| s == other)?,
    };
    let valid = python == std::path::Path::new(path)
        || (!python.is_absolute()
            && ["/usr/local/bin", "/usr/bin", "/bin"]
                .iter()
                .any(|dir| std::path::Path::new(dir).join(python) == std::path::Path::new(path)));
    valid.then(|| format!("Cannot load {module} using {path}. Run xg-go check."))
}

fn stderr_drain_state(stderr: &tokio::process::ChildStderr) -> std::io::Result<(usize, bool)> {
    let fd = stderr.as_raw_fd();
    let mut descriptor = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let mut queued: libc::c_int = 0;
    if unsafe { libc::poll(&mut descriptor, 1, 0) } < 0
        || unsafe { libc::ioctl(fd, libc::FIONREAD, &mut queued) } < 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok((queued as usize, descriptor.revents & libc::POLLHUP == 0))
}

async fn capture_stderr(
    mut stderr: tokio::process::ChildStderr,
    path: PathBuf,
    secrets: Arc<Vec<String>>,
    tail: Arc<Mutex<StderrTail>>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
    drained: tokio::sync::oneshot::Sender<()>,
) -> StderrDiagnostic {
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .await;
    let mut diagnostic = StderrDiagnostic {
        path: "algorithm.stderr",
        ..Default::default()
    };
    let mut redactor = crate::redaction::Stream::default();
    let mut remaining = None;
    let mut chunk = [0; 8192];
    loop {
        let read = match remaining {
            Some(0) => Ok(0),
            Some(queued) => {
                let size = chunk.len().min(queued);
                stderr.read(&mut chunk[..size]).await
            }
            None => tokio::select! {
                biased;
                _ = &mut stop => match stderr_drain_state(&stderr) {
                    Ok((queued, open)) => {
                        (remaining, diagnostic.writer_open) = (Some(queued), open);
                        continue;
                    }
                    Err(error) => Err(error),
                },
                read = stderr.read(&mut chunk) => read,
            },
        };
        let count = match read {
            Ok(count) => count,
            Err(error) => {
                diagnostic.error = Some(error.to_string());
                0
            }
        };
        let safe = redactor.push(&chunk[..count], &secrets, count == 0);
        tail.lock().unwrap().push(&safe);
        if let Ok(handle) = &mut file {
            match handle.write_all(safe.as_bytes()).await {
                Ok(()) => diagnostic.bytes += safe.len() as u64,
                Err(error) => file = Err(error),
            }
        }
        if count == 0 {
            break;
        }
        if let Some(queued) = &mut remaining {
            *queued -= count;
        }
    }
    let _ = drained.send(());
    let receipt = match file {
        Ok(handle) => handle.sync_data().await,
        Err(error) => Err(error),
    };
    if let Err(error) = receipt {
        diagnostic.error.get_or_insert_with(|| error.to_string());
    }
    diagnostic
}

#[derive(Debug, Serialize)]
struct InitializationTimeout {
    elapsed_ms: u128,
    pid: Option<u32>,
    exec_succeeded: bool,
    initialize_written: bool,
    child_exited: Option<bool>,
    exit_code: Option<i32>,
    exit_signal: Option<i32>,
    stderr_tail: String,
    stderr_truncated: bool,
}

impl fmt::Display for InitializationTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let details = serde_json::to_string(self).map_err(|_| fmt::Error)?;
        write!(f, "algorithm initialization timed out: {details}")
    }
}

impl std::error::Error for InitializationTimeout {}

mod delivery;

#[derive(Clone, Default, Serialize, Deserialize)]
struct Resources {
    states: BTreeSet<String>,
    branches: BTreeSet<String>,
    jobs: BTreeMap<String, bool>,
    operations: BTreeMap<String, OperationIdentity>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    turn_jobs: BTreeSet<String>,
}

struct Worker<'a> {
    solvers: BTreeSet<String>,
    clean_root: Option<String>,
    candidates: BTreeMap<String, candidates::SnapshotBinding>,
    // Private candidate diffs must not enter the optional backend recording.
    capture_backend: Arc<dyn ExecutionBackend>,
    message_selection: Option<Value>,
    manager: &'a RunManager,
    config: &'a Configuration,
    request: StartRequest,
    backend: Arc<dyn ExecutionBackend>,
    run_id: String,
    directory: PathBuf,
    resources: Resources,
    writes: Arc<tokio::sync::Mutex<()>>,
    usage: Usage,
    startup_exit: bool,
    stderr_capture: Option<tokio::task::JoinHandle<StderrDiagnostic>>,
    sequence: u64,
    next_key: u64,
    root: String,
    notified_jobs: BTreeSet<String>,
}

/// Called only in the detached worker. A failed durable claim means another
/// worker already owns this run; no backend resources have been created yet.
pub async fn execute(
    manager: &RunManager,
    config: &Configuration,
    backend: Arc<dyn ExecutionBackend>,
    run_id: &str,
) -> Result<()> {
    let Some(request) = claim(manager, run_id).await? else {
        return Ok(());
    };
    execute_claimed(manager, config, backend, run_id, request, None).await
}

pub(crate) async fn claim(manager: &RunManager, run_id: &str) -> Result<Option<StartRequest>> {
    let (manager, run_id) = (manager.clone(), run_id.to_owned());
    tokio::task::spawn_blocking(move || manager.try_claim(&run_id)).await?
}

pub(crate) async fn execute_claimed(
    manager: &RunManager,
    config: &Configuration,
    backend: Arc<dyn ExecutionBackend>,
    run_id: &str,
    request: StartRequest,
    root: Option<RootDescription>,
) -> Result<()> {
    let manager = manager.with_run_configuration(config, run_id)?;
    let directory = manager.run_directory(run_id)?;
    let capture_backend = backend.clone();
    let mut backend = backend;
    let recording = if config.record_execution {
        match RecordingBackend::open(
            backend.clone(),
            run_id,
            &directory,
            config.limits.recording_max_bytes,
            manager.secrets.clone(),
        ) {
            Ok(recording) => {
                let recording = Arc::new(recording);
                backend = recording.clone();
                Some(recording)
            }
            Err(error) => {
                let (manager, run_id) = (manager.clone(), run_id.to_owned());
                let message = format!("cannot open execution recording: {error}");
                tokio::task::spawn_blocking(move || {
                    manager.fail_initialization(&run_id, "execution_failed", message)
                })
                .await??;
                return Err(error);
            }
        }
    } else {
        None
    };
    let mut worker = Worker::new(&manager, config, request, backend, run_id, directory);
    worker.capture_backend = capture_backend;
    let mut diagnostic = Ok(());
    let outcome = match worker.run(root).await {
        Ok(outcome) => outcome,
        Err(error) => {
            let reason = match error.downcast_ref::<BackendError>() {
                Some(BackendError::Rejected { message, .. }) => message.clone(),
                _ => error.to_string(),
            };
            if let Some(timeout) = error.downcast_ref::<InitializationTimeout>() {
                diagnostic = worker
                    .event(EventPayload::Extension {
                        namespace: "run-manager".into(),
                        version: "1".into(),
                        schema: "urn:xgovernor:run-manager:diagnostics:1".into(),
                        name: "algorithm_initialization_timeout".into(),
                        data: serde_json::to_value(timeout)?,
                    })
                    .await;
            }
            ExecutionOutcome::Failed {
                message: reason,
                result: None,
            }
        }
    };
    // Reclamation confirms job stop and resource release, including unknown mutations.
    let cleanup = worker.cleanup().await;
    let finished = worker
        .ledger(move |manager, id| {
            manager.finish_execution(id, outcome, cleanup, recording.as_deref())
        })
        .await;
    if let Some(capture) = worker.stderr_capture.take() {
        let diagnostic = capture.await.unwrap_or_else(|error| StderrDiagnostic {
            path: "algorithm.stderr",
            error: Some(error.to_string()),
            ..Default::default()
        });
        if diagnostic.bytes != 0 || diagnostic.error.is_some() || diagnostic.writer_open {
            let sequence = worker.sequence + 1;
            if let Err(error) = worker
                .ledger(move |manager, id| {
                    manager.record_algorithm_stderr(id, sequence, diagnostic)
                })
                .await
            {
                eprintln!("cannot record algorithm stderr diagnostic: {error}");
            }
        }
    }
    finished?;
    diagnostic
}

/// Reconcile durable Agent turn receipts and usage after an owner disappears.
/// The caller holds the run's execution lock for the duration of accounting.
pub async fn reconcile_interrupted_usage(
    manager: &RunManager,
    config: &Configuration,
    backend: Arc<dyn ExecutionBackend>,
    run_id: &str,
) -> Result<Usage> {
    manager.reconcile_interruption(run_id)?;
    let usage = manager.interrupted_usage(run_id)?;
    let mut worker = Worker::new(
        manager,
        config,
        manager.request(run_id)?,
        backend,
        run_id,
        manager.run_directory(run_id)?,
    );
    worker.usage = usage;
    match std::fs::read(worker.directory.join("execution.json")) {
        Ok(bytes) => worker.resources = serde_json::from_slice(&bytes)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(worker.usage),
        Err(error) => return Err(error.into()),
    }
    worker.reconcile_turn_receipts().await?;
    worker.collect_job_usage(true).await?;
    worker.check_usage_completeness().await?;
    Ok(worker.usage)
}

impl<'a> Worker<'a> {
    fn new(
        manager: &'a RunManager,
        config: &'a Configuration,
        request: StartRequest,
        backend: Arc<dyn ExecutionBackend>,
        run_id: &str,
        directory: PathBuf,
    ) -> Self {
        Self {
            solvers: BTreeSet::new(),
            clean_root: None,
            candidates: BTreeMap::new(),
            capture_backend: backend.clone(),
            message_selection: None,
            manager,
            config,
            request,
            backend,
            run_id: run_id.into(),
            directory,
            resources: Resources::default(),
            writes: Arc::default(),
            usage: Usage::default(),
            startup_exit: false,
            stderr_capture: None,
            sequence: 0,
            next_key: 0,
            root: String::new(),
            notified_jobs: BTreeSet::new(),
        }
    }

    fn context(&self) -> CallContext {
        CallContext {
            plugin_id: self.request.config.algorithm.namespace.clone(),
            run_id: self.run_id.clone(),
            timeout_ms: Some(CALL_MS),
        }
    }

    fn mutation(&mut self, name: &str) -> MutationContext {
        self.next_key += 1;
        let mut call = self.context();
        if name == "reclaim" {
            // An unresolved root may need the provider's full absence
            // observation window plus a final inventory request.
            call.timeout_ms = Some(
                if self
                    .resources
                    .operations
                    .values()
                    .any(|op| op.method == "host.prepare_root")
                {
                    160_000
                } else {
                    120_000
                },
            );
        } else if matches!(name, "selected" | "export") {
            call.timeout_ms = None;
        }
        MutationContext {
            call,
            idempotency_key: format!("manager-{name}-{}", self.next_key),
        }
    }

    async fn blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        // A lease failure can cancel the waiting future. Keep the guard until
        // the write finishes so cleanup cannot overtake it.
        let guard = self.writes.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            operation()
        })
        .await?
    }

    async fn ledger<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&RunManager, &str) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (manager, id) = (self.manager.clone(), self.run_id.clone());
        self.blocking(move || operation(&manager, &id)).await
    }

    async fn status(&self) -> Result<RunStatus> {
        self.ledger(RunManager::poll_run_status).await
    }

    async fn write_json(&self, name: &str, value: impl Serialize + Send + 'static) -> Result<()> {
        let path = self.directory.join(name);
        let secrets = self.manager.secrets.clone();
        self.blocking(move || redacted_json(&path, value, &secrets))
            .await
    }

    async fn persist(&self) -> Result<()> {
        self.write_json("execution.json", self.resources.clone())
            .await
    }

    async fn event(&mut self, payload: EventPayload) -> Result<()> {
        self.sequence += 1;
        self.record_event(
            EventSource {
                source: "executor".into(),
                source_sequence: self.sequence,
            },
            payload,
        )
        .await
    }

    async fn record_event(&self, source: EventSource, payload: EventPayload) -> Result<()> {
        self.ledger(move |manager, id| manager.record_event(id, source, payload))
            .await
    }

    async fn mutation_call<T: serde::Serialize, F: Future<Output = BackendResult<T>>>(
        &mut self,
        method: &str,
        context: &MutationContext,
        backend: &Arc<dyn ExecutionBackend>,
        call: F,
    ) -> Result<Value> {
        let identity = OperationIdentity {
            run_id: self.run_id.clone(),
            method: method.into(),
            idempotency_key: context.idempotency_key.clone(),
        };
        let key = format!("{method}:{}", context.idempotency_key);
        self.resources
            .operations
            .insert(key.clone(), identity.clone());
        self.persist().await?;
        let outcome = platform_execution::with_timeout(
            context.call.timeout_ms.map(Duration::from_millis),
            call,
        )
        .await;
        let result = match outcome {
            Ok(Ok(value)) => Ok(serde_json::to_value(value)?),
            Ok(Err(BackendError::Rejected { code, message })) => {
                Err(BackendError::Rejected { code, message })
            }
            unknown => {
                let message = match unknown {
                    Ok(Err(BackendError::OutcomeUnknown { operation, message }))
                        if operation == identity =>
                    {
                        message
                    }
                    Err(_) => "host call timed out; mutation remains unresolved".into(),
                    _ => "mutation remains unresolved".into(),
                };
                let resolution = tokio::time::timeout(
                    Duration::from_millis(CALL_MS),
                    backend.reconcile(self.context(), identity.clone()),
                )
                .await;
                match resolution {
                    Ok(Ok(OperationResolution::Succeeded(value))) => {
                        // MutationResult's content is the original typed payload.
                        Ok(serde_json::to_value(value)?["result"].clone())
                    }
                    Ok(Ok(OperationResolution::Rejected { code, message })) => {
                        Err(BackendError::Rejected { code, message })
                    }
                    _ => Err(BackendError::OutcomeUnknown {
                        operation: identity,
                        message,
                    }),
                }
            }
        };
        if !matches!(result, Err(BackendError::OutcomeUnknown { .. })) {
            self.resources.operations.remove(&key);
        }
        // Record new resource identities in the same journal update that removes
        // the completed operation, before any reply is visible to the algorithm.
        if let Ok(value) = &result {
            if let Some(id) = value["state_id"].as_str() {
                self.resources.states.insert(id.into());
            }
            if let Some(id) = value["branch_id"].as_str() {
                self.resources.branches.insert(id.into());
            }
            if let Some(id) = value["job_id"].as_str() {
                self.resources.jobs.entry(id.into()).or_insert(false);
                if method == "host.agent_turn" {
                    self.resources.turn_jobs.insert(id.into());
                }
            }
        }
        self.persist().await?;
        result.map_err(Into::into)
    }

    async fn finish_reclamation(&self, outcome: Result<Value>) -> Result<RunReclaimed> {
        let reclaimed: RunReclaimed = serde_json::from_value(outcome?)?;
        if cleanup_status(&reclaimed) == CleanupStatus::Complete {
            // The worker still holds the run lock and the backend has stopped all jobs.
            let directory = self.directory.clone();
            self.ledger(move |manager, id| {
                if let Some((Some(backend), Some(solver))) = manager.recorded_solver(id)? {
                    if solver.kind.uses_run_directory(backend) {
                        xg_opencode_acp::OpenCodeAgent::reap_run_directory(&directory)?;
                    }
                }
                Ok(())
            })
            .await?;
        }
        Ok(reclaimed)
    }

    async fn cleanup(&mut self) -> CleanupStatus {
        let _ = self.reconcile_turn_receipts().await;
        let _ = self.collect_job_usage(false).await;
        let request = ReclaimRunRequest {
            context: self.mutation("reclaim"),
        };
        let backend = self.backend.clone();
        let outcome = self
            .mutation_call(
                "host.reclaim_run",
                &request.context.clone(),
                &backend,
                backend.reclaim_run(request),
            )
            .await;
        let _ = self.reconcile_turn_receipts().await;
        let _ = self.collect_job_usage(false).await;
        let _ = self.check_usage_completeness().await;
        match self.finish_reclamation(outcome).await {
            Ok(reclaimed) => {
                let status = cleanup_status(&reclaimed);
                let _ = self.write_json("cleanup.json", reclaimed).await;
                match status {
                    CleanupStatus::Complete => {
                        self.resources.states.clear();
                        self.resources.branches.clear();
                        self.resources
                            .operations
                            .retain(|_, operation| operation.method == "host.agent_turn");
                        self.resources
                            .turn_jobs
                            .retain(|id| self.resources.jobs.get(id) == Some(&false));
                        self.resources
                            .jobs
                            .retain(|id, _| self.resources.turn_jobs.contains(id));
                        let _ = self.persist().await;
                        CleanupStatus::Complete
                    }
                    other => other,
                }
            }
            Err(error) => {
                let _ = self
                    .write_json(
                        "cleanup.json",
                        json!({"status":"unknown","error":error.to_string()}),
                    )
                    .await;
                CleanupStatus::Unknown
            }
        }
    }

    async fn run(&mut self, root: Option<RootDescription>) -> Result<ExecutionOutcome> {
        if let Some(model) = &self.request.config.opencode_model {
            // The fresh session already selects this model, but ACP may report
            // the default thought level even for an explicit variant.
            if model.variant.is_some()
                && self.manager.solver_agent(&self.run_id)?
                    == Some(crate::config::SolverAgentKind::Opencode)
            {
                self.message_selection = Some(json!({
                    "model": format!("{}/{}", model.provider_id, model.id),
                    "reasoning": model.variant,
                }));
            }
        }
        let heartbeat = Heartbeat::start(
            self.backend.clone(),
            self.context(),
            self.config.lease_ttl_ms,
        )
        .await?;
        let Some(mut monitor) = heartbeat.monitor() else {
            return self.run_with_lease(root, std::future::pending()).await;
        };
        let result = self.run_with_lease(root, monitor.failure()).await;
        if let Err(error) = monitor.stop().await {
            let message = redact_text(error.to_string(), &self.manager.secrets);
            if let Err(record_error) = self
                .event(EventPayload::Extension {
                    namespace: "run-manager".into(),
                    version: "1".into(),
                    schema: "urn:xgovernor:run-manager:diagnostics:1".into(),
                    name: "lease_monitor_stop_failed".into(),
                    data: json!({"message": message}),
                })
                .await
            {
                let record_error = redact_text(record_error.to_string(), &self.manager.secrets);
                eprintln!(
                    "run {}: lease monitor stop failed ({message}), diagnostic write failed ({record_error})",
                    self.run_id
                );
            }
        }
        result
    }

    async fn run_with_lease(
        &mut self,
        root: Option<RootDescription>,
        heartbeat: impl std::future::Future<Output = Box<dyn std::error::Error + Send + Sync>>,
    ) -> Result<ExecutionOutcome> {
        tokio::pin!(heartbeat);
        let mut root = PrepareRootRequest {
            context: self.mutation("root"),
            root: match root {
                Some(root) => root,
                None => self.config.root_description(&self.request)?,
            },
        };
        root.context.call.timeout_ms = self.call_timeout("host.prepare_root");
        let backend = self.backend.clone();
        let context = root.context.clone();
        let run_id = self.run_id.clone();
        let prepared = tokio::select! {
            biased;
            error = &mut heartbeat => return Err(error),
            cancelled = wait_for_user_cancel(self.manager, &run_id) => {
                cancelled?;
                return Ok(ExecutionOutcome::Cancelled);
            }
            result = self.mutation_call("host.prepare_root", &context, &backend, backend.prepare_root(root)) => result?,
        };
        let snapshot: Snapshot = serde_json::from_value(prepared)?;
        self.root = snapshot.state_id;
        let entry = self
            .config
            .algorithm_entry(&self.request.config.algorithm.namespace)?;
        #[cfg(target_os = "macos")]
        let runtime = tempfile::NamedTempFile::new_in(&self.directory)?;
        #[cfg(not(target_os = "macos"))]
        let runtime = tempfile::tempfile_in(&self.directory)?;
        serde_json::to_writer(
            &runtime,
            &json!({
                "request": self.request,
            }),
        )?;
        let mut command = Command::new(&self.config.python_executable);
        command
            .arg("-u")
            .arg(entry)
            .current_dir(&self.directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);
        set_algorithm_environment(&mut command);
        self.config.limits.configure_algorithm(&mut command);
        #[cfg(target_os = "macos")]
        {
            let reader = std::fs::File::open(runtime.path())?;
            runtime.close()?;
            command.env(
                "XGOVERNOR_TASK_RUNTIME",
                format!("/dev/fd/{}", reader.as_raw_fd()),
            );
            // Only the algorithm child inherits this read-only handle.
            unsafe {
                command.pre_exec(move || {
                    rustix::io::fcntl_setfd(&reader, rustix::io::FdFlags::empty())
                        .map_err(Into::into)
                });
            }
        }
        #[cfg(not(target_os = "macos"))]
        command.env(
            "XGOVERNOR_TASK_RUNTIME",
            format!("/proc/{}/fd/{}", std::process::id(), runtime.as_raw_fd()),
        );
        platform_sandbox::process_group::kill_on_parent_death(command.as_std_mut());
        let launched_at = Instant::now();
        let mut child = command.spawn()?;
        let outcome = tokio::select! {
            biased;
            error = &mut heartbeat => Err(error),
            result = self.algorithm(&mut child, launched_at) => result,
        };
        terminate_algorithm_group(child.id());
        let _ = child.wait().await;
        outcome
    }

    async fn algorithm(
        &mut self,
        child: &mut Child,
        launched_at: Instant,
    ) -> Result<ExecutionOutcome> {
        let idle = Duration::from_millis(self.config.lease_ttl_ms);
        let mut input = Writer::new(
            child.stdin.take().ok_or("algorithm stdin unavailable")?,
            idle,
        );
        let output = child.stdout.take().ok_or("algorithm stdout unavailable")?;
        let stderr = child.stderr.take().ok_or("algorithm stderr unavailable")?;
        let tail = Arc::new(Mutex::new(StderrTail::default()));
        let capture = Arc::clone(&tail);
        let secrets = Arc::clone(&self.manager.secrets);
        let stderr_path = self.directory.join("algorithm.stderr");
        let (stop_stderr, stop) = tokio::sync::oneshot::channel();
        let (drained, ready) = tokio::sync::oneshot::channel();
        self.stderr_capture = Some(tokio::spawn(capture_stderr(
            stderr,
            stderr_path,
            secrets,
            capture,
            stop,
            drained,
        )));
        let (sender, mut receiver) = tokio::sync::mpsc::channel(32);
        let reader = tokio::spawn(async move {
            let mut output = BufReader::new(output);
            loop {
                match receive(&mut output, idle).await {
                    Ok(Some(bytes)) => {
                        if sender.send(Ok(bytes)).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        let _ = sender.send(Err(error)).await;
                        break;
                    }
                }
            }
        });
        let pid = child.id();
        let outcome = self
            .conversation(&mut input, &mut receiver, child, |child| {
                let elapsed_ms = launched_at.elapsed().as_millis();
                let status = child.try_wait();
                let exit = status.as_ref().ok().and_then(Option::as_ref);
                let tail = tail.lock().unwrap();
                InitializationTimeout {
                    elapsed_ms,
                    pid,
                    exec_succeeded: true,
                    // The initialize deadline is armed only after send succeeds.
                    initialize_written: true,
                    child_exited: status.as_ref().ok().map(Option::is_some),
                    exit_code: exit.and_then(ExitStatus::code),
                    exit_signal: exit.and_then(ExitStatusExt::signal),
                    stderr_tail: tail.text.trim_end().into(),
                    stderr_truncated: tail.truncated,
                }
            })
            .await;
        let _ = send(&mut input, json!({"jsonrpc":"2.0","id":"manager-shutdown","method":"plugin.shutdown","params":ShutdownParams {plugin_id:self.context().plugin_id,grace_period_ms:100}})).await;
        let exit = tokio::time::timeout(Duration::from_millis(100), child.wait()).await;
        terminate_algorithm_group(pid);
        reader.abort();
        let _ = stop_stderr.send(());
        if self.startup_exit
            && matches!(exit, Ok(Ok(status)) if !status.success())
            && ready.await.is_ok()
        {
            if let Some(detail) =
                dependency_error(&tail.lock().unwrap().text, &self.config.python_executable)
            {
                return Err(detail.into());
            }
        }
        outcome
    }

    fn call_timeout(&self, method: &str) -> Option<u64> {
        self.config.limits.operation_timeout_ms(method)
    }

    async fn conversation(
        &mut self,
        input: &mut Writer<ChildStdin>,
        receiver: &mut tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
        child: &mut Child,
        initialization_timeout: impl FnOnce(&mut Child) -> InitializationTimeout,
    ) -> Result<ExecutionOutcome> {
        let capabilities: BTreeSet<_> = self
            .backend
            .capabilities()
            .capabilities
            .into_iter()
            .filter_map(WireCapability::from_backend)
            .collect();
        send(input, json!({"jsonrpc":"2.0","id":"manager-initialize","method":"plugin.initialize","params":InitializeParams {
            plugin_id: self.context().plugin_id, supported_api_versions: vec![API_VERSION.into()], host_version: env!("CARGO_PKG_VERSION").into(), available_capabilities: capabilities.clone()
        }})).await?;
        let mut event_schema = self.request.config.algorithm.schema.clone();
        let mut initialized = false;
        let mut started = false;
        let mut tick = tokio::time::interval(CONTROL_POLL_INTERVAL);
        let mut deadline = Instant::now() + Duration::from_secs(10);
        let mut stop: Option<Instant> = None;
        let (sender, mut queries) =
            tokio::sync::mpsc::channel::<platform_execution::PermissionQuery>(1);
        let permission_broker = platform_execution::PermissionBroker {
            sender,
            timeout: self
                .config
                .limits
                .permission_timeout_ms
                .map(Duration::from_millis),
        };
        let mut decisions = BTreeMap::new();
        let mut next_permission = 0_u64;
        loop {
            tokio::select! {
                Some(query) = queries.recv() => {
                    if stop.is_some() || query.reply.is_closed()
                        || query.run_id != self.run_id
                        || !self.resources.turn_jobs.contains(&query.job_id)
                    {
                        continue;
                    }
                    let id = format!("manager-permission-{next_permission}");
                    next_permission += 1;
                    let params = PermissionParams {
                        run_id: query.run_id, branch_id: query.branch_id,
                        job_id: query.job_id, permission: query.permission,
                    };
                    send(input, json!({"jsonrpc":"2.0","id":id,"method":"plugin.permission","params":params})).await?;
                    decisions.insert(id, query.reply);
                }
                next = receiver.recv() => {
                    let value: Value = match next {
                        Some(frame) => {
                            let bytes = frame?;
                            serde_json::from_slice(&bytes).map_err(|error|
                                format!("invalid algorithm message ({} encoded bytes): {error}", bytes.len()))?
                        }
                        None if stop.is_some() => return Ok(ExecutionOutcome::Cancelled),
                        None => {
                            self.startup_exit = !initialized;
                            return Err("algorithm exited without a confirmed terminal".into());
                        }
                    };
                    if value["jsonrpc"] != "2.0" { return Err("invalid algorithm JSON-RPC version".into()); }
                    if let Some(id) = value["id"].as_str().filter(|id|
                        id.starts_with("manager-permission-") && value.get("method").is_none()
                    ) {
                        if let Some(reply) = decisions.remove(id).filter(|_| value.get("error").is_none()) {
                            if let Ok(result) = serde_json::from_value::<PermissionResult>(value["result"].clone()) {
                                let _ = reply.send(result.decision);
                            }
                        }
                    } else if value["id"] == "manager-initialize" && value.get("method").is_none() {
                        let receipt: InitializeResult = serde_json::from_value(value["result"].clone())?;
                        if initialized || receipt.api_version != API_VERSION || !receipt.required_host_capabilities.is_subset(&capabilities) { return Err("algorithm protocol/capability mismatch".into()); }
                        if let Some(schema) = receipt.event_schema {
                            if orchestration_contract::algorithm(&self.context().plugin_id).is_some_and(|s| s.events != schema) {
                                return Err("algorithm event schema mismatch".into());
                            }
                            event_schema = schema;
                        }
                        let start = StartParams {
                            plugin_id: self.context().plugin_id, run_id: self.run_id.clone(), session_id: self.request.source_session.as_ref().map_or_else(|| self.run_id.clone(), |s| s.session_id.clone()),
                            turn_id: self.request.source_session.as_ref().and_then(|s| s.turn_id.clone()).unwrap_or_else(|| self.run_id.clone()),
                            root_state_id: self.root.clone(), goal: self.request.goal.clone(), content: self.request.content.clone(),
                            granted_capabilities: capabilities.clone(),
                        };
                        send(input, json!({"jsonrpc":"2.0","id":"manager-start","method":"plugin.start","params":start})).await?;
                        initialized = true;
                        deadline = Instant::now() + Duration::from_secs(10);
                    } else if value["id"] == "manager-start" && value.get("method").is_none() {
                        let accepted: StartResult = serde_json::from_value(value["result"].clone())?;
                        if !initialized || started || accepted.run_id != self.run_id { return Err("invalid start receipt".into()); }
                        started = true;
                    } else if value["id"] == "manager-cancel" && value.get("method").is_none() {
                        let cancelled: CancelResult = serde_json::from_value(value["result"].clone())?;
                        if cancelled.run_id != self.run_id { return Err("cancel receipt run mismatch".into()); }
                    } else if value.get("method").is_some() && value.get("id").is_some() {
                        let id = value["id"].clone();
                        let run_id = self.run_id.clone();
                        let response = tokio::select! {
                            cancelled = wait_for_user_cancel(self.manager, &run_id), if stop.is_none() => {
                                cancelled?;
                                let reason = "user_cancelled";
                                stop = Some(Instant::now());
                                decisions.clear();
                                send(input, json!({"jsonrpc":"2.0","id":"manager-cancel","method":"plugin.cancel","params":CancelParams {plugin_id:self.context().plugin_id,run_id,reason:reason.into()}})).await?;
                                continue;
                            }
                            _ = async {
                                if let Some(since) = stop {
                                    tokio::time::sleep_until((since + CANCELLATION_GRACE).into()).await;
                                }
                            }, if stop.is_some() => {
                                return Ok(ExecutionOutcome::Cancelled);
                            }
                            result = platform_execution::PERMISSION_BROKER.scope(
                                Some(permission_broker.clone()), self.dispatch(&value)
                            ) => result,
                        };
                        let envelope = match response {
                            Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
                            Err(error) => {
                                if matches!(error.downcast_ref::<BackendError>(), Some(BackendError::OutcomeUnknown { .. })) { return Err(error); }
                                let rpc = error.downcast_ref::<BackendError>().cloned().and_then(|value| RpcError::try_from(value).ok()).unwrap_or(RpcError { code: -32602, message: error.to_string(), data: Value::Null });
                                json!({"jsonrpc":"2.0","id":id,"error":rpc})
                            }
                        };
                        let job = envelope["result"]["job_id"].as_str().map(str::to_owned);
                        send(input, envelope).await?;
                        if let Some(job) = job {
                            if self.notified_jobs.insert(job.clone()) {
                                send(input, json!({"jsonrpc":"2.0","method":"host.job.started","params":{"run_id":self.run_id,"job_id":job,"sequence":1}})).await?;
                            }
                        }
                    } else if let Some(method) = value["method"].as_str() {
                        let event: AlgorithmEvent = serde_json::from_value(value["params"].clone())?;
                        self.notification(method, event, &event_schema).await?;
                        match method {
                            "plugin.completed" if stop.is_none() => {
                                let result = value["params"]["result"].clone();
                                let run_id = self.run_id.clone();
                                return tokio::select! {
                                    cancelled = wait_for_user_cancel(self.manager, &run_id) => {
                                        cancelled?;
                                        Ok(ExecutionOutcome::Cancelled)
                                    }
                                    delivery = self.deliver(result) => delivery,
                                };
                            }
                            "plugin.cancelled" => return Ok(ExecutionOutcome::Cancelled),
                            "plugin.failed" => return Ok(ExecutionOutcome::AlgorithmFailed(serde_json::from_value(value["params"]["failure"].clone())?)),
                            _ => {}
                        }
                    } else if value.get("error").is_some() { return Err(format!("algorithm lifecycle rejected: {}", value["error"]).into()); }
                }
                _ = tick.tick() => {
                    decisions.retain(|_, reply| !reply.is_closed());
                    let state = self.status().await?;
                    if stop.is_none() && state == RunStatus::Cancelling {
                        let reason = "user_cancelled";
                        stop = Some(Instant::now());
                        decisions.clear();
                        send(input, json!({"jsonrpc":"2.0","id":"manager-cancel","method":"plugin.cancel","params":CancelParams {plugin_id:self.context().plugin_id,run_id:self.run_id.clone(),reason:reason.into()}})).await?;
                    }
                    if stop.is_some_and(|since| since.elapsed() >= CANCELLATION_GRACE) {
                        return Ok(ExecutionOutcome::Cancelled);
                    }
                    self.jobs(input).await?;
                    if !started && Instant::now() > deadline { return Err(initialization_timeout(child).into()); }
                }
            }
        }
    }

    async fn notification(
        &mut self,
        method: &str,
        event: AlgorithmEvent,
        schema: &str,
    ) -> Result<()> {
        let algorithm = &self.request.config.algorithm;
        if !method.starts_with("plugin.")
            || event.run_id != self.run_id
            || event.plugin_id != algorithm.namespace
        {
            return Err("algorithm notification ownership mismatch".into());
        }
        let payload = match event.event {
            Some(payload) => {
                if method != "plugin.progress" || !event.payload.is_empty() {
                    return Err("invalid structured progress".into());
                }
                match &payload {
                    EventPayload::Lifecycle { .. } | EventPayload::Execution { .. } => {
                        return Err("reserved run event".into());
                    }
                    EventPayload::Extension { namespace, .. } if namespace != &event.plugin_id => {
                        return Err("extension namespace mismatch".into());
                    }
                    EventPayload::Extension {
                        namespace,
                        version,
                        schema,
                        ..
                    } if orchestration_contract::algorithm(namespace)
                        .is_some_and(|spec| spec.version != *version || spec.events != *schema) =>
                    {
                        return Err("extension schema mismatch".into());
                    }
                    _ => payload,
                }
            }
            None if event.candidate.is_some() => return Err("missing candidate event".into()),
            None => EventPayload::Extension {
                namespace: event.plugin_id,
                version: algorithm.version.clone(),
                schema: schema.into(),
                name: method.into(),
                data: lifecycle_fields(method, &event.payload)?,
            },
        };
        self.algorithm_event(event.sequence, payload, event.candidate)
            .await
    }

    async fn dispatch(&mut self, value: &Value) -> Result<Value> {
        let method = value["method"].as_str().ok_or("missing host method")?;
        let mut params = value["params"].clone();
        let mut context: CallContext = serde_json::from_value(params.clone())?;
        if context.run_id != self.run_id
            || context.plugin_id != self.context().plugin_id
            || context.timeout_ms == Some(0)
        {
            return Err("host context is not authorized or deadline is zero".into());
        }
        context.timeout_ms =
            platform_deployment::limits::min_limit(context.timeout_ms, self.call_timeout(method));
        if let Some(timeout) = context.timeout_ms {
            params["timeout_ms"] = json!(timeout);
        } else {
            params
                .as_object_mut()
                .expect("host params")
                .remove("timeout_ms");
        }
        if let Some(branch) = params["branch_id"].as_str() {
            if !self.resources.branches.contains(branch) {
                return Err("branch is not owned by this run".into());
            }
        }
        if let Some(state) = params["parent_state_id"]
            .as_str()
            .or_else(|| params["base_state_id"].as_str())
        {
            if !self.resources.states.contains(state) {
                return Err("state is not owned by this run".into());
            }
        }
        if let Some(job) = params["job_id"].as_str() {
            if !self.resources.jobs.contains_key(job) {
                return Err("job is not owned by this run".into());
            }
        }
        let capability: Capability = serde_json::from_value(json!(method
            .strip_prefix("host.")
            .ok_or("not a host method")?))?;
        let capabilities = self.backend.capabilities().capabilities;
        if !capabilities.contains(&capability) {
            return Err("host capability unavailable".into());
        }
        let running = self.status().await? == RunStatus::Running;
        if matches!(
            capability,
            Capability::AgentTurn
                | Capability::Exec
                | Capability::Fork
                | Capability::FileWrite
                | Capability::Snapshot
        ) && !running
        {
            return Err(BackendError::Rejected {
                code: ErrorCode::Cancelled,
                message: "run is no longer accepting this execution request".into(),
            }
            .into());
        }
        let backend = self.backend.clone();
        macro_rules! mutation {
            ($ty:ty, $call:ident) => {{
                let request: $ty = serde_json::from_value(params.clone())?;
                let context = request.context.clone();
                self.mutation_call(method, &context, &backend, backend.$call(request))
                    .await
            }};
        }
        macro_rules! query {
            ($ty:ty, $call:ident) => {{
                let request: $ty = serde_json::from_value(params.clone())?;
                Ok(serde_json::to_value(
                    platform_execution::with_timeout(
                        context.timeout_ms.map(Duration::from_millis),
                        backend.$call(request),
                    )
                    .await??,
                )?)
            }};
        }
        let result = match method {
            "host.fork" => {
                let params: HostForkParams =
                    serde_json::from_value(params.clone()).map_err(|error| {
                        let diagnostic = error.to_string();
                        let field = diagnostic
                            .strip_prefix("unknown field `")
                            .or_else(|| diagnostic.strip_prefix("missing field `"))
                            .and_then(|tail| tail.split_once('`'))
                            .map(|(name, _)| name)
                            .filter(|name| name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'))
                            .unwrap_or("params");
                        format!("Unsupported host.fork parameters ({field}); use a matching algorithm plugin or its original release.")
                    })?;
                let request = self
                    .ledger(move |manager, _| manager.fork_request(params))
                    .await?;
                let context = request.context.clone();
                self.mutation_call(method, &context, &backend, backend.fork(request))
                    .await
            }
            "host.snapshot" => {
                let input: HostSnapshotParams = serde_json::from_value(params.clone())?;
                let clean = input.is_clean_root();
                if let Some(id) = &input.candidate_id {
                    if orchestration_contract::algorithm(&context.plugin_id).is_some()
                        && (!input.valid_solution_key()
                            || self.clean_root.is_none()
                            || !self.solvers.contains(id))
                    {
                        return Err("expected running solver and clean task root".into());
                    }
                }
                let HostSnapshotParams {
                    request,
                    candidate_id,
                } = input;
                let context = request.context.clone();
                let snapshot = self
                    .mutation_call(method, &context, &backend, backend.snapshot(request))
                    .await?;
                if clean {
                    let state = snapshot["state_id"].as_str().ok_or("missing clean root")?;
                    if candidate_id.is_some()
                        || state.is_empty()
                        || state == self.root
                        || self.clean_root.as_deref().is_some_and(|old| old != state)
                        || self.candidates.values().any(|c| c.state == state)
                    {
                        return Err("conflicting clean root".into());
                    }
                    self.clean_root = Some(state.into());
                }
                if let Some(id) = candidate_id {
                    let state = snapshot["state_id"]
                        .as_str()
                        .ok_or("missing snapshot state")?;
                    self.bind_snapshot(id, state)?;
                }
                Ok(snapshot)
            }
            "host.agent_turn" => {
                let request: AgentTurnRequest =
                    serde_json::from_value::<HostAgentTurnParams>(params.clone())?.into();
                let profile = request.profile.clone();
                let algorithm = &self.request.config.algorithm;
                let roles = orchestration_contract::algorithm(&algorithm.namespace)
                    .and_then(|_| algorithm.parameters.get("roles"))
                    .and_then(Value::as_object);
                let options = profile.as_deref().and_then(|profile| {
                    let selection = roles
                        .and_then(|r| r.get(profile))
                        .or(self.message_selection.as_ref());
                    (roles.is_some() || selection.is_some())
                        .then(|| json!({"profile":profile,"selection":selection}))
                });
                let model = options
                    .as_ref()
                    .and_then(|v| v["selection"]["model"].as_str())
                    .map(str::to_owned)
                    .or_else(|| {
                        self.request
                            .config
                            .opencode_model
                            .as_ref()
                            .map(|m| format!("{}/{}", m.provider_id, m.id))
                    });
                let context = request.context.clone();
                let started = crate::store::now_ms();
                let receipt = orchestration_backend_own::ROLE_OPTIONS
                    .scope(
                        options,
                        self.mutation_call(method, &context, &backend, backend.agent_turn(request)),
                    )
                    .await?;
                let job: JobReceipt = serde_json::from_value(receipt.clone())?;
                if !self.notified_jobs.contains(&job.job_id) {
                    self.event(EventPayload::observation("agent","job_started",
                        json!({"job_id":job.job_id,"profile":profile,"model":model,"started_ms":started}))).await?;
                }
                Ok(receipt)
            }
            "host.cancel_job" => {
                let value = mutation!(CancelJobRequest, cancel_job)?;
                let backend_result: CancelJobResponse = serde_json::from_value(value)?;
                Ok(serde_json::to_value(WireCancelJobResponse::from(
                    backend_result,
                ))?)
            }
            "host.exec" => mutation!(ExecRequest, exec),
            "host.file_write" => mutation!(FileWriteRequest, file_write),
            "host.release" => mutation!(ReleaseRequest, release),
            "host.inspect" => query!(InspectRequest, inspect),
            "host.file_read" => query!(FileReadRequest, file_read),
            "host.diff" => query!(DiffRequest, diff),
            _ => Err("unknown host method".into()),
        };
        if result.is_ok() {
            self.event(EventPayload::Execution {
                method: method.into(),
                branch_id: params["branch_id"].as_str().map(Into::into),
                job_id: result
                    .as_ref()
                    .ok()
                    .and_then(|v| v["job_id"].as_str())
                    .map(Into::into),
                status: "returned".into(),
            })
            .await?;
        }
        result
    }
}

mod jobs {
    use super::*;

    impl Worker<'_> {
        pub(super) async fn reconcile_turn_receipts(&mut self) -> Result<()> {
            let pending: Vec<_> = self
                .resources
                .operations
                .values()
                .filter(|operation| operation.method == "host.agent_turn")
                .cloned()
                .collect();
            for operation in pending {
                let key = operation.idempotency_key.clone();
                let mut context = self.context();
                context.timeout_ms = Some(CALL_MS);
                let resolution = tokio::time::timeout(
                    Duration::from_millis(CALL_MS),
                    self.backend.reconcile(context, operation),
                )
                .await;
                match resolution {
                    Ok(Ok(OperationResolution::Succeeded(MutationResult::AgentTurn(receipt)))) => {
                        self.resources
                            .jobs
                            .entry(receipt.job_id.clone())
                            .or_insert(false);
                        self.resources.turn_jobs.insert(receipt.job_id);
                    }
                    Ok(Ok(OperationResolution::Rejected { .. })) => {}
                    _ => continue,
                }
                self.resources
                    .operations
                    .remove(&format!("host.agent_turn:{key}"));
                self.persist().await?;
            }
            Ok(())
        }

        pub(super) async fn collect_job_usage(&mut self, turns_only: bool) -> Result<()> {
            let pending: Vec<_> = self
                .resources
                .jobs
                .iter()
                .filter(|(id, done)| {
                    !**done && (!turns_only || self.resources.turn_jobs.contains(*id))
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in pending {
                // Interrupted usage reconciliation can recover usage from durable jobs.
                // Only the owning worker can publish the in-memory trace.
                let state = if turns_only {
                    self.poll_job(&id).await
                } else {
                    self.poll_job_with_trace(&id).await
                };
                let (status, usage) = match state {
                    Ok(Some(JobState::Completed(value))) => ("completed", value.usage),
                    Ok(Some(JobState::Failed(value))) => ("failed", value.usage),
                    _ => continue,
                };
                self.account_job(&id, &usage, status).await?;
            }
            Ok(())
        }

        pub(super) async fn check_usage_completeness(&mut self) -> Result<()> {
            let pending = self
                .resources
                .turn_jobs
                .iter()
                .any(|job| self.resources.jobs.get(job) != Some(&true))
                || self
                    .resources
                    .operations
                    .values()
                    .any(|operation| operation.method == "host.agent_turn");
            if pending {
                self.usage = self.ledger(RunManager::mark_usage_incomplete).await?;
            }
            Ok(())
        }

        pub(super) async fn account_job(
            &mut self,
            job: &str,
            usage: &BTreeMap<String, u64>,
            status: &str,
        ) -> Result<bool> {
            let count = |key: &str| usage.get(key).copied();
            let input = count("input_tokens").max(count("observed_input_tokens"));
            let output = count("output_tokens").max(count("observed_output_tokens"));
            let reported = count("total_tokens").max(count("tokens"));
            let observed = count("observed_total_tokens");
            let partial = observed.is_some()
                || usage.contains_key("observed_input_tokens")
                || usage.contains_key("observed_output_tokens");
            let known = reported.is_some() || (input.is_some() && output.is_some());
            let counts = platform_agent_acp::TurnUsage::new(
                input,
                output,
                reported.max(observed),
                !partial && (known || !self.resources.turn_jobs.contains(job)),
            );
            let incomplete = !counts.complete;
            if self.resources.jobs.get(job) == Some(&true) {
                return Ok(incomplete);
            }
            let delta = Usage {
                tokens: counts.counts().total_tokens,
                token_usage_incomplete: incomplete,
                cost_microunits: count("cost_microunits").unwrap_or_default(),
            };
            let data = json!({"job_id":job, "status":status,
                "kind":if self.resources.turn_jobs.contains(job) {"agent"} else {"exec"},
                "input_tokens":input,"output_tokens":output,
                "total_tokens":(!usage.is_empty()).then_some(delta.tokens),"token_usage_incomplete":incomplete,
                "observed_total_tokens":usage.get("observed_total_tokens"),
                "cached_tokens":usage.get("cached_tokens").or(usage.get("cache_read_input_tokens")),
                "cost_microunits":usage.get("cost_microunits")});
            let job_id = job.to_owned();
            self.usage = self
                .ledger(move |manager, id| manager.account_job_usage(id, &job_id, delta, data))
                .await?;
            self.resources.jobs.insert(job.into(), true);
            self.persist().await?;
            Ok(incomplete)
        }

        async fn poll_job(&self, job: &str) -> Result<Option<JobState>> {
            let mut context = self.context();
            context.timeout_ms = Some(100);
            match tokio::time::timeout(
                Duration::from_millis(100),
                self.backend.wait_job(context, job),
            )
            .await
            {
                Ok(result) => Ok(Some(result?)),
                Err(_) => Ok(None),
            }
        }

        async fn poll_job_with_trace(&self, job: &str) -> Result<Option<JobState>> {
            let mut state = self.poll_job(job).await?;
            if self.resources.turn_jobs.contains(job) {
                let trace = match &mut state {
                    Some(JobState::Completed(result)) => result.trace.take(),
                    Some(JobState::Failed(result)) => result.trace.take(),
                    _ => return Ok(state),
                };
                let job = job.to_owned();
                self.ledger(move |manager, id| manager.record_turn_trace(id, &job, trace))
                    .await?;
            }
            Ok(state)
        }

        pub(super) async fn jobs(&mut self, input: &mut Writer<ChildStdin>) -> Result<()> {
            let jobs: Vec<_> = self
                .resources
                .jobs
                .iter()
                .filter(|(_, done)| !**done)
                .map(|(id, _)| id.clone())
                .collect();
            for job in jobs {
                if let Some(activity) = self.backend.take_turn_activity(&job) {
                    self.event(EventPayload::Extension {
                        namespace: "agent".into(),
                        name: "turn_activity".into(),
                        version: "1".into(),
                        schema: "urn:xgovernor:agent:turn-activity:1".into(),
                        data: json!({"job_id": job, "model": activity.model, "tools": activity.tools}),
                    })
                    .await?;
                }
                let (method, call) = match self.poll_job_with_trace(&job).await? {
                    Some(JobState::Completed(value)) => {
                        let incomplete = self.account_job(&job, &value.usage, "completed").await?;
                        (
                            "host.job.completed",
                            JobNotification::Completed(JobEvent {
                                run_id: self.run_id.clone(),
                                job_id: job.clone(),
                                sequence: 2,
                                token_usage_incomplete: incomplete,
                                payload: value,
                            }),
                        )
                    }
                    Some(JobState::Failed(value)) => {
                        let incomplete = self.account_job(&job, &value.usage, "failed").await?;
                        (
                            "host.job.failed",
                            JobNotification::Failed(JobEvent {
                                run_id: self.run_id.clone(),
                                job_id: job.clone(),
                                sequence: 2,
                                token_usage_incomplete: incomplete,
                                payload: value,
                            }),
                        )
                    }
                    _ => continue,
                };
                self.event(EventPayload::Execution {
                    method: method.into(),
                    branch_id: None,
                    job_id: Some(job),
                    status: "terminal".into(),
                })
                .await?;
                send(
                    input,
                    json!(Notification {
                        jsonrpc: "2.0".into(),
                        call
                    }),
                )
                .await?;
            }
            Ok(())
        }
    }
}

mod candidates {
    use super::*;

    pub(super) struct SnapshotBinding {
        pub(super) state: String,
        pub(super) digest: Option<String>,
        submitted: bool,
    }

    impl Worker<'_> {
        pub(super) fn bind_snapshot(&mut self, id: String, state: &str) -> Result<()> {
            if let Some(prior) = self.candidates.get(&id) {
                return if prior.state == state {
                    Ok(())
                } else {
                    Err("candidate already bound to another snapshot".into())
                };
            }
            if id.is_empty()
                || state.is_empty()
                || self.clean_root.as_deref() == Some(state)
                || state == self.root
                || !self.resources.states.contains(state)
                || self.candidates.values().any(|other| other.state == state)
            {
                return Err("invalid candidate snapshot".into());
            }
            self.candidates.insert(
                id,
                SnapshotBinding {
                    state: state.into(),
                    submitted: false,
                    digest: None,
                },
            );
            Ok(())
        }

        pub(super) async fn algorithm_event(
            &mut self,
            sequence: u64,
            event: EventPayload,
            candidate: Option<CandidateUpdate>,
        ) -> Result<()> {
            let source = EventSource {
                source: "algorithm".into(),
                source_sequence: sequence,
            };
            if let EventPayload::Node {
                node_id,
                role,
                status,
                ..
            } = &event
            {
                if role == "solver" && status == "running" && node_id != "root" {
                    self.solvers.insert(node_id.clone());
                }
            }
            let candidate = candidate.or_else(|| {
                let node = event.scored_node()?;
                let binding = self.candidates.get(node)?;
                binding.submitted.then(|| CandidateUpdate {
                    candidate_id: node.into(),
                    state_ref: binding.state.clone(),
                    status: CandidateStatus::Scored,
                })
            });
            let Some(update) = candidate else {
                return self.record_event(source, event).await;
            };
            let binding = self
                .candidates
                .get_mut(&update.candidate_id)
                .ok_or("unknown candidate")?;
            if binding.state != update.state_ref || !event.matches_candidate(&update) {
                return Err("candidate snapshot mismatch".into());
            }
            if update.status == CandidateStatus::Scored || binding.submitted {
                // A retry must match both the event and its original candidate update.
                return self
                    .ledger(move |m, id| m.record_candidate(id, source, event, update, None))
                    .await;
            }
            binding.submitted = true;
            let state = &update.state_ref;
            let mut branch = None;
            let id = self.run_id.clone();
            let capture = if self.status().await? == RunStatus::Running {
                tokio::select! {
                    cancelled = wait_for_user_cancel(self.manager, &id) =>
                        cancelled.map(|_| PendingCapture::Omitted("cancelled")),
                    result = self.capture_pending(state, &mut branch) => result,
                }
            } else {
                Ok(PendingCapture::Omitted("cancelled"))
            };
            let recorded = match capture {
                Ok(capture) => {
                    let base = self.clean_root.clone().unwrap_or_else(|| self.root.clone());
                    if let PendingCapture::Patch(_, hash) | PendingCapture::Oversize(_, hash) =
                        &capture
                    {
                        self.candidates
                            .get_mut(&update.candidate_id)
                            .unwrap()
                            .digest = Some(hash.clone());
                    }
                    self.ledger(move |m, id| {
                        m.record_candidate(id, source, event, update, Some((capture, base)))
                    })
                    .await
                }
                Err(error) => Err(error),
            };
            if let Some(branch_id) = branch {
                let mut context = self.mutation("pending-release");
                context.call.timeout_ms = self.call_timeout("host.release");
                let request = ReleaseRequest {
                    context: context.clone(),
                    branch_id: branch_id.clone(),
                };
                let backend = self.capture_backend.clone();
                let released = self
                    .mutation_call("host.release", &context, &backend, backend.release(request))
                    .await?;
                if released["released"] != true {
                    return Err("pending branch release not confirmed".into());
                }
                self.resources.branches.remove(&branch_id);
                self.persist().await?;
            }
            recorded
        }

        async fn capture_pending(
            &mut self,
            state: &str,
            branch: &mut Option<String>,
        ) -> Result<PendingCapture> {
            let mut context = self.mutation("pending");
            context.call.timeout_ms = self.call_timeout("host.fork");
            let backend = self.capture_backend.clone();
            let inherit = !backend.capabilities().can_reset_history;
            let request = self
                .request
                .config
                .fork_request(context.clone(), state.into(), inherit);
            let fork = match self
                .mutation_call("host.fork", &context, &backend, backend.fork(request))
                .await
            {
                Ok(value) => serde_json::from_value::<Branch>(value)?,
                Err(e) => match e.downcast_ref::<BackendError>() {
                    Some(BackendError::Rejected { .. }) => {
                        return Ok(PendingCapture::Omitted("fork_failed"))
                    }
                    _ => return Err(e),
                },
            };
            let branch_id = branch.insert(fork.branch_id);
            let timeout = self.call_timeout("host.diff");
            let Ok(patch) = self
                .product_patch(
                    backend.as_ref(),
                    branch_id,
                    self.clean_root.as_deref().unwrap_or(&self.root),
                    timeout,
                )
                .await
            else {
                return Ok(PendingCapture::Omitted("extraction_failed"));
            };
            let limit = self.config.export_max_bytes;
            let secrets = self.manager.secrets.clone();
            self.blocking(move || Ok(PendingCapture::check(patch, limit, &secrets)))
                .await
        }
    }
}

async fn wait_for_user_cancel(manager: &RunManager, run_id: &str) -> Result<()> {
    let mut ticks = tokio::time::interval_at(
        tokio::time::Instant::now() + CONTROL_POLL_INTERVAL,
        CONTROL_POLL_INTERVAL,
    );
    loop {
        ticks.tick().await;
        let (manager, run_id) = (manager.clone(), run_id.to_owned());
        let status =
            tokio::task::spawn_blocking(move || manager.poll_run_status(&run_id)).await??;
        if status == RunStatus::Cancelling {
            return Ok(());
        }
    }
}

fn lifecycle_fields(method: &str, payload: &impl Serialize) -> Result<Value> {
    let mut value = serde_json::to_value(payload)?;
    if method == "plugin.completed" {
        if let Some(fields) = value.as_object_mut() {
            fields.remove("result");
        }
    }
    Ok(value)
}

async fn send(input: &mut Writer<ChildStdin>, value: Value) -> Result<()> {
    input.send(&value).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackendRegistration;
    use std::path::Path;

    #[derive(Default)]
    struct TestBackend {
        pending_timeout: Option<u64>,
        pending_root: Option<Arc<tokio::sync::Notify>>,
        turn_recovery: Option<TurnRecovery>,
        expected_role_options: Option<Value>,
        lease: Option<LeaseRenewals>,
        large_payloads: bool,
        archive_size: Option<u64>,
        product_diff: Option<&'static str>,
    }

    struct LeaseRenewals {
        own: orchestration_backend_own::OwnBackend,
        executor: std::thread::ThreadId,
        count: std::sync::atomic::AtomicUsize,
        started: tokio::sync::mpsc::UnboundedSender<OperationIdentity>,
        finish: tokio::sync::Notify,
        returned: std::sync::atomic::AtomicBool,
    }

    struct TurnRecovery {
        recover_receipt: bool,
        receipt_checks: std::sync::atomic::AtomicUsize,
    }

    const PRODUCT_PATCH: &str = concat!(
        "diff --git a/src/x.py b/src/x.py\n",
        "--- a/src/x.py\n+++ b/src/x.py\n@@ -1 +1 @@\n-x = 0\n+x = 1\n",
        "--- /dev/null\n+++ b/pkg/created.py\n@@ -0,0 +1 @@\n+value = 1\n",
        "diff --git a/pkg/__init__.py b/pkg/__init__.py\nnew file mode 100644\n",
    );

    #[async_trait::async_trait]
    impl ExecutionBackend for TestBackend {
        fn capabilities(&self) -> BackendCapabilities {
            BackendCapabilities {
                capabilities: if self.lease.is_some() {
                    [Capability::RenewRunLease].into()
                } else if self.expected_role_options.is_some() {
                    [Capability::AgentTurn].into()
                } else if self.large_payloads {
                    [
                        Capability::Fork,
                        Capability::FileRead,
                        Capability::Snapshot,
                        Capability::FileWrite,
                        Capability::AgentTurn,
                    ]
                    .into()
                } else {
                    [Capability::Snapshot].into()
                },
                network_policies: [NetworkPolicy::Offline].into(),
                isolation: Isolation::None,
                joint_snapshots: false,
                independent_branches: false,
                can_reset_history: false,
            }
        }
        async fn prepare_root(&self, request: PrepareRootRequest) -> BackendResult<Snapshot> {
            if let Some(started) = &self.pending_root {
                assert_eq!(request.context.call.timeout_ms, None);
                started.notify_one();
                return std::future::pending().await;
            }
            Ok(Snapshot {
                state_id: "root".into(),
                expires_at: "2099-01-01T00:00:00Z".into(),
            })
        }
        async fn reclaim_run(&self, _: ReclaimRunRequest) -> BackendResult<RunReclaimed> {
            Ok(RunReclaimed {
                status: ReclaimStatus::Complete,
                remaining: vec![],
                message: String::new(),
            })
        }
        async fn renew_run_lease(&self, request: RenewRunLeaseRequest) -> BackendResult<RunLease> {
            use std::{future::poll_fn, sync::atomic::Ordering, task::Poll};

            let lease = self.lease.as_ref().unwrap();
            assert_eq!(std::thread::current().id(), lease.executor);
            if lease.count.fetch_add(1, Ordering::SeqCst) != 2 {
                return Ok(RunLease {
                    expires_at: "2099-01-01T00:00:00Z".into(),
                });
            }

            let operation = OperationIdentity {
                run_id: request.context.call.run_id.clone(),
                method: "host.renew_run_lease".into(),
                idempotency_key: request.context.idempotency_key.clone(),
            };
            let mut renew = std::pin::pin!(lease.own.renew_run_lease(request));
            poll_fn(|cx| {
                // The first poll registers the operation and spawns its mutation on this runtime.
                assert!(renew.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            lease.started.send(operation).unwrap();
            lease.finish.notified().await;
            let result = renew.await;
            lease.returned.store(true, Ordering::SeqCst);
            result
        }
        async fn snapshot(&self, request: SnapshotRequest) -> BackendResult<Snapshot> {
            Ok(Snapshot {
                state_id: request.context.idempotency_key,
                expires_at: "2099-01-01T00:00:00Z".into(),
            })
        }
        async fn fork(&self, request: ForkRequest) -> BackendResult<Branch> {
            if !self.large_payloads {
                assert_eq!(request.context.call.timeout_ms, self.pending_timeout);
                assert!(
                    request.parent_state_id.starts_with("snapshot-")
                        || request.parent_state_id.ends_with(":solution")
                );
                assert_eq!(request.network_policy, NetworkPolicy::Offline);
            }
            Ok(Branch {
                branch_id: if self.large_payloads && request.parent_state_id == "root" {
                    "original".into()
                } else {
                    "fork".into()
                },
            })
        }
        async fn agent_turn(&self, request: AgentTurnRequest) -> BackendResult<JobReceipt> {
            if let Some(expected) = &self.expected_role_options {
                orchestration_backend_own::ROLE_OPTIONS.with(|options| {
                    assert_eq!(options.as_ref(), Some(expected));
                });
                return Ok(JobReceipt {
                    job_id: "writer".into(),
                    status: Accepted::Accepted,
                });
            }
            if self.large_payloads {
                assert_eq!(
                    request.input,
                    format!("{}\n{}", "a".repeat(600 * 1024), "b".repeat(600 * 1024))
                );
                return Ok(JobReceipt {
                    job_id: "selector".into(),
                    status: Accepted::Accepted,
                });
            }
            assert!(self.turn_recovery.is_some());
            Err(BackendError::OutcomeUnknown {
                operation: OperationIdentity {
                    run_id: request.context.call.run_id,
                    method: "host.agent_turn".into(),
                    idempotency_key: request.context.idempotency_key,
                },
                message: "lost receipt".into(),
            })
        }
        async fn cancel_job(&self, _: CancelJobRequest) -> BackendResult<CancelJobResponse> {
            unreachable!()
        }
        async fn inspect(&self, _: InspectRequest) -> BackendResult<Content> {
            unreachable!()
        }
        async fn exec(&self, _: ExecRequest) -> BackendResult<JobReceipt> {
            unreachable!()
        }
        async fn file_read(&self, request: FileReadRequest) -> BackendResult<FileContent> {
            use base64::{engine::general_purpose::STANDARD, Engine};
            assert!(self.large_payloads);
            assert_eq!(request.path, "oracle");
            assert_eq!(request.context.timeout_ms, None);
            Ok(FileContent {
                content_base64: STANDARD.encode(vec![0xff; 800 * 1024]),
            })
        }
        async fn file_write(&self, request: FileWriteRequest) -> BackendResult<FileWritten> {
            use base64::{engine::general_purpose::STANDARD, Engine};
            assert!(self.large_payloads);
            assert_eq!(request.path, "oracle");
            assert_eq!(request.context.call.timeout_ms, None);
            assert_eq!(request.context.idempotency_key, "write-oracle");
            let bytes = STANDARD.decode(request.content_base64).unwrap();
            assert_eq!(bytes, vec![0xff; 800 * 1024]);
            Ok(FileWritten {
                written_bytes: bytes.len() as u64,
            })
        }
        async fn release(&self, request: ReleaseRequest) -> BackendResult<Released> {
            assert_eq!(request.context.call.timeout_ms, self.pending_timeout);
            assert_eq!(request.branch_id, "fork");
            Ok(Released { released: true })
        }
        fn take_turn_activity(&self, job_id: &str) -> Option<TurnActivity> {
            (self.large_payloads && job_id == "selector").then(|| TurnActivity {
                model: Some("fixture-model".into()),
                tools: vec!["read".into()],
            })
        }
        async fn wait_job(&self, _: CallContext, job: &str) -> BackendResult<JobState> {
            if self.large_payloads {
                assert_eq!(job, "selector");
                return Ok(JobState::Completed(JobCompleted {
                    trace: None,
                    output: "partial".into(),
                    usage: BTreeMap::new(),
                    exit_code: None,
                    truncated: true,
                    outcome: Some(AgentTurnOutcome::ModelOutputLimit),
                }));
            }
            if job == "pending" {
                return Ok(JobState::Running);
            }
            assert!(self.turn_recovery.as_ref().unwrap().recover_receipt);
            assert_eq!(job, "recovered-job");
            Ok(JobState::Completed(JobCompleted {
                trace: None,
                output: String::new(),
                usage: [("total_tokens".into(), 1)].into(),
                exit_code: None,
                truncated: false,
                outcome: None,
            }))
        }
        async fn reconcile(
            &self,
            _: CallContext,
            operation: OperationIdentity,
        ) -> BackendResult<OperationResolution> {
            if let Some(recovery) = &self.turn_recovery {
                assert_eq!(operation.method, "host.agent_turn");
                assert_eq!(operation.idempotency_key, "original-turn");
                let prior = recovery
                    .receipt_checks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if recovery.recover_receipt && prior > 0 {
                    return Ok(OperationResolution::Succeeded(MutationResult::AgentTurn(
                        JobReceipt {
                            job_id: "recovered-job".into(),
                            status: Accepted::Accepted,
                        },
                    )));
                }
            }
            Ok(OperationResolution::Unknown)
        }
        async fn diff(&self, r: DiffRequest) -> BackendResult<Content> {
            assert_eq!(r.context.timeout_ms, self.pending_timeout);
            if self.pending_timeout.is_some() {
                assert!(r.base_state_id.ends_with(":task-root-clean"));
            }
            if let Some(diff) = self.product_diff {
                return Ok(Content {
                    content: diff.into(),
                });
            }
            Ok(Content {
                content: format!(
                    "{PRODUCT_PATCH}Binary files /dev/null and b/pkg/__pycache__/created.pyc differ\n\
                    --- /dev/null\n+++ b/build/cache.txt\n@@ -0,0 +1 @@\n+generated\n\
                    --- /dev/null\n+++ b/.xgovernor/verify.sh\n@@ -0,0 +1 @@\n+assert True\n"
                ),
            })
        }
        async fn export_workspace(
            &self,
            r: ExportWorkspaceRequest,
        ) -> BackendResult<WorkspaceExported> {
            assert_eq!(r.context.call.timeout_ms, None);
            if let Some(size) = self.archive_size {
                if r.max_bytes.is_none_or(|limit| size <= limit) {
                    std::fs::write(
                        Path::new(&r.run_directory).join(&r.path),
                        vec![0u8; size as usize],
                    )
                    .unwrap();
                    return Ok(WorkspaceExported {
                        size_bytes: size,
                        file_count: 0,
                        sha256: "0".repeat(64),
                    });
                }
            }
            let (code, message) = if self.archive_size.is_some() {
                (
                    ErrorCode::ExportTooLarge,
                    "complete workspace archive exceeds limit",
                )
            } else {
                (ErrorCode::DeadlineExceeded, "export timed out")
            };
            Err(BackendError::Rejected {
                code,
                message: message.into(),
            })
        }
    }

    #[test]
    fn remaining_resources_prevent_complete_cleanup() {
        let receipt = RunReclaimed {
            status: ReclaimStatus::Complete,
            remaining: vec![ResourceIdentity {
                kind: "branch".into(),
                id: "one".into(),
            }],
            message: String::new(),
        };
        assert_eq!(cleanup_status(&receipt), CleanupStatus::Unknown);
    }

    fn test_request(namespace: &str) -> StartRequest {
        serde_json::from_value(json!({
            "start_key":"test", "goal":"repair", "content":"",
            "code_source":{"kind":"snapshot","state_id":"root"},
            "config":{"network_policy":"offline",
                "backend":{"selection":"auto"}, "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
                "algorithm":{"namespace":namespace,"version":"1","schema":"v1","parameters":{}}},
            "approval":{}
        })).unwrap()
    }

    #[tokio::test]
    async fn worktree_cleanup_and_reap_remove_private_opencode_state_under_lock() -> Result<()> {
        use crate::config::{SolverAgentKind, SolverIdentity};
        use std::os::unix::fs::DirBuilderExt;

        let root = tempfile::tempdir()?;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":root.path(), "algorithms_dir":"unused",
            "backends":[{"kind":"worktree","driver":"own"}]
        }))?;
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            root.path(),
            vec![BackendRegistration {
                kind: BackendKind::Worktree,
                capabilities: backend.capabilities(),
            }],
        )?;
        let manager = manager.clone().with_admission(
            &config.backends[0],
            SolverIdentity {
                kind: SolverAgentKind::Opencode,
                executable: "opencode".into(),
                version: None,
                build_commit: None,
            },
            &manager,
        );
        let id = manager.start_run(test_request("fixture"))?.run_id;
        let dir = manager.run_directory(&id)?;
        let mut worker = Worker::new(
            &manager,
            &config,
            manager.claim(&id)?,
            backend,
            &id,
            dir.clone(),
        );
        let lock = orchestration_backend_own::lock_run(&dir)?.unwrap();
        let runtime = dir.join("opencode-abc123");
        let create = || std::fs::DirBuilder::new().mode(0o700).create(&runtime);
        create()?;
        assert_eq!(worker.cleanup().await, CleanupStatus::Complete);
        assert!(!runtime.exists());
        create()?;
        crate::entry::reap(&config).await?;
        assert!(runtime.is_dir());
        drop(lock);
        crate::entry::reap(&config).await?;
        assert!(!runtime.exists());
        Ok(())
    }

    #[tokio::test]
    async fn profile_without_roles_inherits_opencode_message_selection() -> Result<()> {
        let root = tempfile::tempdir()?;
        let selection = json!({"model":"provider/model","reasoning":"high"});
        let backend = Arc::new(TestBackend {
            expected_role_options: Some(json!({"profile":"writer","selection":selection})),
            ..Default::default()
        });
        let manager = RunManager::open(
            root.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let config = serde_json::from_value(json!({
            "runs_dir":root.path(), "algorithms_dir":"unused",
        }))?;
        let id = manager.start_run(test_request("fixture"))?.run_id;
        let mut worker = Worker::new(
            &manager,
            &config,
            manager.claim(&id)?,
            backend,
            &id,
            manager.run_directory(&id)?,
        );
        worker.message_selection = Some(selection);
        worker.resources.branches.insert("work".into());
        worker
            .dispatch(&json!({"method":"host.agent_turn","params":{
                "plugin_id":"fixture","run_id":id,"branch_id":"work","profile":"writer",
                "input":"repair","idempotency_key":"write"
            }}))
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn invalid_structured_notifications_are_rejected_before_persistence() -> Result<()> {
        let (_dir, manager, config, id) = patch_fixture();
        let mut worker = Worker::new(
            &manager,
            &config,
            manager.claim(&id)?,
            Arc::new(TestBackend::default()),
            &id,
            manager.run_directory(&id)?,
        );
        let progress = "plugin.progress";
        let state = snapshot(&mut worker, "a", 1).await?;
        let candidate = update("a", &state, CandidateStatus::Pending);
        let node = json!({"type":"node","payload":{
            "node_id":"a","parents":[],"role":"writer","status":"ready"
        }});
        let cases = [
            (
                progress,
                json!({"event":{"type":"lifecycle","payload":{
                    "status":"running","summary":"started","cleanup":"pending"
                }}}),
            ),
            (
                progress,
                json!({"event":{"type":"execution","payload":{
                    "method":"host.fork","status":"returned"
                }}}),
            ),
            (
                progress,
                json!({"event":{"type":"extension","payload":{
                    "namespace":"other","version":"1","schema":"v1","name":"step","data":{}
                }}}),
            ),
            (progress, json!({"candidate":candidate})),
            (progress, json!({"event":node,"summary":"ambiguous"})),
            ("plugin.started", json!({"event":node})),
        ];
        for (index, (method, mut params)) in cases.into_iter().enumerate() {
            let sequence = index as u64 + 2;
            params["plugin_id"] = json!("mcts");
            params["run_id"] = json!(id);
            params["sequence"] = json!(sequence);
            let event = serde_json::from_value(params.clone())?;
            assert!(
                worker.notification(method, event, "v1").await.is_err(),
                "{method} {params}"
            );
            assert!(!manager.has_algorithm_event(&id, sequence)?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn patch_filter_drains_large_stderr_and_keeps_only_a_safe_tail() -> Result<()> {
        let input = format!(
            "password={}\n{}\nAuthorization: Bearer private\nfailed",
            "a".repeat(2_000_000),
            "详情\n".repeat(20_000)
        );
        let tail = StderrTail::read(input.as_bytes(), &[]).await?;
        assert!(tail.truncated && tail.text.len() <= STDERR_TAIL_BYTES);
        assert!(tail.text.ends_with("failed") && !tail.text.contains("private"));
        let line = format!("{}final diagnostic", "x".repeat(100_000));
        let tail = StderrTail::read(line.as_bytes(), &[]).await?;
        assert!(tail.truncated && tail.text.ends_with("final diagnostic"));
        Ok(())
    }

    #[tokio::test]
    async fn missing_sqlite_reaches_the_run_failure_without_other_stderr() -> Result<()> {
        let root = tempfile::tempdir()?;
        let python = std::env::var("XGOVERNOR_TEST_PYTHON").unwrap_or_else(|_| "python3".into());
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":root.path(), "algorithms_dir":root.path(), "python_executable":python,
        }))?;
        let entry = config.algorithm_entry("mcts")?;
        std::fs::create_dir(entry.parent().unwrap())?;
        let script = r#"import sys
print("private detail", file=sys.stderr)
sys.modules["_sqlite3"] = None
from xgovernor_mcts.bridge.managed import main
main()
"#;
        std::fs::write(entry, script)?;
        let backend = Arc::new(TestBackend::default());
        let registration = BackendRegistration {
            kind: BackendKind::E2b,
            capabilities: backend.capabilities(),
        };
        let manager = RunManager::open(root.path(), vec![registration])?;
        let run_id = manager.start_run(test_request("mcts"))?.run_id;
        execute(&manager, &config, backend, &run_id).await?;
        let result = manager.result_run(ResultRequest { run_id })?;
        let message = result.failure.unwrap().message;
        for expected in ["sqlite3", &python, "xg-go check"] {
            assert!(message.contains(expected), "{message}");
        }
        assert!(!message.contains("private detail"));
        Ok(())
    }

    #[tokio::test]
    async fn completed_run_drains_stderr_without_waiting_for_inherited_writer() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plugin = root.path().join("fixture");
        std::fs::create_dir(&plugin)?;
        let control = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let program = format!(
            r#"
import json, subprocess, sys
def send(**message):
    print(json.dumps(dict(jsonrpc="2.0", **message)), flush=True)
init = json.loads(input())
send(id=init["id"], result=dict(api_version="mcts.rpc.v1", plugin_version="1",
    required_host_capabilities=[], optional_host_capabilities=[]))
start = json.loads(input())
params = start["params"]
send(id=start["id"], result=dict(run_id=params["run_id"], status="accepted"))
child = subprocess.Popen([sys.executable, "-c", """
import socket, sys
with socket.create_connection(("127.0.0.1", {})) as control:
    print("background diagnostic", file=sys.stderr, flush=True)
    print("ready", flush=True)
    control.recv(1)
"""], stdout=subprocess.PIPE, start_new_session=True)
assert child.stdout.readline() == b"ready\n"
print("partial line", end="", file=sys.stderr, flush=True)
send(method="plugin.completed", params=dict(run_id=params["run_id"], plugin_id=params["plugin_id"],
    sequence=1, result=dict(status="completed", summary="product ready", stop_reason="completed")))
"#,
            control.local_addr()?.port()
        );
        std::fs::write(plugin.join("__main__.py"), program)?;
        let backend = Arc::new(TestBackend::default());
        let runs = root.path().join("runs");
        let manager = RunManager::open(
            &runs,
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let request = test_request("fixture");
        let id = manager.start_run(request)?.run_id;
        let config = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":root.path(),
        }))?;
        tokio::time::timeout(Duration::from_secs(15), async {
            tokio::try_join!(execute(&manager, &config, backend, &id), async {
                let (socket, _) = control.accept().await?;
                Ok(socket)
            })
        })
        .await??;
        assert_eq!(
            manager
                .result_run(ResultRequest { run_id: id.clone() })?
                .run
                .status,
            RunStatus::Completed
        );
        let directory = manager.run_directory(&id)?;
        assert_eq!(
            std::fs::read_to_string(directory.join("algorithm.stderr"))?,
            "background diagnostic\npartial line"
        );
        let events = std::fs::read_to_string(directory.join("events.jsonl"))?;
        let last: Value = serde_json::from_str(events.lines().last().unwrap())?;
        assert_eq!(last["payload"]["name"], "algorithm_stderr");
        assert_eq!(last["payload"]["data"]["writer_open"], true);
        Ok(())
    }

    async fn run_sdk_plugin(root: &Path, goal: String, body: &str) -> Result<(RunManager, String)> {
        let plugin = root.join("fixture");
        std::fs::create_dir(&plugin)?;
        std::os::unix::fs::symlink(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../sdk"),
            plugin.join("xgovernor_sdk"),
        )?;
        let start = r#"
import json
import os
import sys
from pathlib import Path
from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_sdk.protocol import notification, result
from xgovernor_sdk.stdio_transport import StdioTransport

transport = StdioTransport()
init = transport.recv()
transport.send(result(init["id"], {"api_version": "mcts.rpc.v1", "plugin_version": "1",
    "required_host_capabilities": [], "optional_host_capabilities": []}, method="plugin.initialize"))
start = transport.recv()
params = start["params"]
assert "search" not in params
assert json.loads(Path(os.environ["XGOVERNOR_TASK_RUNTIME"]).read_text())["request"]["goal"] == params["goal"]
identity = {key: params[key] for key in ("plugin_id", "run_id")}
transport.send(result(start["id"], {"run_id": params["run_id"], "status": "accepted"}, method="plugin.start"))
host = RpcHostCapabilities(transport, **identity, granted=set(params["granted_capabilities"]))
branch = host.fork(params["root_state_id"], timeout_ms=None, idempotency_key="fork")["branch_id"]
"#;
        std::fs::write(plugin.join("__main__.py"), start.to_owned() + body)?;
        let backend = Arc::new(TestBackend {
            large_payloads: true,
            ..Default::default()
        });
        let runs = root.join("runs");
        let manager = RunManager::open(
            &runs,
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let mut request = test_request("fixture");
        request.goal = goal;
        let id = manager.start_run(request)?.run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":root,
            "python_executable":std::env::var("XGOVERNOR_TEST_PYTHON").unwrap_or_else(|_| "python3".into()),
        }))?;
        execute(&manager, &config, backend, &id).await?;
        let done = manager.result_run(ResultRequest { run_id: id.clone() })?;
        assert_eq!(done.run.status, RunStatus::Completed, "{:?}", done.failure);
        Ok((manager, id))
    }

    #[tokio::test]
    async fn external_plugin_submits_candidates_without_search_parameters() -> Result<()> {
        let root = tempfile::tempdir()?;
        let body = r#"
assert params["plugin_id"] == "fixture"
for i, name in enumerate(["first", "second"]):
    state = host.snapshot(branch, timeout_ms=None, idempotency_key=f"freeze-{i}", candidate_id=name)
    candidate = {"candidate_id": name, "state_ref": state["state_id"], "status": "pending"}
    transport.send(notification("plugin.progress", {**identity, "sequence": i+1, "candidate": candidate,
        "event": {"type": "node", "payload": {"node_id": name, "role": "writer",
                                              "parents": [], "status": "ready"}}}))
transport.send(notification("plugin.progress", {**identity, "sequence": 3,
    "candidate": {**candidate, "status": "scored"},
    "event": {"type": "score", "payload": {"node_id": name, "metrics": {"cost": 2.5},
                                           "evaluation_version": "cost-1"}}}))
transport.send(notification("plugin.progress", {**identity, "sequence": 4,
    "event": {"type": "selection", "payload": {"candidate_ids": [], "reason": "none eligible"}}}))
transport.send(notification("plugin.progress", {**identity, "sequence": 5,
    "event": {"type": "artifact", "payload": {"reference": {
        "artifact_id": "report", "kind": "record", "media_type": "text/plain"}}}}))
transport.send(notification("plugin.completed", {**identity, "sequence": 6, "result": {
    "status": "completed", "answer": "token=private-answer", "summary": "password=private-answer", "stop_reason": "completed",
    "selected_candidate_id": None, "candidates": [], "evidence": [], "apply_plan": None,
    "limitations": [],
}}))
"#;
        let (manager, id) = run_sdk_plugin(root.path(), "repair".into(), body).await?;
        let directory = manager.run_directory(&id)?;
        let events = std::fs::read_to_string(directory.join("events.jsonl"))?;
        assert!(events.contains("none eligible"));
        assert!(events.contains(r#""artifact_id":"report""#));
        let selection = std::fs::read_to_string(directory.join("selection.json"))?;
        assert!(selection.contains("password=[REDACTED]"));
        assert!(!selection.contains("private-answer"));
        assert!(!events.contains(r#""candidate":"#));
        assert!(events.contains(r#""role":"writer""#));
        assert!(events.contains(r#""cost":2.5"#));
        let out = root.path().join("pending.json");
        assert!(manager.export_pending(&id, "second", &out, None).is_err());
        manager.export_pending(&id, "first", &out, None)?;
        let saved: Value = serde_json::from_slice(&std::fs::read(out)?)?;
        assert_eq!(saved["patch"], PRODUCT_PATCH);
        Ok(())
    }

    #[tokio::test]
    async fn sdk_and_worker_deliver_large_messages_with_no_workload_limits() -> Result<()> {
        let root = tempfile::tempdir()?;
        let body = r#"
assert params["goal"] == "修" * 400_000
oracle = bytes([255]) * (800 * 1024)
assert host.file_write(branch, "oracle", oracle, timeout_ms=None, idempotency_key="write-oracle") == len(oracle)
assert host.file_read(branch, "oracle", timeout_ms=None) == oracle
receipt = host.agent_turn(branch, "a" * (600 * 1024) + "\n" + "b" * (600 * 1024),
                          timeout_ms=None, idempotency_key="select")
job = host.jobs.get(params["run_id"], receipt["job_id"])
while job.status != "completed":
    host.peer.dispatch(transport.recv())
assert job.outcome == "model_output_limit" and job.truncated and job.output == "partial"
report = "Authorization: Bearer secret-fixture\n" + "详情" * 200_000
print("stderr-head\n" + report + "\nstderr-tail", file=sys.stderr)
transport.send(notification("plugin.progress", {**identity, "sequence": 1, "summary": report}))
transport.send(notification("plugin.completed", {**identity, "sequence": 2, "result": {
    "status": "completed", "answer": "答" * 400_000, "summary": "selected", "stop_reason": "completed",
    "selected_candidate_id": None, "candidates": [], "evidence": [], "apply_plan": None,
    "limitations": [str(i) for i in range(10)],
}}))
"#;
        let (manager, id) = run_sdk_plugin(root.path(), "修".repeat(400_000), body).await?;
        let done = manager.result_run(ResultRequest { run_id: id.clone() })?;
        let result = done.result.unwrap();
        assert_eq!(result.answer, "答".repeat(400_000));
        assert_eq!(result.limitations.len(), 10);
        let directory = manager.run_directory(&id)?;
        let events = std::fs::read_to_string(directory.join("events.jsonl"))?;
        let activity = events
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<serde_json::Result<Vec<_>>>()?
            .into_iter()
            .find(|event| event["payload"]["name"] == "turn_activity")
            .expect("worker publishes the current turn activity");
        assert_eq!(
            activity["payload"]["data"],
            json!({
                "job_id": "selector", "model": "fixture-model", "tools": ["read"]
            })
        );
        assert!(events.contains("Authorization: Bearer [REDACTED]"));
        let stderr = std::fs::read_to_string(directory.join("algorithm.stderr"))?;
        assert!(stderr.contains("stderr-head") && stderr.contains("stderr-tail"));
        assert!(stderr.contains(&"详情".repeat(200_000)));
        assert!(stderr.contains("Authorization: Bearer [REDACTED]"));
        assert!(!stderr.contains("secret-fixture") && !events.contains("stderr-head"));
        assert!(events.contains(&format!(r#""bytes":{}"#, stderr.len())));
        assert!(events.contains("algorithm.stderr"));
        assert!(events.contains(&"详情".repeat(200_000)));
        assert!(!events.contains("secret-fixture"));
        assert!(!events.contains(&"答".repeat(400_000)));
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn stopped_adapter_turns_reach_search_and_require_a_scored_artifact() -> Result<()> {
        let (_directory, run) = run_worktree_plugin(
            include_str!("../tests/fixtures/stopped_turn_search.py"),
            fixture_agent(),
        )
        .await?;
        let patch = std::fs::read_to_string(run.join("selected.patch"))?;
        assert!(patch.lines().any(|line| line == "+verified"));
        assert!(!patch.lines().any(|line| line == "+unverified"));
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn rejected_acp_export_isolates_one_solver_and_allows_complete_cleanup() -> Result<()> {
        use platform_agent_acp::AcpRuntime;
        use platform_agent_xiaoo::XiaooRuntime;
        use std::os::unix::fs::PermissionsExt;

        let agent = tempfile::tempdir()?;
        let executable = agent.path().join("xiaoo");
        std::fs::write(
            &executable,
            include_str!("../tests/fixtures/reject_export.py"),
        )?;
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))?;
        let runtime = AcpRuntime::new(XiaooRuntime::with_executable(executable));
        let (_directory, run) = run_worktree_plugin(
            include_str!("../tests/fixtures/stopped_turn_search.py"),
            Arc::new(runtime),
        )
        .await?;
        let selection: Value = serde_json::from_slice(&std::fs::read(run.join("selection.json"))?)?;
        assert_eq!(selection["selected_candidate_id"], "root/c1");
        assert_eq!(selection["candidates"][0]["score"], 1.0);
        assert!(selection["limitations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| {
                let reason = item.as_str().unwrap();
                reason.contains("root/c0")
                    && reason.contains("host.snapshot")
                    && reason.contains("-32000")
            }));
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn concurrent_permissions_follow_reply_ids_within_one_turn() -> Result<()> {
        let plugin = r#"
import json

def send(**message):
    print(json.dumps(dict(jsonrpc="2.0", **message)), flush=True)

def receive():
    return json.loads(input())

init = receive()
send(id=init["id"], result=dict(api_version="mcts.rpc.v1", plugin_version="1",
    required_host_capabilities=["fork", "agent_turn"], optional_host_capabilities=[]))
start = receive()
params = start["params"]
identity = {key: params[key] for key in ("plugin_id", "run_id")}
send(id=start["id"], result=dict(run_id=params["run_id"], status="accepted"))
send(id=1, method="host.fork", params=dict(**identity, idempotency_key="fork",
    parent_state_id=params["root_state_id"]))
branch = receive()["result"]["branch_id"]
send(id=2, method="host.agent_turn", params=dict(**identity, idempotency_key="turn",
    branch_id=branch, input="write both files", tool_policy={"write": "ask"}))
job = receive()["result"]["job_id"]
assert receive()["method"] == "host.job.started"
requests = [receive(), receive()]
for request in reversed(requests):
    assert request["method"] == "plugin.permission"
    tool = request["params"]
    assert (tool["run_id"], tool["branch_id"], tool["job_id"]) == (params["run_id"], branch, job)
    decision = "allow" if tool["paths"] == ["first"] else "reject"
    send(id=request["id"], result={"decision": decision})
done = receive()
assert done["method"] == "host.job.completed" and done["params"]["job_id"] == job
assert done["params"]["outcome"] == "policy_rejected"
assert json.loads(done["params"]["output"]) == [True, False]
send(method="plugin.completed", params=dict(**identity, sequence=1,
    result=dict(status="completed", summary="done", stop_reason="completed")))
"#;
        tokio::time::timeout(
            Duration::from_secs(30),
            run_worktree_plugin(plugin, fixture_agent()),
        )
        .await??;
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn fixture_agent() -> Arc<dyn platform_contracts_agent::AgentRuntime> {
        use platform_contracts_agent::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct FixtureAgent {
            turns: AtomicUsize,
            workspaces: Mutex<BTreeMap<String, PathBuf>>,
        }

        #[async_trait::async_trait]
        impl AgentRuntime for FixtureAgent {
            fn supports_tool_policy(&self) -> bool {
                true
            }
            fn runtime_kind(&self) -> &str {
                "fixture"
            }
            fn capabilities(&self) -> BTreeSet<RuntimeCapability> {
                BTreeSet::new()
            }
            async fn start(
                &self,
                request: RuntimeStartRequest,
                context: RuntimeExecutionContext,
            ) -> std::result::Result<(), RuntimeError> {
                let root = context.operation_backend.paths().workspace_root().0.clone();
                self.workspaces
                    .lock()
                    .unwrap()
                    .insert(request.runtime_id, root.into());
                Ok(())
            }
            async fn attach(
                &self,
                _: &str,
                _: RuntimeExecutionContext,
            ) -> std::result::Result<(), RuntimeError> {
                Ok(())
            }
            async fn stop(&self, id: &str) -> std::result::Result<(), RuntimeError> {
                self.workspaces.lock().unwrap().remove(id);
                Ok(())
            }
            async fn check_alive(&self, id: &str) -> std::result::Result<bool, RuntimeError> {
                Ok(self.workspaces.lock().unwrap().contains_key(id))
            }
            async fn export_state(
                &self,
                _: &str,
            ) -> std::result::Result<RuntimeStateSnapshot, RuntimeError> {
                RuntimeStateSnapshot::try_new(self.runtime_kind(), 1, &())
            }
            async fn submit_turn(
                &self,
                request: RuntimeTurnRequest,
            ) -> std::result::Result<RuntimeEventReceiver, RuntimeError> {
                let (sender, receiver) = tokio::sync::mpsc::channel(2);
                if request.ext.contains_key("tool_policy") {
                    let policy = platform_execution::ToolPolicyContext::from_turn(&request)?;
                    let root = self.workspaces.lock().unwrap()[&request.runtime_id].clone();
                    tokio::spawn(async move {
                        let write = async |path: &str| {
                            let decision = policy
                                .decide(ToolPermission {
                                    category: ToolCategory::Write,
                                    title: "write".into(),
                                    paths: vec![path.into()],
                                })
                                .await;
                            if decision == PermissionDecision::Allow {
                                std::fs::write(root.join(path), b"data").unwrap();
                            }
                            decision
                        };
                        let (first, second) = tokio::join!(write("first"), write("second"));
                        let files = ["first", "second"].map(|name| root.join(name).exists());
                        sender
                            .send(RuntimeEvent::OutputDelta {
                                stream_id: "assistant".into(),
                                sequence: 1,
                                delta: json!(files).to_string(),
                            })
                            .await
                            .unwrap();
                        let outcome = if [first, second].contains(&PermissionDecision::Reject) {
                            RuntimeTurnOutcome::PolicyRejected
                        } else {
                            RuntimeTurnOutcome::Complete
                        };
                        sender
                            .send(RuntimeEvent::Completed {
                                outcome,
                                usage: RuntimeUsage::default(),
                                trace: None,
                            })
                            .await
                            .unwrap();
                    });
                    return Ok(receiver);
                }
                let turn = self.turns.fetch_add(1, Ordering::SeqCst);
                let output = match turn {
                    0 => "unusable step-limited reply",
                    1 => "truncated model reply",
                    _ => "partial output from the failed turn",
                };
                sender
                    .try_send(RuntimeEvent::OutputDelta {
                        stream_id: "assistant".into(),
                        sequence: 1,
                        delta: output.into(),
                    })
                    .unwrap();
                let usage = RuntimeUsage {
                    input_tokens: 1,
                    output_tokens: 1,
                    total_tokens: 2,
                };
                let terminal = match turn {
                    0 => {
                        let product =
                            self.workspaces.lock().unwrap()[&request.runtime_id].join("answer.txt");
                        std::fs::write(product, b"unverified\n").unwrap();
                        RuntimeEvent::Completed {
                            outcome: RuntimeTurnOutcome::MaxTurns,
                            usage,
                            trace: None,
                        }
                    }
                    1 => {
                        let product =
                            self.workspaces.lock().unwrap()[&request.runtime_id].join("answer.txt");
                        std::fs::write(product, b"verified\n").unwrap();
                        RuntimeEvent::Completed {
                            outcome: RuntimeTurnOutcome::ModelOutputLimit,
                            usage,
                            trace: None,
                        }
                    }
                    _ => RuntimeEvent::Failed {
                        error: RuntimeFailure {
                            code: "fixture_failed".into(),
                            message: "provider stopped".into(),
                            retryable: false,
                            details: Value::Null,
                        },
                        usage,
                        trace: None,
                    },
                };
                sender.try_send(terminal).unwrap();
                Ok(receiver)
            }
            async fn answer_interaction(
                &self,
                _: RuntimeInteractionRequest,
            ) -> std::result::Result<(), RuntimeError> {
                unreachable!()
            }
            async fn cancel(
                &self,
                _: RuntimeCancelRequest,
            ) -> std::result::Result<(), RuntimeError> {
                Ok(())
            }
        }

        Arc::new(FixtureAgent::default())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    async fn run_worktree_plugin(
        script: &str,
        runtime: Arc<dyn platform_contracts_agent::AgentRuntime>,
    ) -> Result<(tempfile::TempDir, PathBuf)> {
        use platform_contracts_sandbox::ProviderKind;
        use platform_sandbox::{
            quota::{InstanceManager, InstanceManagerConfig},
            worktree::{WorktreeConfig, WorktreeIsolation, WorktreeProvider},
            SqliteProviderInstanceLedger,
        };

        let directory = tempfile::tempdir()?;
        let plugin = directory.path().join("fixture");
        let source = directory.path().join("source");
        let state = directory.path().join("state");
        for path in [&plugin, &source, &state] {
            std::fs::create_dir(path)?;
        }
        let orchestration = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        for (package, code) in [
            ("sdk", "sdk"),
            ("tasks", "tasks"),
            ("mcts", "algorithms/mcts"),
        ] {
            std::os::unix::fs::symlink(
                orchestration.join(code),
                plugin.join(format!("xgovernor_{package}")),
            )?;
        }
        std::fs::write(plugin.join("__main__.py"), script)?;
        let git = |args: &[&str]| -> Result<String> {
            let output = std::process::Command::new("git")
                .current_dir(&source)
                .args(args)
                .output()?;
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            Ok(String::from_utf8(output.stdout)?.trim().into())
        };
        git(&["init", "-q"])?;
        git(&[
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "user.name=Test",
            "commit",
            "--allow-empty",
            "-qm",
            "root",
        ])?;
        let provider = Arc::new(WorktreeProvider::open(
            WorktreeConfig {
                state_dir: state.clone(),
                source_repository: source.clone(),
            },
            WorktreeIsolation::None,
            &[],
        )?);
        let instances = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            Arc::new(SqliteProviderInstanceLedger::open_in_memory()?),
            ProviderKind("worktree".into()),
            InstanceManagerConfig::new(8),
        ));
        let grants: BTreeSet<_> = [
            Capability::PrepareRoot,
            Capability::RenewRunLease,
            Capability::ReclaimRun,
            Capability::ExportWorkspace,
            Capability::Fork,
            Capability::Snapshot,
            Capability::AgentTurn,
            Capability::FileRead,
            Capability::Diff,
            Capability::Release,
        ]
        .into();
        let runs = directory.path().join("runs");
        let manager = RunManager::open(
            &runs,
            vec![BackendRegistration {
                kind: BackendKind::Worktree,
                capabilities: BackendCapabilities {
                    capabilities: grants.clone(),
                    isolation: Isolation::Workspace,
                    network_policies: [NetworkPolicy::AllowInternet].into(),
                    joint_snapshots: true,
                    independent_branches: true,
                    can_reset_history: true,
                },
            }],
        )?;
        let mut request = test_request("fixture");
        request.config.network_policy = NetworkPolicy::AllowInternet;
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(2)),
        ]);
        let id = manager.start_run(request)?.run_id;
        let repository = "https://example.invalid/fixture.git";
        let own = orchestration_backend_own::OwnBackend::open_worktree(
            &state.join("backend.sqlite"),
            runtime,
            instances,
            "fixture".into(),
            CallContext {
                plugin_id: "fixture".into(),
                run_id: id.clone(),
                timeout_ms: None,
            },
            grants,
            NetworkPolicy::AllowInternet,
            None,
            Default::default(),
            provider,
            repository.into(),
        )?;
        let config = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":directory.path(),
            "python_executable":std::env::var("XGOVERNOR_TEST_PYTHON").unwrap_or_else(|_| "python3".into()),
        }))?;
        let request = claim(&manager, &id).await?.unwrap();
        let root = RootDescription {
            environment: EnvironmentRef::Template("fixture".into()),
            workspace: WorkspaceSource::Git {
                repository: repository.into(),
                commit: git(&["rev-parse", "HEAD"])?,
            },
            working_directory: "/testbed".into(),
            network_policy: NetworkPolicy::AllowInternet,
        };
        execute_claimed(&manager, &config, Arc::new(own), &id, request, Some(root)).await?;
        let result = manager.result_run(ResultRequest { run_id: id.clone() })?;
        assert_eq!(
            result.run.status,
            RunStatus::Completed,
            "{:?}",
            result.failure
        );
        assert_eq!(result.run.cleanup, CleanupStatus::Complete);
        Ok((directory, manager.run_directory(&id)?))
    }

    #[test]
    fn recording_limit_keeps_the_task_result_and_last_written_sequence() -> Result<()> {
        let (_dir, manager, _, id) = patch_fixture();
        manager.claim(&id)?;
        let directory = manager.run_directory(&id)?;
        let tape = RecordingBackend::open(
            Arc::new(TestBackend::default()),
            &id,
            &directory,
            Some(1024),
            Arc::default(),
        )?;
        for _ in 0..10 {
            tape.capabilities();
        }
        let result = serde_json::from_value(
            json!({"answer":"ready","summary":"done","stop_reason":"completed","artifacts":[],"limitations":[]}),
        )?;
        manager.finish_execution(
            &id,
            ExecutionOutcome::Completed(result),
            CleanupStatus::Complete,
            Some(&tape),
        )?;
        let reply = manager.result_run(ResultRequest { run_id: id.clone() })?;
        assert_eq!(reply.run.status, RunStatus::Completed);
        assert!(reply.failure.is_none());
        assert_eq!(reply.result.unwrap().answer, "ready");
        let page = manager.status_run(StatusRequest {
            run_id: id,
            after_sequence: 0,
            limit: 100,
        })?;
        assert_eq!(page.run, reply.run);
        let report = page
            .events
            .iter()
            .find_map(|row| match &row.event {
                EventPayload::Extension { name, data, .. } if name == "execution_recording" => {
                    Some(data)
                }
                _ => None,
            })
            .unwrap();
        let written = std::fs::read_to_string(directory.join("execution-recording.raw.jsonl"))?;
        assert_eq!(report["complete"], false);
        assert_eq!(report["reason"], "size_limit");
        assert_eq!(report["last_sequence"], written.lines().count());
        Ok(())
    }

    #[tokio::test]
    async fn failed_plugin_diagnostics_stay_redacted_in_records_and_export() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plugin = root.path().join("fixture");
        std::fs::create_dir(&plugin)?;
        std::fs::write(
            plugin.join("__main__.py"),
            r#"
import json
def emit(**fields):
    print(json.dumps({"jsonrpc": "2.0", **fields}), flush=True)
init = json.loads(input())
emit(id=init["id"], result={"api_version":init["params"]["supported_api_versions"][0],
     "plugin_version":"1", "required_host_capabilities":[], "optional_host_capabilities":[]})
start = json.loads(input())["params"]
identity = {key:start[key] for key in ("run_id", "plugin_id")}
emit(method="plugin.progress", params={**identity, "sequence":1, "summary":"Author output: db_password=fictional-progress-value"})
emit(method="plugin.failed", params={**identity, "sequence":2, "failure":{"code":"failed", "message":"api_key=fictional-failure-value"}})
"#,
        )?;
        let backend = Arc::new(TestBackend::default());
        let runs = root.path().join("runs");
        let manager = RunManager::open(
            &runs,
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let request = test_request("fixture");
        let id = manager.start_run(request)?.run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":root.path(), "record_execution":true
        }))?;
        execute(&manager, &config, backend, &id).await?;
        let export = root.path().join("export.json");
        manager.export_run(&id, &export, None)?;
        let record: Value = serde_json::from_slice(&std::fs::read(&export)?)?;
        assert_eq!(record["run"]["status"], "failed");
        assert!(record["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["payload"]["name"] == "execution_recording"
                && event["payload"]["data"]["complete"] == true));
        assert!(record["failure"]["message"]
            .as_str()
            .unwrap()
            .contains("[REDACTED]"));
        let directory = manager.run_directory(&id)?;
        for path in [
            export,
            directory.join("failure.json"),
            directory.join("events.jsonl"),
            directory.join("execution-recording.raw.jsonl"),
            runs.join("runs.sqlite"),
        ] {
            let bytes = std::fs::read(path)?;
            assert!(!String::from_utf8_lossy(&bytes).contains("fictional-"));
        }

        Ok(())
    }

    #[tokio::test]
    async fn supervised_exit_before_claim_settles_the_run_and_keeps_its_public_request(
    ) -> Result<()> {
        let root = tempfile::tempdir()?;
        let manager = RunManager::open(
            root.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: TestBackend::default().capabilities(),
            }],
        )?;
        let mut request = test_request("fixture");
        request.goal = "Use sample-deployment-secret in the fixture".into();
        request.content = request.goal.clone();
        let admitted = manager.with_secrets(vec!["sample-deployment-secret".into()]);
        let run_id = admitted.start_run(request.clone())?.run_id;
        assert_eq!(manager.request(&run_id)?, request);
        let service = crate::service::Service {
            manager: manager.clone(),
            configuration: root.path().join("config"),
            executable: "false".into(),
        };
        service.supervise_worker(&run_id).await?;
        service.supervise_worker(&run_id).await?;
        let reader = RunManager::open_read_only(root.path())?;
        let page = reader.status_run(StatusRequest {
            run_id: run_id.clone(),
            after_sequence: 0,
            limit: 10,
        })?;
        assert_eq!(page.run.status, RunStatus::Interrupted);
        assert_eq!(page.run.cleanup, CleanupStatus::Unknown);
        assert_eq!(page.events.len(), 2, "exactly one interruption event");
        let projected: Value = serde_json::from_slice(&std::fs::read(
            manager.run_directory(&run_id)?.join("config.json"),
        )?)?;
        let output = root.path().join("export.json");
        reader
            .with_secrets(vec!["Use".into()])
            .export_run(&run_id, &output, None)?;
        let exported: Value = serde_json::from_slice(&std::fs::read(output)?)?;
        let goal = "[REDACTED] [REDACTED] in the fixture";
        assert_eq!(exported["request"]["goal"], goal);
        assert_eq!(projected["goal"], "Use [REDACTED] in the fixture");
        assert_eq!(projected["content"], projected["goal"]);
        Ok(())
    }

    #[test]
    fn long_runs_restore_the_projection_at_a_completed_page_boundary() -> Result<()> {
        use orchestration_contract::event::RunEvent;
        use orchestration_query::{display::Settings, MAX_PAGE_SIZE};

        let root = tempfile::tempdir()?;
        let manager = RunManager::open(
            root.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: TestBackend::default().capabilities(),
            }],
        )?;
        let id = manager.start_run(test_request("fixture"))?.run_id;
        manager.claim(&id)?;
        let size = u64::from(MAX_PAGE_SIZE);
        let events = manager.run_directory(&id)?.join("events.jsonl");
        for seq in 3..=2 * size + 1 {
            if seq == size {
                use std::io::Write;
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(&events)?
                    .write_all(b"{torn")?;
            }
            manager.record_event(
                &id,
                EventSource {
                    source: "algorithm".into(),
                    source_sequence: seq,
                },
                EventPayload::Score {
                    node_id: "candidate".into(),
                    evaluation_version: "1".into(),
                    metrics: [("score".into(), seq as f64)].into(),
                },
            )?;
        }
        let rows = std::fs::read_to_string(events)?;
        for (index, line) in rows.lines().enumerate() {
            let event: RunEvent = serde_json::from_str(line)?;
            assert_eq!(event.sequence, index as u64 + 1);
        }
        assert_eq!(rows.lines().count() as u64, 2 * size + 1);
        let layout = Settings {
            height: 2,
            width: 12,
        };
        let state = json!(manager.follow_checkpoint(&id, size + 1, &layout)?.unwrap());
        assert_eq!(state["cursor"], size);
        assert_eq!(state["scores"]["candidate"][1], size as f64);
        Ok(())
    }

    #[test]
    fn cancellation_and_failure_follow_terminal_commit_order() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let manager = RunManager::open(
            dir.path(),
            vec![BackendRegistration {
                kind: BackendKind::Docker,
                capabilities: TestBackend::default().capabilities(),
            }],
        )?;
        for (key, cleanup) in [
            ("before-claim", CleanupStatus::Complete),
            ("before-commit", CleanupStatus::Complete),
            ("initialization", CleanupStatus::Complete),
            ("unconfirmed", CleanupStatus::Unknown),
            ("after-commit", CleanupStatus::Complete),
        ] {
            let mut request = test_request("test");
            request.start_key = key.into();
            let run_id = manager.start_run(request)?.run_id;
            let cancel = || {
                manager.cancel_run(CancelRequest {
                    run_id: run_id.clone(),
                    reason: "stop now".into(),
                })
            };
            if key == "before-claim" {
                cancel()?;
            }
            manager.claim(&run_id)?;
            if key != "after-commit" {
                cancel()?;
            }
            if key == "initialization" {
                manager.fail_initialization(&run_id, "init", "startup failed".into())?;
            } else {
                let outcome = ExecutionOutcome::Failed {
                    message: "execution failed".into(),
                    result: None,
                };
                manager.finish_execution(&run_id, outcome, cleanup.clone(), None)?;
            }
            let reply = cancel()?;
            let terminal = manager.result_run(ResultRequest { run_id })?;
            assert_eq!(reply.status, terminal.run.status);
            assert_eq!(terminal.run.cleanup, cleanup);
            if key == "after-commit" || cleanup != CleanupStatus::Complete {
                assert_eq!(reply.status, RunStatus::Failed);
                assert_eq!(terminal.failure.unwrap().message, "execution failed");
            } else {
                assert!(reply.effective);
                assert_eq!(reply.status, RunStatus::Cancelled);
                assert_eq!(terminal.run.summary, "stop now");
                assert!(terminal.failure.is_none());
                let result = terminal.result.unwrap();
                assert_eq!(result.summary, terminal.run.summary);
                assert_eq!(result.stop_reason, "user_cancelled");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_reclaims_a_run_during_unbounded_host_work() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let started = Arc::new(tokio::sync::Notify::new());
        let backend = Arc::new(TestBackend {
            pending_root: Some(started.clone()),
            ..Default::default()
        });
        let manager = RunManager::open(
            dir.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":dir.path(), "algorithms_dir":dir.path(),
        }))?;
        let request = test_request("test");
        let run_id = manager.start_run(request)?.run_id;
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::try_join!(execute(&manager, &config, backend, &run_id), async {
                started.notified().await;
                manager.cancel_run(CancelRequest {
                    run_id: run_id.clone(),
                    reason: "stop".into(),
                })?;
                Ok(())
            })
        })
        .await??;
        let result = manager.result_run(ResultRequest { run_id })?;
        assert_eq!(result.run.status, RunStatus::Cancelled);
        assert_eq!(result.run.summary, "stop");
        assert_eq!(result.run.cleanup, CleanupStatus::Complete);
        Ok(())
    }

    #[tokio::test]
    async fn token_usage_keeps_the_observed_lower_bound_and_marks_missing_data() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            dir.path().join("runs"),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir": dir.path().join("runs"), "algorithms_dir": dir.path(),
        }))?;
        let request = test_request("test");
        let run_id = manager.start_run(request.clone())?.run_id;
        manager.claim(&run_id)?;
        let mut worker = Worker::new(
            &manager,
            &config,
            request,
            backend,
            &run_id,
            manager.run_directory(&run_id)?,
        );
        assert!(
            !worker
                .account_job("command", &BTreeMap::new(), "completed")
                .await?
        );
        assert!(!worker.usage.token_usage_incomplete);
        worker
            .resources
            .turn_jobs
            .extend(["partial".into(), "missing".into()]);
        let observed = [("observed_total_tokens".into(), 17)].into();
        assert!(
            worker
                .account_job("partial", &observed, "completed")
                .await?
        );
        assert!(
            worker
                .account_job("partial", &observed, "completed")
                .await?
        );
        assert!(
            worker
                .account_job("missing", &BTreeMap::new(), "completed")
                .await?
        );
        let contradictory = [
            ("input_tokens".into(), 10),
            ("output_tokens".into(), 5),
            ("total_tokens".into(), 3),
        ]
        .into();
        assert!(
            worker
                .account_job("conflict", &contradictory, "failed")
                .await?
        );
        assert_eq!(worker.usage.tokens, 32);
        assert!(worker.usage.token_usage_incomplete);
        let jobs: Vec<Value> = std::fs::read_to_string(worker.directory.join("events.jsonl"))?
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["payload"].clone())
            .filter(|event| event["name"] == "job_usage")
            .map(|event| event["data"].clone())
            .collect();
        assert_eq!(jobs.len(), 4);
        assert_eq!(jobs[1]["total_tokens"], 17);
        assert!(jobs[1]["cost_microunits"].is_null());
        assert_eq!(jobs[3]["run_usage"], json!(worker.usage));
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn lease_renews_during_usage_accounting_and_stops_after_the_mutation() -> Result<()> {
        use std::{future::poll_fn, sync::atomic::Ordering, task::Poll};

        use orchestration_backend_own::OwnBackend;
        use platform_contracts_sandbox::ProviderKind;
        use platform_sandbox::{
            e2b::E2bProvider,
            quota::{InstanceManager, InstanceManagerConfig},
            SqliteProviderInstanceLedger,
        };
        use tokio::sync::{mpsc, oneshot, Notify};

        let dir = tempfile::tempdir()?;
        let runs = dir.path().join("runs");
        let manager = RunManager::open(
            &runs,
            vec![BackendRegistration {
                kind: BackendKind::Docker,
                capabilities: TestBackend::default().capabilities(),
            }],
        )?;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir": runs, "algorithms_dir": dir.path(), "lease_ttl_ms": 600,
        }))?;
        let request = test_request("test");
        let run_id = manager.start_run(request.clone())?.run_id;
        manager.claim(&run_id)?;
        let provider = Arc::new(E2bProvider::new());
        let own = OwnBackend::open(
            &dir.path().join("backend.sqlite"),
            Arc::new(platform_agent_acp::AcpRuntime::new(
                xg_opencode_acp::OpenCodeAgent::new("unused"),
            )),
            Arc::new(InstanceManager::new(
                provider.clone(),
                provider,
                Arc::new(SqliteProviderInstanceLedger::open_in_memory()?),
                ProviderKind("e2b".into()),
                InstanceManagerConfig::new(1),
            )),
            json!({}),
            "lease-test".into(),
            CallContext {
                run_id: run_id.clone(),
                plugin_id: "test".into(),
                timeout_ms: Some(CALL_MS),
            },
            [Capability::RenewRunLease].into(),
            NetworkPolicy::Offline,
            None,
            Default::default(),
        )?;
        let (started, mut operations) = mpsc::unbounded_channel();
        let backend = Arc::new(TestBackend {
            lease: Some(LeaseRenewals {
                own,
                executor: std::thread::current().id(),
                count: Default::default(),
                started,
                finish: Notify::new(),
                returned: Default::default(),
            }),
            ..Default::default()
        });
        let directory = manager.run_directory(&run_id)?;
        let mut worker = Worker::new(
            &manager,
            &config,
            request,
            backend.clone(),
            &run_id,
            directory.clone(),
        );
        let observed = [("total_tokens".into(), 1)].into();
        let context = worker.context();

        // An independent writer holds SQLite's write lock until both renewals have started.
        let (locked, ready) = oneshot::channel();
        let (unlock, hold) = std::sync::mpsc::channel();
        let holder = tokio::task::spawn_blocking(move || -> Result<()> {
            let connection = rusqlite::Connection::open(runs.join("runs.sqlite"))?;
            connection.execute_batch("BEGIN IMMEDIATE")?;
            locked
                .send(())
                .map_err(|_| "test stopped waiting for the lock")?;
            hold.recv_timeout(Duration::from_secs(4))?;
            connection.execute_batch("COMMIT")?;
            Ok(())
        });
        ready.await?;

        // Usage accounting must yield while the writer still holds the lock.
        let writes = worker.writes.clone();
        let mut account = std::pin::pin!(worker.account_job("candidate", &observed, "completed"));
        poll_fn(|cx| {
            assert!(account.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(!holder.is_finished());
        assert!(writes.try_lock().is_err());
        let confirm = async {
            let monitor = Heartbeat::start(backend.clone(), context.clone(), config.lease_ttl_ms)
                .await?
                .monitor()
                .unwrap();
            let operation = tokio::time::timeout(Duration::from_secs(3), operations.recv())
                .await?
                .ok_or("renewal did not start")?;
            assert!(!holder.is_finished());
            assert!(writes.try_lock().is_err());
            let lease = backend.lease.as_ref().unwrap();
            assert_eq!(lease.count.load(Ordering::SeqCst), 3);
            let mut stop = std::pin::pin!(monitor.stop());
            poll_fn(|cx| {
                assert!(stop.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            lease.finish.notify_one();
            stop.await?;
            assert!(lease.returned.load(Ordering::SeqCst));
            assert_eq!(lease.count.load(Ordering::SeqCst), 3);
            assert!(matches!(
                lease.own.reconcile(context, operation).await?,
                OperationResolution::Succeeded(MutationResult::RenewRunLease(_))
            ));
            unlock.send(())?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        };
        tokio::try_join!(account, confirm)?;
        holder.await??;
        let usage: Usage = serde_json::from_slice(&std::fs::read(directory.join("usage.json"))?)?;
        assert_eq!(usage.tokens, 1);
        Ok(())
    }

    #[tokio::test]
    async fn unsettled_turns_mark_usage_partial_on_cleanup_and_recovery() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            dir.path(),
            vec![BackendRegistration {
                kind: BackendKind::Docker,
                capabilities: backend.capabilities(),
            }],
        )?;
        let config = serde_json::from_value(json!({
            "runs_dir": dir.path(), "algorithms_dir": "unused",
        }))?;
        for operation in [false, true] {
            for interrupted in [false, true] {
                let mut request = test_request("test");
                request.start_key = format!("turn-{operation}-{interrupted}");
                let id = manager.start_run(request.clone())?.run_id;
                let directory = manager.run_directory(&id)?;
                let mut worker = Worker::new(
                    &manager,
                    &config,
                    request,
                    backend.clone(),
                    &id,
                    directory.clone(),
                );
                if operation {
                    worker.resources.operations.insert(
                        "host.agent_turn:pending".into(),
                        OperationIdentity {
                            run_id: id.clone(),
                            method: "host.agent_turn".into(),
                            idempotency_key: "pending".into(),
                        },
                    );
                } else {
                    worker.resources.jobs.insert("pending".into(), false);
                    worker.resources.turn_jobs.insert("pending".into());
                }
                worker.persist().await?;
                let usage = if interrupted {
                    manager.worker_exited(&id)?;
                    reconcile_interrupted_usage(&manager, &config, backend.clone(), &id).await?
                } else {
                    manager.claim(&id)?;
                    assert_eq!(worker.cleanup().await, CleanupStatus::Complete);
                    worker.usage
                };
                assert!(usage.token_usage_incomplete);
                let saved: Usage =
                    serde_json::from_slice(&std::fs::read(directory.join("usage.json"))?)?;
                assert_eq!(saved, usage);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_worker_can_reconcile_usage() -> Result<()> {
        const CHILD_RUN: &str = "XG_TEST_INTERRUPTED_USAGE_RUN";
        const CHILD_DIR: &str = "XG_TEST_INTERRUPTED_USAGE_DIR";
        let temporary = tempfile::tempdir()?;
        let root =
            std::env::var_os(CHILD_DIR).map_or_else(|| temporary.path().to_owned(), PathBuf::from);
        let backend = Arc::new(TestBackend {
            turn_recovery: Some(TurnRecovery {
                recover_receipt: true,
                receipt_checks: std::sync::atomic::AtomicUsize::new(1),
            }),
            ..Default::default()
        });
        let manager = RunManager::open(
            &root,
            vec![BackendRegistration {
                kind: BackendKind::Docker,
                capabilities: backend.capabilities(),
            }],
        )?;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":root, "algorithms_dir":"unused",
        }))?;
        if let Ok(run_id) = std::env::var(CHILD_RUN) {
            let mut worker = Worker::new(
                &manager,
                &config,
                manager.claim(&run_id)?,
                backend,
                &run_id,
                manager.run_directory(&run_id)?,
            );
            let key = "original-turn";
            let context = MutationContext {
                call: worker.context(),
                idempotency_key: key.into(),
            };
            worker
                .mutation_call(
                    "host.agent_turn",
                    &context,
                    &worker.backend.clone(),
                    std::future::ready(Ok(JobReceipt {
                        job_id: "recovered-job".into(),
                        status: Accepted::Accepted,
                    })),
                )
                .await?;
            std::future::pending::<()>().await;
            return Ok(());
        }

        let run_id = manager.start_run(test_request("test"))?.run_id;
        let directory = manager.run_directory(&run_id)?;
        let journal_path = directory.join("execution.json");
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "worker::tests::interrupted_worker_can_reconcile_usage",
            ])
            .env(CHILD_RUN, &run_id)
            .env(CHILD_DIR, &root)
            .kill_on_drop(true)
            .spawn()?;
        let initial = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(data) = std::fs::read(&journal_path) {
                    let journal: Resources = serde_json::from_slice(&data)?;
                    if journal.jobs.contains_key("recovered-job") {
                        break Ok::<_, Box<dyn std::error::Error + Send + Sync>>(journal);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        assert!(
            reconcile_interrupted_usage(&manager, &config, backend.clone(), &run_id)
                .await
                .is_err()
        );
        child.start_kill()?;
        assert_eq!(child.wait().await?.signal(), Some(libc::SIGKILL));
        let read_usage = || {
            serde_json::from_slice::<Usage>(&std::fs::read(directory.join("usage.json")).unwrap())
                .unwrap()
        };

        manager.reconcile_interruption(&run_id)?;
        for _ in 0..2 {
            crate::store::atomic_json(&journal_path, &initial)?;
            let usage =
                reconcile_interrupted_usage(&manager, &config, backend.clone(), &run_id).await?;
            assert_eq!(
                usage,
                Usage {
                    tokens: 1,
                    ..Usage::default()
                }
            );
            assert_eq!(read_usage(), usage);
        }
        let record = manager.result_run(ResultRequest { run_id })?;
        assert_eq!(record.usage, read_usage());
        let events = std::fs::read_to_string(directory.join("events.jsonl"))?;
        assert_eq!(events.matches(r#""name":"job_usage""#).count(), 1);
        let summary = record.run;
        assert_eq!(summary.status, RunStatus::Interrupted);
        assert_eq!(summary.cleanup, CleanupStatus::Unknown);
        Ok(())
    }

    fn test_python_site(root: &std::path::Path) -> Result<(PathBuf, PathBuf)> {
        let virtualenv = root.join("venv");
        assert!(std::process::Command::new("python3")
            .args(["-m", "venv", "--without-pip"])
            .arg(&virtualenv)
            .status()?
            .success());
        let python = virtualenv.join("bin/python3");
        let site = std::process::Command::new(&python)
            .args([
                "-I",
                "-c",
                "import sysconfig; print(sysconfig.get_path('purelib'))",
            ])
            .output()?;
        assert!(site.status.success());
        let site = PathBuf::from(std::str::from_utf8(&site.stdout)?.trim());
        Ok((python, site))
    }

    fn patch_fixture() -> (tempfile::TempDir, RunManager, Configuration, String) {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let (python, site) = test_python_site(directory.path()).unwrap();
        let orchestration = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        for (source, package) in [("tasks", "xgovernor_tasks"), ("sdk", "xgovernor_sdk")] {
            symlink(orchestration.join(source), site.join(package)).unwrap();
        }
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            directory.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )
        .unwrap();
        let mut request = test_request("mcts");
        request
            .config
            .algorithm
            .parameters
            .insert("task".into(), json!({"mode": "generic"}));
        let run_id = manager.start_run(request).unwrap().run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":directory.path(), "algorithms_dir":"unused",
            "python_executable":python,
        }))
        .unwrap();
        (directory, manager, config, run_id)
    }

    fn update(node: &str, state: &str, status: CandidateStatus) -> CandidateUpdate {
        CandidateUpdate {
            candidate_id: node.into(),
            state_ref: state.into(),
            status,
        }
    }

    fn stage(node: &str, state: &str) -> EventPayload {
        EventPayload::Extension {
            namespace: "mcts".into(),
            version: "1".into(),
            schema: "urn:xgovernor:mcts:events:1".into(),
            name: "node_stage".into(),
            data: json!({"stage":"pending_score","node_id":node,"state_ref":state}),
        }
    }

    async fn snapshot(worker: &mut Worker<'_>, node: &str, seq: u64) -> Result<String> {
        let key = format!("{}:{node}:solution", worker.run_id);
        worker.resources.branches.insert(node.into());
        if worker.clean_root.is_none() {
            worker
                .dispatch(&json!({"method":"host.snapshot","params":{
                    "run_id":worker.run_id,"plugin_id":"mcts","branch_id":node,
                    "idempotency_key":format!("{}:task-root-clean",worker.run_id)
                }}))
                .await?;
        }
        worker
            .algorithm_event(
                seq,
                EventPayload::Node {
                    node_id: node.into(),
                    role: "solver".into(),
                    status: "running".into(),
                    parents: vec!["root".into()],
                },
                None,
            )
            .await?;
        worker
            .dispatch(&json!({"method":"host.snapshot","params":{
                "run_id":worker.run_id,"plugin_id":"mcts","branch_id":node,"idempotency_key":key,
                "candidate_id":node
            }}))
            .await?;
        Ok(key)
    }

    #[tokio::test]
    async fn pending_patch_survives_worker_death_and_reclamation() -> Result<()> {
        if let Ok(settings) = std::env::var("PENDING_TEST_CONFIG") {
            let config: Configuration = serde_json::from_str(&settings)?;
            let manager = RunManager::open(&config.runs_dir, vec![])?;
            let id = std::env::var("PENDING_TEST_ID")?;
            let mut worker = Worker::new(
                &manager,
                &config,
                manager.claim(&id)?,
                Arc::new(TestBackend::default()),
                &id,
                manager.run_directory(&id)?,
            );
            worker.root = "root".into();
            let state = snapshot(&mut worker, "root/c1", 1).await?;
            worker
                .algorithm_event(
                    2,
                    stage("root/c1", &state),
                    Some(update("root/c1", &state, CandidateStatus::Pending)),
                )
                .await?;
            assert!(!worker.resources.branches.contains("fork"));
            assert_eq!(worker.cleanup().await, CleanupStatus::Complete);
            unsafe { libc::raise(libc::SIGKILL) };
            unreachable!()
        }
        let (dir, manager, config, id) = patch_fixture();
        let status = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "worker::tests::pending_patch_survives_worker_death_and_reclamation",
            ])
            .env("PENDING_TEST_CONFIG", serde_json::to_string(&config)?)
            .env("PENDING_TEST_ID", &id)
            .status()
            .await?;
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        manager.reconcile_interruption(&id)?;
        let out = dir.path().join("candidate.json");
        RunManager::open_read_only(dir.path())?.export_pending(&id, "root/c1", &out, None)?;
        let candidate: Value = serde_json::from_slice(&std::fs::read(out)?)?;
        assert_eq!(candidate["patch"], PRODUCT_PATCH);
        for name in ["selection.json", "selected.patch", "workspace.tar"] {
            assert!(!manager.run_directory(&id)?.join(name).exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn pending_snapshots_are_bound_once_and_removed_by_scoring() -> Result<()> {
        let (dir, manager, mut config, id) = patch_fixture();
        config.limits.host_operation_timeout_ms = Some(5_000);
        let mut w = Worker::new(
            &manager,
            &config,
            manager.claim(&id)?,
            Arc::new(TestBackend {
                pending_timeout: config.limits.host_operation_timeout_ms,
                ..Default::default()
            }),
            &id,
            manager.run_directory(&id)?,
        );
        let a = snapshot(&mut w, "a", 1).await?;
        let b = snapshot(&mut w, "b", 2).await?;
        for node in ["root", "author", "b"] {
            assert!(w
                .algorithm_event(
                    3,
                    stage(node, &a),
                    Some(update(node, &a, CandidateStatus::Pending))
                )
                .await
                .is_err());
        }
        w.algorithm_event(
            3,
            stage("a", &a),
            Some(update("a", &a, CandidateStatus::Pending)),
        )
        .await?;
        w.algorithm_event(
            4,
            stage("b", &b),
            Some(update("b", &b, CandidateStatus::Pending)),
        )
        .await?;
        assert!(w
            .algorithm_event(
                3,
                stage("a", &a),
                Some(update("a", &a, CandidateStatus::Scored))
            )
            .await
            .is_err());
        assert!(w.bind_snapshot("a".into(), &b).is_err());
        assert!(w.bind_snapshot("alias".into(), &b).is_err());
        let mutations = w.next_key;
        w.algorithm_event(
            3,
            stage("a", &a),
            Some(update("a", &a, CandidateStatus::Pending)),
        )
        .await?;
        assert!(w
            .algorithm_event(
                3,
                stage("b", &b),
                Some(update("b", &b, CandidateStatus::Pending))
            )
            .await
            .is_err());
        let evaluation = EventPayload::Extension {
            namespace: "mcts".into(),
            version: "1".into(),
            schema: "urn:xgovernor:mcts:events:1".into(),
            name: "evaluation".into(),
            data: json!({"node_id":"a","state_ref":a,"purpose":"solver","score":0,"revision":0,"feedback":""}),
        };
        w.algorithm_event(
            5,
            evaluation,
            Some(update("a", &a, CandidateStatus::Scored)),
        )
        .await?;
        w.algorithm_event(
            3,
            stage("a", &a),
            Some(update("a", &a, CandidateStatus::Pending)),
        )
        .await?;
        assert_eq!(w.next_key, mutations);
        let db = rusqlite::Connection::open(dir.path().join("runs.sqlite"))?;
        let remaining: String = db.query_row(
            "SELECT group_concat(node_id) FROM pending_candidates",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(remaining, "b");
        w.algorithm_event(
            6,
            EventPayload::Score {
                node_id: "b".into(),
                metrics: BTreeMap::new(),
                evaluation_version: "v1".into(),
            },
            Some(update("b", &b, CandidateStatus::Scored)),
        )
        .await?;
        manager.finish(&id, RunStatus::Failed, CleanupStatus::Complete, None)?;
        for node in ["a", "b"] {
            let error = manager
                .export_pending(&id, node, &dir.path().join(node), None)
                .unwrap_err();
            assert!(error.to_string().contains("already scored"), "{error}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn scored_archive_is_frozen_bounded_and_verified() -> Result<()> {
        let (dir, mut manager, config, original) = patch_fixture();
        let mut request = manager.request(&original)?;
        request.start_key = "archive".into();
        manager.candidate_archive_max_bytes = Some(PRODUCT_PATCH.len() as u64);
        let id = manager.start_run(request)?.run_id;
        manager.candidate_archive_max_bytes = None;
        let mut w = Worker::new(
            &manager,
            &config,
            manager.claim(&id)?,
            Arc::new(TestBackend::default()),
            &id,
            manager.run_directory(&id)?,
        );
        let out = dir.path().join("review.json");
        for (i, node) in ["pending", "other", "winner"].into_iter().enumerate() {
            let seq = 10 * i as u64 + 1;
            let state = snapshot(&mut w, node, seq).await?;
            w.algorithm_event(
                seq + 1,
                stage(node, &state),
                Some(update(node, &state, CandidateStatus::Pending)),
            )
            .await?;
            if i == 0 {
                continue;
            }
            let evaluation = EventPayload::Extension {
                namespace: "mcts".into(),
                version: "1".into(),
                schema: "urn:xgovernor:mcts:events:1".into(),
                name: "evaluation".into(),
                data: json!({"node_id":node,"state_ref":state,"purpose":"solver","score":0}),
            };
            for _ in 0..2 {
                w.algorithm_event(
                    seq + 2,
                    evaluation.clone(),
                    Some(update(node, &state, CandidateStatus::Scored)),
                )
                .await?;
            }
            w.algorithm_event(
                seq + 3,
                EventPayload::Score {
                    node_id: node.into(),
                    metrics: BTreeMap::new(),
                    evaluation_version: "v0".into(),
                },
                None,
            )
            .await?;
        }
        assert!(manager.export_candidate(&id, "other", &out, None).is_err());
        w.algorithm_event(
            40,
            EventPayload::Selection {
                candidate_ids: vec!["winner".into()],
                reason: "best".into(),
            },
            None,
        )
        .await?;
        manager.finish(&id,RunStatus::Completed,CleanupStatus::Complete,Some(serde_json::from_value(json!({
            "summary":"done","answer":"","stop_reason":"completed","selected_candidate_id":"winner",
            "artifacts":[],"limitations":[]
        }))?))?;
        let record = dir.path().join("record.json");
        manager.export_run(&id, &record, None)?;
        let text = std::fs::read_to_string(record)?;
        assert!(!text.contains(PRODUCT_PATCH.lines().next().unwrap()));
        let exported: Value = serde_json::from_str(&text)?;
        let statuses: Vec<_> = exported["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["payload"]["name"] == "candidate_retention")
            .map(|e| e["payload"]["data"]["status"].clone())
            .collect();
        assert_eq!(statuses, vec![json!("retained"), json!("capacity")]);
        assert!(manager.export_pending(&id, "other", &out, None).is_err());
        assert!(manager
            .export_candidate(&id, "pending", &out, None)
            .is_err());
        assert!(manager.export_candidate(&id, "winner", &out, None).is_err());
        assert!(manager
            .export_candidate(&id, "other", &out, Some(1))
            .is_err());
        manager.export_pending(&id, "pending", &dir.path().join("pending.json"), None)?;
        manager.export_candidate(&id, "other", &out, None)?;
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(&out)?)?["patch"],
            PRODUCT_PATCH
        );
        assert!(manager.export_candidate(&id, "other", &out, None).is_err());
        let db = rusqlite::Connection::open(dir.path().join("runs.sqlite"))?;
        db.execute(
            "UPDATE events SET event=json_set(event,'$.payload.data.score_source_sequence',14)
            WHERE source='candidate_retention' AND source_sequence=12",
            [],
        )?;
        assert!(manager
            .export_candidate(&id, "other", &dir.path().join("damaged"), None)
            .is_err());
        Ok(())
    }

    #[test]
    fn pending_capture_rejects_unusable_patches_without_rewriting_them() {
        assert!(
            matches!(PendingCapture::check(PRODUCT_PATCH.as_bytes().to_vec(), Some(6), &[]),
            PendingCapture::Oversize(size,_) if size==PRODUCT_PATCH.len() as u64)
        );
        for (text, limit, reason) in [
            ("", None, "empty"),
            ("+password=example", None, "sensitive"),
            (
                "Binary files a/file and b/file differ",
                None,
                "binary_summary",
            ),
            ("not a patch", None, "unparseable"),
        ] {
            let capture = PendingCapture::check(text.as_bytes().to_vec(), limit, &[]);
            assert!(matches!(capture, PendingCapture::Omitted(r) if r == reason));
        }
    }

    #[test]
    fn candidate_insert_failure_rolls_back_the_event() -> Result<()> {
        let (dir, manager, _, id) = patch_fixture();
        manager.claim(&id)?;
        let db = rusqlite::Connection::open(dir.path().join("runs.sqlite"))?;
        db.execute_batch(
            "CREATE TRIGGER reject AFTER INSERT ON pending_candidates
            BEGIN SELECT RAISE(FAIL, 'write failure'); END;",
        )?;
        let source = EventSource {
            source: "algorithm".into(),
            source_sequence: 1,
        };
        assert!(manager
            .record_candidate(
                &id,
                source,
                stage("a", "s"),
                update("a", "s", CandidateStatus::Pending),
                Some((PendingCapture::Omitted("empty"), "root".into()))
            )
            .is_err());
        assert!(!manager.has_algorithm_event(&id, 1)?);
        assert_eq!(
            db.query_row("SELECT count(*) FROM pending_candidates", [], |r| r
                .get::<_, u64>(0))?,
            0
        );
        Ok(())
    }

    #[tokio::test]
    async fn delivery_failure_preserves_the_selected_product_patch() {
        let (_directory, manager, mut config, run_id) = patch_fixture();
        config.limits.host_operation_timeout_ms = Some(5_000);
        let backend = Arc::new(TestBackend::default());
        let mut worker = Worker::new(
            &manager,
            &config,
            manager.claim(&run_id).unwrap(),
            backend,
            &run_id,
            manager.run_directory(&run_id).unwrap(),
        );
        worker.root = "root".into();
        worker.resources.branches.insert("selected".into());
        let selection = json!({"summary":"selected", "answer":"answer", "stop_reason":"node_budget",
            "selected_candidate_id":"node", "branch_id":"selected", "official_report":{"resolved":true}});
        let outcome = worker.deliver(selection.clone()).await.unwrap();
        manager
            .finish_execution(&run_id, outcome, CleanupStatus::Unknown, None)
            .unwrap();
        let terminal = manager.result_run(ResultRequest { run_id }).unwrap();
        assert_eq!(terminal.run.status, RunStatus::Failed);
        let failure = terminal.failure.unwrap();
        assert!(failure.message.contains("export timed out"), "{failure:?}");
        let result = terminal.result.unwrap();
        assert_eq!(result.selected_candidate_id.as_deref(), Some("node"));
        assert_eq!(result.answer, "answer");
        assert_eq!(result.stop_reason, "node_budget");
        assert_eq!(
            std::fs::read_to_string(worker.directory.join("selected.patch")).unwrap(),
            PRODUCT_PATCH
        );
        assert_eq!(
            result
                .artifacts
                .iter()
                .map(|a| a.artifact_id.as_str())
                .collect::<Vec<_>>(),
            ["selection.json", "events.jsonl", "selected.patch"]
        );
        assert!(result
            .limitations
            .iter()
            .any(|s| s.contains("export timed out")));
        assert_eq!(
            serde_json::from_slice::<Value>(
                &std::fs::read(worker.directory.join("selection.json")).unwrap()
            )
            .unwrap(),
            {
                let mut expected = selection;
                expected["limitations"] = serde_json::to_value(&result.limitations).unwrap();
                expected
            }
        );
        let error = worker
            .filter_selected_patch("invalid patch")
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("backend workspace diff is not a unified patch"));
    }

    #[tokio::test]
    async fn archive_limit_requires_a_complete_product_patch() {
        const BINARY: &str = "Binary files a/image.png and b/image.png differ\n";
        const MIXED: &str = concat!(
            "diff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -1 +1 @@\n-old\n+new\n",
            "Binary files /dev/null and b/image.png differ\n",
        );
        const TEXT: &str = concat!(
            "--- a/old\n+++ /dev/null\n@@ -1 +0,0 @@\n-old\n",
            "--- /dev/null\n+++ b/new\n@@ -0,0 +1 @@\n+Binary files a/x and b/x differ\n",
        );
        const TRUNCATED: &str = "--- a/x\n+++ b/x\n@@ -1 +1 @@\n-old\n";
        for (limit, product_diff, expected_status) in [
            (None, None, RunStatus::Completed),
            (Some(2048), None, RunStatus::Completed),
            (Some(1024), Some(BINARY), RunStatus::Completed),
            // The default fixture includes a binary cache excluded by the task filter.
            (Some(1023), None, RunStatus::Completed),
            (Some(1023), Some(""), RunStatus::Completed),
            (Some(1023), Some(TEXT), RunStatus::Completed),
            (Some(1023), Some(BINARY), RunStatus::Failed),
            (Some(1023), Some(MIXED), RunStatus::Failed),
            (
                Some(1023),
                Some("Binary files a/old.bin and /dev/null differ\n"),
                RunStatus::Failed,
            ),
            (
                Some(1023),
                Some(concat!(
                    "diff --git a/img b/img\nindex 1234567..7654321 100644\n",
                    "Binary files a/img and b/img differ\n",
                )),
                RunStatus::Failed,
            ),
            (Some(1023), Some(TRUNCATED), RunStatus::Failed),
        ] {
            let omitted = limit.is_some_and(|limit| limit < 1024);
            let (_directory, manager, mut config, run_id) = patch_fixture();
            config.export_max_bytes = limit;
            let backend = Arc::new(TestBackend {
                archive_size: Some(1024),
                product_diff,
                ..Default::default()
            });
            let mut worker = Worker::new(
                &manager,
                &config,
                manager.claim(&run_id).unwrap(),
                backend,
                &run_id,
                manager.run_directory(&run_id).unwrap(),
            );
            worker.root = "root".into();
            worker.resources.branches.insert("selected".into());
            let selection = json!({"summary":"selected","answer":"answer","stop_reason":"node_budget",
                "selected_candidate_id":"node","branch_id":"selected","limitations":["prior"]});
            let outcome = worker.deliver(selection).await.unwrap();
            manager
                .finish_execution(&run_id, outcome, CleanupStatus::Unknown, None)
                .unwrap();
            let terminal = manager.result_run(ResultRequest { run_id }).unwrap();
            assert_eq!(terminal.run.status, expected_status);
            if expected_status == RunStatus::Failed {
                assert!(matches!(
                    terminal.run.patch_application,
                    Some(orchestration_contract::run::PatchApplication::NotAttempted)
                ));
                assert!(terminal
                    .failure
                    .unwrap()
                    .message
                    .contains("cannot be verified as complete"));
            } else {
                assert!(terminal.failure.is_none());
            }
            let result = terminal.result.unwrap();
            assert_eq!(result.answer, "answer");
            assert_eq!(
                std::fs::read_to_string(worker.directory.join("selected.patch")).unwrap(),
                product_diff.unwrap_or(PRODUCT_PATCH)
            );
            let mut expected = vec!["selection.json", "events.jsonl", "selected.patch"];
            if !omitted {
                expected.push("workspace.tar");
            }
            assert_eq!(
                result
                    .artifacts
                    .iter()
                    .map(|a| a.artifact_id.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
            for name in ["workspace.tar", "workspace-summary.json"] {
                assert_eq!(worker.directory.join(name).exists(), !omitted);
            }
            let saved: Value = serde_json::from_slice(
                &std::fs::read(worker.directory.join("selection.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(saved["limitations"], json!(result.limitations));
            assert_eq!(result.limitations[0], "prior");
            assert_eq!(result.limitations.len(), if omitted { 2 } else { 1 });
            if omitted {
                assert!(result.limitations[1].contains("export_max_bytes"));
                assert_eq!(
                    result.limitations[1].contains("archive omitted"),
                    expected_status == RunStatus::Completed
                );
            }
        }
    }
}
