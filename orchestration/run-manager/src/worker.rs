//! Run-owned stdio algorithm process and execution dispatch.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::num::NonZeroU64;
use std::os::fd::AsRawFd;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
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
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};

use crate::config::Configuration;
use crate::lease::Heartbeat;
use crate::recording::RecordingBackend;
use crate::stdio::{receive, Writer};
use crate::store::{atomic_json, atomic_write};
use crate::{Result, RunManager, Usage};

fn terminate_algorithm_group(pid: Option<u32>) {
    if let Some(pid) = pid {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
}

fn verify_swebench_row(
    reference: &str,
    source: &crate::config::GitWorkspace,
    row: &mut Value,
) -> Result<()> {
    fn repository_name(repository: &str) -> &str {
        let repository = repository.trim_end_matches('/');
        let repository = repository.strip_suffix(".git").unwrap_or(repository);
        for prefix in [
            "https://github.com/",
            "http://github.com/",
            "git@github.com:",
            "ssh://git@github.com/",
        ] {
            if let Some(name) = repository.strip_prefix(prefix) {
                return name;
            }
        }
        repository
    }
    let repository = repository_name(&source.repository);
    if row["instance_id"].as_str() != Some(reference)
        || row["repo"]
            .as_str()
            .is_none_or(|value| !repository_name(value).eq_ignore_ascii_case(repository))
        || source.commit.len() != 40
        || !source.commit.bytes().all(|byte| byte.is_ascii_hexdigit())
        || row["base_commit"]
            .as_str()
            .is_none_or(|commit| !source.commit.eq_ignore_ascii_case(commit))
    {
        return Err(RunError::new(
            RunErrorCode::InvalidRequest,
            "SWE-bench instance ID, repository, and base commit must match the configured task source",
        ).into());
    }
    row["repo"] = json!(repository);
    let fields = row.as_object_mut().expect("verified SWE row");
    fields.remove("patch");
    fields.remove("test_patch");
    Ok(())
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
    bytes: Vec<u8>,
}

impl StderrTail {
    fn push(&mut self, chunk: &[u8]) {
        self.bytes.extend(chunk);
    }

    fn diagnostic(&self, config: &Configuration) -> (String, bool) {
        let mut text = redact_diagnostic(String::from_utf8_lossy(&self.bytes).into_owned(), config);
        let truncated = trim_stderr_tail(&mut text);
        (text.trim_end().into(), truncated)
    }
}

fn trim_stderr_tail(text: &mut String) -> bool {
    let mut start = text.len().saturating_sub(STDERR_TAIL_BYTES);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    text.drain(..start);
    start > 0
}

pub(crate) fn configured_secrets(config: &Configuration) -> Vec<String> {
    let refs = config
        .models
        .values()
        .map(|model| (model.credential_ref.as_str(), CredentialPurpose::Model))
        .chain(
            config
                .backends
                .iter()
                .filter_map(|backend| backend.e2b.as_ref())
                .map(|backend| (backend.credential_ref.as_str(), CredentialPurpose::E2b)),
        );
    let raw_secrets: Vec<_> = refs
        .filter_map(|(reference, purpose)| {
            let value = resolve_credential_ref(reference, purpose).ok()?;
            Some(value.as_str().ok()?.to_owned())
        })
        .chain(
            [
                "MCTS_OWN_MODEL_KEY",
                "MCTS_OWN_E2B_KEY",
                "XGOVERNOR_BEARER_TOKEN",
            ]
            .into_iter()
            .filter_map(|name| std::env::var(name).ok()),
        )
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

fn redact_result_text(result: &mut Value, secrets: &[String]) {
    fn scrub(value: Option<&mut Value>, secrets: &[String]) {
        if let Some(Value::String(text)) = value {
            *text = redact_text(std::mem::take(text), secrets);
        }
    }
    for key in ["answer", "summary"] {
        scrub(result.get_mut(key), secrets);
    }
    for (list, field) in [("candidates", "summary"), ("evidence", "content")] {
        if let Some(Value::Array(items)) = result.get_mut(list) {
            for item in items {
                scrub(item.get_mut(field), secrets);
            }
        }
    }
    if let Some(Value::Array(items)) = result.get_mut("limitations") {
        for item in items {
            scrub(Some(item), secrets);
        }
    }
}

pub(crate) fn redact_diagnostic(text: String, config: &Configuration) -> String {
    redact_text(text, &configured_secrets(config))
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
    tail: Arc<Mutex<(String, bool)>>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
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
        {
            let mut guard = tail.lock().unwrap();
            guard.0.push_str(&safe);
            let truncated = trim_stderr_tail(&mut guard.0);
            guard.1 |= truncated;
        }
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

struct EventValidator {
    child: Child,
    input: Writer<ChildStdin>,
    output: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
}

impl EventValidator {
    fn start(
        python: &std::path::Path,
        directory: &std::path::Path,
        idle: Duration,
    ) -> Result<Self> {
        let mut child = Command::new(python)
            .args(["-I", "-u", "-m", "xgovernor_mcts.bridge.event_validator"])
            .current_dir(directory)
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let input = child.stdin.take().ok_or("validator stdin unavailable")?;
        let output =
            BufReader::new(child.stdout.take().ok_or("validator stdout unavailable")?).lines();
        Ok(Self {
            child,
            input: Writer::new(input, idle),
            output,
        })
    }

    async fn validate(&mut self, value: &Value) -> Result<()> {
        let line = tokio::select! {
            result = async {
                self.input.send(value).await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(self.output.next_line().await?)
            } => result?.ok_or("event validator exited")?,
            status = self.child.wait() => return Err(format!("event validator exited: {}", status?).into()),
        };
        let response: Value = serde_json::from_str(&line)?;
        if response["valid"] != true {
            return Err("algorithm event does not match MCTS events schema".into());
        }
        Ok(())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Resources {
    states: BTreeSet<String>,
    branches: BTreeSet<String>,
    jobs: BTreeMap<String, bool>,
    operations: BTreeMap<String, OperationIdentity>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    turn_reservations: BTreeMap<String, TurnReservation>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    soft_turn_jobs: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    token_cutoff: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct TurnReservation {
    request_digest: String,
    reply: Option<BackendResult<JobReceipt>>,
    settled: bool,
}

struct Worker<'a> {
    manager: &'a RunManager,
    config: &'a Configuration,
    request: StartRequest,
    backend: Arc<dyn ExecutionBackend>,
    run_id: String,
    directory: PathBuf,
    resources: Resources,
    writes: Arc<tokio::sync::Mutex<()>>,
    usage: Usage,
    stderr_capture: Option<tokio::task::JoinHandle<StderrDiagnostic>>,
    sequence: u64,
    next_key: u64,
    root: String,
    notified_jobs: BTreeSet<String>,
    started: Instant,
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
    tokio::task::spawn_blocking(move || {
        let Some(request) = manager.try_claim(&run_id)? else {
            return Ok(None);
        };
        if request.config.budget.max_cost_microunits == Some(0) {
            manager.finish(
                &run_id,
                RunStatus::Failed,
                CleanupStatus::Complete,
                Some(stopped_result("budget_exhausted")),
            )?;
            return Ok(None);
        }
        Ok(Some(request))
    })
    .await?
}

pub(crate) async fn execute_claimed(
    manager: &RunManager,
    config: &Configuration,
    backend: Arc<dyn ExecutionBackend>,
    run_id: &str,
    request: StartRequest,
    root: Option<RootDescription>,
) -> Result<()> {
    let manager = manager.with_secrets(configured_secrets(config));
    let directory = manager.run_directory(run_id)?;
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
                    manager.fail(&run_id, message)?;
                    manager.finish(&run_id, RunStatus::Failed, CleanupStatus::Complete, None)
                })
                .await??;
                return Err(error);
            }
        }
    } else {
        None
    };
    let mut worker = Worker::new(&manager, config, request, backend, run_id, directory);
    let outcome = worker.run(root).await;
    let mut result = None;
    let mut status = RunStatus::Failed;
    let mut diagnostic = Ok(());
    match outcome {
        Ok((state, value)) => {
            status = state;
            result = Some(value);
        }
        Err(error) => {
            let message = redact_diagnostic(error.to_string(), config);
            worker
                .ledger(move |manager, id| manager.fail(id, message))
                .await?;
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
        }
    }
    // The algorithm process group has been stopped. Backend reclamation is the
    // authority for job stop and resource release, including unknown mutations.
    let cleanup = worker.cleanup().await;
    if worker.status().await? == RunStatus::Cancelling {
        if result.is_none() {
            result = Some(stopped_result("user_cancelled"));
        }
        status = if cleanup == CleanupStatus::Complete {
            RunStatus::Cancelled
        } else {
            RunStatus::Failed
        };
    }
    let finished = worker
        .ledger(move |manager, id| {
            manager.finish(id, status, cleanup, result)?;
            if let Some(recording) = recording {
                recording.finish(
                    manager
                        .result_run(ResultRequest { run_id: id.into() })?
                        .run
                        .status,
                )?;
            }
            Ok(())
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
            manager,
            config,
            request,
            backend,
            run_id: run_id.into(),
            directory,
            resources: Resources::default(),
            writes: Arc::default(),
            usage: Usage::default(),
            stderr_capture: None,
            sequence: 0,
            next_key: 0,
            root: String::new(),
            notified_jobs: BTreeSet::new(),
            started: Instant::now(),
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
            call.timeout_ms = self.delivery_timeout();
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
        self.ledger(RunManager::run_status).await
    }

    async fn write_json(&self, name: &str, value: impl Serialize + Send + 'static) -> Result<()> {
        let path = self.directory.join(name);
        let secrets = self.manager.secrets.clone();
        self.blocking(move || {
            let mut value = serde_json::to_value(value)?;
            crate::redaction::value(&mut value, &secrets);
            atomic_json(&path, &value)
        })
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

    async fn account_usage(&self) -> Result<bool> {
        let usage = self.usage.clone();
        self.ledger(move |manager, id| manager.account_usage(id, usage))
            .await
    }

    async fn mutation_call<T: serde::Serialize, F: Future<Output = BackendResult<T>>>(
        &mut self,
        method: &str,
        context: &MutationContext,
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
                    self.backend.reconcile(self.context(), identity.clone()),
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
        // A budgeted turn keeps its operation key until the receipt is bound
        // to its reservation in the journal.
        if !matches!(result, Err(BackendError::OutcomeUnknown { .. }))
            && !(method == "host.agent_turn"
                && self
                    .resources
                    .turn_reservations
                    .contains_key(&context.idempotency_key))
        {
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
                if method == "host.agent_turn"
                    && !self
                        .resources
                        .turn_reservations
                        .contains_key(&context.idempotency_key)
                {
                    self.resources.soft_turn_jobs.insert(id.into());
                }
            }
        }
        self.persist().await?;
        result.map_err(Into::into)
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
                backend.reclaim_run(request),
            )
            .await;
        let _ = self.reconcile_turn_receipts().await;
        let _ = self.collect_job_usage(false).await;
        self.usage.token_usage_incomplete |= self
            .resources
            .turn_reservations
            .values()
            .any(|reservation| !reservation.settled)
            || self
                .resources
                .soft_turn_jobs
                .iter()
                .any(|job| self.resources.jobs.get(job) == Some(&false))
            || self
                .resources
                .operations
                .values()
                .any(|operation| operation.method == "host.agent_turn");
        let _ = self.account_usage().await;
        match outcome.and_then(|value| Ok(serde_json::from_value::<RunReclaimed>(value)?)) {
            Ok(reclaimed) => {
                let _ = self.write_json("cleanup.json", reclaimed.clone()).await;
                match reclaimed.status {
                    ReclaimStatus::Complete if reclaimed.remaining.is_empty() => {
                        self.resources.states.clear();
                        self.resources.branches.clear();
                        self.resources
                            .turn_reservations
                            .retain(|_, turn| !turn.settled);
                        self.resources
                            .operations
                            .retain(|_, operation| operation.method == "host.agent_turn");
                        let unresolved_jobs: BTreeSet<_> = self
                            .resources
                            .turn_reservations
                            .values()
                            .filter_map(|turn| match &turn.reply {
                                Some(Ok(receipt)) => Some(receipt.job_id.as_str()),
                                _ => None,
                            })
                            .collect();
                        self.resources
                            .soft_turn_jobs
                            .retain(|id| self.resources.jobs.get(id) == Some(&false));
                        self.resources.jobs.retain(|id, _| {
                            unresolved_jobs.contains(id.as_str())
                                || self.resources.soft_turn_jobs.contains(id)
                        });
                        let _ = self.persist().await;
                        CleanupStatus::Complete
                    }
                    ReclaimStatus::Failed => CleanupStatus::Failed,
                    _ => CleanupStatus::Unknown,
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

    async fn reconcile_turn_receipts(&mut self) -> Result<()> {
        let pending_hard = self
            .resources
            .turn_reservations
            .iter()
            .filter(|(_, turn)| turn.reply.is_none())
            .map(|(key, _)| OperationIdentity {
                run_id: self.run_id.clone(),
                method: "host.agent_turn".into(),
                idempotency_key: key.clone(),
            });
        let pending_soft = self
            .resources
            .operations
            .values()
            .filter(|operation| {
                operation.method == "host.agent_turn"
                    && !self
                        .resources
                        .turn_reservations
                        .contains_key(&operation.idempotency_key)
            })
            .cloned();
        let pending: Vec<_> = pending_hard.chain(pending_soft).collect();
        for operation in pending {
            let key = operation.idempotency_key.clone();
            let mut context = self.context();
            context.timeout_ms = Some(CALL_MS);
            let resolution = tokio::time::timeout(
                Duration::from_millis(CALL_MS),
                self.backend.reconcile(context, operation),
            )
            .await;
            let reply = match resolution {
                Ok(Ok(OperationResolution::Succeeded(MutationResult::AgentTurn(receipt)))) => {
                    Ok(receipt)
                }
                Ok(Ok(OperationResolution::Rejected { code, message })) => {
                    Err(BackendError::Rejected { code, message })
                }
                _ => continue,
            };
            if self.resources.turn_reservations.contains_key(&key) {
                self.bind_turn_receipt(&key, reply).await?;
            } else {
                if let Ok(receipt) = reply {
                    self.resources
                        .jobs
                        .entry(receipt.job_id.clone())
                        .or_insert(false);
                    self.resources.soft_turn_jobs.insert(receipt.job_id);
                }
                self.resources
                    .operations
                    .remove(&format!("host.agent_turn:{key}"));
                self.persist().await?;
            }
        }
        Ok(())
    }

    async fn bind_turn_receipt(
        &mut self,
        key: &str,
        reply: BackendResult<JobReceipt>,
    ) -> Result<()> {
        if let Ok(receipt) = &reply {
            self.resources
                .jobs
                .entry(receipt.job_id.clone())
                .or_insert(false);
        } else {
            let key = key.to_owned();
            self.usage = self
                .ledger(move |manager, id| manager.confirm_rejected_turn(id, &key))
                .await?;
        }
        let reservation = self
            .resources
            .turn_reservations
            .get_mut(key)
            .expect("reserved turn");
        if reply.is_err() {
            reservation.settled = true;
        }
        reservation.reply = Some(reply);
        self.resources
            .operations
            .remove(&format!("host.agent_turn:{key}"));
        self.persist().await
    }

    async fn collect_job_usage(&mut self, turns_only: bool) -> Result<()> {
        let turn_jobs: BTreeSet<_> = self
            .resources
            .turn_reservations
            .values()
            .filter_map(|turn| match &turn.reply {
                Some(Ok(receipt)) => Some(receipt.job_id.as_str()),
                _ => None,
            })
            .collect();
        let pending: Vec<_> = self
            .resources
            .jobs
            .iter()
            .filter(|(id, done)| {
                !**done
                    && (!turns_only
                        || turn_jobs.contains(id.as_str())
                        || self.resources.soft_turn_jobs.contains(*id))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in pending {
            match self.poll_job(&id).await {
                Ok(Some(JobState::Completed(value))) => {
                    self.account_job(
                        &id,
                        &value.usage,
                        value.outcome == Some(AgentTurnOutcome::BudgetExhausted),
                    )
                    .await?;
                }
                Ok(Some(JobState::Failed(value))) => {
                    self.account_job(&id, &value.usage, false).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn swebench_instance(&self) -> Result<Option<Value>> {
        let Some((reference, source)) = self.config.swebench_identity(&self.request)? else {
            return Ok(None);
        };
        let parameters = &self.request.config.algorithm.parameters;
        let arguments = &parameters.get("task").expect("verified SWE task")["arguments"];
        let invalid = |message| RunError::new(RunErrorCode::InvalidRequest, message);
        let mut row = if let Some(path) = arguments["instance_file"].as_str() {
            let path = self.directory.join(path);
            let bytes = tokio::fs::read(path)
                .await
                .map_err(|_| invalid("cannot read the SWE-bench instance file"))?;
            serde_json::from_slice(&bytes)
                .map_err(|_| invalid("the SWE-bench instance file must contain a JSON record"))?
        } else {
            let mut command = Command::new(&self.config.python_executable);
            command
                .args([
                    "-I",
                    "-B",
                    "-c",
                    r#"
import json, sys
from xgovernor_tasks.common.mode import MODES
spec = MODES.get("sweverified")
arguments = json.loads(sys.argv[1])
arguments.pop("verified_instance", None)
arguments.setdefault("testbench", "sweverified")
print(json.dumps(spec.loader()(spec, **arguments).row))
"#,
                ])
                .arg(arguments.to_string())
                .current_dir(&self.directory)
                .kill_on_drop(true);
            let configured = self.config.limits.task_operation_timeout_ms;
            let remaining = self.remaining_time_ms();
            let limit = platform_deployment::limits::min_limit(configured, remaining);
            let started = Instant::now();
            let output = platform_execution::with_timeout(
                limit.map(Duration::from_millis),
                command.output(),
            )
            .await
            .map_err(|_| {
                let key = if configured == limit {
                    "task_operation_timeout_ms"
                } else {
                    "max_time_ms (remaining)"
                };
                RunError::new(
                    RunErrorCode::InvalidRequest,
                    format!(
                        "SWE-bench instance lookup reached {key}={} ms, elapsed={} ms",
                        limit.unwrap_or_default(),
                        started.elapsed().as_millis()
                    ),
                )
            })??;
            if !output.status.success() {
                return Err(invalid(
                    "cannot load the SWE-bench instance; check the dataset or instance_file",
                )
                .into());
            }
            serde_json::from_slice(&output.stdout)
                .map_err(|_| invalid("SWE-bench instance lookup returned an invalid record"))?
        };
        verify_swebench_row(reference, source, &mut row)?;
        Ok(Some(row))
    }

    async fn run(&mut self, root: Option<RootDescription>) -> Result<(RunStatus, RunResult)> {
        let zsoft_directory = self.config.zsoft_directory_for(&self.request)?;
        let swebench_instance = tokio::select! {
            cancelled = wait_for_user_cancel(self.manager, &self.run_id) => {
                cancelled?;
                return Ok((RunStatus::Cancelled, stopped_result("user_cancelled")));
            }
            instance = self.swebench_instance() => instance?,
        };
        if self.request.config.budget.max_tokens.is_some()
            && !self
                .backend
                .capabilities()
                .capabilities
                .contains(&Capability::AgentTurnTokenBudget)
        {
            self.event(EventPayload::Extension {
                namespace: "run-manager".into(),
                version: "1".into(),
                schema: "urn:xgovernor:run-manager:budget:1".into(),
                name: "token_budget_mode".into(),
                data: json!({"mode": "soft", "reason": "backend_missing_turn_token_budget"}),
            })
            .await?;
        }
        let heartbeat = Heartbeat::start(
            self.backend.clone(),
            self.context(),
            self.config.lease_ttl_ms,
        )
        .await?;
        let Some(mut monitor) = heartbeat.monitor() else {
            return self
                .run_with_lease(
                    root,
                    zsoft_directory,
                    swebench_instance,
                    std::future::pending(),
                )
                .await;
        };
        let result = self
            .run_with_lease(root, zsoft_directory, swebench_instance, monitor.failure())
            .await;
        if let Err(error) = monitor.stop().await {
            let message = redact_diagnostic(error.to_string(), self.config);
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
                let record_error = redact_diagnostic(record_error.to_string(), self.config);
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
        zsoft_directory: Option<PathBuf>,
        swebench_instance: Option<Value>,
        heartbeat: impl std::future::Future<Output = Box<dyn std::error::Error + Send + Sync>>,
    ) -> Result<(RunStatus, RunResult)> {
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
                return Ok((RunStatus::Cancelled, stopped_result("user_cancelled")));
            }
            result = self.mutation_call("host.prepare_root", &context, backend.prepare_root(root)) => result?,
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
                "swebench_python": self.config.swebench_python,
                "swebench_instance": swebench_instance,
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
        if let Some(directory) = zsoft_directory {
            command.env("ZSOFT_TASKS_DIR", directory);
        }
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
    ) -> Result<(RunStatus, RunResult)> {
        let idle = Duration::from_millis(self.config.lease_ttl_ms);
        let mut input = Writer::new(
            child.stdin.take().ok_or("algorithm stdin unavailable")?,
            idle,
        );
        let output = child.stdout.take().ok_or("algorithm stdout unavailable")?;
        let stderr = child.stderr.take().ok_or("algorithm stderr unavailable")?;
        let tail = Arc::new(Mutex::new((String::new(), false)));
        let capture = Arc::clone(&tail);
        let secrets = Arc::clone(&self.manager.secrets);
        let stderr_path = self.directory.join("algorithm.stderr");
        let (stop_stderr, stop) = tokio::sync::oneshot::channel();
        self.stderr_capture = Some(tokio::spawn(capture_stderr(
            stderr,
            stderr_path,
            secrets,
            capture,
            stop,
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
                let (stderr_tail, stderr_truncated) = tail.lock().unwrap().clone();
                InitializationTimeout {
                    elapsed_ms,
                    pid,
                    exec_succeeded: true,
                    // The initialize deadline is armed only after send succeeds.
                    initialize_written: true,
                    child_exited: status.as_ref().ok().map(Option::is_some),
                    exit_code: exit.and_then(ExitStatus::code),
                    exit_signal: exit.and_then(ExitStatusExt::signal),
                    stderr_tail: stderr_tail.trim_end().into(),
                    stderr_truncated,
                }
            })
            .await;
        let _ = send(&mut input, json!({"jsonrpc":"2.0","id":"manager-shutdown","method":"plugin.shutdown","params":ShutdownParams {plugin_id:self.context().plugin_id,grace_period_ms:100}})).await;
        let _ = tokio::time::timeout(Duration::from_millis(100), child.wait()).await;
        terminate_algorithm_group(pid);
        reader.abort();
        let _ = stop_stderr.send(());
        outcome
    }

    fn remaining_time_ms(&self) -> Option<u64> {
        self.request.config.budget.max_time_ms.map(|limit| {
            limit
                .saturating_sub(self.started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64)
        })
    }

    fn call_timeout(&self, method: &str) -> Option<u64> {
        self.config
            .operation_timeout_ms(method, self.remaining_time_ms())
    }

    fn non_token_budget_available(&self) -> bool {
        self.remaining_time_ms()
            .is_none_or(|remaining| remaining > 0)
            && self
                .request
                .config
                .budget
                .max_cost_microunits
                .is_none_or(|limit| self.usage.cost_microunits < limit)
    }

    async fn conversation(
        &mut self,
        input: &mut Writer<ChildStdin>,
        receiver: &mut tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
        child: &mut Child,
        initialization_timeout: impl FnOnce(&mut Child) -> InitializationTimeout,
    ) -> Result<(RunStatus, RunResult)> {
        let backend_capabilities = self.backend.capabilities().capabilities;
        let mut versions = vec![API_VERSION.to_string()];
        if backend_capabilities.contains(&Capability::AgentTurnTokenBudget) {
            versions.push(BUDGET_OUTCOME_API_VERSION.into());
        }
        let capabilities: BTreeSet<_> = backend_capabilities
            .into_iter()
            .filter_map(WireCapability::from_backend)
            .collect();
        send(input, json!({"jsonrpc":"2.0","id":"manager-initialize","method":"plugin.initialize","params":InitializeParams {
            plugin_id: self.context().plugin_id, supported_api_versions: versions.clone(), host_version: env!("CARGO_PKG_VERSION").into(), available_capabilities: capabilities.clone()
        }})).await?;
        let mut validator = if self.request.config.algorithm.namespace == "mcts" {
            Some(EventValidator::start(
                &self.config.python_executable,
                &self.directory,
                Duration::from_millis(self.config.lease_ttl_ms),
            )?)
        } else {
            None
        };
        let secrets = configured_secrets(self.config);
        let mut initialized = false;
        let mut started = false;
        let mut notify_budget_outcome = false;
        let mut tick = tokio::time::interval(CONTROL_POLL_INTERVAL);
        let mut deadline = Instant::now() + Duration::from_secs(10);
        let mut stop: Option<(&str, Instant)> = None;
        let mut queued: VecDeque<(Option<Instant>, Value)> = VecDeque::new();
        loop {
            let earliest = queued
                .iter()
                .enumerate()
                .filter_map(|(index, (deadline, _))| deadline.map(|deadline| (index, deadline)))
                .min_by_key(|(_, deadline)| *deadline);
            let ready = match earliest {
                Some((index, deadline)) if Instant::now() >= deadline => Some(index),
                _ if !queued.is_empty() && (stop.is_some() || !self.agent_tokens_reserved()) => {
                    Some(0)
                }
                _ => None,
            };
            tokio::select! {
                next = async {
                    if let Some(index) = ready {
                        queued.remove(index).map(|(deadline, request)| (deadline, Ok(request)))
                    } else {
                        receiver.recv().await.map(|frame| {
                            let parsed: Result<Value> = frame.map_err(Into::into).and_then(|bytes| {
                                serde_json::from_slice(&bytes).map_err(|error|
                                    format!("invalid algorithm message ({} encoded bytes): {error}", bytes.len()).into())
                            });
                            (None, parsed)
                        })
                    }
                } => {
                    let (queue_deadline, value): (_, Value) = match next {
                        Some((deadline, request)) => (deadline, request?),
                        None if stop.is_some() => {
                            let reason = stop.unwrap().0;
                            return Ok((if reason == "user_cancelled" { RunStatus::Cancelled } else { RunStatus::Failed }, stopped_result(reason)));
                        }
                        None => return Err("algorithm exited without a confirmed terminal".into()),
                    };
                    if value["jsonrpc"] != "2.0" { return Err("invalid algorithm JSON-RPC version".into()); }
                    if value["id"] == "manager-initialize" && value.get("method").is_none() {
                        let receipt: InitializeResult = serde_json::from_value(value["result"].clone())?;
                        if initialized || !versions.contains(&receipt.api_version) || !receipt.required_host_capabilities.is_subset(&capabilities) { return Err("algorithm protocol/capability mismatch".into()); }
                        notify_budget_outcome = receipt.api_version == BUDGET_OUTCOME_API_VERSION;
                        let parameters = self.request.config.algorithm.parameters.clone();
                        if parameters.contains_key("max_time_ms") || parameters.contains_key("max_tokens") { return Err("algorithm parameters cannot override common budget".into()); }
                        let start = StartParams {
                            plugin_id: self.context().plugin_id, run_id: self.run_id.clone(), session_id: self.request.source_session.as_ref().map_or_else(|| self.run_id.clone(), |s| s.session_id.clone()),
                            turn_id: self.request.source_session.as_ref().and_then(|s| s.turn_id.clone()).unwrap_or_else(|| self.run_id.clone()),
                            root_state_id: self.root.clone(), goal: self.request.goal.clone(), content: self.request.content.clone(),
                            budget: { let mut budget = WireBudget::from_config(&self.request.config)?; budget.max_time_ms = self.remaining_time_ms(); budget },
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
                        if stop.is_none() && ready.is_none()
                            && self.agent_tokens_reserved() && value["method"] == "host.agent_turn"
                            && value["params"]["idempotency_key"].as_str().is_some_and(|key| {
                                !self.resources.turn_reservations.contains_key(key)
                            })
                        {
                            let requested = value["params"]["timeout_ms"].as_u64();
                            if requested != Some(0) {
                                let wait = platform_deployment::limits::min_limit(requested, self.call_timeout("host.agent_turn"));
                                let deadline = wait.and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
                                if queued.iter().any(|(_, request)| request["id"] == id) {
                                    return Err("duplicate in-flight JSON-RPC request identity".into());
                                }
                                queued.push_back((deadline, value));
                                continue;
                            }
                        }
                        let run_id = self.run_id.clone();
                        let response = tokio::select! {
                            cancelled = wait_for_user_cancel(self.manager, &run_id), if stop.is_none() => {
                                cancelled?;
                                let reason = "user_cancelled";
                                stop = Some((reason, Instant::now()));
                                send(input, json!({"jsonrpc":"2.0","id":"manager-cancel","method":"plugin.cancel","params":CancelParams {plugin_id:self.context().plugin_id,run_id,reason:reason.into()}})).await?;
                                continue;
                            }
                            _ = async {
                                if let Some((_, since)) = stop {
                                    tokio::time::sleep_until((since + CANCELLATION_GRACE).into()).await;
                                }
                            }, if stop.is_some() => {
                                let reason = stop.expect("grace period requires a pending stop").0;
                                return Ok((if reason == "user_cancelled" { RunStatus::Cancelled } else { RunStatus::Failed }, stopped_result(reason)));
                            }
                            result = self.dispatch(&value, queue_deadline) => result,
                        };
                        let envelope = match response {
                            Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
                            Err(error) => {
                                if matches!(error.downcast_ref::<BackendError>(), Some(BackendError::OutcomeUnknown { .. })) { return Err(error); }
                                if stop.is_none() && !self.non_token_budget_available() && matches!(error.downcast_ref::<BackendError>(), Some(BackendError::Rejected { code: ErrorCode::BudgetExhausted, .. })) {
                                    let cancelling = self.status().await? == RunStatus::Cancelling;
                                    let reason = if cancelling { "user_cancelled" } else { "budget_exhausted" };
                                    stop = Some((reason, Instant::now()));
                                    send(input, json!({"jsonrpc":"2.0","id":"manager-cancel","method":"plugin.cancel","params":CancelParams {plugin_id:self.context().plugin_id,run_id:self.run_id.clone(),reason:reason.into()}})).await?;
                                }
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
                        if !method.starts_with("plugin.") { return Err("unsupported algorithm notification".into()); }
                        let event: AlgorithmEvent = serde_json::from_value(value["params"].clone())?;
                        if event.run_id != self.run_id || event.plugin_id != self.context().plugin_id { return Err("algorithm notification ownership mismatch".into()); }
                        let summary = event.payload.get("summary").and_then(Value::as_str).unwrap_or("");
                        let structured = summary.strip_prefix("mcts.event.v1 ");
                        macro_rules! validated {
                            ($validator:expr, $payload:expr) => {{
                                let run_deadline = self.remaining_time_ms()
                                    .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
                                tokio::select! {
                                    biased;
                                    cancelled = wait_for_user_cancel(self.manager, &self.run_id) => {
                                        cancelled?;
                                        return Ok((RunStatus::Cancelled, stopped_result("user_cancelled")));
                                    }
                                    status = child.wait() => return Err(format!("algorithm exited during event validation: {}", status?).into()),
                                    _ = tokio::time::sleep_until(deadline.into()), if !started => return Err(initialization_timeout(child).into()),
                                    _ = async {
                                        match run_deadline {
                                            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                                            None => std::future::pending().await,
                                        }
                                    } => return Ok((RunStatus::Failed, stopped_result("budget_exhausted"))),
                                    result = $validator.validate($payload) => result?,
                                }
                            }};
                        }
                        let payload = if self.request.config.algorithm.namespace == "mcts" {
                            if let Some(encoded) = structured {
                                let raw: Value = serde_json::from_str(encoded)?;
                                validated!(validator.as_mut().ok_or("event validator unavailable")?, &raw);
                                let payload: EventPayload = serde_json::from_value(raw)?;
                                if !matches!(payload, EventPayload::Node { .. } | EventPayload::Score { .. }
                                    | EventPayload::Selection { .. } | EventPayload::Artifact { .. }
                                    | EventPayload::Extension { .. }) {
                                    return Err("algorithm cannot emit lifecycle or execution events".into());
                                }
                                payload
                            } else {
                                EventPayload::Extension {
                                    namespace: self.request.config.algorithm.namespace.clone(), version: "1".into(),
                                    schema: "urn:xgovernor:mcts:events:1".into(),
                                    name: method.into(), data: lifecycle_fields(method, &event.payload)?,
                                }
                            }
                        } else {
                            EventPayload::Extension {
                                namespace: self.request.config.algorithm.namespace.clone(), version: self.request.config.algorithm.version.clone(), schema: self.request.config.algorithm.schema.clone(),
                                name: method.into(), data: lifecycle_fields(method, &event.payload)?,
                            }
                        };
                        if structured.is_none() {
                            if let Some(validator) = validator.as_mut() {
                                let raw = serde_json::to_value(&payload)?;
                                validated!(validator, &raw);
                            }
                        }
                        self.record_event(EventSource { source: "algorithm".into(), source_sequence: event.sequence }, payload).await?;
                        match method {
                            "plugin.completed" if stop.is_none() => {
                                let mut result = value["params"]["result"].clone();
                                if self.request.config.algorithm.namespace == "mcts" {
                                    redact_result_text(&mut result, &secrets);
                                }
                                let run_id = self.run_id.clone();
                                return tokio::select! {
                                    cancelled = wait_for_user_cancel(self.manager, &run_id) => {
                                        cancelled?;
                                        Ok((RunStatus::Cancelled, stopped_result("user_cancelled")))
                                    }
                                    delivery = self.deliver(result) => delivery,
                                };
                            }
                            "plugin.cancelled" => return Ok((if stop.is_some_and(|s| s.0 == "budget_exhausted") { RunStatus::Failed } else { RunStatus::Cancelled }, stopped_result(stop.map_or("algorithm_cancelled", |s| s.0)))),
                            "plugin.failed" => return Err(format!("algorithm failed: {}", value["params"]["failure"]).into()),
                            _ => {}
                        }
                    } else if value.get("error").is_some() { return Err(format!("algorithm lifecycle rejected: {}", value["error"]).into()); }
                }
                _ = async {
                    if let Some((_, deadline)) = earliest {
                        tokio::time::sleep_until(deadline.into()).await;
                    }
                }, if earliest.is_some() && ready.is_none() => {}
                _ = tick.tick() => {
                    let state = self.status().await?;
                    let within_budget = self.non_token_budget_available();
                    if stop.is_none() && (state == RunStatus::Cancelling || !within_budget) {
                        let reason = if state == RunStatus::Cancelling { "user_cancelled" } else { "budget_exhausted" };
                        stop = Some((reason, Instant::now()));
                        send(input, json!({"jsonrpc":"2.0","id":"manager-cancel","method":"plugin.cancel","params":CancelParams {plugin_id:self.context().plugin_id,run_id:self.run_id.clone(),reason:reason.into()}})).await?;
                    }
                    if let Some((reason, since)) = stop {
                        if since.elapsed() >= CANCELLATION_GRACE { return Ok((if reason == "user_cancelled" { RunStatus::Cancelled } else { RunStatus::Failed }, stopped_result(reason))); }
                    }
                    self.jobs(input, notify_budget_outcome).await?;
                    if !started && Instant::now() > deadline { return Err(initialization_timeout(child).into()); }
                }
            }
        }
    }

    fn add_usage(total: &mut Usage, usage: &BTreeMap<String, u64>) {
        total.tokens = total.tokens.saturating_add(
            usage
                .get("total_tokens")
                .copied()
                .or_else(|| usage.get("tokens").copied())
                .or_else(|| usage.get("observed_total_tokens").copied())
                .unwrap_or_else(|| {
                    usage
                        .get("input_tokens")
                        .copied()
                        .unwrap_or(0)
                        .saturating_add(usage.get("output_tokens").copied().unwrap_or(0))
                }),
        );
        total.cost_microunits = total
            .cost_microunits
            .saturating_add(usage.get("cost_microunits").copied().unwrap_or(0));
    }

    async fn account_job(
        &mut self,
        job: &str,
        usage: &BTreeMap<String, u64>,
        cutoff: bool,
    ) -> Result<()> {
        if self.resources.jobs.get(job) == Some(&true) {
            return Ok(());
        }
        let mut delta = Usage::default();
        Self::add_usage(&mut delta, usage);
        let reservation = self
            .resources
            .turn_reservations
            .iter()
            .find(|(_, entry)| matches!(&entry.reply, Some(Ok(receipt)) if receipt.job_id == job))
            .map(|(key, _)| key.clone());
        let known = !usage.contains_key("observed_total_tokens")
            && (usage.contains_key("total_tokens")
                || usage.contains_key("tokens")
                || (usage.contains_key("input_tokens") && usage.contains_key("output_tokens")));
        delta.token_usage_incomplete = usage.contains_key("observed_total_tokens")
            || (!known && self.resources.soft_turn_jobs.contains(job));
        let (turn, job_id) = (reservation.clone(), job.to_owned());
        self.usage = self
            .ledger(move |manager, id| {
                manager.account_job_usage(
                    id,
                    &job_id,
                    delta,
                    turn.as_deref().map(|key| (key, known)),
                )
            })
            .await?;
        if let Some(key) = reservation {
            self.resources
                .turn_reservations
                .get_mut(&key)
                .expect("reserved turn")
                .settled = known;
        }
        self.resources.token_cutoff |= cutoff;
        self.resources.jobs.insert(job.into(), true);
        self.persist().await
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

    async fn jobs(
        &mut self,
        input: &mut Writer<ChildStdin>,
        notify_budget_outcome: bool,
    ) -> Result<()> {
        let jobs: Vec<_> = self
            .resources
            .jobs
            .iter()
            .filter(|(_, done)| !**done)
            .map(|(id, _)| id.clone())
            .collect();
        for job in jobs {
            let (method, payload, usage, cutoff) = match self.poll_job(&job).await? {
                Some(JobState::Completed(value)) => (
                    "host.job.completed",
                    serde_json::to_value(&value)?,
                    value.usage,
                    value.outcome == Some(AgentTurnOutcome::BudgetExhausted),
                ),
                Some(JobState::Failed(value)) => (
                    "host.job.failed",
                    serde_json::to_value(&value)?,
                    value.usage,
                    false,
                ),
                _ => continue,
            };
            self.account_job(&job, &usage, cutoff).await?;
            let usage_incomplete = self.resources.turn_reservations.values().any(|turn| {
                !turn.settled && matches!(&turn.reply, Some(Ok(receipt)) if receipt.job_id == job)
            });
            let mut params = payload.as_object().ok_or("invalid job payload")?.clone();
            if usage_incomplete && notify_budget_outcome {
                params.insert("token_usage_incomplete".into(), json!(true));
            }
            if params
                .get("outcome")
                .is_some_and(|outcome| outcome == "model_output_limit")
            {
                params.insert("truncated".into(), json!(true));
            }
            params.insert("run_id".into(), json!(self.run_id));
            params.insert("job_id".into(), json!(job));
            params.insert("sequence".into(), json!(2));
            self.event(EventPayload::Execution {
                method: method.into(),
                branch_id: None,
                job_id: Some(job),
                status: if usage_incomplete {
                    "token_usage_incomplete"
                } else if cutoff {
                    "budget_exhausted"
                } else {
                    "terminal"
                }
                .into(),
            })
            .await?;
            send(
                input,
                json!({"jsonrpc":"2.0","method":method,"params":params}),
            )
            .await?;
        }
        Ok(())
    }

    fn agent_tokens_reserved(&self) -> bool {
        !self.resources.token_cutoff
            && !self.usage.token_usage_incomplete
            && self
                .resources
                .turn_reservations
                .values()
                .any(|reservation| !reservation.settled)
    }

    async fn agent_turn(&mut self, mut request: AgentTurnRequest, limit: u64) -> Result<Value> {
        let key = request.context.idempotency_key.clone();
        let identity = orchestration_workspace_pack::digest(&serde_json::to_vec(&(
            &request.branch_id,
            &request.input,
            &request.profile,
        ))?);
        if let Some(reservation) = self.resources.turn_reservations.get(&key) {
            if reservation.request_digest != identity {
                return Err(BackendError::Rejected {
                    code: ErrorCode::IdempotencyConflict,
                    message: "agent turn arguments changed for this idempotency key".into(),
                }
                .into());
            }
            return match &reservation.reply {
                Some(Ok(receipt)) => Ok(serde_json::to_value(receipt)?),
                Some(Err(error)) => Err(error.clone().into()),
                None => Err(BackendError::OutcomeUnknown {
                    operation: OperationIdentity {
                        run_id: self.run_id.clone(),
                        method: "host.agent_turn".into(),
                        idempotency_key: key,
                    },
                    message: "agent turn is unresolved".into(),
                }
                .into()),
            };
        }
        let remaining = limit.saturating_sub(self.usage.tokens);
        if self.usage.token_usage_incomplete {
            return Err(BackendError::Rejected {
                code: ErrorCode::TokenUsageIncomplete,
                message: "run token usage is incomplete; new turns are fenced".into(),
            }
            .into());
        }
        if self.resources.token_cutoff || remaining == 0 {
            return Err(BackendError::Rejected {
                code: ErrorCode::BudgetExhausted,
                message: "no run token allowance remains for a new turn".into(),
            }
            .into());
        }
        debug_assert!(!self.agent_tokens_reserved());
        let allowance = NonZeroU64::new(remaining).expect("nonzero remaining tokens");
        self.resources.turn_reservations.insert(
            key.clone(),
            TurnReservation {
                request_digest: identity,
                reply: None,
                settled: false,
            },
        );
        let turn_key = key.clone();
        self.ledger(move |manager, id| manager.reserve_token_turn(id, &turn_key))
            .await?;
        request.token_budget = Some(allowance);
        let backend = self.backend.clone();
        let result = self
            .mutation_call(
                "host.agent_turn",
                &request.context.clone(),
                backend.agent_turn(request),
            )
            .await;
        match &result {
            Ok(receipt) => {
                self.bind_turn_receipt(&key, Ok(serde_json::from_value(receipt.clone())?))
                    .await?
            }
            Err(error) => {
                if let Some(error @ BackendError::Rejected { .. }) =
                    error.downcast_ref::<BackendError>()
                {
                    self.bind_turn_receipt(&key, Err(error.clone())).await?;
                }
            }
        }
        result
    }

    async fn dispatch(&mut self, value: &Value, queue_deadline: Option<Instant>) -> Result<Value> {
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
        if let Some(deadline) = queue_deadline {
            let remaining = deadline
                .saturating_duration_since(Instant::now())
                .as_millis();
            if remaining == 0 {
                return Err(BackendError::Rejected {
                    code: ErrorCode::DeadlineExceeded,
                    message: "Agent turn deadline expired while awaiting tokens".into(),
                }
                .into());
            }
            context.timeout_ms =
                platform_deployment::limits::min_limit(context.timeout_ms, Some(remaining as u64));
        }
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
        self.account_usage().await?;
        if capability == Capability::AgentTurn
            && self.usage.token_usage_incomplete
            && self.request.config.budget.max_tokens.is_some()
            && !capabilities.contains(&Capability::AgentTurnTokenBudget)
        {
            return Err(BackendError::Rejected {
                code: ErrorCode::TokenUsageIncomplete,
                message: "run token usage is incomplete; new turns are fenced".into(),
            }
            .into());
        }
        let running = self.status().await? == RunStatus::Running;
        if matches!(
            capability,
            Capability::AgentTurn
                | Capability::Exec
                | Capability::Fork
                | Capability::FileWrite
                | Capability::Snapshot
        ) && (!running
            || !self.non_token_budget_available()
            || (capability == Capability::AgentTurn
                && !capabilities.contains(&Capability::AgentTurnTokenBudget)
                && self
                    .request
                    .config
                    .budget
                    .max_tokens
                    .is_some_and(|limit| self.usage.tokens >= limit)))
        {
            return Err(BackendError::Rejected {
                code: ErrorCode::BudgetExhausted,
                message: "run is no longer accepting this execution request".into(),
            }
            .into());
        }
        let backend = self.backend.clone();
        macro_rules! mutation {
            ($ty:ty, $call:ident) => {{
                let request: $ty = serde_json::from_value(params.clone())?;
                self.mutation_call(method, &request.context.clone(), backend.$call(request))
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
                let params: HostForkParams = serde_json::from_value(params.clone())?;
                let request = self
                    .ledger(move |manager, _| manager.fork_request(params))
                    .await?;
                self.mutation_call(method, &request.context.clone(), backend.fork(request))
                    .await
            }
            "host.snapshot" => mutation!(SnapshotRequest, snapshot),
            "host.agent_turn" => {
                if params.get("token_budget").is_some() {
                    return Err(BackendError::Rejected {
                        code: ErrorCode::InvalidParams,
                        message: "token_budget is assigned by the run manager".into(),
                    }
                    .into());
                }
                let request: AgentTurnRequest = serde_json::from_value(params.clone())?;
                if let Some(limit) = self
                    .request
                    .config
                    .budget
                    .max_tokens
                    .filter(|_| capabilities.contains(&Capability::AgentTurnTokenBudget))
                {
                    self.agent_turn(request, limit).await
                } else {
                    self.mutation_call(
                        method,
                        &request.context.clone(),
                        backend.agent_turn(request),
                    )
                    .await
                }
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

    fn delivery_timeout(&self) -> Option<u64> {
        self.call_timeout("host.exec")
    }

    async fn deliver(&mut self, mut value: Value) -> Result<(RunStatus, RunResult)> {
        if self.usage.token_usage_incomplete && self.request.config.budget.max_tokens.is_some() {
            value["stop_reason"] = json!("token_usage_incomplete");
        } else if self.resources.token_cutoff {
            value["stop_reason"] = json!("budget_exhausted");
        }
        let mut result = RunResult {
            summary: value["summary"]
                .as_str()
                .unwrap_or("algorithm completed")
                .into(),
            answer: value["answer"].as_str().unwrap_or("").into(),
            stop_reason: value["stop_reason"].as_str().unwrap_or("completed").into(),
            selected_candidate_id: value["selected_candidate_id"].as_str().map(Into::into),
            artifacts: vec![
                artifact("selection.json", "selection", "application/json"),
                artifact("events.jsonl", "record", "application/x-ndjson"),
            ],
            continuation: None,
            limitations: serde_json::from_value(value["limitations"].clone()).unwrap_or_default(),
        };
        let status = match self.deliver_artifacts(&value, &mut result).await {
            Ok(()) => RunStatus::Completed,
            Err(error) => {
                let message = redact_diagnostic(
                    format!("selected-result delivery failed: {error}"),
                    self.config,
                );
                let failure = message.clone();
                self.ledger(move |manager, id| manager.fail(id, failure))
                    .await?;
                result.limitations.push(message);
                RunStatus::Failed
            }
        };
        value["limitations"] = serde_json::to_value(&result.limitations)?;
        self.write_json("selection.json", value).await?;
        for reference in result.artifacts.clone() {
            self.event(EventPayload::Artifact { reference }).await?;
        }
        Ok((status, result))
    }

    async fn deliver_artifacts(&mut self, value: &Value, result: &mut RunResult) -> Result<()> {
        let branch = value["branch_id"]
            .as_str()
            .or_else(|| value["apply_plan"]["source_branch_id"].as_str());
        let state = value["state_id"]
            .as_str()
            .or_else(|| value["apply_plan"]["state_id"].as_str());
        let selected = if let Some(branch) = branch {
            if !self.resources.branches.contains(branch) {
                return Err("selected branch is not owned by run".into());
            }
            Some(branch.to_owned())
        } else if let Some(state) = state {
            if !self.resources.states.contains(state) {
                return Err("selected snapshot is not owned by run".into());
            }
            let context = self.mutation("selected");
            let request = self
                .request
                .config
                .fork_request(context, state.into(), true);
            let backend = self.backend.clone();
            let branch: Branch = serde_json::from_value(
                self.mutation_call("host.fork", &request.context.clone(), backend.fork(request))
                    .await?,
            )?;
            Some(branch.branch_id)
        } else {
            None
        };
        if let Some(branch_id) = selected {
            let patch = self.selected_patch(&branch_id).await?;
            std::str::from_utf8(&patch)?;
            let path = self.directory.join("selected.patch");
            self.blocking(move || atomic_write(&path, &patch)).await?;
            result
                .artifacts
                .push(artifact("selected.patch", "patch", "text/x-diff"));
            let source = WorkspaceRef::Branch(branch_id);
            let request = ExportWorkspaceRequest {
                context: self.mutation("export"),
                source,
                run_directory: self.directory.to_string_lossy().into(),
                path: "workspace.tar".into(),
                max_bytes: self.config.export_max_bytes,
                include_vcs_metadata: false,
            };
            let backend = self.backend.clone();
            let summary = self
                .mutation_call(
                    "host.export_workspace",
                    &request.context.clone(),
                    backend.export_workspace(request),
                )
                .await?;
            self.write_json("workspace-summary.json", summary).await?;
            result
                .artifacts
                .push(artifact("workspace.tar", "workspace", "application/x-tar"));
        }
        Ok(())
    }

    async fn selected_patch(&self, branch_id: &str) -> Result<Vec<u8>> {
        if let Some((instance, _)) = self.config.swebench_identity(&self.request)? {
            if instance.contains('/')
                || !matches!(
                    Path::new(instance).components().next(),
                    Some(std::path::Component::Normal(_))
                )
            {
                return Err("invalid SWE-bench instance path".into());
            }
            let output = self.directory.join("output");
            let mode = output.join("sweverified");
            let directory = mode.join(instance);
            for path in [&output, &mode, &directory] {
                if !std::fs::symlink_metadata(path)?.is_dir() {
                    return Err("SWE-bench task output is not a regular directory".into());
                }
            }
            use std::os::unix::fs::OpenOptionsExt;
            let file = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(directory.join("artifact.patch"))
                .map_err(|error| format!("SWE-bench task patch unavailable: {error}"))?;
            if !file.metadata()?.is_file() {
                return Err("SWE-bench task patch is not a regular file".into());
            }
            use std::io::Read;
            let mut bytes = Vec::new();
            (&file).read_to_end(&mut bytes)?;
            std::str::from_utf8(&bytes)?;
            return Ok(bytes);
        }
        let timeout_ms = self.delivery_timeout();
        let patch = platform_execution::with_timeout(
            timeout_ms.map(Duration::from_millis),
            self.backend.diff(DiffRequest {
                context: CallContext {
                    timeout_ms,
                    ..self.context()
                },
                branch_id: branch_id.into(),
                base_state_id: self.root.clone(),
            }),
        )
        .await??;
        self.filter_selected_patch(&patch.content).await
    }

    async fn filter_selected_patch(&self, patch: &str) -> Result<Vec<u8>> {
        let algorithm = &self.request.config.algorithm;
        let mode = if algorithm.namespace == "mcts" {
            algorithm
                .parameters
                .get("task")
                .and_then(|task| task.get("mode"))
                .and_then(Value::as_str)
        } else {
            None
        };
        let mode = mode.or(match &self.request.code_source {
            CodeSource::Task { task, .. } => Some(task.as_str()),
            _ => None,
        });
        let mut command = Command::new(&self.config.python_executable);
        command
            .args(["-I", "-B", "-m", "xgovernor_tasks.common.patch_export"])
            .args(mode)
            .current_dir(&self.directory)
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn()?;
        let mut input = child.stdin.take().ok_or("patch filter stdin unavailable")?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or("patch filter stderr unavailable")?;
        let deadline = self.delivery_timeout().map(Duration::from_millis);
        let output = platform_execution::with_timeout(deadline, async {
            let (write, output, stderr) = tokio::join!(
                async move { input.write_all(patch.as_bytes()).await },
                child.wait_with_output(),
                async move {
                    let mut tail = StderrTail::default();
                    let mut chunk = [0; 4096];
                    loop {
                        let size = stderr.read(&mut chunk).await?;
                        if size == 0 {
                            return Ok::<_, std::io::Error>(tail);
                        }
                        tail.push(&chunk[..size]);
                    }
                },
            );
            let output = output?;
            let stderr = stderr?;
            if !output.status.success() {
                let (tail, truncated) = stderr.diagnostic(self.config);
                let mut detail = format!("task patch filter exited with {}", output.status);
                if truncated {
                    detail.push_str(" (stderr truncated)");
                }
                if !tail.is_empty() {
                    detail.push_str("\n");
                    detail.push_str(&tail);
                }
                return Err(std::io::Error::other(detail));
            }
            write?;
            Ok(output.stdout)
        })
        .await??;
        Ok(output)
    }
}

fn artifact(id: &str, kind: &str, media_type: &str) -> ArtifactRef {
    ArtifactRef {
        artifact_id: id.into(),
        kind: kind.into(),
        media_type: media_type.into(),
        expires_at: None,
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
        let status = tokio::task::spawn_blocking(move || manager.run_status(&run_id)).await??;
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

fn stopped_result(reason: &str) -> RunResult {
    RunResult {
        summary: reason.into(),
        answer: String::new(),
        stop_reason: reason.into(),
        selected_candidate_id: None,
        artifacts: vec![],
        continuation: None,
        limitations: vec![],
    }
}
async fn send(input: &mut Writer<ChildStdin>, value: Value) -> Result<()> {
    input.send(&value).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackendRegistration;

    #[test]
    fn delivered_feedback_is_redacted_without_changing_candidate_identity() {
        let mut result = json!({"answer":"key-fixture", "summary":"done", "candidates":[
            {"candidate_id":"key-fixture", "summary":"key-fixture"}
        ], "evidence":[{"content":"key-fixture"}], "limitations":["key-fixture"]});
        redact_result_text(&mut result, &["key-fixture".into()]);
        assert_eq!(result["candidates"][0]["candidate_id"], "key-fixture");
        assert_eq!(result["candidates"][0]["summary"], "[REDACTED]");
        assert_eq!(result["answer"], "[REDACTED]");
        assert_eq!(result["evidence"][0]["content"], "[REDACTED]");
        assert_eq!(result["limitations"][0], "[REDACTED]");
    }

    #[test]
    fn algorithm_proxies() -> Result<()> {
        const CHILD: &str = "XG_TEST_PROXY_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", "worker::tests::algorithm_proxies"])
                .env_clear()
                .env(CHILD, "1")
                .env("UNRELATED_SETTING", "exclude")
                .env("HTTPS_PROXY", "https://proxy.invalid:8443")
                .env("https_proxy", "http://proxy.invalid:9080")
                .env("no_proxy", "")
                .output()?;
            assert!(output.status.success(), "{output:?}");
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return Ok(());
        }

        let mut command = Command::new("/usr/bin/env");
        set_algorithm_environment(&mut command);
        let output = command.arg("-0").as_std_mut().output()?;
        assert!(output.status.success());
        let actual = std::str::from_utf8(&output.stdout)?.split_terminator('\0');
        let expected = [
            "PATH=/usr/local/bin:/usr/bin:/bin",
            "HTTPS_PROXY=https://proxy.invalid:8443",
            "https_proxy=http://proxy.invalid:9080",
            "no_proxy=",
        ];
        assert_eq!(actual.collect::<BTreeSet<_>>(), BTreeSet::from(expected));
        Ok(())
    }

    #[derive(Default)]
    struct TestBackend {
        pending_root: Option<Arc<tokio::sync::Notify>>,
        turn_recovery: Option<TurnRecovery>,
        lease: Option<LeaseRenewals>,
        large_payloads: bool,
        queued_turns: Option<std::sync::atomic::AtomicBool>,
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
        "diff --git a/build/x.py b/build/x.py\n",
        "--- a/build/x.py\n+++ b/build/x.py\n@@ -1 +1 @@\n-x = 0\n+x = 1\n",
        "--- /dev/null\n+++ b/pkg/created.py\n@@ -0,0 +1 @@\n+value = 1\n",
        "diff --git a/pkg/__init__.py b/pkg/__init__.py\nnew file mode 100644\n",
    );

    #[async_trait::async_trait]
    impl ExecutionBackend for TestBackend {
        fn capabilities(&self) -> BackendCapabilities {
            BackendCapabilities {
                capabilities: if self.lease.is_some() {
                    [Capability::RenewRunLease, Capability::Inspect].into()
                } else if self.queued_turns.is_some() {
                    [
                        Capability::Fork,
                        Capability::AgentTurn,
                        Capability::AgentTurnTokenBudget,
                    ]
                    .into()
                } else if self.large_payloads {
                    [
                        Capability::Fork,
                        Capability::FileRead,
                        Capability::FileWrite,
                        Capability::AgentTurn,
                    ]
                    .into()
                } else {
                    BTreeSet::new()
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
        async fn snapshot(&self, _: SnapshotRequest) -> BackendResult<Snapshot> {
            unreachable!()
        }
        async fn fork(&self, request: ForkRequest) -> BackendResult<Branch> {
            if let Some(ready) = &self.queued_turns {
                let key = request.context.idempotency_key;
                if key == "barrier" {
                    ready.store(true, std::sync::atomic::Ordering::Release);
                }
                return Ok(Branch { branch_id: key });
            }
            assert!(self.large_payloads);
            Ok(Branch {
                branch_id: "fork".into(),
            })
        }
        async fn agent_turn(&self, request: AgentTurnRequest) -> BackendResult<JobReceipt> {
            if self.queued_turns.is_some() {
                assert!(request.token_budget.is_some());
                return Ok(JobReceipt {
                    job_id: request.branch_id,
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
            assert!(request.token_budget.is_some());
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
        async fn inspect(&self, request: InspectRequest) -> BackendResult<Content> {
            assert!(self.lease.is_some());
            Ok(Content {
                content: request.branch_id,
            })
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
        async fn release(&self, _: ReleaseRequest) -> BackendResult<Released> {
            unreachable!()
        }
        async fn wait_job(&self, _: CallContext, job: &str) -> BackendResult<JobState> {
            if let Some(ready) = &self.queued_turns {
                return Ok(if ready.load(std::sync::atomic::Ordering::Acquire) {
                    JobState::Completed(JobCompleted {
                        output: job.into(),
                        usage: [("total_tokens".into(), 1)].into(),
                        exit_code: None,
                        truncated: false,
                        outcome: None,
                    })
                } else {
                    JobState::Accepted
                });
            }
            if self.large_payloads {
                assert_eq!(job, "selector");
                return Ok(JobState::Completed(JobCompleted {
                    output: "partial".into(),
                    usage: BTreeMap::new(),
                    exit_code: None,
                    truncated: true,
                    outcome: Some(AgentTurnOutcome::ModelOutputLimit),
                }));
            }
            assert!(self.turn_recovery.as_ref().unwrap().recover_receipt);
            assert_eq!(job, "recovered-job");
            Ok(JobState::Completed(JobCompleted {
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
            assert!(r
                .context
                .timeout_ms
                .is_some_and(|ms| ms > 30_000 && ms <= 90_000));
            Ok(Content {
                content: format!(
                    "{PRODUCT_PATCH}Binary files /dev/null and b/pkg/__pycache__/created.pyc differ\n\
                    --- /dev/null\n+++ b/build/cache.txt\n@@ -0,0 +1 @@\n+generated\n\
                    --- /dev/null\n+++ b/testcases.py\n@@ -0,0 +1 @@\n+assert True\n"
                ),
            })
        }
        async fn export_workspace(
            &self,
            r: ExportWorkspaceRequest,
        ) -> BackendResult<WorkspaceExported> {
            assert!(r
                .context
                .call
                .timeout_ms
                .is_some_and(|ms| ms > 30_000 && ms <= 90_000));
            Err(BackendError::Rejected {
                code: ErrorCode::DeadlineExceeded,
                message: "export timed out".into(),
            })
        }
    }

    fn test_request(namespace: &str) -> StartRequest {
        serde_json::from_value(json!({
            "start_key":"test", "goal":"repair", "content":"",
            "code_source":{"kind":"snapshot","state_id":"root"},
            "config":{"budget":{"max_tokens":1,"max_time_ms":90_000},"network_policy":"offline",
                "backend":{"selection":"auto"}, "requirements":{"capabilities":[],"isolation":"none","joint_snapshots":false,"independent_branches":false},
                "algorithm":{"namespace":namespace,"version":"1","schema":"v1","parameters":{}}},
            "approval":{"budget":{"max_tokens":1,"max_time_ms":90_000}}
        })).unwrap()
    }

    #[tokio::test]
    async fn many_candidate_turns_wait_for_the_same_token_budget() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plugin = root.path().join("fixture");
        std::fs::create_dir(&plugin)?;
        std::fs::write(
            plugin.join("__main__.py"),
            include_str!("../tests/fixtures/queued_candidate_turns.py"),
        )?;
        let backend = Arc::new(TestBackend {
            queued_turns: Some(false.into()),
            ..Default::default()
        });
        let manager = RunManager::open(
            root.path().join("runs"),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let mut request = test_request("fixture");
        request.config.budget.max_tokens = Some(100);
        request.approval.budget = request.config.budget.clone();
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(36)),
        ]);
        let id = manager.start_run(request)?.run_id;
        let run_directory = manager.run_directory(&id)?;
        std::fs::create_dir(run_directory.join("algorithm.stderr"))?;
        let config = serde_json::from_value(json!({
            "runs_dir":root.path().join("runs"), "algorithms_dir":root.path(), "models":{},
        }))?;
        execute(&manager, &config, backend, &id).await?;
        let done = manager.result_run(ResultRequest { run_id: id.clone() })?;
        assert_eq!(done.run.status, RunStatus::Completed, "{:?}", done.failure);
        assert!(std::fs::read_to_string(run_directory.join("events.jsonl"))?
            .lines()
            .any(|line| {
                let event: Value = serde_json::from_str(line).unwrap();
                event["payload"]["name"] == "algorithm_stderr"
                    && event["payload"]["data"]["error"].is_string()
            }));
        let usage: Usage =
            serde_json::from_slice(&std::fs::read(run_directory.join("usage.json"))?)?;
        assert_eq!(usage.tokens, 36);
        assert!(!usage.token_usage_incomplete);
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
        let mut request = test_request("fixture");
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(1)),
        ]);
        let id = manager.start_run(request)?.run_id;
        let config = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":root.path(), "models":{},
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

    #[tokio::test]
    async fn sdk_and_worker_deliver_large_messages_with_no_workload_limits() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plugin = root.path().join("fixture");
        std::fs::create_dir(&plugin)?;
        std::os::unix::fs::symlink(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../sdk"),
            plugin.join("xgovernor_sdk"),
        )?;
        std::fs::write(
            plugin.join("__main__.py"),
            r#"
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
assert params["goal"] == "修" * 400_000
assert json.loads(Path(os.environ["XGOVERNOR_TASK_RUNTIME"]).read_text())["request"]["goal"] == params["goal"]
identity = {key: params[key] for key in ("plugin_id", "run_id")}
transport.send(result(start["id"], {"run_id": params["run_id"], "status": "accepted"}, method="plugin.start"))
host = RpcHostCapabilities(transport, **identity, granted=set(params["granted_capabilities"]))
branch = host.fork(params["root_state_id"], timeout_ms=None, idempotency_key="fork")["branch_id"]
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
"#,
        )?;
        let backend = Arc::new(TestBackend {
            large_payloads: true,
            ..Default::default()
        });
        let runs = root.path().join("runs");
        let manager = RunManager::open(
            &runs,
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let mut request = test_request("fixture");
        request.goal = "修".repeat(400_000);
        request.config.budget.max_tokens = None;
        request.config.budget.max_time_ms = None;
        request.approval.budget = request.config.budget.clone();
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(1)),
        ]);
        let id = manager.start_run(request)?.run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":root.path(), "models":{},
            "python_executable":std::env::var("XGOVERNOR_TEST_PYTHON").unwrap_or_else(|_| "python3".into()),
        }))?;
        execute(&manager, &config, backend, &id).await?;
        let done = manager.result_run(ResultRequest { run_id: id.clone() })?;
        assert_eq!(done.run.status, RunStatus::Completed, "{:?}", done.failure);
        let result = done.result.unwrap();
        assert_eq!(result.answer, "答".repeat(400_000));
        assert_eq!(result.limitations.len(), 10);
        let directory = manager.run_directory(&id)?;
        let events = std::fs::read_to_string(directory.join("events.jsonl"))?;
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

    #[cfg(target_os = "linux")] // Uses the Linux-only worktree backend.
    #[tokio::test]
    async fn stopped_adapter_turns_reach_search_and_require_a_scored_artifact() -> Result<()> {
        use platform_contracts_agent::*;
        use platform_contracts_sandbox::ProviderKind;
        use platform_sandbox::{
            quota::{InstanceManager, InstanceManagerConfig},
            worktree::{WorktreeConfig, WorktreeDeployment, WorktreeProvider},
            SqliteProviderInstanceLedger,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct FixtureAgent {
            turns: AtomicUsize,
            workspaces: Mutex<BTreeMap<String, PathBuf>>,
        }

        #[async_trait::async_trait]
        impl AgentRuntime for FixtureAgent {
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
                let turn = self.turns.fetch_add(1, Ordering::SeqCst);
                let (sender, receiver) = tokio::sync::mpsc::channel(2);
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
                        }
                    }
                    1 => {
                        let product =
                            self.workspaces.lock().unwrap()[&request.runtime_id].join("answer.txt");
                        std::fs::write(product, b"verified\n").unwrap();
                        RuntimeEvent::Completed {
                            outcome: RuntimeTurnOutcome::ModelOutputLimit,
                            usage,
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
        std::fs::write(
            plugin.join("__main__.py"),
            include_str!("../tests/fixtures/stopped_turn_search.py"),
        )?;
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
        let provider = Arc::new(WorktreeProvider::open(WorktreeConfig {
            state_dir: state.clone(),
            source_repository: source.clone(),
            instance_ttl: Duration::from_secs(90),
            snapshot_ttl: Duration::from_secs(90),
            deployment: WorktreeDeployment {
                network_isolated: true,
                ..Default::default()
            },
            path_isolation: None,
        })?);
        let instances = Arc::new(InstanceManager::new(
            provider.clone(),
            provider.clone(),
            Arc::new(SqliteProviderInstanceLedger::open_in_memory()?),
            ProviderKind("worktree".into()),
            InstanceManagerConfig::new(8),
        ));
        let runtime = Arc::new(FixtureAgent::default());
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
                    network_policies: [NetworkPolicy::Offline].into(),
                    joint_snapshots: true,
                    independent_branches: true,
                    can_reset_history: true,
                },
            }],
        )?;
        let mut request = test_request("fixture");
        request.config.budget.max_tokens = None;
        request.approval.budget = request.config.budget.clone();
        request.config.network_policy = NetworkPolicy::Offline;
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
            NetworkPolicy::Offline,
            None,
            Default::default(),
            provider,
            repository.into(),
        )?;
        let config = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":directory.path(), "models":{},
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
            network_policy: NetworkPolicy::Offline,
        };
        execute_claimed(&manager, &config, Arc::new(own), &id, request, Some(root)).await?;
        let result = manager.result_run(ResultRequest { run_id: id.clone() })?;
        assert_eq!(
            result.run.status,
            RunStatus::Completed,
            "{:?}",
            result.failure
        );
        let outcome = result.result.unwrap();
        assert!(outcome.limitations.iter().any(|note| note.contains(
            "Solver stopped with max_turns and its deliverable did not pass evaluation"
        )));
        let selected = outcome
            .selected_candidate_id
            .expect("verified product must be selected");
        let mut events = Vec::new();
        let mut after_sequence = 0;
        loop {
            let page = manager.status_run(StatusRequest {
                run_id: id.clone(),
                after_sequence,
                limit: 100,
            })?;
            events.extend(page.events);
            if !page.has_more {
                break;
            }
            after_sequence = page.next_sequence;
        }
        let details: Vec<Value> = events
            .into_iter()
            .filter_map(|event| match event.event {
                EventPayload::Extension { data, .. } => {
                    serde_json::from_str(data["summary"].as_str()?.strip_prefix("mcts.event.v1 ")?)
                        .ok()
                }
                _ => None,
            })
            .collect();
        assert!(details
            .iter()
            .any(|event| event["payload"]["data"]["stop_reason"] == "max_turns"));
        assert!(details
            .iter()
            .any(|event| event["payload"]["data"]["partial_output"]
                == "partial output from the failed turn"));
        let selection = details
            .iter()
            .find(|event| event["type"] == "selection")
            .unwrap();
        assert_eq!(selection["payload"]["candidate_ids"], json!([selected]));
        let reason = selection["payload"]["reason"].as_str().unwrap();
        assert!(
            reason.contains("model_output_limit")
                && reason.contains("passed independent evaluation")
        );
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
        let mut request = test_request("fixture");
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(1)),
        ]);
        let id = manager.start_run(request)?.run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":runs, "algorithms_dir":root.path(), "models":{}, "record_execution":true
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
            .any(|event| event["payload"]["name"] == "plugin.progress"
                && event["payload"]["data"]["summary"] == "Author output: db_password=[REDACTED]"));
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

        // Old ledgers can still contain the original unfiltered progress message.
        let db = rusqlite::Connection::open(runs.join("runs.sqlite"))?;
        db.execute(
            "UPDATE events SET event=json_set(event,'$.payload.namespace','mcts','$.payload.data.summary',?1)
             WHERE run_id=?2 AND json_extract(event,'$.payload.name')='plugin.progress'",
            ("db_password=fictional-old-progress", &id),
        )?;
        let page = manager.status_run(StatusRequest {
            run_id: id.clone(),
            after_sequence: 0,
            limit: orchestration_mcp::MAX_PAGE_SIZE,
        })?;
        let mut follow = orchestration_mcp::follow::Follow::default();
        let display: Vec<_> = page
            .events
            .into_iter()
            .filter_map(|row| follow.consume(row))
            .collect();
        assert!(display.iter().any(|line| line.contains("[REDACTED]")));
        assert!(display.iter().all(|line| !line.contains("fictional-")));
        let old_export = root.path().join("old-export.json");
        manager.export_run(&id, &old_export, None)?;
        assert!(!std::fs::read_to_string(old_export)?.contains("fictional-old-progress"));
        manager.cancel_run(CancelRequest {
            run_id: id.clone(),
            reason: "already terminal".into(),
        })?;
        assert!(!std::fs::read_to_string(directory.join("events.jsonl"))?
            .contains("fictional-old-progress"));
        Ok(())
    }

    #[tokio::test]
    async fn stalled_run_projection_does_not_hold_the_ledger_writer() -> Result<()> {
        let root = tempfile::tempdir()?;
        let manager = RunManager::open(
            root.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: TestBackend::default().capabilities(),
            }],
        )?;
        let blocked = manager.start_run(test_request("fixture"))?.run_id;
        let mut second = test_request("fixture");
        second.start_key = "second".into();
        let independent = manager.start_run(second)?.run_id;
        let file = std::fs::File::open(manager.run_directory(&blocked)?.join("events.jsonl"))?;
        assert_eq!(unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) }, 0);
        let writer = manager.clone();
        let blocked_id = blocked.clone();
        let claim = tokio::task::spawn_blocking(move || writer.claim(&blocked_id));
        let advanced = tokio::time::timeout(Duration::from_secs(3), async {
            while manager.run_status(&blocked)? != RunStatus::Running {
                tokio::task::yield_now().await;
            }
            let writer = manager.clone();
            tokio::task::spawn_blocking(move || writer.claim(&independent)).await??;
            assert!(!claim.is_finished());
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await;
        drop(file);
        claim.await??;
        advanced??;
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
        assert_eq!(exported["request"], projected);
        assert_eq!(projected["goal"], "Use [REDACTED] in the fixture");
        assert_eq!(projected["content"], projected["goal"]);
        Ok(())
    }

    #[test]
    fn long_runs_restore_the_projection_at_a_completed_page_boundary() -> Result<()> {
        use orchestration_contract::event::RunEvent;
        use orchestration_mcp::{display::Settings, MAX_PAGE_SIZE};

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
    fn zero_limits_stop_admission_and_unset_limits_allow_it() -> Result<()> {
        let root = tempfile::tempdir()?;
        let manager = RunManager::open(
            root.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: TestBackend::default().capabilities(),
            }],
        )?;
        for (key, max_tokens, max_time_ms, available) in [
            ("unlimited", None, None, true),
            ("zero-tokens", Some(0), None, false),
            ("zero-time", None, Some(0), false),
        ] {
            let mut request = test_request("test");
            request.start_key = key.into();
            request.config.budget.max_tokens = max_tokens;
            request.config.budget.max_time_ms = max_time_ms;
            request.approval.budget = request.config.budget.clone();
            let run_id = manager.start_run(request)?.run_id;
            manager.claim(&run_id)?;
            assert_eq!(
                manager.account_usage(&run_id, Usage::default())?,
                available,
                "{key}"
            );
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
            "runs_dir":dir.path(), "algorithms_dir":dir.path(), "models":{},
        }))?;
        let mut request = test_request("test");
        request.config.budget = Default::default();
        request.approval.budget = Default::default();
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
        assert_eq!(result.run.cleanup, CleanupStatus::Complete);
        Ok(())
    }

    #[tokio::test]
    async fn soft_token_usage_keeps_the_observed_lower_bound_and_marks_missing_data() -> Result<()>
    {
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
            "runs_dir": dir.path().join("runs"), "algorithms_dir": dir.path(), "models": {},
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
        worker
            .account_job("command", &BTreeMap::new(), false)
            .await?;
        assert!(!worker.usage.token_usage_incomplete);
        worker
            .resources
            .soft_turn_jobs
            .extend(["partial".into(), "missing".into()]);
        let observed = [("observed_total_tokens".into(), 17)].into();
        worker.account_job("partial", &observed, false).await?;
        worker.account_job("partial", &observed, false).await?;
        worker
            .account_job("missing", &BTreeMap::new(), false)
            .await?;
        assert_eq!(worker.usage.tokens, 17);
        assert!(worker.usage.token_usage_incomplete);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn lease_renews_during_dispatch_accounting_and_stops_after_the_mutation() -> Result<()> {
        use std::{future::poll_fn, sync::atomic::Ordering, task::Poll};

        use orchestration_backend_own::OwnBackend;
        use platform_agent_opencode::OpenCodeRuntime;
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
            "runs_dir": runs, "algorithms_dir": dir.path(), "models": {}, "lease_ttl_ms": 600,
        }))?;
        let request = test_request("test");
        let run_id = manager.start_run(request.clone())?.run_id;
        manager.claim(&run_id)?;
        let provider = Arc::new(E2bProvider::new());
        let own = OwnBackend::open(
            &dir.path().join("backend.sqlite"),
            Arc::new(OpenCodeRuntime::new("unused")),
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
        worker.resources.branches.insert("candidate".into());
        worker.usage.tokens = 1;
        let context = worker.context();
        let call = json!({
            "method": "host.inspect",
            "params": InspectRequest {
                context: context.clone(),
                branch_id: "candidate".into(),
                view: InspectView::Summary,
            },
        });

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

        // Dispatch must yield at accounting while the writer still holds the lock.
        let writes = worker.writes.clone();
        let mut dispatch = std::pin::pin!(worker.dispatch(&call, None));
        poll_fn(|cx| {
            assert!(dispatch.as_mut().poll(cx).is_pending());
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
        let (reply, ()) = tokio::try_join!(dispatch, confirm)?;
        holder.await??;
        assert_eq!(reply["content"], "candidate");
        let usage: Usage = serde_json::from_slice(&std::fs::read(directory.join("usage.json"))?)?;
        assert_eq!(usage.tokens, 1);
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_worker_between_receipt_writes_can_reconcile_usage() -> Result<()> {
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
            "runs_dir":root, "algorithms_dir":"unused", "models":{},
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
            worker.resources.turn_reservations.insert(
                key.into(),
                TurnReservation {
                    request_digest: "request".into(),
                    reply: None,
                    settled: false,
                },
            );
            manager.reserve_token_turn(&run_id, key)?;
            let context = MutationContext {
                call: worker.context(),
                idempotency_key: key.into(),
            };
            worker
                .mutation_call(
                    "host.agent_turn",
                    &context,
                    std::future::ready(Ok(JobReceipt {
                        job_id: "recovered-job".into(),
                        status: Accepted::Accepted,
                    })),
                )
                .await?;
            // The receipt was received and journaled, but the outer Agent-turn
            // path has yet to bind it to the reservation.
            std::future::pending::<()>().await;
            return Ok(());
        }

        let run_id = manager.start_run(test_request("test"))?.run_id;
        let directory = manager.run_directory(&run_id)?;
        let journal_path = directory.join("execution.json");
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "worker::tests::interrupted_worker_between_receipt_writes_can_reconcile_usage",
            ])
            .env(CHILD_RUN, &run_id)
            .env(CHILD_DIR, &root)
            .kill_on_drop(true)
            .spawn()?;
        let mut initial = tokio::time::timeout(Duration::from_secs(5), async {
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
        assert!(initial.turn_reservations["original-turn"].reply.is_none());
        assert!(initial
            .operations
            .contains_key("host.agent_turn:original-turn"));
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
        assert!(read_usage().token_usage_incomplete);

        let request = manager.request(&run_id)?;
        let assert_readers = |expected| -> Result<()> {
            let receipt = manager.find_start(&request.start_key)?.unwrap();
            let result = manager.result_run(ResultRequest {
                run_id: run_id.clone(),
            })?;
            let status = manager.status_run(StatusRequest {
                run_id: run_id.clone(),
                after_sequence: 0,
                limit: 100,
            })?;
            let (feedback, _) = manager.result_with_patch(
                ResultRequest {
                    run_id: run_id.clone(),
                },
                256 * 1024,
            )?;
            let exported = directory.join(format!("record-{expected:?}.json"));
            manager.export_run(&run_id, &exported, 256 * 1024)?;
            let projected: Value =
                serde_json::from_slice(&std::fs::read(directory.join("state.json"))?)?;
            let exported: Value = serde_json::from_slice(&std::fs::read(exported)?)?;
            assert_eq!(receipt.run_id, run_id);
            assert_eq!(receipt.status, expected);
            assert_eq!(result.run, status.run);
            assert_eq!(result.run, feedback.run);
            assert_eq!(exported["run"], serde_json::to_value(&result.run)?);
            assert_eq!(projected["status"], exported["run"]["status"]);
            assert_eq!(projected["cleanup"], exported["run"]["cleanup"]);
            assert_eq!(projected["record"]["usage"], exported["usage"]);
            assert_eq!(result.run.status, expected);
            Ok(())
        };
        assert_readers(RunStatus::Running)?;
        manager.reconcile_interruption(&run_id)?;
        assert_readers(RunStatus::Interrupted)?;

        // Older journals could lose the operation entry before binding the
        // receipt. Replay that state again after accounting committed.
        initial.operations.clear();
        for _ in 0..2 {
            atomic_json(&journal_path, &initial)?;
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
        let journal: Resources = serde_json::from_slice(&std::fs::read(journal_path)?)?;
        assert!(journal.turn_reservations["original-turn"].settled);
        assert_eq!(journal.jobs.get("recovered-job"), Some(&true));
        let summary = manager.result_run(ResultRequest { run_id })?.run;
        assert_eq!(summary.status, RunStatus::Interrupted);
        assert_eq!(summary.cleanup, CleanupStatus::Unknown);
        Ok(())
    }

    #[tokio::test]
    async fn lost_turn_receipt_retains_usage_evidence_until_reconciled() {
        for recover_receipt in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let backend = Arc::new(TestBackend {
                turn_recovery: Some(TurnRecovery {
                    recover_receipt,
                    receipt_checks: std::sync::atomic::AtomicUsize::new(0),
                }),
                ..Default::default()
            });
            let manager = RunManager::open(
                directory.path(),
                vec![BackendRegistration {
                    kind: BackendKind::Docker,
                    capabilities: backend.capabilities(),
                }],
            )
            .unwrap();
            let config: Configuration = serde_json::from_value(json!({
                "runs_dir":directory.path(), "algorithms_dir":"unused", "models":{},
            }))
            .unwrap();
            let run_id = manager.start_run(test_request("test")).unwrap().run_id;
            let mut worker = Worker::new(
                &manager,
                &config,
                manager.claim(&run_id).unwrap(),
                backend,
                &run_id,
                manager.run_directory(&run_id).unwrap(),
            );
            worker.root = "root".into();
            let mut request = AgentTurnRequest {
                context: MutationContext {
                    call: worker.context(),
                    idempotency_key: "original-turn".into(),
                },
                branch_id: "branch".into(),
                input: "solve".into(),
                profile: None,
                token_budget: None,
            };
            let expected_unknown = |error: Box<dyn std::error::Error + Send + Sync>| {
                assert!(matches!(
                    error.downcast_ref::<BackendError>(),
                    Some(BackendError::OutcomeUnknown { .. })
                ));
            };
            expected_unknown(worker.agent_turn(request.clone(), 1).await.unwrap_err());
            request.context.call.timeout_ms = request.context.call.timeout_ms.map(|ms| ms / 2);
            expected_unknown(worker.agent_turn(request, 1).await.unwrap_err());
            let usage = || -> Usage {
                serde_json::from_slice(&std::fs::read(worker.directory.join("usage.json")).unwrap())
                    .unwrap()
            };
            // This projection already exists if the worker vanishes right now.
            assert_eq!(
                usage(),
                Usage {
                    token_usage_incomplete: true,
                    ..Usage::default()
                }
            );
            let run_directory = worker.directory.clone();
            assert_eq!(worker.cleanup().await, CleanupStatus::Complete);
            let final_usage: Usage =
                serde_json::from_slice(&std::fs::read(run_directory.join("usage.json")).unwrap())
                    .unwrap();
            assert_eq!(final_usage.tokens, u64::from(recover_receipt));
            assert_eq!(final_usage.token_usage_incomplete, !recover_receipt);
            let journal: Resources = serde_json::from_slice(
                &std::fs::read(run_directory.join("execution.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(
                journal.turn_reservations.contains_key("original-turn"),
                !recover_receipt
            );
            assert_eq!(
                journal
                    .operations
                    .contains_key("host.agent_turn:original-turn"),
                !recover_receipt
            );
        }
    }

    #[tokio::test]
    async fn zsoft_validates_and_exports_the_task_directory() -> Result<()> {
        let root = tempfile::tempdir()?;
        let algorithms = root.path().join("algorithms/mcts");
        std::fs::create_dir_all(&algorithms)?;
        std::fs::write(
            algorithms.join("__main__.py"),
            "import os\nfrom pathlib import Path\ninput()\nPath('zsoft-path').write_text(os.environ['ZSOFT_TASKS_DIR'])\n",
        )?;
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            root.path().join("runs"),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let path = root.path().join("config.json");
        let mut config_json = json!({
            "runs_dir":"runs", "algorithms_dir":"algorithms", "models":{}
        });
        std::fs::write(&path, config_json.to_string())?;
        let config = Configuration::load(&path)?;
        let mut request = test_request("mcts");
        request
            .config
            .algorithm
            .parameters
            .insert("task".into(), json!({"mode": "zsoft"}));
        let service = crate::service::Service {
            manager,
            configuration: path.clone(),
            executable: "unused".into(),
        };
        let error = crate::entry::admitted_service(&service, &config, &request)
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.downcast_ref::<RunError>().unwrap().code,
            RunErrorCode::InvalidRequest
        );
        assert!(error.to_string().contains("zsoft_tasks_dir"));

        let tasks = root.path().join("task-bundle");
        std::fs::create_dir(&tasks)?;
        config_json["zsoft_tasks_dir"] = json!("task-bundle");
        std::fs::write(&path, config_json.to_string())?;
        let config = Configuration::load(&path)?;
        let run_id = service.manager.start_run(request)?.run_id;
        execute(&service.manager, &config, backend, &run_id).await?;
        let run = service.manager.run_directory(&run_id)?;
        assert_eq!(
            std::fs::read_to_string(run.join("zsoft-path"))?,
            tasks.canonicalize()?.to_str().unwrap(),
        );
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

    #[tokio::test]
    async fn swebench_loader_can_cross_the_old_deadline_and_can_be_cancelled() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let (python, site) = test_python_site(directory.path())?;
        let common = site.join("xgovernor_tasks/common");
        std::fs::create_dir_all(&common)?;
        std::fs::write(
            common.join("mode.py"),
            r#"
from types import SimpleNamespace
from time import sleep

def load(_spec, **_kwargs):
    sleep(61)
    return SimpleNamespace(row={"instance_id": "example__repo-1", "repo": "example/repo",
         "base_commit": "a" * 40, "problem_statement": "Bearer authentication should return 401"})

class Spec:
    def loader(self):
        return load

MODES = {"sweverified": Spec()}
"#,
        )?;
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            directory.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let mut request = test_request("mcts");
        request.config.budget.max_tokens = None;
        request.config.budget.max_time_ms = None;
        request.approval.budget = request.config.budget.clone();
        request.code_source = CodeSource::Task {
            task: "swe_bench".into(),
            reference: "example__repo-1".into(),
        };
        request.config.algorithm.parameters.insert(
            "task".into(),
            json!({
                "mode":"sweverified","arguments":{"instance_id":"example__repo-1"}
            }),
        );
        let id = manager.start_run(request)?.run_id;
        let config = serde_json::from_value(json!({
            "runs_dir":directory.path(),"algorithms_dir":"unused","models":{},"python_executable":python,
            "tasks":{"swe_bench":{"image":"fixture","working_directory":"/testbed",
                "default_network_policy":"offline","instances":{"example__repo-1":{
                    "repository":"https://github.com/example/repo.git","commit":"a".repeat(40)
                }}
            }}
        }))?;
        let mut worker = Worker::new(
            &manager,
            &config,
            manager.claim(&id)?,
            backend,
            &id,
            manager.run_directory(&id)?,
        );
        let row = worker.swebench_instance().await?.unwrap();
        assert_eq!(
            row["problem_statement"],
            "Bearer authentication should return 401"
        );
        let cancel = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            manager.cancel_run(CancelRequest {
                run_id: id,
                reason: "stop test".into(),
            })
        };
        let (outcome, cancelled) = tokio::join!(worker.run(None), cancel);
        cancelled?;
        assert_eq!(outcome?.0, RunStatus::Cancelled);
        Ok(())
    }

    #[tokio::test]
    async fn event_validator_uses_installed_module_in_isolated_mode() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (python, site) = test_python_site(root.path())?;
        let bridge = site.join("xgovernor_mcts/bridge");
        std::fs::create_dir_all(&bridge)?;
        std::fs::write(
            bridge.join("event_validator.py"),
            "import json, os, sys\nfor line in sys.stdin:\n    print(json.dumps({'valid': bool(sys.flags.isolated and os.path.exists('run-directory'))}))\n",
        )?;
        let directory = root.path().join("run");
        std::fs::create_dir(&directory)?;
        std::fs::write(directory.join("run-directory"), "")?;
        std::fs::write(
            directory.join("xgovernor_mcts.py"),
            "raise RuntimeError('loaded from the working directory')\n",
        )?;

        let mut validator = EventValidator::start(&python, &directory, Duration::from_secs(1))?;
        validator.validate(&json!({})).await
    }

    #[tokio::test]
    async fn admits_zero_but_rejects_unenforceable_monetary_budgets() {
        let directory = tempfile::tempdir().unwrap();
        let manager = RunManager::open(
            directory.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: TestBackend::default().capabilities(),
            }],
        )
        .unwrap();
        let mut request = test_request("mcts");
        request.config.budget.max_cost_microunits = Some(100);
        request.approval.budget = request.config.budget.clone();
        let error = manager.start_run(request.clone()).unwrap_err();

        assert_eq!(error.code, RunErrorCode::CapabilityMismatch);
        assert!(error.message.contains("cost accounting is unavailable"));
        assert!(error.message.contains("token and time limits"));
        request.config.budget.max_cost_microunits = Some(0);
        request.approval.budget = request.config.budget.clone();
        let accepted = manager.start_run(request).unwrap();
        assert_eq!(accepted.status, RunStatus::Accepted);
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":directory.path(), "algorithms_dir":"unused", "models":{},
        }))
        .unwrap();
        let run_id = accepted.run_id;
        execute(&manager, &config, Arc::new(TestBackend::default()), &run_id)
            .await
            .unwrap();
        assert!(!manager
            .run_directory(&run_id)
            .unwrap()
            .join("execution.json")
            .exists());
        let terminal = manager.result_run(ResultRequest { run_id }).unwrap();
        assert_eq!(terminal.run.cleanup, CleanupStatus::Complete);
        assert_eq!(terminal.result.unwrap().stop_reason, "budget_exhausted");
    }

    #[tokio::test]
    async fn cancellation_settles_a_run_waiting_for_event_validation() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir()?;
        let plugin = root.path().join("mcts");
        std::fs::create_dir(&plugin)?;
        std::fs::write(
            plugin.join("__main__.py"),
            r#"
import json
def send(**fields):
    print(json.dumps({"jsonrpc": "2.0", **fields}), flush=True)
initialize = json.loads(input())
send(id=initialize["id"], result={"api_version":"mcts.rpc.v1","plugin_version":"1",
    "required_host_capabilities":[],"optional_host_capabilities":[]})
start = json.loads(input())
params = start["params"]
send(id=start["id"], result={"run_id":params["run_id"],"status":"accepted"})
send(method="plugin.started", params={"run_id":params["run_id"], "plugin_id":params["plugin_id"],
    "sequence":1, "summary":"MCTS search started"})
input()
"#,
        )?;
        let runner = root.path().join("python");
        std::fs::write(
            &runner,
            r#"#!/bin/sh
if [ "$1" = -I ]; then
    exec python3 -c 'from pathlib import Path; import time; input(); Path("validator-waiting").touch(); time.sleep(60)'
fi
exec python3 "$@"
"#,
        )?;
        std::fs::set_permissions(&runner, std::fs::Permissions::from_mode(0o700))?;
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            root.path().join("runs"),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )?;
        let mut request = test_request("mcts");
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(1)),
        ]);
        let id = manager.start_run(request)?.run_id;
        let run_directory = manager.run_directory(&id)?;
        let config = serde_json::from_value(json!({
            "runs_dir":root.path().join("runs"), "algorithms_dir":root.path(),
            "models":{}, "python_executable":runner,
        }))?;
        tokio::time::timeout(Duration::from_secs(8), async {
            let (outcome, cancelled) =
                tokio::join!(execute(&manager, &config, backend, &id), async {
                    while !run_directory.join("validator-waiting").is_file() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    manager.cancel_run(CancelRequest {
                        run_id: id.clone(),
                        reason: "user detached from the task".into(),
                    })
                });
            outcome?;
            cancelled?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await??;
        let result = manager.result_run(ResultRequest { run_id: id })?;
        assert_eq!(result.run.status, RunStatus::Cancelled);
        assert_eq!(result.result.unwrap().stop_reason, "user_cancelled");
        Ok(())
    }

    #[tokio::test]
    async fn initialization_timeout_records_process_and_redacted_stderr_tail() {
        const SECRET_ENV: &str = "XG_TEST_INITIALIZATION_TIMEOUT_CREDENTIAL";
        const SECRET: &str =
            "synthetic-test-credential-not-for-logs\nsynthetic-credential-continuation";
        let directory = tempfile::tempdir().unwrap();
        let script_dir = directory.path().join("silent");
        std::fs::create_dir(&script_dir).unwrap();
        std::fs::write(
            script_dir.join("__main__.py"),
            format!(
                "import json, sys, time\n\
                 init = json.loads(sys.stdin.readline())\n\
                 assert init['method'] == 'plugin.initialize'\n\
                 print(json.dumps(dict(jsonrpc='2.0', id=init['id'], result=dict(api_version='mcts.rpc.v1', plugin_version='1', required_host_capabilities=[], optional_host_capabilities=[]))), flush=True)\n\
                 assert json.loads(sys.stdin.readline())['method'] == 'plugin.start'\n\
                 print('old output\\n' * 10000, file=sys.stderr)\n\
                 print('x' * 3000, file=sys.stderr)\n\
                 print('-----BEGIN OPENSSH PRIVATE KEY-----', file=sys.stderr)\n\
                 print('synthetic-private-key-body\\n' * 500, file=sys.stderr, end='')\n\
                 print('-----END OPENSSH PRIVATE KEY-----', file=sys.stderr)\n\
                 print('still initializing: ' + {SECRET:?}, file=sys.stderr)\n\
                 time.sleep(60)\n"
            ),
        )
        .unwrap();
        let backend = Arc::new(TestBackend::default());
        let manager = RunManager::open(
            directory.path(),
            vec![BackendRegistration {
                kind: BackendKind::E2b,
                capabilities: backend.capabilities(),
            }],
        )
        .unwrap();
        let mut request = test_request("silent");
        request.config.algorithm.parameters.extend([
            ("max_iters".into(), json!(1)),
            ("branching".into(), json!(1)),
        ]);
        let run_id = manager.start_run(request).unwrap().run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":directory.path(), "algorithms_dir":directory.path(),
            "models":{"solver":{"provider":"test","model":"test","api_base":"http://localhost",
                "credential_ref":format!("env:{SECRET_ENV}")}}
        }))
        .unwrap();
        std::env::set_var(SECRET_ENV, SECRET);
        let execution = execute(&manager, &config, backend, &run_id).await;
        std::env::remove_var(SECRET_ENV);
        execution.unwrap();

        let terminal = manager
            .result_run(ResultRequest {
                run_id: run_id.clone(),
            })
            .unwrap();
        assert_eq!(terminal.run.status, RunStatus::Failed);
        assert_eq!(terminal.run.cleanup, CleanupStatus::Complete);
        assert!(terminal.result.is_none());
        let message = terminal.failure.unwrap().message;
        let details: Value = serde_json::from_str(
            message
                .strip_prefix("algorithm initialization timed out: ")
                .expect(&message),
        )
        .unwrap();
        assert!(details["elapsed_ms"].as_u64().unwrap() >= 10_000);
        assert!(details["pid"].as_u64().unwrap() > 0);
        assert_eq!(details["exec_succeeded"], true);
        assert_eq!(details["initialize_written"], true);
        assert_eq!(details["child_exited"], false);
        assert_eq!(details.get("exit_code"), Some(&Value::Null));
        assert_eq!(details.get("exit_signal"), Some(&Value::Null));
        assert_eq!(details["stderr_truncated"], true);
        assert!(details["stderr_tail"]
            .as_str()
            .unwrap()
            .ends_with("still initializing: [REDACTED]"));
        let events =
            std::fs::read_to_string(manager.run_directory(&run_id).unwrap().join("events.jsonl"))
                .unwrap();
        assert!(events
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .any(
                |event| event["payload"]["name"] == "algorithm_initialization_timeout"
                    && event["payload"]["data"] == details
            ));
        let stderr = std::fs::read_to_string(
            manager
                .run_directory(&run_id)
                .unwrap()
                .join("algorithm.stderr"),
        )
        .unwrap();
        for fragment in SECRET.lines().chain(["synthetic-private-key-body"]) {
            assert!(!events.contains(fragment));
            assert!(!stderr.contains(fragment));
        }
        assert!(!stderr.contains("OPENSSH PRIVATE KEY"));
        assert!(stderr.ends_with("still initializing: [REDACTED]\n"));
    }

    #[test]
    fn swebench_requires_the_configured_instance_repository_and_commit() {
        let commit = "a".repeat(40);
        let source = crate::config::GitWorkspace {
            repository: "https://github.com/example/repository.git".into(),
            commit: commit.clone(),
        };
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir": "runs", "algorithms_dir": "algorithms", "models": {},
            "tasks": {"swe_bench": {
                "image": "fixture", "working_directory": "/testbed",
                "default_network_policy": "offline",
                "instances": {"example__repository-1": source},
            }},
        }))
        .unwrap();
        let mut request = test_request("mcts");
        request.code_source = CodeSource::Task {
            task: "swe_bench".into(),
            reference: "example__repository-1".into(),
        };
        request.config.algorithm.parameters.insert(
            "task".into(),
            json!({
                "mode":"sweverified", "arguments":{"instance_id":"example__repository-2"},
            }),
        );
        let error = config.swebench_identity(&request).unwrap_err();
        assert!(error
            .to_string()
            .contains("must match task.arguments.instance_id"));
        request.config.algorithm.parameters.get_mut("task").unwrap()["arguments"]["instance_id"] =
            json!("example__repository-1");
        assert_eq!(
            config.swebench_identity(&request).unwrap().unwrap().0,
            "example__repository-1",
        );
        let row = json!({
            "instance_id": "example__repository-1",
            "repo": "example/repository",
            "base_commit": commit,
            "patch": "hidden",
            "test_patch": "hidden"
        });
        for (field, value) in [
            ("instance_id", json!("example__repository-2")),
            ("repo", json!("other/repository")),
            ("base_commit", json!("b".repeat(40))),
        ] {
            let mut wrong = row.clone();
            wrong[field] = value;
            assert!(verify_swebench_row("example__repository-1", &source, &mut wrong).is_err());
        }
        let mut checked = row;
        verify_swebench_row("example__repository-1", &source, &mut checked).unwrap();
        assert!(checked.get("patch").is_none() && checked.get("test_patch").is_none());
    }

    #[tokio::test]
    async fn delivery_timeout_preserves_the_exact_official_patch() {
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
        request.code_source = CodeSource::Task {
            task: "swe_bench".into(),
            reference: "example__repo-1".into(),
        };
        request.config.algorithm.parameters.insert(
            "task".into(),
            json!({"mode":"sweverified","arguments":{"instance_id":"example__repo-1"}}),
        );
        let run_id = manager.start_run(request).unwrap().run_id;
        let config: Configuration = serde_json::from_value(json!({
            "runs_dir":directory.path(), "algorithms_dir":"unused", "models":{},
            "python_executable":python,
            "tasks":{"swe_bench":{"image":"fixture","working_directory":"/testbed",
                "default_network_policy":"offline","instances":{"example__repo-1":{
                    "repository":"https://github.com/example/repo.git","commit":"a".repeat(40)
                }}
            }},
        }))
        .unwrap();
        let mut worker = Worker::new(
            &manager,
            &config,
            manager.claim(&run_id).unwrap(),
            backend,
            &run_id,
            manager.run_directory(&run_id).unwrap(),
        );
        worker.root = "root".into();
        let official = worker.directory.join("output/sweverified/example__repo-1");
        std::fs::create_dir_all(&official).unwrap();
        let evaluated_patch = format!("{PRODUCT_PATCH}\n");
        std::fs::write(official.join("artifact.patch"), &evaluated_patch).unwrap();
        worker.resources.branches.insert("selected".into());
        assert!(worker
            .mutation("selected")
            .call
            .timeout_ms
            .is_some_and(|ms| ms > 30_000));
        let selection = json!({"summary":"selected", "answer":"answer", "stop_reason":"budget_exhausted",
            "selected_candidate_id":"node", "branch_id":"selected", "official_report":{"resolved":true}});
        let (status, result) = worker.deliver(selection.clone()).await.unwrap();
        manager
            .finish(&run_id, status, CleanupStatus::Unknown, Some(result))
            .unwrap();
        let terminal = manager.result_run(ResultRequest { run_id }).unwrap();
        assert_eq!(terminal.run.status, RunStatus::Failed);
        let failure = terminal.failure.unwrap();
        assert!(failure.message.contains("export timed out"), "{failure:?}");
        let result = terminal.result.unwrap();
        assert_eq!(result.selected_candidate_id.as_deref(), Some("node"));
        assert_eq!(result.answer, "answer");
        assert_eq!(result.stop_reason, "budget_exhausted");
        assert_eq!(
            std::fs::read_to_string(worker.directory.join("selected.patch")).unwrap(),
            evaluated_patch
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
}
