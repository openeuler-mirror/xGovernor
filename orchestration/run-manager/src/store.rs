use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use orchestration_contract::event::{EventPayload, EventSource, RunEvent};
use orchestration_contract::execution::{Capability, ForkRequest, ReclaimStatus, RunReclaimed};
use orchestration_contract::rpc::HostForkParams;
use orchestration_contract::run::*;
use orchestration_mcp::{display::Settings, follow::Follow};
use platform_contracts_agent::RuntimeTurnTrace;
use platform_storage::{configure_connection, ConnectionMode};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{
    select_backend, BackendDescriptor, BackendRegistration, SolverIdentity, WorktreeIsolation,
};
use crate::export::{self, PendingCapture};
use crate::Result;

const CHECKPOINT_INTERVAL: u64 = 1000;
const STDIO_OWNER_EXIT_REASON: &str = "The agent that started this run has exited.";

fn read_follow(path: &Path) -> Result<Option<Follow>> {
    Ok(export::read_optional_json(path)?.and_then(|value| serde_json::from_value(value).ok()))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub tokens: u64,
    pub cost_microunits: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub token_usage_incomplete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ProcessIdentity {
    pid: u32,
    boot_id: String,
    start_ticks: String,
}

impl ProcessIdentity {
    #[cfg(not(target_os = "macos"))]
    fn read(pid: u32) -> Result<Self> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        // The command name may contain spaces and parentheses.
        let fields = stat.rsplit_once(')').ok_or("invalid process identity")?.1;
        let fields: Vec<_> = fields.split_whitespace().collect();
        if matches!(fields.first(), Some(&"Z") | Some(&"X")) {
            return Err("process has exited".into());
        }
        Ok(Self {
            pid,
            boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")?,
            start_ticks: fields
                .get(19)
                .ok_or("missing process start time")?
                .to_string(),
        })
    }

    #[cfg(target_os = "macos")]
    fn read(pid: u32) -> Result<Self> {
        let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
        let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
        // proc_pidinfo fills the whole structure on success.
        let count = unsafe {
            libc::proc_pidinfo(
                pid as i32,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if count != size {
            return Err("could not read process identity".into());
        }
        let info = unsafe { info.assume_init() };
        if info.pbi_pid != pid || info.pbi_status == libc::SZOMB {
            return Err("process has exited".into());
        }
        let mut boot = [0u8; 64];
        let mut len = boot.len();
        if unsafe {
            libc::sysctlbyname(
                c"kern.bootsessionuuid".as_ptr(),
                boot.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self {
            pid,
            boot_id: std::ffi::CStr::from_bytes_until_nul(&boot[..len])?
                .to_str()?
                .into(),
            start_ticks: format!("{}.{:06}", info.pbi_start_tvsec, info.pbi_start_tvusec),
        })
    }

    fn alive(&self) -> bool {
        Self::read(self.pid).is_ok_and(|current| current == *self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Record {
    auto_apply: bool,
    request: StartRequest,
    summary: RunSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    solver_agent: Option<SolverIdentity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worktree_isolation: Option<WorktreeIsolation>,
    #[serde(default)]
    worktree_read_only_paths: Vec<PathBuf>,
    owner: Option<ProcessIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stdio_owner: Option<ProcessIdentity>,
    accepted_ms: u64,
    usage: Usage,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    accounted_jobs: BTreeSet<String>,
    result: Option<RunResult>,
    #[serde(default)]
    failure: Option<orchestration_contract::execution::Failure>,
}

impl Record {
    fn stdio_owner_exited(&self) -> bool {
        matches!(
            self.summary.status,
            RunStatus::Accepted | RunStatus::Running
        ) && self
            .stdio_owner
            .as_ref()
            .is_some_and(|owner| !owner.alive())
    }

    fn cancelling_for_stdio_exit(&self) -> bool {
        self.stdio_owner.is_some()
            && self.summary.status == RunStatus::Cancelling
            && self.summary.summary == STDIO_OWNER_EXIT_REASON
    }

    fn redact_diagnostics(&mut self, secrets: &[String]) {
        self.summary.summary =
            crate::redaction::text(std::mem::take(&mut self.summary.summary), secrets);
        if let Some(failure) = &mut self.failure {
            failure.message = crate::redaction::text(std::mem::take(&mut failure.message), secrets);
        }
        if let Some(result) = &mut self.result {
            crate::redaction::result_fields(result, secrets);
        }
    }
}

fn run_not_found() -> RunError {
    RunError::new(RunErrorCode::InvalidRequest, "run was not found")
}

/// SQLite is authoritative. Per-run JSON files are crash-repairable projections
/// rebuilt after committed mutations and before export. Read-only queries never
/// repair them. Transactions serialize multiple entry processes and worker writes.
#[derive(Clone)]
pub struct RunManager {
    root: PathBuf,
    backends: Vec<BackendRegistration>,
    pub(crate) secrets: std::sync::Arc<Vec<String>>,
    pub(crate) prompt_snapshot: Option<serde_json::Value>,
    admitted_solver: Option<(BackendKind, SolverIdentity)>,
    admitted_isolation: Option<WorktreeIsolation>,
    admitted_read_only_paths: Vec<PathBuf>,
    pub(crate) solver_override: Option<crate::config::SolverAgentKind>,
    stdio_owner: Option<ProcessIdentity>,
    pub(crate) local_entry: bool,
}

impl RunManager {
    pub fn with_configuration(&self, config: &crate::config::Configuration) -> Self {
        Self {
            local_entry: true,
            ..self.with_secrets(crate::worker::configured_secrets(config))
        }
    }

    pub fn with_run_configuration(
        &self,
        config: &crate::config::Configuration,
        run_id: &str,
    ) -> Result<Self> {
        self.solver_identity(run_id)?;
        Ok(self.with_configuration(config))
    }

    pub(crate) fn with_secrets(&self, secrets: Vec<String>) -> Self {
        Self {
            secrets: std::sync::Arc::new(secrets),
            ..self.clone()
        }
    }

    pub fn open(root: impl AsRef<Path>, backends: Vec<BackendRegistration>) -> Result<Self> {
        fs::create_dir_all(root.as_ref())?;
        fs::set_permissions(root.as_ref(), fs::Permissions::from_mode(0o700))?;
        let root = fs::canonicalize(root)?;
        let manager = Self {
            root,
            backends,
            secrets: Default::default(),
            prompt_snapshot: None,
            admitted_solver: None,
            admitted_isolation: None,
            admitted_read_only_paths: Vec::new(),
            solver_override: None,
            stdio_owner: None,
            local_entry: false,
        };
        manager.connection()?.execute_batch(
            "CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY, start_key TEXT NOT NULL UNIQUE, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS events (
                run_id TEXT NOT NULL, sequence INTEGER NOT NULL,
                source TEXT NOT NULL, source_sequence INTEGER NOT NULL, event TEXT NOT NULL,
                PRIMARY KEY(run_id, sequence), UNIQUE(run_id, source, source_sequence)
             );
             CREATE TABLE IF NOT EXISTS pending_candidates (
                run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                node_id TEXT NOT NULL, state_ref TEXT NOT NULL, source_sequence INTEGER NOT NULL,
                bytes INTEGER, sha256 TEXT, patch BLOB, omission TEXT,
                PRIMARY KEY(run_id,node_id), UNIQUE(run_id,source_sequence),
                CHECK ((patch IS NULL) != (omission IS NULL))
             );",
        )?;
        Ok(manager)
    }

    pub fn with_solver_override(mut self, kind: Option<crate::config::SolverAgentKind>) -> Self {
        self.solver_override = kind;
        self
    }

    pub fn solver_agent(&self, run_id: &str) -> Result<Option<crate::config::SolverAgentKind>> {
        Ok(self.solver_identity(run_id)?.map(|identity| identity.kind))
    }

    pub(crate) fn with_admission(
        mut self,
        backend: &BackendDescriptor,
        solver: SolverIdentity,
        entry: &Self,
    ) -> Self {
        self.admitted_solver = Some((backend.kind, solver));
        self.admitted_isolation = backend.worktree_isolation();
        self.admitted_read_only_paths = backend.read_only_paths().to_vec();
        self.stdio_owner = entry.stdio_owner.clone();
        self
    }

    pub fn with_stdio_owner(mut self) -> Result<Self> {
        self.stdio_owner = Some(ProcessIdentity::read(std::process::id())?);
        Ok(self)
    }

    pub(crate) fn solver_identity(&self, run_id: &str) -> Result<Option<SolverIdentity>> {
        self.read(run_id, |_, record| Ok(record.solver_agent.clone()))
    }

    pub(crate) fn worktree_isolation(&self, run_id: &str) -> Result<Option<WorktreeIsolation>> {
        self.read(run_id, |_, record| Ok(record.worktree_isolation))
    }

    pub(crate) fn matches_worktree_policy(
        &self,
        run_id: &str,
        backend: &BackendDescriptor,
    ) -> Result<bool> {
        self.read(run_id, |_, record| {
            Ok(record.worktree_isolation == backend.worktree_isolation()
                && record.worktree_read_only_paths == backend.read_only_paths())
        })
    }

    pub(crate) fn recorded_solver(
        &self,
        run_id: &str,
    ) -> Result<Option<(Option<BackendKind>, Option<SolverIdentity>)>> {
        let json = self
            .reader_connection()?
            .query_row("SELECT record FROM runs WHERE id=?1", [run_id], |row| {
                row.get::<_, String>(0)
            })
            .optional()?;
        json.map(|json| {
            let record: Record = serde_json::from_str(&json)?;
            Ok((record.summary.backend, record.solver_agent))
        })
        .transpose()
    }

    fn connection(&self) -> Result<Connection> {
        let connection = Connection::open(self.root.join("runs.sqlite"))?;
        connection.pragma_update(None, "foreign_keys", true)?;
        configure_connection(&connection, ConnectionMode::Write, Duration::from_secs(10))?;
        Ok(connection)
    }

    /// Query clients neither initialize schemas nor require backend assembly.
    pub fn open_read_only(root: impl AsRef<Path>) -> Result<Self> {
        let manager = Self {
            root: match fs::canonicalize(root.as_ref()) {
                Ok(root) => root,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    std::path::absolute(root)?
                }
                Err(error) => return Err(error.into()),
            },
            backends: Vec::new(),
            secrets: Default::default(),
            prompt_snapshot: None,
            admitted_solver: None,
            admitted_isolation: None,
            admitted_read_only_paths: Vec::new(),
            solver_override: None,
            stdio_owner: None,
            local_entry: false,
        };
        manager.reader_if_present()?;
        Ok(manager)
    }

    fn reader_if_present(&self) -> Result<Option<Connection>> {
        match fs::symlink_metadata(self.root.join("runs.sqlite")) {
            Ok(_) => self.reader_connection().map(Some),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn reader_connection(&self) -> Result<Connection> {
        let connection = Connection::open_with_flags(
            self.root.join("runs.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        configure_connection(
            &connection,
            ConnectionMode::ReadOnly,
            Duration::from_secs(10),
        )?;
        Ok(connection)
    }

    fn read<T>(
        &self,
        id: &str,
        query: impl FnOnce(&Transaction<'_>, &Record) -> Result<T>,
    ) -> Result<T> {
        let mut connection = self.reader_if_present()?.ok_or_else(run_not_found)?;
        let tx = connection.transaction()?;
        let mut record: Record = serde_json::from_str(
            &tx.query_row("SELECT record FROM runs WHERE id=?1", [id], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .ok_or_else(run_not_found)?,
        )?;
        record.redact_diagnostics(&self.secrets);
        query(&tx, &record)
    }

    pub fn start_run(&self, request: StartRequest) -> std::result::Result<StartResponse, RunError> {
        self.start_checked(request, &[], false).map_err(|error| {
            error
                .downcast_ref::<RunError>()
                .cloned()
                .unwrap_or_else(|| RunError::new(RunErrorCode::Internal, "run admission failed"))
        })
    }

    pub(crate) fn start_repository(
        &self,
        request: StartRequest,
        missing: &[String],
        auto_apply: bool,
    ) -> Result<StartResponse> {
        self.start_checked(request, missing, auto_apply)
    }

    /// Resolve the upload target before reading the repository or requesting consent.
    pub fn workspace_backend(&self, request: &StartRequest) -> Result<BackendKind> {
        let kind = select_backend(request, &self.backends)?;
        if !self.backends.iter().any(|backend| {
            backend.kind == kind
                && backend
                    .capabilities
                    .capabilities
                    .contains(&Capability::PrepareWorkspacePackage)
        }) {
            return Err(RunError::new(
                RunErrorCode::WorkspaceUnsupported,
                "selected backend does not support workspace upload",
            )
            .into());
        }
        Ok(kind)
    }

    fn start_checked(
        &self,
        request: StartRequest,
        missing: &[String],
        auto_apply: bool,
    ) -> Result<StartResponse> {
        crate::entry::validate_start_request(&request)?;
        if let CodeSource::WorkspacePackage {
            digest,
            manifest_ref,
        } = &request.code_source
        {
            if !request.approval.workspace.as_ref().is_some_and(|approval| &approval.digest == digest && &approval.manifest_ref == manifest_ref && matches!(request.config.backend, BackendSelection::Explicit(kind) if kind == approval.backend)) {
                return Err(RunError::new(RunErrorCode::WorkspaceApprovalMismatch, "workspace approval does not match source and backend").into());
            }
            return Err(RunError::new(
                RunErrorCode::WorkspaceUnsupported,
                "workspace package upload is unsupported",
            )
            .into());
        }
        let worktree = request.config.backend == BackendSelection::Explicit(BackendKind::Worktree);
        let local_repository = matches!(&request.code_source, CodeSource::LocalRepository { .. });
        if let CodeSource::LocalRepository { path } = &request.code_source {
            if worktree && !path.is_absolute() {
                return Err(RunError::new(
                    RunErrorCode::InvalidRequest,
                    "worktree repository path must be absolute",
                )
                .into());
            }
            let is_digest = |value: &str| {
                value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            };
            if !worktree
                && (!path.is_absolute()
                    || !request.approval.workspace.as_ref().is_some_and(|approval| {
                        is_digest(&approval.digest)
                            && is_digest(&approval.manifest_ref)
                            && request.config.backend
                                == BackendSelection::Explicit(approval.backend)
                    }))
            {
                return Err(RunError::new(
                    RunErrorCode::WorkspaceApprovalMismatch,
                    "absolute repository path and confirmation for the selected backend required",
                )
                .into());
            }
        }
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let existing = tx.query_row(
            "SELECT record FROM runs WHERE start_key=?1",
            [&request.start_key],
            |row| row.get::<_, String>(0),
        );
        match existing {
            Ok(json) => {
                let record: Record = serde_json::from_str(&json)?;
                if record.request != request {
                    return Err(RunError::new(
                        RunErrorCode::StartKeyConflict,
                        "start key conflicts with an existing request",
                    )
                    .into());
                }
                tx.commit()?;
                self.project(&record.summary.run_id)?;
                return Ok(StartResponse {
                    run_id: record.summary.run_id,
                    status: record.summary.status,
                });
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {}
            Err(error) => return Err(error.into()),
        }
        let backend = if local_repository && !worktree {
            self.workspace_backend(&request)?
        } else {
            select_backend(&request, &self.backends)?
        };
        let mut summary = "accepted; awaiting worker".to_owned();
        if !missing.is_empty() {
            summary.push_str(". Uninitialized submodules omitted ");
            summary.push_str(&serde_json::to_string(missing)?);
            summary = crate::redaction::text(summary, &self.secrets);
        }
        let record = Record {
            auto_apply,
            summary: RunSummary {
                patch_application: None,
                run_id: Uuid::new_v4().to_string(),
                status: RunStatus::Accepted,
                summary,
                backend: Some(backend),
                cleanup: CleanupStatus::Pending,
                source_session: request.source_session.clone(),
            },
            worktree_isolation: self.admitted_isolation,
            worktree_read_only_paths: self.admitted_read_only_paths.clone(),
            solver_agent: self
                .admitted_solver
                .as_ref()
                .and_then(|(kind, identity)| (*kind == backend).then(|| identity.clone())),
            request,
            owner: None,
            stdio_owner: self.stdio_owner.clone(),
            accepted_ms: now_ms(),
            usage: Usage::default(),
            accounted_jobs: BTreeSet::new(),
            result: None,
            failure: None,
        };
        // Publish the private snapshot before workers can claim this run.
        // A changed profile must never reuse a previous confirmation.
        if let Some(metadata) = record
            .request
            .config
            .algorithm
            .parameters
            .get("prompt_profile")
        {
            use std::os::unix::fs::DirBuilderExt;
            let snapshot = self
                .prompt_snapshot
                .as_ref()
                .filter(|data| crate::config::profile_metadata(data) == *metadata)
                .ok_or_else(|| {
                    RunError::new(
                        RunErrorCode::InvalidRequest,
                        "prompt profile changed; submit the request again",
                    )
                })?;
            let directory = self.root.join(&record.summary.run_id);
            fs::DirBuilder::new().mode(0o700).create(&directory)?;
            atomic_write(
                &directory.join("prompt-profile.json"),
                snapshot.to_string().as_bytes(),
            )?;
        }
        tx.execute(
            "INSERT INTO runs(id,start_key,record) VALUES(?1,?2,?3)",
            params![
                record.summary.run_id,
                record.request.start_key,
                serde_json::to_string(&record)?
            ],
        )?;
        append_lifecycle(&tx, &record)?;
        tx.commit()?;
        self.project(&record.summary.run_id)?;
        Ok(StartResponse {
            run_id: record.summary.run_id,
            status: RunStatus::Accepted,
        })
    }

    /// Called by the actual worker before execution. Claiming does not itself
    /// create resources. An accepted run whose worker never claims is interrupted
    /// after the launch grace period; first implementation never resumes it.
    pub fn claim(&self, run_id: &str) -> Result<StartRequest> {
        self.try_claim(run_id)?
            .ok_or_else(|| "run cannot be claimed in its current state".into())
    }

    pub(crate) fn try_claim(&self, run_id: &str) -> Result<Option<StartRequest>> {
        self.update(run_id, |tx, record| {
            if record.owner.is_some()
                || !matches!(
                    record.summary.status,
                    RunStatus::Accepted | RunStatus::Cancelling
                )
            {
                return Ok(None);
            }
            record.owner = Some(ProcessIdentity::read(std::process::id())?);
            if record.summary.status != RunStatus::Cancelling {
                record.summary.status = RunStatus::Running;
            }
            record.summary.summary = "worker running".into();
            append_lifecycle(tx, record)?;
            Ok(Some(record.request.clone()))
        })
    }

    pub fn follow_checkpoint(
        &self,
        run: &str,
        after: u64,
        layout: &Settings,
    ) -> Result<Option<Follow>> {
        self.read(run, |tx, record| {
            let latest = after == u64::MAX;
            let head: u64 = if latest {
                tx.query_row("SELECT COALESCE(MAX(sequence),0) FROM events WHERE run_id=?1",
                             [run], |row| row.get(0))?
            } else {
                after
            };
            let boundary = head - head % CHECKPOINT_INTERVAL;
            let path = self.root.join(&record.summary.run_id).join(format!("follow-{boundary}.json"));
            let (mut state, offset) = match read_follow(&path)? {
                Some(state) => (state, boundary),
                None if latest => (Follow::default(), 0),
                None => return Ok(None),
            };
            if latest {
                let mut forward = tx.prepare(
                    "SELECT event FROM events WHERE run_id=?1 AND sequence>?2 AND sequence<=?3 ORDER BY sequence",
                )?;
                for row in forward.query_map(params![run, offset, head], |row| row.get::<_, String>(0))? {
                    state.consume(crate::redaction::stored_event(&row?, &self.secrets)?);
                }
            }
            let mut query = tx.prepare(
                "SELECT event FROM events WHERE run_id=?1 AND sequence<=?2 ORDER BY sequence DESC",
            )?;
            for row in query.query_map(params![run, head], |row| row.get::<_, String>(0))? {
                if state.prepend_history(
                    crate::redaction::stored_event(&row?, &self.secrets)?,
                    layout,
                ) {
                    break;
                }
            }
            Ok(Some(state))
        })
    }

    pub fn status_run(&self, request: StatusRequest) -> Result<StatusResponse> {
        Ok(self.status_with_patch_limit(request, None)?.page)
    }

    pub fn status_with_patch_limit(
        &self,
        request: StatusRequest,
        patch_limit: impl Into<Option<u64>>,
    ) -> Result<orchestration_mcp::query::StatusPage> {
        orchestration_mcp::validate_page_size(request.limit)?;
        self.read(&request.run_id, |tx, record| {
            let mut query = tx.prepare(
                "SELECT event FROM events WHERE run_id=?1 AND sequence>?2 ORDER BY sequence LIMIT ?3",
            )?;
            let events = query.query_map(
                params![request.run_id, request.after_sequence, u64::from(request.limit) + 1],
                |row| row.get::<_, String>(0),
            )?.map(|r| crate::redaction::stored_event(&r?, &self.secrets)).collect::<Result<Vec<_>>>()?;
            let has_more = events.len() > request.limit as usize;
            let events: Vec<_> = events.into_iter().take(request.limit as usize).collect();
            let next_sequence = events.last().map_or(request.after_sequence, |event| event.sequence);
            let patch_view = self.patch_metadata(record, patch_limit.into());
            let run = orchestration_mcp::query::summary(&record.summary, record.failure.as_ref());
            Ok(orchestration_mcp::query::StatusPage {
                page: StatusResponse { run, patch_view, events, next_sequence, has_more },
                algorithm: record.request.config.algorithm.namespace.clone(),
                agent: record.solver_agent.as_ref().map(|a| a.kind.command().into()),
            })
        })
    }

    pub fn cancel_with_config(
        &self,
        request: CancelRequest,
        config: &crate::config::Configuration,
    ) -> Result<CancelResponse> {
        self.with_run_configuration(config, &request.run_id)?
            .cancel_run(request)
    }

    pub fn cancel_run(&self, request: CancelRequest) -> Result<CancelResponse> {
        self.update(&request.run_id, |tx, record| {
            let reason = crate::redaction::text(request.reason, &self.secrets);
            request_cancellation(tx, record, &reason)?;
            Ok(CancelResponse {
                run_id: request.run_id.clone(),
                status: record.summary.status,
                effective: record.summary.status == RunStatus::Cancelled,
                cleanup: record.summary.cleanup.clone(),
            })
        })
    }

    pub fn cancel_stdio_runs(&self) -> Result<()> {
        let Some(owner) = &self.stdio_owner else {
            return Ok(());
        };
        let connection = self.reader_connection()?;
        let mut query = connection.prepare(
            "SELECT id FROM runs WHERE json_extract(record, '$.stdio_owner.pid') = ?1
             AND json_extract(record, '$.summary.status') IN ('accepted', 'running')",
        )?;
        let ids = query
            .query_map([owner.pid], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut outcome = Ok(());
        for id in ids {
            let result = self.update(&id, |tx, record| {
                if record.stdio_owner.as_ref() == Some(owner) {
                    cancel_for_stdio_exit(tx, record)?;
                }
                Ok(())
            });
            if outcome.is_ok() {
                outcome = result;
            }
        }
        outcome
    }

    pub(crate) fn poll_run_status(&self, run_id: &str) -> Result<RunStatus> {
        let (status, owner_exited) = self.read(run_id, |_, record| {
            Ok((record.summary.status, record.stdio_owner_exited()))
        })?;
        if owner_exited {
            return self.update(run_id, |tx, record| {
                cancel_for_stdio_exit(tx, record)?;
                Ok(record.summary.status)
            });
        }
        Ok(status)
    }

    /// Worker only: record a terminal after execution has stopped, with an honest
    /// cleanup result. Completion cannot overwrite a previously recorded terminal.
    pub fn finish(
        &self,
        run_id: &str,
        status: RunStatus,
        cleanup: CleanupStatus,
        result: Option<RunResult>,
    ) -> Result<()> {
        if !terminal(status) || status == RunStatus::Interrupted {
            return Err("invalid worker terminal".into());
        }
        self.update(run_id, |tx, record| {
            require_owner(record)?;
            if terminal(record.summary.status) {
                return Ok(());
            }
            if record.stdio_owner_exited() {
                cancel_for_stdio_exit(tx, record)?;
            }
            let stdio_exit = record.cancelling_for_stdio_exit();
            let status = if record.summary.status == RunStatus::Cancelling
                && (status == RunStatus::Completed || stdio_exit)
            {
                if cleanup == CleanupStatus::Complete {
                    RunStatus::Cancelled
                } else {
                    RunStatus::Failed
                }
            } else {
                status
            };
            let cancelled =
                status == RunStatus::Cancelled && record.summary.status == RunStatus::Cancelling;
            let result = result.map(|mut result| {
                if cancelled {
                    result.stop_reason = "user_cancelled".into();
                    result.summary.clone_from(&record.summary.summary);
                }
                if result
                    .artifacts
                    .iter()
                    .any(|artifact| artifact.artifact_id == "selected.patch")
                {
                    if let (RunStatus::Completed, true, CodeSource::LocalRepository { path }) =
                        (status, record.auto_apply, &record.request.code_source)
                    {
                        let patch = self.root.join(run_id).join("selected.patch");
                        let applied = crate::application::apply(path, &patch, &self.secrets);
                        if let Some(outcome) = &applied {
                            result.summary.push('\n');
                            let message = orchestration_mcp::follow::patch_message(outcome, None);
                            result.summary.push_str(&message);
                        }
                        record.summary.patch_application = applied;
                    } else {
                        record.summary.patch_application = Some(PatchApplication::NotAttempted);
                    }
                }
                crate::redaction::result_fields(&mut result, &self.secrets);
                if result
                    .artifacts
                    .iter()
                    .any(|artifact| artifact.artifact_id == "selection.json")
                {
                    result.answer.clear();
                    result.limitations.clear();
                }
                result
            });
            record.summary.cleanup = cleanup;
            if !cancelled && !stdio_exit {
                record.summary.summary = result
                    .as_ref()
                    .map_or_else(|| format!("{status:?}"), |r| r.summary.clone());
            }
            record.summary.status = status;
            record.result = result;
            append_lifecycle(tx, record)
        })
    }

    fn patch(&self, record: &Record, limit: Option<u64>) -> (PatchView, Option<String>) {
        export::selected_patch(
            &self.root.join(&record.summary.run_id),
            record.result.as_ref(),
            limit,
        )
    }

    fn patch_metadata(&self, record: &Record, limit: Option<u64>) -> PatchView {
        export::selected_patch_metadata(
            &self.root.join(&record.summary.run_id),
            record.result.as_ref(),
            limit,
        )
    }

    fn result_payload(&self, record: &Record) -> Result<(Option<RunResult>, Option<Verification>)> {
        let Some(mut result) = record.result.clone() else {
            return Ok((None, None));
        };
        let mut verification = None;
        if result
            .artifacts
            .iter()
            .any(|artifact| artifact.artifact_id == "selection.json")
        {
            let path = self
                .root
                .join(&record.summary.run_id)
                .join("selection.json");
            if let Some(selection) = export::read_optional_json(&path)? {
                if let Some(id) = &result.selected_candidate_id {
                    verification = selected_verification(&selection, id, &self.secrets);
                }
                if result.answer.is_empty() {
                    result.answer = selection["answer"].as_str().unwrap_or_default().into();
                }
                if result.limitations.is_empty() {
                    result.limitations = serde_json::from_value(selection["limitations"].clone())
                        .unwrap_or_default();
                }
                crate::redaction::result_fields(&mut result, &self.secrets);
            }
        }
        Ok((Some(result), verification))
    }

    fn response(
        &self,
        tx: &Transaction<'_>,
        record: &Record,
        patch_view: PatchView,
    ) -> Result<ResultResponse> {
        let (result, verification) = self.result_payload(record)?;
        Ok(ResultResponse {
            goal: crate::redaction::text(record.request.goal.clone(), &self.secrets),
            next_sequence: tx.query_row(
                "SELECT COALESCE(MAX(sequence),0) FROM events WHERE run_id=?1",
                [&record.summary.run_id],
                |row| row.get(0),
            )?,
            run: record.summary.clone(),
            patch_view,
            result,
            verification,
            failure: record.failure.clone(),
        })
    }

    pub fn result_run(&self, request: ResultRequest) -> Result<ResultResponse> {
        self.read(&request.run_id, |tx, record| {
            self.response(tx, record, self.patch_metadata(record, None))
        })
    }

    pub fn result_with_patch(
        &self,
        request: ResultRequest,
        limit: impl Into<Option<u64>>,
    ) -> Result<(ResultResponse, Option<String>)> {
        self.read(&request.run_id, |tx, record| {
            let (patch_view, patch) = self.patch(record, limit.into());
            Ok((self.response(tx, record, patch_view)?, patch))
        })
    }

    pub(crate) fn reconcile_interruption(&self, run_id: &str) -> Result<()> {
        let vanished = self.read(run_id, |_, record| {
            Ok((record.owner.is_none() && record.stdio_owner_exited())
                || (!terminal(record.summary.status) && worker_vanished(record)))
        })?;
        if vanished {
            self.update(run_id, |_, _| Ok(()))?;
        } else {
            self.project(run_id)?;
        }
        Ok(())
    }

    pub(crate) fn record_reap(
        &self,
        id: &str,
        backend: BackendKind,
        receipt: &RunReclaimed,
    ) -> Result<()> {
        self.update(id, |_, record| {
            if record.summary.backend == Some(backend) && terminal(record.summary.status) {
                let path = self.root.join(id).join("cleanup.json");
                redacted_json(&path, receipt, &self.secrets)?;
                record.summary.cleanup = cleanup_status(receipt);
            }
            Ok(())
        })
    }

    pub(crate) fn worker_exited(&self, run_id: &str) -> Result<()> {
        self.update(run_id, |tx, record| {
            // A redundant worker can exit while the claimant is still alive.
            if !terminal(record.summary.status)
                && record.owner.as_ref().is_none_or(|owner| !owner.alive())
            {
                mark_interrupted(record);
                append_lifecycle(tx, record)?;
            }
            Ok(())
        })
    }

    fn public_request(&self, record: &Record) -> Result<serde_json::Value> {
        let directory = self.root.join(&record.summary.run_id);
        let unsupported = || format!("Unsupported run record ({})", record.summary.run_id);
        let mut request = export::read_optional_json(&directory.join("config.json"))
            .map_err(|_| unsupported())?
            .filter(serde_json::Value::is_object)
            .ok_or_else(unsupported)?;
        crate::redaction::value(&mut request, &self.secrets);
        Ok(request)
    }

    /// Export the portable record for an active or terminal run.
    pub fn export_run(
        &self,
        run_id: &str,
        output: &Path,
        max_patch_bytes: impl Into<Option<u64>>,
    ) -> Result<()> {
        let mut record = self.read(run_id, |tx, record| {
            let directory = self.root.join(&record.summary.run_id);
            let mut query =
                tx.prepare("SELECT event FROM events WHERE run_id=?1 ORDER BY sequence")?;
            let events = query
                .query_map([run_id], |row| row.get::<_, String>(0))?
                .map(|row| crate::redaction::stored_event(&row?, &self.secrets))
                .collect::<Result<Vec<_>>>()?;
            let (patch_view, patch) = self.patch(record, max_patch_bytes.into());
            let omitted = export::omissions(&directory, &patch_view)?;
            Ok(serde_json::json!({
                "format": "urn:xgovernor:run-record:1",
                "exported_at": utc_timestamp(tx)?,
                "run": record.summary,
                "request": self.public_request(record)?,
                "usage": record.usage.clone(),
                "result": self.result_payload(record)?.0,
                "failure": record.failure,
                "events": events,
                "selection": export::read_optional_json(&directory.join("selection.json"))?,
                "patch": patch,
                "patch_view": patch_view,
                "cleanup": export::read_optional_json(&directory.join("cleanup.json"))?,
                "omitted": omitted,
            }))
        })?;
        for field in ["selection", "cleanup"] {
            crate::redaction::value(&mut record[field], &self.secrets);
        }
        export::write(output, &record)
    }

    pub fn export_pending(
        &self,
        run_id: &str,
        node_id: &str,
        output: &Path,
        max_patch_bytes: Option<u64>,
    ) -> Result<()> {
        let candidate = self.read(run_id, |tx, record| {
            if !terminal(record.summary.status) {
                return Err("pending patches require a terminal run".into());
            }
            if record
                .result
                .as_ref()
                .and_then(|r| r.selected_candidate_id.as_deref())
                == Some(node_id)
            {
                return Err("candidate was selected".into());
            }
            export::pending(tx, run_id, node_id, max_patch_bytes, &self.secrets)
        })?;
        export::write(output, &candidate)
    }

    pub fn list_runs(&self, request: ListRequest) -> Result<ListResponse> {
        self.list_runs_scoped(request, |_| Ok(true))
    }

    pub fn list_runs_scoped(
        &self,
        request: ListRequest,
        allowed: impl FnMut(&RunSummary) -> Result<bool>,
    ) -> Result<ListResponse> {
        self.list_runs_ordered(request, allowed, false)
    }

    pub fn list_recent_runs(&self, request: ListRequest) -> Result<ListResponse> {
        if request.cursor.is_some() {
            let message = "--ids does not support --cursor";
            return Err(RunError::new(RunErrorCode::InvalidRequest, message).into());
        }
        self.list_runs_ordered(request, |_| Ok(true), true)
    }

    fn list_runs_ordered(
        &self,
        request: ListRequest,
        mut allowed: impl FnMut(&RunSummary) -> Result<bool>,
        recent: bool,
    ) -> Result<ListResponse> {
        orchestration_mcp::validate_page_size(request.limit)?;
        let Some(connection) = self.reader_if_present()? else {
            return Ok(ListResponse {
                runs: Vec::new(),
                next_cursor: None,
            });
        };
        let mut query = connection.prepare(if recent {
            "SELECT id FROM runs WHERE id>?1 ORDER BY rowid DESC"
        } else {
            "SELECT id FROM runs WHERE id>?1 ORDER BY id"
        })?;
        let ids = query.query_map([request.cursor.as_deref().unwrap_or("")], |r| {
            r.get::<_, String>(0)
        })?;
        let mut runs = Vec::new();
        let mut cursor = None;
        for id in ids {
            let run = self.read(&id?, |_, record| {
                Ok(orchestration_mcp::query::summary(
                    &record.summary,
                    record.failure.as_ref(),
                ))
            })?;
            if request.source_session_id.as_ref().is_some_and(|filter| {
                run.source_session.as_ref().map(|s| &s.session_id) != Some(filter)
            }) {
                continue;
            }
            if !allowed(&run)? {
                continue;
            }
            if runs.len() >= request.limit as usize {
                cursor = runs.last().map(|r: &RunSummary| r.run_id.clone());
                break;
            }
            runs.push(run);
            if recent && runs.len() == request.limit as usize {
                break;
            }
        }
        Ok(ListResponse {
            runs,
            next_cursor: cursor,
        })
    }

    pub fn record_event(
        &self,
        run_id: &str,
        source: EventSource,
        event: EventPayload,
    ) -> Result<()> {
        if source.source == "run-manager" || matches!(event, EventPayload::Lifecycle { .. }) {
            return Err("lifecycle events are reserved for run management".into());
        }
        self.record_worker_event(run_id, source, event, false, None)
    }

    pub(crate) fn record_turn_trace(
        &self,
        run_id: &str,
        job: &str,
        trace: Option<RuntimeTurnTrace>,
    ) -> Result<()> {
        let source = format!("agent.turn_trace:{job}");
        self.update(run_id, |tx, record| {
            require_owner(record)?;
            let append = |name: &str, source_sequence, data| {
                let mut event = crate::redaction::payload(EventPayload::Extension {
                    namespace: "agent".into(),
                    name: name.into(),
                    version: "1".into(),
                    schema: "urn:xgovernor:agent:turn-trace:1".into(),
                    data,
                }, &self.secrets)?;
                crate::redaction::excerpt(&mut event);
                append_event(tx, run_id, EventSource { source: source.clone(), source_sequence }, event)
            };
            if let Some(trace) = trace {
                append("turn_trace", 0, serde_json::json!({
                    "job_id": job, "availability": trace.coverage,
                }))?;
                for step in trace.steps {
                    let mut data = serde_json::to_value(&step)?;
                    data["job_id"] = serde_json::json!(job);
                    append("turn_step", step.seq, data)?;
                }
            } else {
                let recorded: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE run_id=?1 AND source=?2 AND source_sequence=0)",
                    params![run_id, source],
                    |row| row.get(0),
                )?;
                if !recorded {
                    append("turn_trace", 0, serde_json::json!({
                        "job_id": job, "availability": "unavailable",
                    }))?;
                }
            }
            Ok(())
        })
    }

    pub(crate) fn record_algorithm_stderr(
        &self,
        run_id: &str,
        source_sequence: u64,
        data: crate::worker::StderrDiagnostic,
    ) -> Result<()> {
        self.record_worker_event(
            run_id,
            EventSource {
                source: "executor".into(),
                source_sequence,
            },
            EventPayload::Extension {
                namespace: "run-manager".into(),
                version: "1".into(),
                schema: "urn:xgovernor:run-manager:diagnostic:1".into(),
                name: "algorithm_stderr".into(),
                data: serde_json::to_value(data)?,
            },
            true,
            None,
        )
    }

    pub(crate) fn has_algorithm_event(&self, id: &str, sequence: u64) -> Result<bool> {
        self.read(id, |tx, _| Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE run_id=?1 AND source='algorithm' AND source_sequence=?2)",
            params![id, sequence], |row| row.get(0),
        )?))
    }

    pub(crate) fn record_pending(
        &self,
        id: &str,
        source: EventSource,
        event: EventPayload,
        capture: PendingCapture,
    ) -> Result<()> {
        self.record_worker_event(id, source, event, false, Some(capture))
    }

    fn record_worker_event(
        &self,
        run_id: &str,
        source: EventSource,
        event: EventPayload,
        after_terminal: bool,
        capture: Option<PendingCapture>,
    ) -> Result<()> {
        let mut event = crate::redaction::payload(event, &self.secrets)?;
        crate::redaction::excerpt(&mut event);
        self.update(run_id, |tx, record| {
            require_owner(record)?;
            if terminal(record.summary.status) && !after_terminal {
                return Err("run has terminated".into());
            }
            let scored = scored_node(&event);
            if source.source != "algorithm" || (capture.is_none() && scored.is_none()) {
                return append_event(tx, run_id, source, event).map(drop);
            }
            // update commits lifecycle changes even if this callback fails.
            let pair = tx.savepoint()?;
            if append_event(&pair, run_id, source.clone(), event.clone())? {
                if let Some(capture) = capture {
                    let (node, state) = pending_identity(&event)?.ok_or("invalid pending event")?;
                    let seq = source.source_sequence;
                    let (patch, digest, omission) = match capture {
                        PendingCapture::Patch(bytes, hash) => (Some(bytes), Some(hash), None),
                        PendingCapture::Omitted(reason) => (None, None, Some(reason)),
                    };
                    pair.execute(
                        "INSERT INTO pending_candidates
                         (run_id,node_id,state_ref,source_sequence,bytes,sha256,patch,omission)
                         VALUES(?1,?2,?3,?4,length(?5),?6,?5,?7)",
                        params![run_id, node, state, seq, patch, digest, omission],
                    )?;
                } else if let Some(node) = scored {
                    pair.execute(
                        "DELETE FROM pending_candidates WHERE run_id=?1 AND node_id=?2",
                        params![run_id, node],
                    )?;
                }
            }
            pair.commit()?;
            Ok(())
        })
    }

    pub(crate) fn interrupted_usage(&self, run_id: &str) -> Result<Usage> {
        self.update(run_id, |_, record| {
            if record.summary.status != RunStatus::Interrupted {
                return Err("usage reconciliation requires an interrupted run".into());
            }
            Ok(record.usage.clone())
        })
    }

    pub(crate) fn account_job_usage(&self, run_id: &str, job: &str, delta: Usage) -> Result<Usage> {
        self.update(run_id, |_, record| {
            require_accountant(record)?;
            if record.accounted_jobs.insert(job.into()) {
                record.usage.token_usage_incomplete |= delta.token_usage_incomplete;
                record.usage.tokens = record.usage.tokens.saturating_add(delta.tokens);
                record.usage.cost_microunits = record
                    .usage
                    .cost_microunits
                    .saturating_add(delta.cost_microunits);
            }
            Ok(record.usage.clone())
        })
    }

    pub fn account_usage(&self, run_id: &str, usage: Usage) -> Result<()> {
        self.update(run_id, |_, record| {
            require_owner(record)?;
            if usage.tokens < record.usage.tokens
                || usage.cost_microunits < record.usage.cost_microunits
                || (record.usage.token_usage_incomplete && !usage.token_usage_incomplete)
            {
                return Err("usage cannot decrease".into());
            }
            record.usage = usage;
            Ok(())
        })
    }

    /// Build the backend request from the authoritative run record, never from
    /// algorithm-supplied configuration. The owning worker performs the actual
    /// dispatch, including its resource ownership and capability checks.
    pub fn fork_request(&self, params: HostForkParams) -> Result<ForkRequest> {
        let id = params.run_id.clone();
        self.update(&id, |_, record| {
            require_owner(record)?;
            if record.summary.status != RunStatus::Running {
                return Err("run is not accepting execution requests".into());
            }
            Ok(params.into_backend_request(&record.request.config))
        })
    }

    pub(crate) fn find_start(&self, start_key: &str) -> Result<Option<StartResponse>> {
        let connection = self.reader_connection()?;
        let record = connection
            .query_row(
                "SELECT record FROM runs WHERE start_key=?1",
                [start_key],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record
            .map(|body| {
                let record: Record = serde_json::from_str(&body)?;
                Ok(StartResponse {
                    run_id: record.summary.run_id,
                    status: record.summary.status,
                })
            })
            .transpose()
    }

    pub fn request(&self, run_id: &str) -> Result<StartRequest> {
        self.read(run_id, |_, record| Ok(record.request.clone()))
    }

    pub fn run_directory(&self, run_id: &str) -> Result<PathBuf> {
        self.request(run_id)?;
        Ok(self.root.join(run_id))
    }

    pub(crate) fn fail_initialization(
        &self,
        run_id: &str,
        code: &str,
        message: String,
    ) -> Result<()> {
        self.update(run_id, |tx, record| {
            require_owner(record)?;
            if terminal(record.summary.status) {
                return Ok(());
            }
            if record.stdio_owner_exited() {
                cancel_for_stdio_exit(tx, record)?;
            }
            if record.cancelling_for_stdio_exit() {
                record.summary.status = RunStatus::Cancelled;
                record.summary.cleanup = CleanupStatus::Complete;
                return append_lifecycle(tx, record);
            }
            record.summary.status = RunStatus::Failed;
            record.summary.cleanup = CleanupStatus::Complete;
            let message = crate::redaction::text(message, &self.secrets);
            record.summary.summary = message.clone();
            record.failure = Some(orchestration_contract::execution::Failure {
                code: code.into(),
                message,
            });
            append_lifecycle(tx, record)
        })
    }

    pub fn fail(&self, run_id: &str, message: String) -> Result<()> {
        self.update(run_id, |_, record| {
            require_owner(record)?;
            record.failure = Some(orchestration_contract::execution::Failure {
                code: "execution_failed".into(),
                message: crate::redaction::text(message, &self.secrets),
            });
            Ok(())
        })
    }

    fn update<T>(
        &self,
        id: &str,
        change: impl FnOnce(&mut Transaction<'_>, &mut Record) -> Result<T>,
    ) -> Result<T> {
        let mut connection = self.connection()?;
        let mut tx =
            connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut record: Record = serde_json::from_str(
            &tx.query_row("SELECT record FROM runs WHERE id=?1", [id], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .ok_or_else(|| RunError::new(RunErrorCode::InvalidRequest, "run was not found"))?,
        )?;
        if record.owner.is_none() && record.stdio_owner_exited() {
            cancel_for_stdio_exit(&tx, &mut record)?;
        } else if observe_interruption(&mut record) {
            append_lifecycle(&tx, &record)?;
        }
        let outcome = change(&mut tx, &mut record);
        tx.execute(
            "UPDATE runs SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&record)?, id],
        )?;
        tx.commit()?;
        self.project(&record.summary.run_id)?;
        outcome
    }

    fn project(&self, id: &str) -> Result<()> {
        let directory = self.root.join(id);
        fs::create_dir_all(&directory)?;
        let mut events = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("events.jsonl"))?;
        // Serialize publishers on the existing per-run event file. Load the
        // snapshot after acquiring it so projections cannot move backwards.
        loop {
            if unsafe { libc::flock(events.as_raw_fd(), libc::LOCK_EX) } == 0 {
                break;
            }
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error.into());
            }
        }
        let mut connection = self.reader_connection()?;
        let tx = connection.transaction()?;
        let mut record: Record = serde_json::from_str(&tx.query_row(
            "SELECT record FROM runs WHERE id=?1",
            [id],
            |r| r.get::<_, String>(0),
        )?)?;
        record.redact_diagnostics(&self.secrets);
        let state_path = directory.join("state.json");
        let previous = export::read_optional_json(&state_path)?.unwrap_or_default();
        let projection = &previous["record"];
        let config_path = directory.join("config.json");
        if !config_path.is_file() {
            let mut request = serde_json::to_value(&record.request)?;
            crate::redaction::value(&mut request, &self.secrets);
            atomic_json(&config_path, &request)?;
        }
        let usage = serde_json::to_value(&record.usage)?;
        let result = serde_json::to_value(&record.result)?;
        let failure = serde_json::to_value(&record.failure)?;
        for (key, file, value) in [
            ("usage", "usage.json", &usage),
            ("result", "result.json", &result),
            ("failure", "failure.json", &failure),
        ] {
            let path = directory.join(file);
            if projection.get(key) != Some(value) || !path.is_file() {
                atomic_json(&path, value)?;
            }
        }
        let confirmed = projection["last_sequence"].as_u64().unwrap_or(0);
        let last_sequence = project_events(&tx, &mut events, id, confirmed, &self.secrets)?;
        let interval = CHECKPOINT_INTERVAL;
        let boundary = last_sequence - last_sequence % interval;
        if boundary != 0 {
            let path = directory.join(format!("follow-{boundary}.json"));
            if !path.exists() {
                let previous = boundary - interval;
                let checkpoint = read_follow(&directory.join(format!("follow-{previous}.json")))?;
                let (mut state, offset) = match checkpoint {
                    Some(state) => (state, previous),
                    None => (Follow::default(), 0),
                };
                let mut recent = tx.prepare(
                    "SELECT event FROM events WHERE run_id=?1 AND sequence>?2 AND sequence<=?3 ORDER BY sequence",
                )?;
                for row in recent
                    .query_map(params![id, offset, boundary], |row| row.get::<_, String>(0))?
                {
                    let event = crate::redaction::stored_event(&row?, &self.secrets)?;
                    let sequence = event.sequence;
                    state.consume(event);
                    if sequence % interval == 0 {
                        atomic_json(&directory.join(format!("follow-{sequence}.json")), &state)?;
                    }
                }
            }
        }
        let mut state = serde_json::to_value(&record.summary)?;
        if let Some(mode) = record.worktree_isolation {
            state["worktree_isolation"] = serde_json::to_value(mode)?;
            state["worktree_read_only_paths"] =
                serde_json::to_value(&record.worktree_read_only_paths)?;
        }
        state["patch_view"] = serde_json::to_value(self.patch_metadata(&record, None))?;
        state["record"] = serde_json::json!({
            "usage": record.usage.clone(),
            "result": record.result,
            "failure": record.failure,
            "last_sequence": last_sequence,
        });
        if state != previous {
            atomic_json(&state_path, &state)?;
        }
        tx.commit()?;
        Ok(())
    }
}

fn worker_vanished(record: &Record) -> bool {
    record.owner.as_ref().is_some_and(|owner| !owner.alive())
        || (record.owner.is_none() && now_ms().saturating_sub(record.accepted_ms) > 30000)
}

fn observe_interruption(record: &mut Record) -> bool {
    if !terminal(record.summary.status) && worker_vanished(record) {
        mark_interrupted(record);
        true
    } else {
        false
    }
}

fn selected_verification(
    selection: &serde_json::Value,
    id: &str,
    secrets: &[String],
) -> Option<Verification> {
    let candidate = selection["candidates"]
        .as_array()?
        .iter()
        .find(|c| c["candidate_id"] == id)?;
    let refs = candidate["evidence_refs"].as_array()?;
    let report = selection["evidence"]
        .as_array()?
        .iter()
        .find(|e| e["kind"] == "test_report" && refs.contains(&e["evidence_id"]));
    let redact = |s: &str| crate::redaction::text(s.into(), secrets);
    Some(Verification {
        score: candidate["score"].as_number()?.clone(),
        evaluation_version: redact(candidate["evaluation_version"].as_str()?),
        test_report: report.and_then(|e| e["content"].as_str()).map(redact),
    })
}

fn mark_interrupted(record: &mut Record) {
    if !record.auto_apply {
        record.summary.patch_application = Some(PatchApplication::NotAttempted);
    }
    record.summary.status = RunStatus::Interrupted;
    record.summary.cleanup = CleanupStatus::Unknown;
    record.summary.summary = "worker disappeared; cleanup unconfirmed".into();
}

fn require_owner(record: &Record) -> Result<()> {
    if record.owner.as_ref() != Some(&ProcessIdentity::read(std::process::id())?) {
        return Err("only the owning worker may update execution state".into());
    }
    Ok(())
}

fn require_accountant(record: &Record) -> Result<()> {
    if record.summary.status == RunStatus::Interrupted {
        Ok(())
    } else {
        require_owner(record)
    }
}

pub(crate) fn cleanup_status(receipt: &RunReclaimed) -> CleanupStatus {
    match receipt.status {
        ReclaimStatus::Complete if receipt.remaining.is_empty() => CleanupStatus::Complete,
        ReclaimStatus::Failed => CleanupStatus::Failed,
        _ => CleanupStatus::Unknown,
    }
}

fn terminal(status: RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Completed | RunStatus::Cancelled | RunStatus::Failed | RunStatus::Interrupted
    )
}

fn request_cancellation(tx: &Transaction<'_>, record: &mut Record, reason: &str) -> Result<()> {
    if matches!(
        record.summary.status,
        RunStatus::Accepted | RunStatus::Running
    ) {
        record.summary.status = RunStatus::Cancelling;
        record.summary.summary = reason.into();
        append_lifecycle(tx, record)?;
    }
    Ok(())
}

fn cancel_for_stdio_exit(tx: &Transaction<'_>, record: &mut Record) -> Result<()> {
    request_cancellation(tx, record, STDIO_OWNER_EXIT_REASON)?;
    // A run that has never been claimed cannot have allocated backend resources.
    if record.owner.is_none() && record.cancelling_for_stdio_exit() {
        record.summary.status = RunStatus::Cancelled;
        record.summary.cleanup = CleanupStatus::Complete;
        append_lifecycle(tx, record)?;
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn utc_timestamp(tx: &Connection) -> rusqlite::Result<String> {
    tx.query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |row| {
        row.get(0)
    })
}

fn append_lifecycle(tx: &Transaction<'_>, record: &Record) -> Result<()> {
    let sequence: u64 = tx.query_row(
        "SELECT COALESCE(MAX(sequence),0) FROM events WHERE run_id=?1",
        [&record.summary.run_id],
        |r| r.get(0),
    )?;
    append_event(
        tx,
        &record.summary.run_id,
        EventSource {
            source: "run-manager".into(),
            source_sequence: sequence + 1,
        },
        EventPayload::Lifecycle {
            status: record.summary.status,
            summary: record.summary.summary.clone(),
            cleanup: record.summary.cleanup.clone(),
        },
    )
    .map(drop)
}

fn mcts_data<'a>(event: &'a EventPayload, kind: &str) -> Option<&'a serde_json::Value> {
    match event {
        EventPayload::Extension {
            namespace,
            version,
            name,
            data,
            ..
        } if namespace == "mcts" && version == "1" && name == kind => Some(data),
        _ => None,
    }
}

pub(crate) fn pending_identity(event: &EventPayload) -> Result<Option<(&str, &str)>> {
    let Some(data) = mcts_data(event, "node_stage").filter(|d| d["stage"] == "pending_score")
    else {
        return Ok(None);
    };
    let node = data["node_id"].as_str().ok_or("missing pending node")?;
    let state = data["state_ref"]
        .as_str()
        .ok_or("missing pending snapshot")?;
    Ok(Some((node, state)))
}

pub(crate) fn scored_node(event: &EventPayload) -> Option<&str> {
    if let EventPayload::Score { node_id, .. } = event {
        return Some(node_id);
    }
    let data = mcts_data(event, "evaluation").filter(|d| d["purpose"] == "solver")?;
    data["node_id"].as_str()
}

fn append_event(
    tx: &Connection,
    id: &str,
    source: EventSource,
    payload: EventPayload,
) -> Result<bool> {
    let prior: Option<String> = rusqlite::OptionalExtension::optional(tx.query_row(
        "SELECT event FROM events WHERE run_id=?1 AND source=?2 AND source_sequence=?3",
        params![id, source.source, source.source_sequence],
        |r| r.get(0),
    ))?;
    if let Some(json) = prior {
        if serde_json::from_str::<RunEvent>(&json)?.event != payload {
            return Err("event identity conflict".into());
        }
        return Ok(false);
    }
    let sequence: u64 = tx.query_row(
        "SELECT COALESCE(MAX(sequence),0)+1 FROM events WHERE run_id=?1",
        [id],
        |r| r.get(0),
    )?;
    let timestamp = utc_timestamp(tx)?;
    let event = RunEvent {
        run_id: id.into(),
        sequence,
        source,
        timestamp,
        event: payload,
    };
    tx.execute(
        "INSERT INTO events(run_id,sequence,source,source_sequence,event) VALUES(?1,?2,?3,?4,?5)",
        params![
            id,
            sequence,
            event.source.source,
            event.source.source_sequence,
            serde_json::to_string(&event)?
        ],
    )?;
    Ok(true)
}

// SQLite commits first. Respect the last complete JSONL row when a writer
// exits before publishing state.json, and discard a torn trailing row.
fn project_events(
    tx: &Transaction<'_>,
    file: &mut File,
    id: &str,
    confirmed: u64,
    secrets: &[String],
) -> Result<u64> {
    let length = file.metadata()?.len();
    let mut end = length;
    let projected = if length == 0 {
        0
    } else {
        let mut block = [0; 8192];
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut block[..1])?;
        if block[0] != b'\n' {
            end = preceding_newline(file, length, &mut block)?;
            file.set_len(end)?;
        }
        if end == 0 {
            0
        } else {
            let start = preceding_newline(file, end - 1, &mut block)?;
            file.seek(SeekFrom::Start(start))?;
            let line = BufReader::new(&*file)
                .split(b'\n')
                .next()
                .transpose()?
                .unwrap_or_default();
            let event: RunEvent = serde_json::from_slice(&line)?;
            event.sequence
        }
    };
    file.seek(SeekFrom::Start(end))?;
    let mut last = projected;
    let mut query =
        tx.prepare("SELECT event FROM events WHERE run_id=?1 AND sequence>?2 ORDER BY sequence")?;
    let mut output = BufWriter::new(&mut *file);
    for row in query.query_map(params![id, projected], |row| row.get::<_, String>(0))? {
        let event = crate::redaction::stored_event(&row?, secrets)?;
        last = event.sequence;
        serde_json::to_writer(&mut output, &event)?;
        output.write_all(b"\n")?;
    }
    output.flush()?;
    drop(output);
    if last != confirmed || length != end {
        file.sync_data()?;
    }
    Ok(last)
}

fn preceding_newline(file: &mut File, mut end: u64, block: &mut [u8]) -> std::io::Result<u64> {
    while end != 0 {
        let start = end.saturating_sub(block.len() as u64);
        let chunk = &mut block[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(chunk)?;
        if let Some(offset) = chunk.iter().rposition(|&value| value == b'\n') {
            return Ok(start + offset as u64 + 1);
        }
        end = start;
    }
    Ok(0)
}

pub(crate) fn redacted_json(path: &Path, value: impl Serialize, secrets: &[String]) -> Result<()> {
    let mut value = serde_json::to_value(value)?;
    crate::redaction::value(&mut value, secrets);
    atomic_json(path, &value)
}

pub(crate) fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    atomic_write(path, &serde_json::to_vec_pretty(value)?)
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let temporary = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
    let operation = || -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(path.parent().ok_or("missing parent")?)?.sync_all()?;
        Ok(())
    };
    let result = operation();
    if temporary.exists() {
        fs::remove_file(temporary)?;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_is_applied_before_the_page_boundary() -> Result<()> {
        let root = tempfile::tempdir()?;
        let manager = RunManager::open(root.path(), vec![])?;
        for id in ["a", "b", "c"] {
            let request = crate::entry::normalize_start_request(
                serde_json::json!({
                    "start_key":id, "goal":"fix", "content":"",
                    "code_source":{"kind":"snapshot","state_id":"root"},
                    "config":{}, "approval":{},
                }),
                None,
                None,
                None,
            )?;
            let record = Record {
                auto_apply: false,
                summary: RunSummary {
                    patch_application: None,
                    run_id: id.into(),
                    status: RunStatus::Completed,
                    summary: String::new(),
                    backend: None,
                    cleanup: CleanupStatus::Complete,
                    source_session: None,
                },
                request,
                accepted_ms: 0,
                owner: None,
                stdio_owner: None,
                result: None,
                failure: None,
                solver_agent: None,
                worktree_isolation: None,
                worktree_read_only_paths: Vec::new(),
                usage: Usage::default(),
                accounted_jobs: Default::default(),
            };
            manager.connection()?.execute(
                "INSERT INTO runs (id,start_key,record) VALUES (?1,?1,?2)",
                params![id, serde_json::to_string(&record)?],
            )?;
        }
        let page = manager.list_runs_scoped(
            ListRequest {
                source_session_id: None,
                cursor: None,
                limit: 1,
            },
            |run| Ok(run.run_id == "c"),
        )?;
        assert_eq!(page.runs[0].run_id, "c");
        assert_eq!(page.next_cursor, None);
        Ok(())
    }
}
