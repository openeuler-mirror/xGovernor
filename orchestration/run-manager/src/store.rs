use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use orchestration_contract::event::{EventPayload, EventSource, RunEvent};
use orchestration_contract::execution::{Capability, ForkRequest};
use orchestration_contract::rpc::HostForkParams;
use orchestration_contract::run::*;
use platform_storage::{configure_connection, ConnectionMode};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{select_backend, BackendRegistration, SolverIdentity};
use crate::entry::HostedStartError;
use crate::export;
use crate::Result;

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

    fn alive(&self) -> bool {
        Self::read(self.pid).is_ok_and(|current| current == *self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Record {
    request: StartRequest,
    summary: RunSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    solver_agent: Option<SolverIdentity>,
    owner: Option<ProcessIdentity>,
    accepted_ms: u64,
    started_ms: Option<u64>,
    usage: Usage,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pending_token_turns: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    accounted_jobs: BTreeSet<String>,
    result: Option<RunResult>,
    #[serde(default)]
    failure: Option<orchestration_contract::execution::Failure>,
}

impl Record {
    fn projected_usage(&self) -> Usage {
        // Pending usage is a lower bound even before a vanished owner is observed.
        let mut usage = self.usage.clone();
        usage.token_usage_incomplete |= !self.pending_token_turns.is_empty();
        usage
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
    admitted_solver: Option<(BackendKind, SolverIdentity)>,
}

impl RunManager {
    pub fn open(root: impl AsRef<Path>, backends: Vec<BackendRegistration>) -> Result<Self> {
        fs::create_dir_all(root.as_ref())?;
        fs::set_permissions(root.as_ref(), fs::Permissions::from_mode(0o700))?;
        let root = fs::canonicalize(root)?;
        let manager = Self {
            root,
            backends,
            admitted_solver: None,
        };
        manager.connection()?.execute_batch(
            "CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY, start_key TEXT NOT NULL UNIQUE, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS hosted_roots (
                run_id TEXT PRIMARY KEY, binding TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS events (
                run_id TEXT NOT NULL, sequence INTEGER NOT NULL,
                source TEXT NOT NULL, source_sequence INTEGER NOT NULL, event TEXT NOT NULL,
                PRIMARY KEY(run_id, sequence), UNIQUE(run_id, source, source_sequence)
             );",
        )?;
        Ok(manager)
    }

    pub(crate) fn with_admitted_solver(
        mut self,
        backend: BackendKind,
        solver: SolverIdentity,
    ) -> Self {
        self.admitted_solver = Some((backend, solver));
        self
    }

    pub(crate) fn solver_identity(&self, run_id: &str) -> Result<Option<SolverIdentity>> {
        self.read(run_id, |_, record| Ok(record.solver_agent.clone()))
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
            admitted_solver: None,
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
        let record: Record = serde_json::from_str(
            &tx.query_row("SELECT record FROM runs WHERE id=?1", [id], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .ok_or_else(run_not_found)?,
        )?;
        query(&tx, &record)
    }

    pub fn start_run(&self, request: StartRequest) -> std::result::Result<StartResponse, RunError> {
        self.accept(request, None).map_err(|error| {
            error
                .cause()
                .downcast_ref::<RunError>()
                .cloned()
                .unwrap_or_else(|| RunError::new(RunErrorCode::Internal, "run admission failed"))
        })
    }

    pub(crate) fn accept(
        &self,
        request: StartRequest,
        hosted_root: Option<crate::entry::hosted::HostedRoot>,
    ) -> std::result::Result<StartResponse, HostedStartError> {
        let mut commit_attempted = false;
        self.start_checked(request, hosted_root, &mut commit_attempted)
            .map_err(|error| {
                if commit_attempted {
                    HostedStartError::Uncertain(error)
                } else {
                    HostedStartError::Rejected(error)
                }
            })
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
        hosted_root: Option<crate::entry::hosted::HostedRoot>,
        commit_attempted: &mut bool,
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
        let local_repository = matches!(&request.code_source, CodeSource::LocalRepository { .. });
        if let CodeSource::LocalRepository { path } = &request.code_source {
            let is_digest = |value: &str| {
                value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            };
            if !path.is_absolute()
                || !request.approval.workspace.as_ref().is_some_and(|approval| {
                    is_digest(&approval.digest)
                        && is_digest(&approval.manifest_ref)
                        && request.config.backend == BackendSelection::Explicit(approval.backend)
                })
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
                let prior = read_hosted_root(&tx, &record.summary.run_id)?;
                if record.request != request
                    || prior.as_ref().map(|root| root.digest())
                        != hosted_root.as_ref().map(|root| root.digest())
                {
                    return Err(RunError::new(
                        RunErrorCode::StartKeyConflict,
                        "start key conflicts with an existing request",
                    )
                    .into());
                }
                *commit_attempted = true;
                tx.commit()?;
                self.project(&record.summary.run_id)?;
                return Ok(StartResponse {
                    run_id: record.summary.run_id,
                    status: record.summary.status,
                    budget: record.request.config.budget,
                });
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {}
            Err(error) => return Err(error.into()),
        }
        let backend = if local_repository {
            self.workspace_backend(&request)?
        } else {
            select_backend(&request, &self.backends)?
        };
        let record = Record {
            summary: RunSummary {
                run_id: Uuid::new_v4().to_string(),
                status: RunStatus::Accepted,
                summary: "accepted; awaiting worker".into(),
                backend: Some(backend),
                cleanup: CleanupStatus::Pending,
                source_session: request.source_session.clone(),
            },
            solver_agent: self
                .admitted_solver
                .as_ref()
                .and_then(|(kind, identity)| (*kind == backend).then(|| identity.clone())),
            request,
            owner: None,
            accepted_ms: now_ms(),
            started_ms: None,
            usage: Usage::default(),
            pending_token_turns: BTreeSet::new(),
            accounted_jobs: BTreeSet::new(),
            result: None,
            failure: None,
        };
        tx.execute(
            "INSERT INTO runs(id,start_key,record) VALUES(?1,?2,?3)",
            params![
                record.summary.run_id,
                record.request.start_key,
                serde_json::to_string(&record)?
            ],
        )?;
        if let Some(root) = hosted_root {
            tx.execute(
                "INSERT INTO hosted_roots(run_id,binding) VALUES(?1,?2)",
                params![record.summary.run_id, serde_json::to_string(&root)?],
            )?;
        }
        append_lifecycle(&tx, &record)?;
        *commit_attempted = true;
        tx.commit()?;
        self.project(&record.summary.run_id)?;
        Ok(StartResponse {
            run_id: record.summary.run_id,
            status: RunStatus::Accepted,
            budget: record.request.config.budget,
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
            record.started_ms = Some(now_ms());
            if record.summary.status != RunStatus::Cancelling {
                record.summary.status = RunStatus::Running;
            }
            record.summary.summary = "worker running".into();
            append_lifecycle(tx, record)?;
            Ok(Some(record.request.clone()))
        })
    }

    pub fn status_run(&self, request: StatusRequest) -> Result<StatusResponse> {
        self.status_with_patch_limit(request, export::DEFAULT_PATCH_LIMIT)
    }

    pub fn status_with_patch_limit(
        &self,
        request: StatusRequest,
        patch_limit: u64,
    ) -> Result<StatusResponse> {
        orchestration_mcp::validate_page_size(request.limit)?;
        self.read(&request.run_id, |tx, record| {
            let mut query = tx.prepare(
                "SELECT event FROM events WHERE run_id=?1 AND sequence>?2 ORDER BY sequence LIMIT ?3",
            )?;
            let events = query.query_map(
                params![request.run_id, request.after_sequence, u64::from(request.limit) + 1],
                |row| row.get::<_, String>(0),
            )?.map(|r| Ok(serde_json::from_str::<RunEvent>(&r?)?)).collect::<Result<Vec<_>>>()?;
            let has_more = events.len() > request.limit as usize;
            let events: Vec<_> = events.into_iter().take(request.limit as usize).collect();
            let next_sequence = events.last().map_or(request.after_sequence, |event| event.sequence);
            let patch_view = self.patch(record, patch_limit).0;
            Ok(StatusResponse { run: record.summary.clone(), patch_view, events, next_sequence, has_more })
        })
    }

    pub fn cancel_run(&self, request: CancelRequest) -> Result<CancelResponse> {
        self.update(&request.run_id, |tx, record| {
            if !terminal(record.summary.status) && record.summary.status != RunStatus::Cancelling {
                record.summary.status = RunStatus::Cancelling;
                record.summary.summary = request.reason;
                append_lifecycle(tx, record)?;
            }
            Ok(CancelResponse {
                run_id: request.run_id.clone(),
                status: record.summary.status,
                effective: record.summary.status == RunStatus::Cancelled,
                cleanup: record.summary.cleanup.clone(),
            })
        })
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
            let status = if record.summary.status == RunStatus::Cancelling
                && status == RunStatus::Completed
            {
                if cleanup == CleanupStatus::Complete {
                    RunStatus::Cancelled
                } else {
                    RunStatus::Failed
                }
            } else {
                status
            };
            let result = if status == RunStatus::Cancelled {
                result.map(|mut value| {
                    value.stop_reason = "user_cancelled".into();
                    value
                })
            } else {
                result
            };
            record.summary.status = status;
            record.summary.cleanup = cleanup;
            record.summary.summary = result
                .as_ref()
                .map_or_else(|| format!("{status:?}"), |r| r.summary.clone());
            record.result = result;
            append_lifecycle(tx, record)
        })
    }

    fn patch(&self, record: &Record, limit: u64) -> (PatchView, Option<String>) {
        export::selected_patch(
            &self.root.join(&record.summary.run_id),
            record.result.as_ref(),
            limit,
        )
    }

    pub fn result_run(&self, request: ResultRequest) -> Result<ResultResponse> {
        self.result_with_patch(request, export::DEFAULT_PATCH_LIMIT)
            .map(|(result, _)| result)
    }

    pub fn result_with_patch(
        &self,
        request: ResultRequest,
        limit: u64,
    ) -> Result<(ResultResponse, Option<String>)> {
        self.read(&request.run_id, |_, record| {
            let (patch_view, patch) = self.patch(record, limit);
            Ok((
                ResultResponse {
                    run: record.summary.clone(),
                    patch_view,
                    result: record.result.clone(),
                    failure: record.failure.clone(),
                },
                patch,
            ))
        })
    }

    pub(crate) fn reconcile_interruption(&self, run_id: &str) -> Result<()> {
        let vanished = self.read(run_id, |_, record| {
            Ok(!terminal(record.summary.status) && worker_vanished(record))
        })?;
        if vanished {
            self.update(run_id, |_, _| Ok(()))?;
        }
        Ok(())
    }

    /// Export the portable record for an active or terminal run.
    pub fn export_run(&self, run_id: &str, output: &Path, max_patch_bytes: u64) -> Result<()> {
        let record = self.read(run_id, |tx, record| {
            let directory = self.root.join(&record.summary.run_id);
            let mut query =
                tx.prepare("SELECT event FROM events WHERE run_id=?1 ORDER BY sequence")?;
            let events = query
                .query_map([run_id], |row| row.get::<_, String>(0))?
                .map(|row| Ok(serde_json::from_str::<serde_json::Value>(&row?)?))
                .collect::<Result<Vec<_>>>()?;
            let (patch_view, patch) = self.patch(record, max_patch_bytes);
            let omitted = export::omissions(&directory, &patch_view)?;
            Ok(serde_json::json!({
                "format": "urn:xgovernor:run-record:1",
                "exported_at": utc_timestamp(tx)?,
                "run": record.summary,
                "request": record.request,
                "usage": record.projected_usage(),
                "result": record.result,
                "failure": record.failure,
                "events": events,
                "selection": export::read_optional_json(&directory.join("selection.json"))?,
                "patch": patch,
                "patch_view": patch_view,
                "cleanup": export::read_optional_json(&directory.join("cleanup.json"))?,
                "omitted": omitted,
            }))
        })?;
        export::write(output, &record)
    }

    /// Find the last run inserted by an acceptance transaction among the given IDs.
    pub fn latest_accepted_run(&self, run_ids: &[String]) -> Result<Option<String>> {
        Ok(self
            .reader_connection()?
            .query_row(
                "SELECT id FROM runs WHERE id IN (SELECT value FROM json_each(?1))
                 ORDER BY rowid DESC LIMIT 1",
                [serde_json::to_string(run_ids)?],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn list_runs(&self, request: ListRequest) -> Result<ListResponse> {
        self.list_runs_scoped(request, |_| Ok(true))
    }

    pub fn list_runs_scoped(
        &self,
        request: ListRequest,
        mut allowed: impl FnMut(&RunSummary) -> Result<bool>,
    ) -> Result<ListResponse> {
        orchestration_mcp::validate_page_size(request.limit)?;
        let Some(connection) = self.reader_if_present()? else {
            return Ok(ListResponse {
                runs: Vec::new(),
                next_cursor: None,
            });
        };
        let mut query = connection.prepare("SELECT id FROM runs WHERE id>?1 ORDER BY id")?;
        let ids = query
            .query_map([request.cursor.as_deref().unwrap_or("")], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut runs = Vec::new();
        let mut cursor = None;
        for id in ids {
            let run = self.read(&id, |_, record| Ok(record.summary.clone()))?;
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
        self.update(run_id, |tx, record| {
            require_owner(record)?;
            if terminal(record.summary.status) {
                return Err("run has terminated".into());
            }
            append_event(tx, run_id, source, event)
        })
    }

    /// Cumulative, monotonic accounting avoids double counting repeated job
    /// notifications. In-flight tail usage remains recorded even beyond a limit.
    /// False means do not admit more work; the algorithm may still select/export.
    pub fn account_usage(&self, run_id: &str, usage: Usage) -> Result<bool> {
        self.update(run_id, |_, record| {
            require_owner(record)?;
            if usage.tokens < record.usage.tokens
                || usage.cost_microunits < record.usage.cost_microunits
                || (record.usage.token_usage_incomplete && !usage.token_usage_incomplete)
            {
                return Err("usage cannot decrease".into());
            }
            record.usage = usage;
            let budget = &record.request.config.budget;
            Ok(record.summary.status == RunStatus::Running
                && !record.usage.token_usage_incomplete
                && budget
                    .max_tokens
                    .is_none_or(|limit| record.usage.tokens < limit)
                && budget.max_time_ms.is_none_or(|limit| {
                    now_ms().saturating_sub(record.started_ms.unwrap_or(record.accepted_ms)) < limit
                })
                && budget
                    .max_cost_microunits
                    .is_none_or(|limit| record.usage.cost_microunits < limit))
        })
    }

    pub(crate) fn reserve_token_turn(&self, run_id: &str, key: &str) -> Result<()> {
        self.update(run_id, |_, record| {
            require_owner(record)?;
            record.pending_token_turns.insert(key.into());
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

    pub(crate) fn confirm_rejected_turn(&self, run_id: &str, key: &str) -> Result<Usage> {
        self.update(run_id, |_, record| {
            require_accountant(record)?;
            settle_token_turn(record, key);
            Ok(record.usage.clone())
        })
    }

    pub(crate) fn account_job_usage(
        &self,
        run_id: &str,
        job: &str,
        delta: Usage,
        turn: Option<(&str, bool)>,
    ) -> Result<Usage> {
        self.update(run_id, |_, record| {
            require_accountant(record)?;
            // A missing pending key can also be a settled turn written by a
            // worker predating per-job deduplication.
            let already_settled =
                turn.is_some_and(|(key, _)| !record.pending_token_turns.contains(key));
            if record.accounted_jobs.insert(job.into()) && !already_settled {
                record.usage.token_usage_incomplete |= delta.token_usage_incomplete;
                record.usage.tokens = record.usage.tokens.saturating_add(delta.tokens);
                record.usage.cost_microunits = record
                    .usage
                    .cost_microunits
                    .saturating_add(delta.cost_microunits);
            }
            if let Some((key, known)) = turn {
                if known {
                    settle_token_turn(record, key);
                } else if !already_settled {
                    record.usage.token_usage_incomplete = true;
                }
            }
            Ok(record.usage.clone())
        })
    }

    /// Build the backend request from the authoritative run record, never from
    /// algorithm-supplied configuration. The owning worker performs the actual
    /// dispatch, including its resource ownership and capability checks.
    pub fn fork_request(&self, params: HostForkParams) -> Result<ForkRequest> {
        let id = params.context.call.run_id.clone();
        self.update(&id, |_, record| {
            require_owner(record)?;
            if record.summary.status != RunStatus::Running {
                return Err("run is not accepting execution requests".into());
            }
            Ok(params.into_backend_request(&record.request.config))
        })
    }

    pub(crate) fn hosted_root(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::entry::hosted::HostedRoot>> {
        read_hosted_root(&self.reader_connection()?, run_id)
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
                    budget: record.request.config.budget,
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
            record.summary.status = RunStatus::Failed;
            record.summary.cleanup = CleanupStatus::Complete;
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
                message,
            });
            Ok(())
        })
    }

    fn update<T>(
        &self,
        id: &str,
        change: impl FnOnce(&Transaction<'_>, &mut Record) -> Result<T>,
    ) -> Result<T> {
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut record: Record = serde_json::from_str(
            &tx.query_row("SELECT record FROM runs WHERE id=?1", [id], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .ok_or_else(|| RunError::new(RunErrorCode::InvalidRequest, "run was not found"))?,
        )?;
        if observe_interruption(&mut record) {
            append_lifecycle(&tx, &record)?;
        }
        let outcome = change(&tx, &mut record);
        tx.execute(
            "UPDATE runs SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&record)?, id],
        )?;
        tx.commit()?;
        self.project(&record.summary.run_id)?;
        outcome
    }

    fn project(&self, id: &str) -> Result<()> {
        // Hold the writer lock while reloading and projecting the latest durable
        // record, so a slower entry process cannot overwrite a newer projection.
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let record: Record = serde_json::from_str(&tx.query_row(
            "SELECT record FROM runs WHERE id=?1",
            [id],
            |r| r.get::<_, String>(0),
        )?)?;
        let directory = self.root.join(&record.summary.run_id);
        fs::create_dir_all(&directory)?;
        atomic_json(&directory.join("config.json"), &record.request)?;
        atomic_json(&directory.join("usage.json"), &record.projected_usage())?;
        atomic_json(&directory.join("result.json"), &record.result)?;
        atomic_json(&directory.join("failure.json"), &record.failure)?;
        let mut query =
            tx.prepare("SELECT sequence,event FROM events WHERE run_id=?1 ORDER BY sequence")?;
        let mut events = Vec::new();
        let mut last_sequence = 0_u64;
        for row in query.query_map([&record.summary.run_id], |row| {
            Ok((row.get::<_, u64>(0)?, row.get::<_, String>(1)?))
        })? {
            let (sequence, json) = row?;
            last_sequence = sequence;
            events.extend_from_slice(json.as_bytes());
            events.push(b'\n');
        }
        atomic_write(&directory.join("events.jsonl"), &events)?;
        drop(query);
        let mut state = serde_json::to_value(&record.summary)?;
        state["patch_view"] =
            serde_json::to_value(self.patch(&record, export::DEFAULT_PATCH_LIMIT).0)?;
        state["record"] = serde_json::json!({
            "request": record.request,
            "usage": record.projected_usage(),
            "result": record.result,
            "failure": record.failure,
            "last_sequence": last_sequence,
        });
        atomic_json(&directory.join("state.json"), &state)?;
        tx.commit()?;
        Ok(())
    }
}

fn read_hosted_root(
    connection: &Connection,
    run_id: &str,
) -> Result<Option<crate::entry::hosted::HostedRoot>> {
    let binding = connection
        .query_row(
            "SELECT binding FROM hosted_roots WHERE run_id=?1",
            [run_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    binding
        .map(|binding| serde_json::from_str(&binding).map_err(Into::into))
        .transpose()
}

fn worker_vanished(record: &Record) -> bool {
    record.owner.as_ref().is_some_and(|owner| !owner.alive())
        || (record.owner.is_none() && now_ms().saturating_sub(record.accepted_ms) > 30000)
}

fn observe_interruption(record: &mut Record) -> bool {
    if !terminal(record.summary.status) && worker_vanished(record) {
        record.summary.status = RunStatus::Interrupted;
        record.summary.cleanup = CleanupStatus::Unknown;
        record.summary.summary = "worker disappeared; cleanup unconfirmed".into();
        record.usage.token_usage_incomplete |= !record.pending_token_turns.is_empty();
        true
    } else {
        false
    }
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

fn settle_token_turn(record: &mut Record, key: &str) {
    if record.pending_token_turns.remove(key)
        && record.pending_token_turns.is_empty()
        && record.summary.status == RunStatus::Interrupted
    {
        record.usage.token_usage_incomplete = false;
    }
}

fn terminal(status: RunStatus) -> bool {
    matches!(
        status,
        RunStatus::Completed | RunStatus::Cancelled | RunStatus::Failed | RunStatus::Interrupted
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn utc_timestamp(tx: &Transaction<'_>) -> rusqlite::Result<String> {
    tx.query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |row| {
        row.get(0)
    })
}

fn append_lifecycle(tx: &Transaction<'_>, record: &Record) -> Result<()> {
    let sequence: u64 = tx.query_row(
        "SELECT COUNT(*) FROM events WHERE run_id=?1",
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
}

fn append_event(
    tx: &Transaction<'_>,
    id: &str,
    source: EventSource,
    payload: EventPayload,
) -> Result<()> {
    let prior: Option<String> = rusqlite::OptionalExtension::optional(tx.query_row(
        "SELECT event FROM events WHERE run_id=?1 AND source=?2 AND source_sequence=?3",
        params![id, source.source, source.source_sequence],
        |r| r.get(0),
    ))?;
    if let Some(json) = prior {
        if serde_json::from_str::<RunEvent>(&json)?.event != payload {
            return Err("event identity conflict".into());
        }
        return Ok(());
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
    Ok(())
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
        let budget = serde_json::json!({"max_tokens":100,"max_time_ms":1000});
        for id in ["a", "b", "c"] {
            let request = crate::entry::normalize_start_request(
                serde_json::json!({
                    "start_key":id, "goal":"fix", "content":"",
                    "code_source":{"kind":"snapshot","state_id":"root"},
                    "config":{"budget":budget}, "approval":{"budget":budget},
                }),
                None,
                None,
                None,
            )?;
            let record = Record {
                summary: RunSummary {
                    run_id: id.into(),
                    status: RunStatus::Completed,
                    summary: String::new(),
                    backend: None,
                    cleanup: CleanupStatus::Complete,
                    source_session: None,
                },
                request,
                accepted_ms: 0,
                started_ms: None,
                owner: None,
                result: None,
                failure: None,
                solver_agent: None,
                usage: Usage::default(),
                pending_token_turns: Default::default(),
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

    #[test]
    fn writer_connections_use_wal_and_full_synchronous() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let manager = RunManager::open(directory.path(), Vec::new())?;
        let connection = manager.connection()?;
        let journal: String =
            connection.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        let synchronous: i64 =
            connection.pragma_query_value(None, "synchronous", |row| row.get(0))?;
        assert_eq!(journal, "wal");
        assert_eq!(synchronous, 2);
        Ok(())
    }
}
