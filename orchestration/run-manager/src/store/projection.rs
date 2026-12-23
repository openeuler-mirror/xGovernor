//! Read models and resumable on-disk projections of the committed run.
use super::*;
use orchestration_query::{display::Settings, follow::Follow};

const CHECKPOINT_INTERVAL: u64 = 1000;

pub(super) fn append_application(summary: &mut String, outcome: &PatchApplication) {
    summary.push('\n');
    summary.push_str(&orchestration_query::follow::patch_message(outcome, None));
}

fn read_follow(path: &Path) -> Result<Option<Follow>> {
    Ok(export::read_optional_json(path)?.and_then(|value| serde_json::from_value(value).ok()))
}

impl RunManager {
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
    ) -> Result<orchestration_query::StatusPage> {
        orchestration_query::validate_page_size(request.limit)?;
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
            let run = orchestration_query::summary(&record.summary, record.failure.as_ref());
            Ok(orchestration_query::StatusPage {
                page: StatusResponse { usage: record.usage.clone(), run, patch_view, events, next_sequence, has_more },
                algorithm: record.request.config.algorithm.namespace.clone(),
                agent: record.solver_agent.as_ref().map(|a| a.kind.command().into()),
            })
        })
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
        orchestration_query::validate_page_size(request.limit)?;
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
                Ok(orchestration_query::summary(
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

    pub(super) fn project(&self, id: &str) -> Result<()> {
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
        let view = self.response(&tx, &record, self.patch_metadata(&record, None))?;
        let usage = serde_json::to_value(&view.usage)?;
        let result = serde_json::to_value(&view.result)?;
        let failure = serde_json::to_value(&view.failure)?;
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
        let mut state = serde_json::to_value(&view.run)?;
        if let Some(mode) = record.worktree_isolation {
            state["worktree_isolation"] = serde_json::to_value(mode)?;
            state["worktree_read_only_paths"] =
                serde_json::to_value(&record.worktree_read_only_paths)?;
        }
        state["patch_view"] = serde_json::to_value(view.patch_view)?;
        state["record"] = serde_json::json!({
            "usage": usage,
            "result": result,
            "failure": failure,
            "last_sequence": last_sequence,
        });
        if state != previous {
            atomic_json(&state_path, &state)?;
        }
        tx.commit()?;
        Ok(())
    }
}
