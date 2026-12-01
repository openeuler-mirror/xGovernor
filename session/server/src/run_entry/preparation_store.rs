use std::{fs::OpenOptions, path::Path, time::Duration};

use orchestration_contract::run::{RunError, StartRequest, StartResponse};
use orchestration_run_manager::Result;
use platform_storage::{configure_connection, ConnectionMode};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Preparation {
    pub id: String,
    pub runtime_id: String,
    pub generation: u64,
    pub request: StartRequest,
    pub goal: Option<String>,
    pub receipt: Option<StartResponse>,
    pub rejection: Option<RunError>,
    pub checkpoint_retired: bool,
    pub feedback: Feedback,
    pub waiting: Option<String>,
}

impl Preparation {
    pub fn checkpoint_id(&self) -> String {
        format!("checkpoint-{}", self.id)
    }

    pub fn active(&self) -> bool {
        if self.receipt.is_none() && self.rejection.is_none() {
            return true;
        }
        if matches!(self.feedback, Feedback::Submitting) {
            return false;
        }
        !self.checkpoint_retired
            || (self.receipt.is_some() && matches!(self.feedback, Feedback::Pending))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(super) enum Feedback {
    Pending,
    Submitting,
    Delivered {
        turn_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<session_contract::SessionTurnOutcome>,
    },
    Undelivered { reason: String },
}

pub(super) struct PreparationStore {
    path: std::path::PathBuf,
    // The lease table and turn receipts belong to one session daemon.
    _daemon_lock: std::fs::File,
}

impl PreparationStore {
    pub fn open(path: &Path) -> Result<Self> {
        let lock_path = path.with_extension("mcts.lock");
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        lock.try_lock()?;
        let store = Self {
            path: path.to_owned(),
            _daemon_lock: lock,
        };
        store.connection()?.execute_batch(
            "CREATE TABLE IF NOT EXISTS hosted_run_preparations (
                id TEXT PRIMARY KEY,
                client_id TEXT NOT NULL,
                run_id TEXT UNIQUE,
                active INTEGER NOT NULL,
                checked_at INTEGER NOT NULL,
                record TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS hosted_run_pending
            ON hosted_run_preparations(active, checked_at, id);",
        )?;
        Ok(store)
    }

    fn connection(&self) -> Result<Connection> {
        let connection = Connection::open(&self.path)?;
        configure_connection(&connection, ConnectionMode::Write, Duration::from_secs(2))?;
        Ok(connection)
    }

    pub fn admit(
        &self,
        job: Preparation,
        client_id: &str,
        validate_new: impl FnOnce(&StartRequest) -> Result<()>,
    ) -> Result<Option<Preparation>> {
        let mut connection = self.connection()?;
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let prior: Option<String> = tx
            .query_row(
                "SELECT record FROM hosted_run_preparations WHERE id=?1",
                [&job.id],
                |row| row.get(0),
            )
            .optional()?;
        let job = if let Some(prior) = prior {
            let prior = decode_preparation(&job.id, &prior)?;
            if prior.request != job.request {
                return Ok(None);
            }
            // An identical retry under the current authorized lease can rebind
            // delivery when the initiating client has gone away.
            tx.execute(
                "UPDATE hosted_run_preparations SET client_id=?2 WHERE id=?1",
                params![job.id, client_id],
            )?;
            prior
        } else {
            validate_new(&job.request)?;
            tx.execute(
                "INSERT INTO hosted_run_preparations VALUES (?1,?2,NULL,1,0,?3)",
                params![job.id, client_id, serde_json::to_string(&job)?],
            )?;
            job
        };
        tx.commit()?;
        Ok(Some(job))
    }

    pub fn reconcile_uncertain_feedback(&self) -> Result<()> {
        for (mut job, _) in self.scan(false)? {
            if matches!(job.feedback, Feedback::Submitting) {
                job.feedback = Feedback::Undelivered {
                    reason: "summary submission outcome unknown after restart".into(),
                };
                self.save(&job)?;
            }
        }
        Ok(())
    }

    pub fn pending(&self) -> Result<Vec<(Preparation, String)>> {
        self.scan(true)
    }

    fn scan(&self, active_only: bool) -> Result<Vec<(Preparation, String)>> {
        let connection = self.connection()?;
        let mut query = connection.prepare(
            "SELECT id,record,client_id FROM hosted_run_preparations WHERE (?1=0 OR active=1)
             ORDER BY checked_at,id",
        )?;
        let mut rows = query.query([active_only])?;
        let mut jobs = Vec::new();
        while let Some(row) = rows.next()? {
            let parsed = (|| -> Result<_> {
                let id: String = row.get(0)?;
                let body: String = row.get(1)?;
                let client: String = row.get(2)?;
                Ok((decode_preparation(&id, &body)?, client))
            })();
            match parsed {
                Ok(job) => jobs.push(job),
                Err(_) => {
                    tracing::warn!(preparation = ?row.get::<_, String>(0), "skipped unreadable hosted run preparation")
                }
            }
        }
        Ok(jobs)
    }

    pub fn accepted_run_ids(&self, runtime: &str, generation: u64) -> Result<Vec<String>> {
        let connection = self.connection()?;
        let mut query = connection.prepare(
            "SELECT run_id FROM hosted_run_preparations WHERE run_id IS NOT NULL
             AND json_extract(record,'$.runtime_id')=?1 AND json_extract(record,'$.generation')=?2",
        )?;
        let rows = query.query_map(params![runtime, generation], |row| row.get(0))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub fn by_run(&self, run_id: &str) -> Result<Option<Preparation>> {
        let record: Option<(String, String)> = self
            .connection()?
            .query_row(
                "SELECT id,record FROM hosted_run_preparations WHERE run_id=?1",
                [run_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        record
            .map(|(id, body)| decode_preparation(&id, &body))
            .transpose()
    }

    pub fn save(&self, job: &Preparation) -> Result<()> {
        self.connection()?.execute(
            "UPDATE hosted_run_preparations SET record=?2,active=?3,run_id=?4,
             checked_at=unixepoch('subsec')*1000 WHERE id=?1",
            params![
                job.id,
                serde_json::to_string(job)?,
                job.active(),
                job.receipt.as_ref().map(|receipt| &receipt.run_id)
            ],
        )?;
        Ok(())
    }
}

fn decode_preparation(id: &str, body: &str) -> Result<Preparation> {
    let record: Preparation = serde_json::from_str(body)?;
    if record.id != id || id.is_empty() || record.runtime_id.is_empty() {
        return Err("hosted run preparation identity differs".into());
    }
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_sessions_backlog_does_not_hide_other_sessions_from_dispatch() {
        let directory = tempfile::tempdir().unwrap();
        let store = PreparationStore::open(&directory.path().join("sessions.sqlite")).unwrap();
        let budget = serde_json::json!({"max_tokens":1000,"max_time_ms":30000});
        let request: StartRequest = serde_json::from_value(serde_json::json!({
            "start_key":"request", "goal":"hosted task", "content":"",
            "code_source":{"kind":"snapshot","state_id":"session_workspace"},
            "config":{"budget":budget,"network_policy":"offline",
                "backend":{"selection":"auto"},
                "requirements":{"capabilities":[],"isolation":"sandbox","joint_snapshots":true,"independent_branches":true},
                "algorithm":{"namespace":"mcts","version":"1","schema":"1","parameters":{}}},
            "approval":{"budget":budget}
        })).unwrap();
        for (runtime, count) in [("a", 33), ("b", 1), ("c", 1)] {
            for index in 0..count {
                store
                    .admit(
                        Preparation {
                            id: format!("{runtime}-{index:02}"),
                            runtime_id: runtime.into(),
                            generation: 1,
                            request: request.clone(),
                            goal: None,
                            receipt: None,
                            rejection: None,
                            checkpoint_retired: false,
                            feedback: Feedback::Pending,
                            waiting: None,
                        },
                        "writer",
                        |_| Ok(()),
                    )
                    .unwrap();
            }
        }
        let pending = store.pending().unwrap();
        assert_eq!(pending.len(), 35);
        for runtime in ["b", "c"] {
            assert!(pending.iter().any(|(job, _)| job.runtime_id == runtime));
        }
    }
}
