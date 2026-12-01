//! Durable [`SessionRepository`] backed by SQLite.
//!
//! This module only opens whatever path its caller gives it — deciding
//! *where* that file lives (by convention, `~/.xgovernor/xgovernor.db`) is
//! the assembly layer's job, see `session/server/src/main.rs`. Before this
//! module existed, `SessionRepository` was only ever implemented as a
//! `Mutex<HashMap<..>>` (`session/server/src/main.rs`'s
//! `InMemorySessionRepository`): a daemon restart lost every session's
//! bookkeeping even though the underlying sandbox often kept running,
//! unreachable through the control plane (`docs/session_orchestration_
//! skeleton.md` §6). This is the fix for that specific gap — the paired
//! `provider_instances` ledger (`platform/sandbox/src/sqlite_ledger.rs`)
//! closes the analogous gap on the provider side.
//!
//! One row per [`SessionRecord::runtime_id`]. Scalar/queryable fields
//! (`status`, both timestamps, `tenant_id`, `created_by`) are their own
//! columns; the nested structs (`WorkspaceFacts`, `IsolationFacts`,
//! `EffectiveCapabilities`, `OpaqueRuntimeState`, `ResolvedLlm`,
//! `SessionLease`, `CheckpointLineage`) are stored as JSON blobs — they are
//! already `Serialize`/`Deserialize` and none of their fields need
//! independent SQL querying today. Should that change (e.g. a future
//! per-tenant session listing that filters on workspace kind), the
//! relevant field can be promoted to its own column without touching the
//! others.
//!
//! `rusqlite::Connection` is synchronous; every call below runs the actual
//! query inside `tokio::task::spawn_blocking` so `SessionRepository`'s
//! async trait methods never block the calling task's executor thread.
//! WAL mode is enabled on open, matching this codebase's single-writer
//! control-plane posture (`session/docs/tenancy_design.md` line 4: "单写者控制面").

use crate::application::{
    CheckpointListEntry, CheckpointListPage, SessionListPage, SessionRepository,
};
use crate::domain::{
    CheckpointLineage, EffectiveCapabilities, IsolationFacts, OpaqueRuntimeState, ResolvedLlm,
    SessionDomainError, SessionLease, SessionRecord, SessionStatus, WorkspaceFacts,
};
use async_trait::async_trait;
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Durable, single-process SQLite-backed [`SessionRepository`].
pub struct SqliteSessionRepository {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteSessionRepository {
    /// Opens (creating if absent, including parent directories) the SQLite
    /// file at `path`, creates the `sessions` table if it doesn't exist
    /// yet, and enables WAL mode.
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(path)?;
        Self::init(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// In-memory database. For tests only — by definition there is nothing
    /// to survive a restart.
    pub fn open_in_memory() -> rusqlite::Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn init(conn: &Connection) -> rusqlite::Result<()> {
        // Best-effort: `:memory:` connections silently ignore WAL (falls
        // back to the default journal mode), which is fine for tests.
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        let _ = conn.pragma_update(None, "busy_timeout", 5_000i64);
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS snapshot_operations (id TEXT PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS checkpoint_run_pins (
                start_key TEXT PRIMARY KEY,
                runtime_id TEXT NOT NULL,
                checkpoint_id TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_checkpoint_run_pins_checkpoint
                ON checkpoint_run_pins(checkpoint_id);
            CREATE TABLE IF NOT EXISTS checkpoint_run_attempts (
                id TEXT PRIMARY KEY,
                start_key TEXT NOT NULL,
                runtime_id TEXT NOT NULL,
                checkpoint_id TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_checkpoint_run_attempts_key
                ON checkpoint_run_attempts(start_key);
            CREATE INDEX IF NOT EXISTS idx_checkpoint_run_attempts_checkpoint
                ON checkpoint_run_attempts(checkpoint_id);
            CREATE VIEW IF NOT EXISTS checkpoint_run_references AS
                SELECT start_key,runtime_id,checkpoint_id FROM checkpoint_run_pins
                UNION ALL
                SELECT start_key,runtime_id,checkpoint_id FROM checkpoint_run_attempts;
            CREATE TABLE IF NOT EXISTS sessions (
                runtime_id TEXT PRIMARY KEY,
                conversation_id TEXT NOT NULL,
                sender_id TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                workspace_json TEXT NOT NULL,
                isolation_json TEXT NOT NULL,
                capabilities_json TEXT NOT NULL,
                runtime_json TEXT NOT NULL,
                llm_json TEXT,
                lease_json TEXT,
                lineage_json TEXT,
                last_error TEXT,
                tenant_id TEXT,
                created_by TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_sessions_tenant_id ON sessions(tenant_id);
            CREATE TABLE IF NOT EXISTS checkpoints (
                checkpoint_id TEXT PRIMARY KEY,
                source_runtime_id TEXT NOT NULL,
                provider_snapshot_id TEXT NOT NULL,
                runtime_json TEXT NOT NULL,
                workspace_json TEXT NOT NULL,
                isolation_json TEXT NOT NULL,
                capabilities_json TEXT NOT NULL,
                owner_ref TEXT NOT NULL,
                tenant_id TEXT,
                created_by TEXT,
                created_at_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_checkpoints_tenant_runtime ON checkpoints(tenant_id, source_runtime_id);",
        )
    }
}

fn status_to_str(status: SessionStatus) -> &'static str {
    match status {
        SessionStatus::Opening => "opening",
        SessionStatus::Idle => "idle",
        SessionStatus::Running => "running",
        SessionStatus::Paused => "paused",
        SessionStatus::Failed => "failed",
        SessionStatus::Closed => "closed",
    }
}

fn str_to_status(value: &str) -> Option<SessionStatus> {
    Some(match value {
        "opening" => SessionStatus::Opening,
        "idle" => SessionStatus::Idle,
        "running" => SessionStatus::Running,
        "paused" => SessionStatus::Paused,
        "failed" => SessionStatus::Failed,
        "closed" => SessionStatus::Closed,
        _ => return None,
    })
}

/// Local error union for the blocking closures below — they can fail via
/// either `rusqlite` (storage) or `serde_json` (encode/decode of the JSON
/// columns). Collapsed to a single `String` before crossing the
/// `spawn_blocking` boundary since `SessionDomainError` is where it
/// ultimately needs to land, and that variant only carries a message.
fn json_encode<T: serde::Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string(value).map_err(|error| error.to_string())
}

fn json_decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, String> {
    serde_json::from_str(value).map_err(|error| error.to_string())
}

fn row_to_record(row: &Row) -> rusqlite::Result<Result<SessionRecord, String>> {
    // All raw column reads happen here, where `?` resolves against
    // `rusqlite::Error` (the function's own return type). JSON decoding
    // happens below in a separately-typed closure that returns `String`
    // errors instead — the two error types can't share one `?`-chain, so
    // the read step is deliberately finished before the decode step starts.
    let status_str: String = row.get("status")?;
    let workspace_json: String = row.get("workspace_json")?;
    let isolation_json: String = row.get("isolation_json")?;
    let capabilities_json: String = row.get("capabilities_json")?;
    let runtime_json: String = row.get("runtime_json")?;
    let llm_json: Option<String> = row.get("llm_json")?;
    let lease_json: Option<String> = row.get("lease_json")?;
    let lineage_json: Option<String> = row.get("lineage_json")?;
    let runtime_id: String = row.get("runtime_id")?;
    let conversation_id: String = row.get("conversation_id")?;
    let sender_id: String = row.get("sender_id")?;
    let created_at_ms = row.get::<_, i64>("created_at_ms")? as u64;
    let updated_at_ms = row.get::<_, i64>("updated_at_ms")? as u64;
    let last_error: Option<String> = row.get("last_error")?;
    let tenant_id: Option<String> = row.get("tenant_id")?;
    let created_by: String = row.get("created_by")?;

    let decoded = (|| -> Result<SessionRecord, String> {
        let Some(status) = str_to_status(&status_str) else {
            return Err(format!("unknown session status in storage: {status_str}"));
        };
        let workspace: WorkspaceFacts = json_decode(&workspace_json)?;
        let isolation: IsolationFacts = json_decode(&isolation_json)?;
        let capabilities: EffectiveCapabilities = json_decode(&capabilities_json)?;
        let runtime: OpaqueRuntimeState = json_decode(&runtime_json)?;
        let llm: Option<ResolvedLlm> = llm_json.as_deref().map(json_decode).transpose()?;
        let lease: Option<SessionLease> = lease_json.as_deref().map(json_decode).transpose()?;
        let lineage: Option<CheckpointLineage> =
            lineage_json.as_deref().map(json_decode).transpose()?;

        Ok(SessionRecord {
            runtime_id,
            conversation_id,
            sender_id,
            status,
            created_at_ms,
            updated_at_ms,
            workspace,
            isolation,
            capabilities,
            runtime,
            llm,
            lease,
            lineage,
            last_error,
            tenant_id,
            created_by,
        })
    })();

    Ok(decoded)
}

fn validate_operation_write(body: &serde_json::Value) -> Result<(), SessionDomainError> {
    if let Some(reason) = crate::application::operation_intent_invalid(body) {
        return Err(SessionDomainError::InvalidRequest {
            message: format!("invalid operation intent: {reason}"),
        });
    }
    Ok(())
}

fn corrupt_intent(id: &str) -> SessionDomainError {
    SessionDomainError::Conflict {
        message: format!("operation intent {id} is unreadable and retained"),
    }
}

fn internal_error(message: impl Into<String>) -> SessionDomainError {
    SessionDomainError::Internal {
        message: message.into(),
        source: None,
    }
}

#[async_trait]
impl SessionRepository for SqliteSessionRepository {
    async fn get(&self, runtime_id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        let conn = self.conn.clone();
        let runtime_id = runtime_id.to_string();
        let result = tokio::task::spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|_| "sqlite session repository lock poisoned".to_string())?;
            let found = conn
                .query_row(
                    "SELECT * FROM sessions WHERE runtime_id = ?1",
                    params![runtime_id],
                    row_to_record,
                )
                .optional()
                .map_err(|error| error.to_string())?;
            match found {
                Some(Ok(record)) => Ok(Some(record)),
                Some(Err(decode_error)) => Err(decode_error),
                None => Ok(None),
            }
        })
        .await
        .map_err(|error| internal_error(format!("sqlite get task panicked: {error}")))?;

        result.map_err(|error| internal_error(format!("sqlite get failed: {error}")))
    }

    async fn save(&self, mut record: SessionRecord) -> Result<(), SessionDomainError> {
        let conn = self.conn.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<(), String> {
            let workspace_json = json_encode(&record.workspace)?;
            crate::provider_options::retain_in_metadata(&mut record.isolation.metadata);
            let isolation_json = json_encode(&record.isolation)?;
            let capabilities_json = json_encode(&record.capabilities)?;
            let runtime_json = json_encode(&record.runtime)?;
            let llm_json = record.llm.as_ref().map(json_encode).transpose()?;
            let lease_json = record.lease.as_ref().map(json_encode).transpose()?;
            let lineage_json = record.lineage.as_ref().map(json_encode).transpose()?;

            let conn = conn
                .lock()
                .map_err(|_| "sqlite session repository lock poisoned".to_string())?;
            conn.execute(
                "INSERT INTO sessions (
                    runtime_id, conversation_id, sender_id, status,
                    created_at_ms, updated_at_ms, workspace_json, isolation_json,
                    capabilities_json, runtime_json, llm_json, lease_json,
                    lineage_json, last_error, tenant_id, created_by
                ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)
                ON CONFLICT(runtime_id) DO UPDATE SET
                    conversation_id = excluded.conversation_id,
                    sender_id = excluded.sender_id,
                    status = excluded.status,
                    updated_at_ms = excluded.updated_at_ms,
                    workspace_json = excluded.workspace_json,
                    isolation_json = excluded.isolation_json,
                    capabilities_json = excluded.capabilities_json,
                    runtime_json = excluded.runtime_json,
                    llm_json = excluded.llm_json,
                    lease_json = excluded.lease_json,
                    lineage_json = excluded.lineage_json,
                    last_error = excluded.last_error,
                    tenant_id = excluded.tenant_id,
                    created_by = excluded.created_by",
                params![
                    record.runtime_id,
                    record.conversation_id,
                    record.sender_id,
                    status_to_str(record.status),
                    record.created_at_ms as i64,
                    record.updated_at_ms as i64,
                    workspace_json,
                    isolation_json,
                    capabilities_json,
                    runtime_json,
                    llm_json,
                    lease_json,
                    lineage_json,
                    record.last_error,
                    record.tenant_id,
                    record.created_by,
                ],
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        })
        .await
        .map_err(|error| internal_error(format!("sqlite save task panicked: {error}")))?;

        result.map_err(|error| internal_error(format!("sqlite save failed: {error}")))
    }

    async fn register_operation_intent(
        &self,
        id: &str,
        mut body: serde_json::Value,
    ) -> Result<(serde_json::Value, bool), SessionDomainError> {
        let conn = self.conn.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| internal_error(error.to_string());
            let mut db = conn
                .lock()
                .map_err(|error| internal_error(error.to_string()))?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(failed)?;
            let existing: Option<String> = tx
                .query_row(
                    "SELECT body FROM snapshot_operations WHERE id=?1",
                    [&id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(failed)?;
            if let Some(existing) = existing {
                return serde_json::from_str(&existing)
                    .map(|body| (body, false))
                    .map_err(|_| corrupt_intent(&id));
            }
            let conflict: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM snapshot_operations
                   WHERE id IN ('create:' || ?1, 'load:' || ?1, 'fork:' || ?1)
                      OR CASE WHEN json_valid(body) THEN json_extract(body, '$.target') END=?1)
                 OR EXISTS(SELECT 1 FROM checkpoint_run_references
                   WHERE checkpoint_id=substr(?2,8) AND substr(?2,1,7)='delete:')",
                    params![body["target"].as_str(), id],
                    |row| row.get(0),
                )
                .map_err(failed)?;
            if conflict {
                return Err(SessionDomainError::Conflict {
                    message: "target already has a pending operation or is pinned by a run".into(),
                });
            }
            let generation: String = tx
                .query_row("SELECT lower(hex(randomblob(16)))", [], |row| row.get(0))
                .map_err(failed)?;
            if !body.is_object() {
                return Err(corrupt_intent(&id));
            }
            body["generation"] = serde_json::json!(generation);
            validate_operation_write(&body)?;
            tx.execute(
                "INSERT INTO snapshot_operations VALUES(?1,?2)",
                params![id, body.to_string()],
            )
            .map_err(failed)?;
            tx.commit().map_err(failed)?;
            Ok((body, true))
        })
        .await
        .map_err(|error| internal_error(error.to_string()))?
    }

    async fn operation_intent(
        &self,
        id: &str,
    ) -> Result<Option<serde_json::Value>, SessionDomainError> {
        let conn = self.conn.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|error| internal_error(error.to_string()))?;
            let body: Option<String> = db
                .query_row(
                    "SELECT body FROM snapshot_operations WHERE id=?1",
                    [&id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|error| internal_error(error.to_string()))?;
            body.map(|body| serde_json::from_str(&body).map_err(|_| corrupt_intent(&id)))
                .transpose()
        })
        .await
        .map_err(|error| internal_error(error.to_string()))?
    }

    async fn quarantine_operation_intent(
        &self,
        id: &str,
        scanned: &serde_json::Value,
        reason: &str,
    ) -> Result<(), SessionDomainError> {
        let conn = self.conn.clone();
        let (id, scanned, reason) = (id.to_owned(), scanned.clone(), reason.to_owned());
        tokio::task::spawn_blocking(move || {
            let failed = |e: rusqlite::Error| internal_error(e.to_string());
            let mut db = conn.lock().map_err(|e| internal_error(e.to_string()))?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(failed)?;
            let raw: Option<String> = tx
                .query_row(
                    "SELECT body FROM snapshot_operations WHERE id=?1",
                    [&id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(failed)?;
            if let Some(raw) = raw {
                if let Ok(mut current) = serde_json::from_str::<serde_json::Value>(&raw) {
                    if current == scanned {
                        if let Some(fields) = current.as_object_mut() {
                            fields.insert("quarantined".into(), serde_json::json!(reason));
                            tx.execute(
                                "UPDATE snapshot_operations SET body=?2 WHERE id=?1",
                                params![id, current.to_string()],
                            )
                            .map_err(failed)?;
                        }
                    }
                }
            }
            tx.commit().map_err(failed)
        })
        .await
        .map_err(|e| internal_error(e.to_string()))?
    }

    async fn save_operation_intent(
        &self,
        id: &str,
        body: serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        validate_operation_write(&body)?;
        let conn = self.conn.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|error| internal_error(error.to_string()))?;
            let changed = db
                .execute(
                    "UPDATE snapshot_operations SET body=?2 WHERE id=?1
                   AND CASE WHEN json_valid(body) THEN json_extract(body, '$.generation') END=?3",
                    params![id, body.to_string(), body["generation"].as_str()],
                )
                .map_err(|error| internal_error(error.to_string()))?;
            if changed == 0 {
                return Err(SessionDomainError::Conflict {
                    message: "operation generation changed or checkpoint is pinned by a run".into(),
                });
            }
            Ok(())
        })
        .await
        .map_err(|error| internal_error(error.to_string()))?
    }

    async fn pin_checkpoint(
        &self,
        runtime_id: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<Option<String>, SessionDomainError> {
        let conn = self.conn.clone();
        let (runtime_id, checkpoint_id, start_key) = (
            runtime_id.to_owned(),
            checkpoint_id.to_owned(),
            start_key.to_owned(),
        );
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|error| internal_error(error.to_string()))?;
            db.query_row(
                "INSERT INTO checkpoint_run_attempts(id,start_key,runtime_id,checkpoint_id)
                 SELECT lower(hex(randomblob(16))),?1,?2,?3 FROM checkpoints
                 WHERE checkpoint_id=?3 AND source_runtime_id=?2
                 AND NOT EXISTS(SELECT 1 FROM snapshot_operations WHERE id='delete:'||?3)
                 AND NOT EXISTS(
                     SELECT 1 FROM checkpoint_run_references
                     WHERE start_key=?1 AND (runtime_id<>?2 OR checkpoint_id<>?3)
                 )
                 RETURNING id",
                params![start_key, runtime_id, checkpoint_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| internal_error(error.to_string()))
        })
        .await
        .map_err(|error| internal_error(error.to_string()))?
    }

    async fn rollback_checkpoint_pin(&self, attempt_id: &str) -> Result<(), SessionDomainError> {
        let conn = self.conn.clone();
        let attempt_id = attempt_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|error| internal_error(error.to_string()))?;
            db.execute(
                "DELETE FROM checkpoint_run_attempts WHERE id=?1",
                [attempt_id],
            )
            .map(|_| ())
            .map_err(|error| internal_error(error.to_string()))
        })
        .await
        .map_err(|error| internal_error(error.to_string()))?
    }

    async fn release_checkpoint_pin(
        &self,
        runtime_id: &str,
        checkpoint_id: &str,
        start_key: &str,
    ) -> Result<(), SessionDomainError> {
        let conn = self.conn.clone();
        let (runtime_id, checkpoint_id, start_key) = (
            runtime_id.to_owned(),
            checkpoint_id.to_owned(),
            start_key.to_owned(),
        );
        tokio::task::spawn_blocking(move || {
            let mut db = conn.lock().map_err(|error| internal_error(error.to_string()))?;
            let tx = db.transaction().map_err(|error| internal_error(error.to_string()))?;
            tx.execute(
                "DELETE FROM checkpoint_run_attempts WHERE start_key=?1 AND runtime_id=?2 AND checkpoint_id=?3",
                params![start_key, runtime_id, checkpoint_id],
            ).map_err(|error| internal_error(error.to_string()))?;
            tx.execute(
                "DELETE FROM checkpoint_run_pins WHERE start_key=?1 AND runtime_id=?2 AND checkpoint_id=?3",
                params![start_key, runtime_id, checkpoint_id],
            ).map_err(|error| internal_error(error.to_string()))?;
            tx.commit().map_err(|error| internal_error(error.to_string()))
        }).await.map_err(|error| internal_error(error.to_string()))?
    }

    async fn operation_intents(
        &self,
    ) -> Result<Vec<(String, serde_json::Value)>, SessionDomainError> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let db = conn.lock().unwrap();
            let mut q = db
                .prepare("SELECT id,body FROM snapshot_operations ORDER BY id")
                .map_err(|e| internal_error(e.to_string()))?;
            let mut rows = q.query([]).map_err(|e| internal_error(e.to_string()))?;
            let mut intents = Vec::new();
            while let Some(row) = rows.next().map_err(|e| internal_error(e.to_string()))? {
                let id = match row.get::<_, String>(0) {
                    Ok(id) => id,
                    Err(_) => {
                        tracing::warn!("skipped operation intent with unreadable ID");
                        continue;
                    }
                };
                match row
                    .get::<_, String>(1)
                    .ok()
                    .and_then(|raw| serde_json::from_str(&raw).ok())
                {
                    Some(body) => intents.push((id, body)),
                    None => {
                        tracing::warn!(intent = %id, "skipped unreadable operation intent");
                        intents.push((id, serde_json::Value::Null));
                    }
                }
            }
            Ok(intents)
        })
        .await
        .map_err(|e| internal_error(e.to_string()))?
    }
    async fn delete_operation_intent(&self, id: &str) -> Result<(), SessionDomainError> {
        self.finish_operation_intent(id, &serde_json::Value::Null)
            .await
    }

    async fn finish_operation_intent(
        &self,
        id: &str,
        body: &serde_json::Value,
    ) -> Result<(), SessionDomainError> {
        let conn = self.conn.clone();
        let id = id.to_owned();
        let generation = body["generation"].as_str().map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            let changed = conn
                .lock()
                .map_err(|error| internal_error(error.to_string()))?
                .execute(
                    "DELETE FROM snapshot_operations WHERE id=?1
                       AND CASE WHEN json_valid(body)
                         THEN json_extract(body, '$.generation') IS ?2 ELSE 0 END",
                    params![id, generation],
                )
                .map_err(|error| internal_error(error.to_string()))?;
            if changed == 0 && generation.is_some() {
                return Err(SessionDomainError::Conflict {
                    message: "operation generation changed".into(),
                });
            }
            Ok(())
        })
        .await
        .map_err(|e| internal_error(e.to_string()))?
    }

    async fn save_checkpoint(
        &self,
        mut record: crate::CheckpointRecord,
    ) -> Result<(), SessionDomainError> {
        let conn = self.conn.clone();
        let result = tokio::task::spawn_blocking(move || -> Result<(), String> {
            crate::provider_options::retain_in_metadata(&mut record.isolation.metadata);
            let runtime_json = json_encode(&record.runtime_state)?; let workspace_json = json_encode(&record.workspace)?; let isolation_json = json_encode(&record.isolation)?; let capabilities_json = json_encode(&record.capabilities)?;
            let conn = conn.lock().map_err(|_| "sqlite session repository lock poisoned".to_string())?;
            conn.execute("INSERT INTO checkpoints (checkpoint_id,source_runtime_id,provider_snapshot_id,runtime_json,workspace_json,isolation_json,capabilities_json,owner_ref,tenant_id,created_by,created_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)", params![record.checkpoint_id,record.source_runtime_id,record.provider_snapshot_id,runtime_json,workspace_json,isolation_json,capabilities_json,record.owner_ref,record.tenant_id,record.created_by,record.created_at_ms as i64]).map_err(|e| e.to_string())?; Ok(())
        }).await.map_err(|e| internal_error(format!("sqlite checkpoint save task panicked: {e}")))?;
        result.map_err(|e| internal_error(format!("sqlite checkpoint save failed: {e}")))
    }

    async fn get_checkpoint(
        &self,
        checkpoint_id: &str,
    ) -> Result<Option<crate::CheckpointRecord>, SessionDomainError> {
        let conn = self.conn.clone();
        let checkpoint_id = checkpoint_id.to_string();
        let result = tokio::task::spawn_blocking(move || -> Result<Option<crate::CheckpointRecord>, String> {
            let conn = conn.lock().map_err(|_| "sqlite session repository lock poisoned".to_string())?;
            let mut stmt = conn.prepare("SELECT checkpoint_id,source_runtime_id,provider_snapshot_id,runtime_json,workspace_json,isolation_json,capabilities_json,owner_ref,tenant_id,created_by,created_at_ms FROM checkpoints WHERE checkpoint_id=?1 AND NOT EXISTS(SELECT 1 FROM snapshot_operations WHERE id='delete:'||checkpoint_id)").map_err(|e| e.to_string())?;
            let mut rows = stmt.query(params![checkpoint_id]).map_err(|e| e.to_string())?;
            let Some(row) = rows.next().map_err(|e| e.to_string())? else { return Ok(None); };
            let decode = |idx: usize| -> Result<String, String> { row.get(idx).map_err(|e| e.to_string()) };
            Ok(Some(crate::CheckpointRecord { checkpoint_id: decode(0)?, source_runtime_id: decode(1)?, provider_snapshot_id: decode(2)?, runtime_state: json_decode(&decode(3)?)?, workspace: json_decode(&decode(4)?)?, isolation: json_decode(&decode(5)?)?, capabilities: json_decode(&decode(6)?)?, owner_ref: decode(7)?, tenant_id: row.get(8).map_err(|e| e.to_string())?, created_by: row.get(9).map_err(|e| e.to_string())?, created_at_ms: row.get::<_, i64>(10).map_err(|e| e.to_string())? as u64 }))
        }).await.map_err(|e| internal_error(format!("sqlite checkpoint get task panicked: {e}")))?;
        result.map_err(|e| internal_error(format!("sqlite checkpoint get failed: {e}")))
    }

    async fn delete_checkpoint(&self, checkpoint_id: &str) -> Result<bool, SessionDomainError> {
        let conn = self.conn.clone();
        let checkpoint_id = checkpoint_id.to_string();
        let result = tokio::task::spawn_blocking(move || -> Result<bool, String> {
            let conn = conn
                .lock()
                .map_err(|_| "sqlite session repository lock poisoned".to_string())?;
            conn.execute(
                "DELETE FROM checkpoints WHERE checkpoint_id=?1
                 AND NOT EXISTS(SELECT 1 FROM checkpoint_run_references WHERE checkpoint_id=?1)",
                params![checkpoint_id],
            )
            .map(|changed| changed > 0)
            .map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| {
            internal_error(format!("sqlite checkpoint delete task panicked: {error}"))
        })?;
        result.map_err(|error| internal_error(format!("sqlite checkpoint delete failed: {error}")))
    }

    async fn list_checkpoints(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<CheckpointListPage, SessionDomainError> {
        let conn = self.conn.clone();
        let tenant_id = tenant_id.map(str::to_string);
        let limit = limit as i64;
        let offset = offset as i64;
        let result = tokio::task::spawn_blocking(move || -> Result<CheckpointListPage, String> {
            let conn = conn
                .lock()
                .map_err(|_| "sqlite session repository lock poisoned".to_string())?;
            let total: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM checkpoints WHERE (tenant_id = ?1 OR ?1 IS NULL) AND NOT EXISTS(SELECT 1 FROM snapshot_operations WHERE id='delete:'||checkpoint_id)",
                    params![tenant_id],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())?;
            let mut stmt = conn
                .prepare(
                    "SELECT checkpoint_id, source_runtime_id, tenant_id, created_by, created_at_ms
                     FROM checkpoints
                     WHERE (tenant_id = ?1 OR ?1 IS NULL) AND NOT EXISTS(SELECT 1 FROM snapshot_operations WHERE id='delete:'||checkpoint_id)
                     ORDER BY created_at_ms DESC, checkpoint_id DESC
                     LIMIT ?2 OFFSET ?3",
                )
                .map_err(|error| error.to_string())?;
            let rows = stmt
                .query_map(params![tenant_id, limit, offset], |row| {
                    Ok(CheckpointListEntry {
                        checkpoint_id: row.get(0)?,
                        source_runtime_id: row.get(1)?,
                        tenant_id: row.get(2)?,
                        created_by: row.get(3)?,
                        created_at_ms: row.get::<_, i64>(4)? as u64,
                    })
                })
                .map_err(|error| error.to_string())?;
            let mut checkpoints = Vec::new();
            for row in rows {
                match row {
                    Ok(checkpoint) => checkpoints.push(checkpoint),
                    Err(error) => tracing::warn!(%error, "skipped unreadable checkpoint list entry"),
                }
            }
            Ok(CheckpointListPage {
                checkpoints,
                total: total.max(0) as u64,
            })
        })
        .await
        .map_err(|error| {
            internal_error(format!("sqlite checkpoint list task panicked: {error}"))
        })?;
        result.map_err(|error| internal_error(format!("sqlite checkpoint list failed: {error}")))
    }

    /// Two indexed queries (COUNT then SELECT...LIMIT) inside one
    /// `spawn_blocking` closure sharing the same locked connection — a read
    /// endpoint, so the extra round trip over a single combined query is a
    /// non-issue, and it keeps the "true total" and "capped page" logic each
    /// expressed as an ordinary SQL query rather than fetched-then-truncated
    /// in Rust (which would require pulling every matching row over just to
    /// count them).
    async fn list_active(
        &self,
        tenant_id: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        let conn = self.conn.clone();
        let tenant_id = tenant_id.map(str::to_string);
        let result = tokio::task::spawn_blocking(move || -> Result<SessionListPage, String> {
            const ACTIVE_STATUSES: &str = "status IN ('opening','idle','running','paused')";
            let conn = conn
                .lock()
                .map_err(|_| "sqlite session repository lock poisoned".to_string())?;

            let total_active: i64 = conn
                .query_row(
                    &format!(
                        "SELECT COUNT(*) FROM sessions \
                         WHERE {ACTIVE_STATUSES} AND (tenant_id = ?1 OR ?1 IS NULL)"
                    ),
                    params![tenant_id],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())?;

            let mut stmt = conn
                .prepare(&format!(
                    "SELECT * FROM sessions \
                     WHERE {ACTIVE_STATUSES} AND (tenant_id = ?1 OR ?1 IS NULL) \
                     ORDER BY updated_at_ms DESC"
                ))
                .map_err(|error| error.to_string())?;
            let mut rows = stmt.query([tenant_id]).map_err(|error| error.to_string())?;
            let mut sessions = Vec::new();
            while sessions.len() < limit {
                let Some(row) = rows.next().map_err(|error| error.to_string())? else { break; };
                match row_to_record(row) {
                    Ok(Ok(session)) => sessions.push(session),
                    _ => tracing::warn!(runtime_id = ?row.get::<_, String>("runtime_id"), "skipped unreadable session"),
                }
            }

            Ok(SessionListPage {
                sessions,
                total_active: total_active.max(0) as u32,
            })
        })
        .await
        .map_err(|error| internal_error(format!("sqlite list_active task panicked: {error}")))?;

        result.map_err(|error| internal_error(format!("sqlite list_active failed: {error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{SandboxCapability, WorkspaceAccess};
    use std::collections::BTreeSet;

    fn sample_record(runtime_id: &str) -> SessionRecord {
        SessionRecord {
            runtime_id: runtime_id.to_string(),
            conversation_id: "conversation-1".to_string(),
            sender_id: "sender-1".to_string(),
            status: SessionStatus::Idle,
            created_at_ms: 1,
            updated_at_ms: 2,
            workspace: WorkspaceFacts {
                workspace_id: "workspace-1".to_string(),
                root: "/tmp/workspace-1".to_string(),
                access: WorkspaceAccess::ReadWrite,
                revision: Some("main".to_string()),
                metadata: serde_json::json!({"k": "v"}),
            },
            isolation: IsolationFacts {
                boundary: crate::domain::IsolationBoundary::Container,
                workspace_access: WorkspaceAccess::ReadWrite,
                network: crate::domain::NetworkIsolation::Restricted,
                metadata: serde_json::Value::Null,
            },
            capabilities: EffectiveCapabilities {
                sandbox: BTreeSet::from([SandboxCapability::Exec]),
                runtime: BTreeSet::new(),
            },
            runtime: OpaqueRuntimeState {
                runtime_kind: "local-mock".to_string(),
                schema_version: 1,
                state: serde_json::json!({"pid": 123}),
            },
            llm: Some(ResolvedLlm {
                provider: "anthropic".to_string(),
                model: "claude".to_string(),
                api_base: None,
                api: None,
                capabilities: None,
                credential_source: "env".to_string(),
            }),
            lease: Some(SessionLease {
                client_id: "client-1".to_string(),
                client_pid: Some(42),
                client_hostname: Some("host-1".to_string()),
                expires_at_ms: 999,
            }),
            lineage: Some(CheckpointLineage {
                parent_runtime_id: Some("runtime-0".to_string()),
                source_checkpoint_id: None,
            }),
            last_error: None,
            tenant_id: Some("tenant-1".to_string()),
            created_by: "principal-1".to_string(),
        }
    }

    #[tokio::test]
    async fn operation_progress_and_completion_require_the_registered_generation() {
        let repo = SqliteSessionRepository::open_in_memory().unwrap();
        let proposal = serde_json::json!({"kind":"create","target":"runtime","provider":"local","runtime_kind":"test"});
        let (first, inserted) = repo
            .register_operation_intent("create:runtime", proposal.clone())
            .await
            .unwrap();
        assert!(inserted);
        let (retry, inserted) = repo
            .register_operation_intent("create:runtime", proposal.clone())
            .await
            .unwrap();
        assert!(!inserted);
        assert_eq!(retry, first);
        assert!(repo
            .register_operation_intent("load:runtime", proposal.clone())
            .await
            .is_err());
        repo.finish_operation_intent("create:runtime", &first)
            .await
            .unwrap();
        let (second, inserted) = repo
            .register_operation_intent("create:runtime", proposal)
            .await
            .unwrap();
        assert!(inserted);
        assert_ne!(first["generation"], second["generation"]);
        assert!(repo
            .save_operation_intent("create:runtime", first.clone())
            .await
            .is_err());
        assert!(repo
            .finish_operation_intent("create:runtime", &first)
            .await
            .is_err());
        assert_eq!(
            repo.operation_intent("create:runtime").await.unwrap(),
            Some(second)
        );
    }

    #[tokio::test]
    async fn save_then_get_round_trips_the_full_record() {
        let repo = SqliteSessionRepository::open_in_memory().expect("open in-memory db");
        let record = sample_record("runtime-1");
        repo.save(record.clone()).await.expect("save must succeed");

        let loaded = repo
            .get("runtime-1")
            .await
            .expect("get must succeed")
            .expect("record must exist");
        assert_eq!(loaded, record);
    }

    #[tokio::test]
    async fn get_on_unknown_runtime_id_returns_none() {
        let repo = SqliteSessionRepository::open_in_memory().expect("open in-memory db");
        let loaded = repo.get("does-not-exist").await.expect("get must succeed");
        assert_eq!(loaded, None);
    }

    #[tokio::test]
    async fn snapshot_intents_survive_reopen_and_hide_deleting_checkpoints() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.sqlite");
        let repo = SqliteSessionRepository::open(&path).unwrap();
        let session = sample_record("source");
        let cp = crate::CheckpointRecord {
            checkpoint_id: "cp".into(),
            source_runtime_id: "source".into(),
            provider_snapshot_id: "snap".into(),
            runtime_state: session.runtime,
            workspace: session.workspace,
            isolation: session.isolation,
            capabilities: session.capabilities,
            owner_ref: "admin".into(),
            tenant_id: None,
            created_by: None,
            created_at_ms: 1,
        };
        repo.save_checkpoint(cp).await.unwrap();
        let first = repo
            .pin_checkpoint("source", "cp", "start")
            .await
            .unwrap()
            .unwrap();
        drop(repo);
        let repo = SqliteSessionRepository::open(&path).unwrap();
        let retry = repo
            .pin_checkpoint("source", "cp", "start")
            .await
            .unwrap()
            .unwrap();
        assert!(repo
            .pin_checkpoint("other", "cp", "start")
            .await
            .unwrap()
            .is_none());
        let deletion = serde_json::json!({"kind":"delete","checkpoint":"cp","provider":"local","runtime_kind":"test"});
        repo.rollback_checkpoint_pin(&retry).await.unwrap();
        assert!(matches!(
            repo.register_operation_intent("delete:cp", deletion.clone())
                .await,
            Err(SessionDomainError::Conflict { .. }),
        ));
        assert!(!repo.delete_checkpoint("cp").await.unwrap());
        repo.release_checkpoint_pin("other", "cp", "start")
            .await
            .unwrap();
        assert!(repo
            .register_operation_intent("delete:cp", deletion.clone())
            .await
            .is_err());
        repo.rollback_checkpoint_pin(&first).await.unwrap();
        repo.register_operation_intent(
            "delete:cp",
            serde_json::json!({"kind":"delete","checkpoint":"cp","provider":"local","runtime_kind":"test"}),
        )
        .await
        .unwrap();
        drop(repo);
        let repo = SqliteSessionRepository::open(&path).unwrap();
        assert_eq!(repo.operation_intents().await.unwrap().len(), 1);
        assert!(repo
            .pin_checkpoint("source", "cp", "retry")
            .await
            .unwrap()
            .is_none());
        assert!(repo.get_checkpoint("cp").await.unwrap().is_none());
        assert_eq!(repo.list_checkpoints(None, 200, 0).await.unwrap().total, 0);
        assert!(repo.delete_checkpoint("cp").await.unwrap());
        let receipt = repo.operation_intent("delete:cp").await.unwrap().unwrap();
        repo.finish_operation_intent("delete:cp", &receipt)
            .await
            .unwrap();
        assert!(repo.operation_intents().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn checkpoint_round_trips() {
        let repo = SqliteSessionRepository::open_in_memory().unwrap();
        let session = sample_record("runtime-source");
        let checkpoint = crate::CheckpointRecord {
            checkpoint_id: "checkpoint-1".into(),
            source_runtime_id: session.runtime_id.clone(),
            provider_snapshot_id: "snapshot-1".into(),
            runtime_state: session.runtime.clone(),
            workspace: session.workspace.clone(),
            isolation: session.isolation.clone(),
            capabilities: session.capabilities.clone(),
            owner_ref: "tenant/tenant-1".into(),
            tenant_id: session.tenant_id.clone(),
            created_by: Some(session.created_by.clone()),
            created_at_ms: 42,
        };
        repo.save_checkpoint(checkpoint.clone()).await.unwrap();
        assert_eq!(
            repo.get_checkpoint("checkpoint-1").await.unwrap(),
            Some(checkpoint)
        );
        assert!(repo.delete_checkpoint("checkpoint-1").await.unwrap());
        assert_eq!(repo.get_checkpoint("checkpoint-1").await.unwrap(), None);
        assert!(!repo.delete_checkpoint("checkpoint-1").await.unwrap());
    }

    #[tokio::test]
    async fn checkpoint_list_is_tenant_scoped_and_paginated() {
        let repo = SqliteSessionRepository::open_in_memory().unwrap();
        let mut first = sample_record("runtime-a");
        first.tenant_id = Some("tenant-a".into());
        let mut second = sample_record("runtime-b");
        second.tenant_id = Some("tenant-b".into());
        for (record, id, created_at) in
            [(&first, "checkpoint-a", 20), (&second, "checkpoint-b", 10)]
        {
            repo.save_checkpoint(crate::CheckpointRecord {
                checkpoint_id: id.into(),
                source_runtime_id: record.runtime_id.clone(),
                provider_snapshot_id: format!("snapshot-{id}"),
                runtime_state: record.runtime.clone(),
                workspace: record.workspace.clone(),
                isolation: record.isolation.clone(),
                capabilities: record.capabilities.clone(),
                owner_ref: format!("tenant/{}", record.tenant_id.as_deref().unwrap()),
                tenant_id: record.tenant_id.clone(),
                created_by: Some("test".into()),
                created_at_ms: created_at,
            })
            .await
            .unwrap();
        }
        let tenant_page = repo.list_checkpoints(Some("tenant-a"), 1, 0).await.unwrap();
        assert_eq!(tenant_page.total, 1);
        assert_eq!(tenant_page.checkpoints[0].checkpoint_id, "checkpoint-a");

        let admin_page = repo.list_checkpoints(None, 1, 0).await.unwrap();
        assert_eq!(admin_page.total, 2);
        assert_eq!(admin_page.checkpoints[0].checkpoint_id, "checkpoint-a");
        let next_page = repo.list_checkpoints(None, 1, 1).await.unwrap();
        assert_eq!(next_page.checkpoints[0].checkpoint_id, "checkpoint-b");
    }

    #[tokio::test]
    async fn save_twice_upserts_rather_than_conflicting() {
        let repo = SqliteSessionRepository::open_in_memory().expect("open in-memory db");
        let mut record = sample_record("runtime-1");
        repo.save(record.clone())
            .await
            .expect("first save must succeed");

        record.status = SessionStatus::Closed;
        record.updated_at_ms = 3;
        repo.save(record.clone())
            .await
            .expect("second save must succeed");

        let loaded = repo
            .get("runtime-1")
            .await
            .expect("get must succeed")
            .expect("record must exist");
        assert_eq!(loaded.status, SessionStatus::Closed);
        assert_eq!(loaded.updated_at_ms, 3);
    }

    #[tokio::test]
    async fn survives_reopening_the_same_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("nested").join("xgovernor.db");

        {
            let repo = SqliteSessionRepository::open(&path).expect("open must succeed");
            repo.save(sample_record("runtime-1"))
                .await
                .expect("save must succeed");
        }

        let repo = SqliteSessionRepository::open(&path).expect("reopen must succeed");
        let loaded = repo
            .get("runtime-1")
            .await
            .expect("get must succeed")
            .expect("record must have survived reopening the file");
        assert_eq!(loaded.runtime_id, "runtime-1");
    }
}
