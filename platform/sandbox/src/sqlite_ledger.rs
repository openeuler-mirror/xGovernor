//! SQLite-backed [`ProviderInstanceLedger`].
//!
//! Mirrors `session/core/src/sqlite_repository.rs`'s shape deliberately
//! (open/open_in_memory/init, `Arc<Mutex<Connection>>`, `spawn_blocking`
//! wrapping every call, WAL mode) — the two crates are architectural
//! siblings (neither depends on the other) and can each open an
//! independent `rusqlite::Connection` onto the *same* physical file under
//! `~/.xgovernor` in WAL mode without any new shared crate to hold one
//! connection object; see the assembly-layer wiring in
//! `session/server/src/main.rs` for where both paths converge.
//!

use crate::ledger::{
    ActiveLedgerEntry, CapacityReservation, ProviderInstanceLedger, ProvisionAttempt,
    ProvisionDispatch, INSTANCE_GENERATION,
};
use crate::policy::{for_backend, Provisioning};
use async_trait::async_trait;
use platform_contracts_sandbox::{
    BackendId, ProviderCapabilities, ProviderControlError, ProviderEndpoint, ProviderInstance,
    ProviderInstanceId, ProviderKind, ProviderLifecycleState, ProviderResourceAllocation,
    ProviderSnapshot,
};
use platform_storage::{configure_connection, ConnectionMode};
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct SqliteProviderInstanceLedger {
    conn: Arc<Mutex<Connection>>,
    quota: Arc<Mutex<Connection>>,
    scope: String,
}

/// A deployment reservation with no dependence on the run's instance journal.
pub struct RunCapacityReservation {
    pub runtime_id: String,
    pub owner_ref: String,
    pub created_at_ms: i64,
}

impl SqliteProviderInstanceLedger {
    /// Open a current provider ledger or initialize it in a new or shared SQLite file.
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(path)?;
        let timeout = std::time::Duration::from_secs(5);
        conn.busy_timeout(timeout)?;
        // WAL mode can change the file, so check existing reservations first.
        Self::validate_capacity_schema(&conn)?;
        configure_connection(&conn, ConnectionMode::Write, timeout)?;
        Self::init(&conn)?;
        Ok(Self::with_connection(conn))
    }

    /// In-memory database. For tests only.
    pub fn open_in_memory() -> rusqlite::Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Self::init(&conn)?;
        Ok(Self::with_connection(conn))
    }

    fn with_connection(conn: Connection) -> Self {
        let conn = Arc::new(Mutex::new(conn));
        Self {
            quota: conn.clone(),
            conn,
            scope: String::new(),
        }
    }

    /// Keep run instance reconciliation local while sharing deployment admission.
    pub fn open_with_deployment_quota(
        path: &Path,
        deployment_db: &Path,
        run_id: &str,
    ) -> rusqlite::Result<Self> {
        if run_id.is_empty() {
            return Err(rusqlite::Error::InvalidParameterName(
                "empty run identity".into(),
            ));
        }
        let mut ledger = Self::open(path)?;
        ledger.quota = Self::open(deployment_db)?.quota;
        ledger.scope = format!("run:{run_id}");
        Ok(ledger)
    }

    /// Read only reservations in this run's scope. The session ledger has
    /// no run scope and cannot use this recovery query.
    pub async fn run_capacity_reservations(
        &self,
        provider: ProviderKind,
    ) -> Result<Vec<RunCapacityReservation>, ProviderControlError> {
        let (records, damaged) = self.scan_run_capacity_reservations(provider).await?;
        if damaged.is_empty() {
            Ok(records)
        } else {
            Err(transport_error(
                "run capacity ledger contains unreadable reservations",
            ))
        }
    }

    pub async fn scan_run_capacity_reservations(
        &self,
        provider: ProviderKind,
    ) -> Result<(Vec<RunCapacityReservation>, Vec<String>), ProviderControlError> {
        if self.scope.is_empty() {
            return Err(ProviderControlError::InvalidRequest {
                message: "capacity recovery requires a run ledger".into(),
            });
        }
        let conn = self.quota.clone();
        let scope = self.scope.clone();
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let conn = conn
                .lock()
                .map_err(|_| transport_error("quota ledger lock poisoned"))?;
            let mut statement = conn
                .prepare(
                    "SELECT runtime_id, owner_ref, created_at_ms, provider, generation FROM provider_capacity
                 WHERE scope=?1 AND provider=?2 ORDER BY runtime_id",
                )
                .map_err(failed)?;
            let mut rows = statement.query(params![scope, provider.0]).map_err(failed)?;
            let mut records = Vec::new();
            let mut damaged = Vec::new();
            while let Some(row) = rows.next().map_err(failed)? {
                match read_capacity(row) {
                    Ok((record, _)) => records.push(record),
                    _ => {
                        let id: String = row.get(0).unwrap_or_default();
                        tracing::warn!(runtime_id = %id, "skipped unreadable run capacity reservation");
                        damaged.push(id);
                    }
                }
            }
            Ok((records, damaged))
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn read_recorded_instance(
        &self,
        provider: Option<&ProviderKind>,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        let conn = self.conn.clone();
        let provider = provider.map(|kind| kind.0.clone());
        let runtime_id = runtime_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().map_err(|_| transport_error("ledger lock poisoned"))?;
            let mut statement = conn.prepare("SELECT runtime_id, owner_ref, backend_id, provider, instance_id,
                CASE WHEN desired_state=?3 THEN desired_state ELSE state END,
                endpoint_json, snapshot_json, capabilities_json, resources_json, metadata_json, created_at_ms, updated_at_ms
                FROM provider_instances WHERE runtime_id = ?1 AND (?2 IS NULL OR provider = ?2)").map_err(|e| transport_error(e.to_string()))?;
            let deleting = state_to_column(ProviderLifecycleState::Deleting);
            let mut rows = statement.query(params![runtime_id, provider, deleting]).map_err(|e| transport_error(e.to_string()))?;
            rows.next().map_err(|e| transport_error(e.to_string()))?
                .map(|row| row_to_active_entry(row).map_err(|e| transport_error(e.to_string()))?
                    .map(|entry| entry.instance).map_err(transport_error)).transpose()
        }).await.map_err(|e| transport_error(e.to_string()))?
    }

    fn validate_capacity_schema(conn: &Connection) -> rusqlite::Result<()> {
        let (instances, capacity, has_generation): (bool, bool, bool) = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='provider_instances'),
                    EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='provider_capacity'),
                    EXISTS(SELECT 1 FROM pragma_table_info('provider_capacity') WHERE name='generation')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        if !instances && !capacity {
            // The session repository can already exist before its first provider ledger.
            return Ok(());
        }
        let unsupported = || {
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_SCHEMA),
                Some("Unsupported provider ledger (provider_capacity.generation); use the original release or start with a new state directory.".into()),
            )
        };
        if !has_generation {
            return Err(unsupported());
        }
        let missing: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM provider_capacity WHERE generation IS NULL)",
            [],
            |row| row.get(0),
        )?;
        if missing {
            return Err(unsupported());
        }
        Ok(())
    }

    fn init(conn: &Connection) -> rusqlite::Result<()> {
        let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        Self::validate_capacity_schema(&tx)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS provider_instances (
                runtime_id TEXT PRIMARY KEY,
                owner_ref TEXT NOT NULL,
                backend_id TEXT NOT NULL,
                provider TEXT NOT NULL,
                instance_id TEXT NOT NULL,
                state TEXT NOT NULL,
                desired_state TEXT NOT NULL,
                endpoint_json TEXT,
                snapshot_json TEXT,
                capabilities_json TEXT NOT NULL,
                resources_json TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS provider_instance_history AS
                SELECT * FROM provider_instances WHERE 0;
            CREATE INDEX IF NOT EXISTS idx_provider_instances_owner_ref
                ON provider_instances(owner_ref);
            CREATE TABLE IF NOT EXISTS provider_capacity (
                provider TEXT NOT NULL,
                scope TEXT NOT NULL,
                runtime_id TEXT NOT NULL,
                owner_ref TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                generation TEXT NOT NULL,
                PRIMARY KEY (scope, runtime_id)
            );
            CREATE INDEX IF NOT EXISTS idx_provider_capacity_kind ON provider_capacity(provider);
            CREATE TABLE IF NOT EXISTS provider_capacity_limits (
                provider TEXT PRIMARY KEY,
                maximum INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS provider_dispatches (
                scope TEXT NOT NULL, provider TEXT NOT NULL, runtime_id TEXT NOT NULL,
                generation TEXT NOT NULL, operation TEXT NOT NULL,
                request TEXT NOT NULL,
                PRIMARY KEY(scope,provider,runtime_id,generation,operation)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS unique_provider_dispatch_request
                ON provider_dispatches(provider,request);
            CREATE TABLE IF NOT EXISTS provider_provision_results (
                scope TEXT NOT NULL, provider TEXT NOT NULL, request TEXT NOT NULL,
                instance TEXT NOT NULL, PRIMARY KEY(scope,provider,request)
            );",
        )?;
        tx.commit()
    }
}

fn validate_capacity(
    id: &str,
    provider: &str,
    owner: &str,
    created: i64,
    generation: &str,
) -> rusqlite::Result<()> {
    use crate::valid_resource_identifier as valid;
    if !valid(id) || !valid(provider) || !valid(owner) || created < 0 || !valid(generation) {
        return Err(rusqlite::Error::InvalidParameterName(
            "invalid provider capacity reservation".into(),
        ));
    }
    Ok(())
}

fn read_capacity(row: &Row<'_>) -> rusqlite::Result<(RunCapacityReservation, CapacityReservation)> {
    let record = RunCapacityReservation {
        runtime_id: row.get(0)?,
        owner_ref: row.get(1)?,
        created_at_ms: row.get(2)?,
    };
    let provider: String = row.get(3)?;
    let generation: String = row.get(4)?;
    validate_capacity(
        &record.runtime_id,
        &provider,
        &record.owner_ref,
        record.created_at_ms,
        &generation,
    )?;
    Ok((
        record,
        CapacityReservation {
            provider: ProviderKind(provider),
            owner_ref: row.get(1)?,
            generation: Some(generation),
        },
    ))
}

fn capacity_at(
    db: &Connection,
    scope: &str,
    id: &str,
) -> rusqlite::Result<Option<CapacityReservation>> {
    db.query_row(
        "SELECT runtime_id,owner_ref,created_at_ms,provider,generation FROM provider_capacity
         WHERE scope=?1 AND runtime_id=?2",
        params![scope, id],
        read_capacity,
    )
    .optional()
    .map(|value| value.map(|(_, capacity)| capacity))
}

fn protect_unsettled(conn: &Connection, runtime_id: &str) -> Result<(), ProviderControlError> {
    let occupied: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM provider_instances WHERE runtime_id=?1
          AND (desired_state<>?2 OR state<>?2 OR NOT json_valid(metadata_json)))",
            params![runtime_id, state_to_column(ProviderLifecycleState::Deleted)],
            |row| row.get(0),
        )
        .map_err(|error| transport_error(error.to_string()))?;
    if occupied {
        return Err(ProviderControlError::Conflict {
            message: format!("runtime '{runtime_id}' already has an unsettled provider instance"),
        });
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

/// `ProviderLifecycleState` already derives `Serialize`/`Deserialize` with
/// `snake_case` fieldless variants, so `serde_json` round-trips it to a
/// quoted string (`"active"`) without a hand-written string mapping.
fn state_to_column(state: ProviderLifecycleState) -> String {
    serde_json::to_string(&state).unwrap_or_else(|_| "\"unknown\"".to_string())
}

fn transport_error(message: impl Into<String>) -> ProviderControlError {
    ProviderControlError::Transport {
        message: message.into(),
    }
}

/// Inverse of the JSON columns `record_created` writes. Column order must
/// match the `SELECT` in [`SqliteProviderInstanceLedger::list_active`].
fn validate_instance_identity(
    runtime: &str,
    owner: &str,
    instance: &ProviderInstance,
) -> Result<(), String> {
    use crate::valid_resource_identifier as valid;
    let generation = &instance.metadata[INSTANCE_GENERATION];
    if [
        runtime,
        owner,
        &instance.provider.0,
        &instance.backend_id.0,
        &instance.instance_id.0,
    ]
    .into_iter()
    .all(valid)
        && (generation.is_null() || generation.as_str().is_some_and(valid))
    {
        Ok(())
    } else {
        Err("invalid provider instance identity".into())
    }
}

fn row_to_active_entry(row: &Row<'_>) -> rusqlite::Result<Result<ActiveLedgerEntry, String>> {
    let runtime_id: String = row.get(0)?;
    let owner_ref: String = row.get(1)?;
    let backend_id: String = row.get(2)?;
    let provider: String = row.get(3)?;
    let instance_id: String = row.get(4)?;
    let state_str: String = row.get(5)?;
    let endpoint_json: Option<String> = row.get(6)?;
    let snapshot_json: Option<String> = row.get(7)?;
    let capabilities_json: String = row.get(8)?;
    let resources_json: String = row.get(9)?;
    let metadata_json: String = row.get(10)?;
    let created_at_ms: i64 = row.get(11)?;
    let updated_at_ms: i64 = row.get(12)?;

    let parsed = (|| -> Result<ActiveLedgerEntry, serde_json::Error> {
        let state: ProviderLifecycleState = serde_json::from_str(&state_str)?;
        let endpoint: Option<ProviderEndpoint> = endpoint_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?;
        let snapshot: Option<ProviderSnapshot> = snapshot_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?;
        let capabilities: ProviderCapabilities = serde_json::from_str(&capabilities_json)?;
        let resources: ProviderResourceAllocation = serde_json::from_str(&resources_json)?;
        let metadata: serde_json::Value = serde_json::from_str(&metadata_json)?;

        Ok(ActiveLedgerEntry {
            runtime_id,
            owner_ref,
            instance: ProviderInstance {
                backend_id: BackendId(backend_id),
                provider: ProviderKind(provider),
                instance_id: ProviderInstanceId(instance_id),
                state,
                endpoint,
                snapshot,
                capabilities,
                resources,
                metadata,
                created_at_ms: created_at_ms as u64,
                updated_at_ms: updated_at_ms as u64,
            },
        })
    })();

    Ok(parsed.map_err(|error| error.to_string()).and_then(|entry| {
        validate_instance_identity(&entry.runtime_id, &entry.owner_ref, &entry.instance)?;
        Ok(entry)
    }))
}

#[async_trait]
impl ProviderInstanceLedger for SqliteProviderInstanceLedger {
    async fn provision_dispatch(
        &self,
        provider: &ProviderKind,
        attempt: ProvisionAttempt<'_>,
        request: Option<&str>,
    ) -> Result<Option<ProvisionDispatch>, ProviderControlError> {
        use crate::valid_resource_identifier as valid;
        if for_backend(&provider.0).provisioning() != Provisioning::Journaled {
            return Ok(None);
        }
        if !valid(attempt.runtime)
            || !valid(attempt.generation)
            || !matches!(attempt.operation, "create" | "load")
            || request.is_some_and(|id| !valid(id))
        {
            return Err(ProviderControlError::InvalidRequest {
                message: "invalid provider provisioning identity".into(),
            });
        }
        let quota = self.quota.clone();
        let (scope, provider, runtime, generation, operation, request) = (
            self.scope.clone(),
            provider.0.clone(),
            attempt.runtime.to_owned(),
            attempt.generation.to_owned(),
            attempt.operation.to_owned(),
            request.map(str::to_owned),
        );
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let mut db = quota
                .lock()
                .map_err(|_| transport_error("quota ledger lock poisoned"))?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(failed)?;
            if let Some(request) = &request {
                let capacity = capacity_at(&tx, &scope, &runtime).map_err(failed)?;
                if !capacity.is_some_and(|capacity| {
                    capacity.provider.0 == provider
                        && capacity.generation.as_deref() == Some(&generation)
                }) {
                    return Err(ProviderControlError::Conflict {
                        message: "provider provisioning has no matching reservation".into(),
                    });
                }
                let inserted = tx
                    .execute(
                        "INSERT INTO provider_dispatches VALUES(?1,?2,?3,?4,?5,?6)
                     ON CONFLICT DO NOTHING",
                        params![scope, provider, runtime, generation, operation, request,],
                    )
                    .map_err(failed)?;
                if inserted == 0 {
                    return Err(ProviderControlError::Conflict {
                        message: "provider provisioning correlation is already registered".into(),
                    });
                }
            }
            let dispatch: Option<ProvisionDispatch> = tx
                .query_row(
                    "SELECT request FROM provider_dispatches WHERE scope=?1 AND provider=?2
                 AND runtime_id=?3 AND generation=?4 AND operation=?5",
                    params![scope, provider, runtime, generation, operation],
                    |row| {
                        Ok(ProvisionDispatch {
                            request: row.get(0)?,
                        })
                    },
                )
                .optional()
                .map_err(failed)?;
            if dispatch
                .as_ref()
                .is_some_and(|entry| !valid(&entry.request))
            {
                return Err(transport_error("invalid provider dispatch receipt"));
            }
            if request
                .as_ref()
                .is_some_and(|request| dispatch.as_ref().map(|r| &r.request) != Some(request))
            {
                return Err(ProviderControlError::Conflict {
                    message: "provider provisioning request belongs to a different acquisition"
                        .into(),
                });
            }
            tx.commit().map_err(failed)?;
            Ok(dispatch)
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn verify_provision_correlation(
        &self,
        provider: &ProviderKind,
        attempt: ProvisionAttempt<'_>,
        request: &str,
    ) -> Result<(), ProviderControlError> {
        if for_backend(&provider.0).provisioning() != Provisioning::Journaled {
            return Ok(());
        }
        let quota = self.quota.clone();
        let (scope, provider, runtime, generation, operation, request) = (
            self.scope.clone(),
            provider.0.clone(),
            attempt.runtime.to_owned(),
            attempt.generation.to_owned(),
            attempt.operation.to_owned(),
            request.to_owned(),
        );
        tokio::task::spawn_blocking(move || {
            let db = quota
                .lock()
                .map_err(|_| transport_error("quota ledger lock poisoned"))?;
            let conflict: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM provider_dispatches
                   WHERE provider=?1 AND request=?2 AND
                   (scope<>?3 OR runtime_id<>?4 OR generation<>?5 OR operation<>?6))",
                    params![provider, request, scope, runtime, generation, operation],
                    |row| row.get(0),
                )
                .map_err(|error| transport_error(error.to_string()))?;
            if conflict {
                return Err(ProviderControlError::Conflict {
                    message: "provider provisioning request belongs to a different acquisition"
                        .into(),
                });
            }
            Ok(())
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn provision_result(
        &self,
        provider: &ProviderKind,
        request: &str,
        instance: Option<&str>,
    ) -> Result<Option<String>, ProviderControlError> {
        use crate::valid_resource_identifier as valid;
        if !valid(&provider.0) || !valid(request) || instance.is_some_and(|id| !valid(id)) {
            return Err(ProviderControlError::InvalidRequest {
                message: "invalid provider provisioning result identity".into(),
            });
        }
        let conn = self.conn.clone();
        let (scope, provider, request, instance) = (
            self.scope.clone(),
            provider.0.clone(),
            request.to_owned(),
            instance.map(str::to_owned),
        );
        tokio::task::spawn_blocking(move || {
            let db = conn.lock().map_err(|_| transport_error("provider ledger lock poisoned"))?;
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            if let Some(instance) = &instance {
                db.execute(
                    "INSERT OR IGNORE INTO provider_provision_results VALUES(?1,?2,?3,?4)",
                    params![scope, provider, request, instance],
                ).map_err(failed)?;
            }
            let recorded: Option<String> = db.query_row(
                "SELECT instance FROM provider_provision_results WHERE scope=?1 AND provider=?2 AND request=?3",
                params![scope, provider, request], |row| row.get(0),
            ).optional().map_err(failed)?;
            if recorded.as_deref().is_some_and(|id| !valid(id))
                || instance.as_ref().is_some_and(|id| Some(id) != recorded.as_ref())
            {
                return Err(ProviderControlError::Conflict {
                    message: "provider provisioning result differs from its recorded identity".into(),
                });
            }
            Ok(recorded)
        }).await.map_err(|error| transport_error(error.to_string()))?
    }

    async fn reserve_capacity(
        &self,
        provider: &ProviderKind,
        runtime_id: &str,
        owner_ref: &str,
        max: usize,
        generation: Option<&str>,
    ) -> Result<String, ProviderControlError> {
        let conn = self.quota.clone();
        let journal = self.conn.clone();
        let shared = Arc::ptr_eq(&conn, &journal);
        let provider = provider.clone();
        let scope = self.scope.clone();
        let runtime_id = runtime_id.to_owned();
        let owner_ref = owner_ref.to_owned();
        let generation = generation
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let created_at_ms = now_ms() as i64;
        validate_capacity(
            &runtime_id,
            &provider.0,
            &owner_ref,
            created_at_ms,
            &generation,
        )
        .map_err(|error| ProviderControlError::InvalidRequest {
            message: error.to_string(),
        })?;
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let mut conn = conn.lock().map_err(|_| transport_error("quota ledger lock poisoned"))?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(failed)?;
            if shared {
                protect_unsettled(&tx, &runtime_id)?;
            } else {
                let journal = journal.lock().map_err(|_| transport_error("ledger lock poisoned"))?;
                protect_unsettled(&journal, &runtime_id)?;
            }
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_capacity WHERE scope=?1 AND runtime_id=?2)",
                params![scope, runtime_id],
                |row| row.get(0),
            ).map_err(failed)?;
            if exists {
                return Err(ProviderControlError::Conflict {
                    message: format!("runtime '{runtime_id}' already has a durable capacity reservation"),
                });
            }
            let deleted = state_to_column(ProviderLifecycleState::Deleted);
            // An active instance occupies capacity even when its reservation is absent.
            let current: usize = tx.query_row(
                "SELECT (SELECT count(*) FROM provider_capacity WHERE provider = ?1) +
                    (SELECT count(*) FROM provider_instances AS i
                      WHERE i.provider = ?1 AND i.desired_state <> ?2 AND NOT EXISTS (
                        SELECT 1 FROM provider_capacity AS c
                          WHERE c.scope = '' AND c.runtime_id = i.runtime_id
                      ))",
                params![provider.0, deleted],
                |row| row.get(0),
            ).map_err(failed)?;
            tx.execute(
                "INSERT INTO provider_capacity_limits VALUES(?1, ?2)
                 ON CONFLICT(provider) DO UPDATE SET maximum=excluded.maximum WHERE ?3=0",
                params![provider.0, max, current],
            ).map_err(failed)?;
            let deployed_max: usize = tx.query_row(
                "SELECT maximum FROM provider_capacity_limits WHERE provider=?1",
                [&provider.0],
                |row| row.get(0),
            ).map_err(failed)?;
            if max != deployed_max {
                return Err(ProviderControlError::InvalidRequest {
                    message: format!("configured backend capacity {max} differs from deployed capacity {deployed_max}"),
                });
            }
            if current >= max {
                return Err(ProviderControlError::ResourceLimitExceeded {
                    provider,
                    owner_ref,
                    current,
                    max,
                });
            }
            tx.execute(
                "INSERT INTO provider_capacity (provider,scope,runtime_id,owner_ref,created_at_ms,generation)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
                params![provider.0, scope, runtime_id, owner_ref, created_at_ms, generation],
            ).map_err(failed)?;
            tx.commit().map_err(failed)?;
            Ok(generation)
        }).await.map_err(|error| transport_error(error.to_string()))?
    }

    async fn release_capacity(
        &self,
        provider: &ProviderKind,
        runtime_id: &str,
        generation: Option<&str>,
    ) -> Result<(), ProviderControlError> {
        let conn = self.quota.clone();
        let provider = provider.0.clone();
        let generation = generation.map(str::to_owned);
        let runtime_id = runtime_id.to_owned();
        let scope = self.scope.clone();
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let mut db = conn
                .lock()
                .map_err(|_| transport_error("quota ledger lock poisoned"))?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(failed)?;
            capacity_at(&tx, &scope, &runtime_id).map_err(failed)?;
            tx.execute(
                "DELETE FROM provider_capacity WHERE scope=?1 AND runtime_id=?2
                   AND provider=?3 AND generation = ?4",
                params![scope, runtime_id, provider, generation],
            )
            .map_err(failed)?;
            tx.commit().map_err(failed)
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn capacity_reservation(
        &self,
        runtime_id: &str,
    ) -> Result<Option<CapacityReservation>, ProviderControlError> {
        let conn = self.quota.clone();
        let runtime_id = runtime_id.to_owned();
        let scope = self.scope.clone();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| transport_error("quota ledger lock poisoned"))?;
            capacity_at(&db, &scope, &runtime_id).map_err(|err| transport_error(err.to_string()))
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn settle_unrecorded(
        &self,
        runtime_id: &str,
        reservation: &CapacityReservation,
    ) -> Result<(), ProviderControlError> {
        let conn = self.quota.clone();
        let journal = self.conn.clone();
        let shared = Arc::ptr_eq(&conn, &journal);
        let provider = reservation.provider.0.clone();
        let runtime_id = runtime_id.to_owned();
        let scope = self.scope.clone();
        let generation = reservation.generation.clone();
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let mut conn = conn
                .lock()
                .map_err(|_| transport_error("quota ledger lock poisoned"))?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(failed)?;
            capacity_at(&tx, &scope, &runtime_id).map_err(failed)?;
            let removed = tx
                .execute(
                    "DELETE FROM provider_capacity WHERE scope=?1 AND runtime_id=?2
                   AND provider=?3 AND generation = ?4",
                    params![scope, runtime_id, provider, generation],
                )
                .map_err(failed)?;
            if removed == 0 {
                return Ok(());
            }
            if shared {
                protect_unsettled(&tx, &runtime_id)?;
            } else {
                let journal = journal
                    .lock()
                    .map_err(|_| transport_error("ledger lock poisoned"))?;
                protect_unsettled(&journal, &runtime_id)?;
            }
            tx.commit().map_err(failed)
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn record_created(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        validate_instance_identity(runtime_id, owner_ref, instance)
            .map_err(|message| ProviderControlError::InvalidRequest { message })?;
        let conn = self.conn.clone();
        let runtime_id = runtime_id.to_string();
        let owner_ref = owner_ref.to_string();
        let instance = instance.clone();

        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let state_str = state_to_column(instance.state);
            let desired_state_str = state_to_column(ProviderLifecycleState::Active);
            let endpoint_json = instance
                .endpoint
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| transport_error(error.to_string()))?;
            let snapshot_json = instance
                .snapshot
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| transport_error(error.to_string()))?;
            let capabilities_json =
                serde_json::to_string(&instance.capabilities).map_err(|error| transport_error(error.to_string()))?;
            let resources_json =
                serde_json::to_string(&instance.resources).map_err(|error| transport_error(error.to_string()))?;
            let metadata_json =
                serde_json::to_string(&instance.metadata).map_err(|error| transport_error(error.to_string()))?;

            let mut conn = conn
                .lock()
                .map_err(|_| transport_error("sqlite provider instance ledger lock poisoned"))?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate).map_err(failed)?;
            let matches: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_instances WHERE runtime_id=?1
                   AND owner_ref=?2 AND provider=?3 AND instance_id=?4
                   AND json_valid(metadata_json)
                   AND (CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.xgovernor_instance_generation') END) IS ?5
                   AND desired_state=?6)",
                params![runtime_id, owner_ref, instance.provider.0, instance.instance_id.0,
                    instance.metadata[INSTANCE_GENERATION].as_str(), desired_state_str],
                |row| row.get(0),
            ).map_err(failed)?;
            if matches {
                return Ok(());
            }
            let generation = instance.metadata[INSTANCE_GENERATION].as_str();
            let generation_already_settled: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_instances WHERE runtime_id=?1
                   AND desired_state=?2 AND (CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.xgovernor_instance_generation') END)=?3)
                 OR EXISTS(SELECT 1 FROM provider_instance_history WHERE runtime_id=?1
                   AND (CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.xgovernor_instance_generation') END)=?3)",
                params![runtime_id, state_to_column(ProviderLifecycleState::Deleted), generation],
                |row| row.get(0),
            ).map_err(failed)?;
            if generation_already_settled {
                return Err(ProviderControlError::Conflict {
                    message: format!("provider generation for runtime '{runtime_id}' is settled"),
                });
            }
            protect_unsettled(&tx, &runtime_id)?;
            tx.execute(
                "INSERT INTO provider_instance_history SELECT * FROM provider_instances WHERE runtime_id=?1",
                [&runtime_id],
            ).map_err(failed)?;
            tx.execute("DELETE FROM provider_instances WHERE runtime_id=?1", [&runtime_id])
                .map_err(failed)?;
            tx.execute(
                "INSERT INTO provider_instances (
                    runtime_id, owner_ref, backend_id, provider, instance_id,
                    state, desired_state, endpoint_json, snapshot_json,
                    capabilities_json, resources_json, metadata_json,
                    created_at_ms, updated_at_ms
                ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                params![
                    runtime_id,
                    owner_ref,
                    instance.backend_id.0,
                    instance.provider.0,
                    instance.instance_id.0,
                    state_str,
                    desired_state_str,
                    endpoint_json,
                    snapshot_json,
                    capabilities_json,
                    resources_json,
                    metadata_json,
                    instance.created_at_ms as i64,
                    instance.updated_at_ms as i64,
                ],
            )
            .map_err(failed)?;
            tx.commit().map_err(failed)
        })
        .await
        .map_err(|error| transport_error(format!("ledger record_created task panicked: {error}")))?
    }

    async fn mark_pending_cleanup(
        &self,
        runtime_id: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        let conn = self.conn.clone();
        let runtime_id = runtime_id.to_owned();
        let instance = instance.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|_| transport_error("ledger lock poisoned"))?;
            let updated = conn
                .execute(
                    "UPDATE provider_instances SET desired_state=?1
                 WHERE runtime_id=?2 AND provider=?3 AND instance_id=?4
                 AND json_valid(metadata_json)
                   AND (CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.xgovernor_instance_generation') END) IS ?5
                 AND desired_state<>?6",
                    params![
                        state_to_column(ProviderLifecycleState::Deleting),
                        runtime_id,
                        instance.provider.0,
                        instance.instance_id.0,
                        instance.metadata[INSTANCE_GENERATION].as_str(),
                        state_to_column(ProviderLifecycleState::Deleted)
                    ],
                )
                .map_err(|error| transport_error(error.to_string()))?;
            if updated != 1 {
                return Err(ProviderControlError::Conflict {
                    message: format!(
                        "provider instance identity for runtime '{runtime_id}' changed"
                    ),
                });
            }
            Ok(())
        })
        .await
        .map_err(|error| transport_error(error.to_string()))?
    }

    async fn record_deleted(
        &self,
        runtime_id: &str,
        instance: &ProviderInstance,
    ) -> Result<(), ProviderControlError> {
        let conn = self.conn.clone();
        let shared_connection = Arc::ptr_eq(&self.conn, &self.quota);
        let scope = self.scope.clone();
        let key = runtime_id.to_owned();
        let provider = instance.provider.clone();
        let provider_column = provider.0.clone();
        let instance_id = instance.instance_id.0.clone();
        let generation = instance.metadata[INSTANCE_GENERATION]
            .as_str()
            .map(str::to_owned);
        let expected_generation = generation.clone();
        tokio::task::spawn_blocking(move || {
            let failed = |error: rusqlite::Error| transport_error(error.to_string());
            let deleted_state = state_to_column(ProviderLifecycleState::Deleted);
            let mut conn = conn
                .lock()
                .map_err(|_| transport_error("ledger lock poisoned"))?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(failed)?;
            if shared_connection {
                capacity_at(&tx, &scope, &key).map_err(failed)?;
            }
            let updated = tx
                .execute(
                    "UPDATE provider_instances
                 SET state=?1, desired_state=?1, updated_at_ms=?2
                 WHERE runtime_id=?3 AND provider=?4 AND instance_id=?5
                 AND json_valid(metadata_json)
                   AND (CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.xgovernor_instance_generation') END) IS ?6",
                    params![
                        deleted_state,
                        now_ms(),
                        key,
                        provider_column,
                        instance_id,
                        generation
                    ],
                )
                .map_err(failed)?;
            if updated == 0 {
                return Err(ProviderControlError::Conflict {
                    message: format!("provider instance identity for runtime '{key}' changed"),
                });
            }
            if shared_connection {
                tx.execute(
                    "DELETE FROM provider_capacity WHERE scope=?1 AND runtime_id=?2
                       AND provider=?3 AND generation = ?4",
                    params![scope, key, provider_column, generation],
                )
                .map_err(failed)?;
            }
            tx.commit().map_err(failed)
        })
        .await
        .map_err(|error| transport_error(error.to_string()))??;
        if !shared_connection {
            self.release_capacity(&provider, runtime_id, expected_generation.as_deref())
                .await?;
        }
        Ok(())
    }

    async fn recorded_instance(
        &self,
        provider: &ProviderKind,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        self.read_recorded_instance(Some(provider), runtime_id)
            .await
    }

    async fn recorded_instance_for_cleanup(
        &self,
        _provider: &ProviderKind,
        runtime_id: &str,
    ) -> Result<Option<ProviderInstance>, ProviderControlError> {
        self.read_recorded_instance(None, runtime_id).await
    }

    async fn list_active(
        &self,
        provider: &ProviderKind,
    ) -> Result<Vec<ActiveLedgerEntry>, ProviderControlError> {
        let conn = self.conn.clone();
        let deleted_state = state_to_column(ProviderLifecycleState::Deleted);
        let deleting_state = state_to_column(ProviderLifecycleState::Deleting);
        let provider = provider.0.clone();

        let result =
            tokio::task::spawn_blocking(move || -> Result<Vec<ActiveLedgerEntry>, String> {
                let conn = conn
                    .lock()
                    .map_err(|_| "sqlite provider instance ledger lock poisoned".to_string())?;
                let mut statement = conn
                    .prepare(
                        "SELECT runtime_id, owner_ref, backend_id, provider, instance_id,
                            CASE WHEN desired_state=?3 THEN desired_state ELSE state END,
                            endpoint_json, snapshot_json, capabilities_json, resources_json,
                            metadata_json, created_at_ms, updated_at_ms
                     FROM provider_instances
                     WHERE desired_state <> ?1 AND provider = ?2",
                    )
                    .map_err(|error| error.to_string())?;
                let mut rows = statement.query(params![deleted_state, provider, deleting_state])
                    .map_err(|error| error.to_string())?;
                let mut entries = Vec::new();
                while let Some(row) = rows.next().map_err(|error| error.to_string())? {
                    match row_to_active_entry(row) {
                        Ok(Ok(entry)) => entries.push(entry),
                        _ => tracing::warn!(runtime_id = ?row.get::<_, String>(0), "skipped unreadable provider instance"),
                    }
                }
                Ok(entries)
            })
            .await
            .map_err(|error| {
                transport_error(format!("ledger list_active task panicked: {error}"))
            })?;

        result.map_err(|error| transport_error(format!("ledger list_active failed: {error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn journaled_request_rejects_operation_change() -> Result<(), ProviderControlError> {
        let ledger = SqliteProviderInstanceLedger::open_in_memory().unwrap();
        let provider = ProviderKind(crate::e2b::KIND.into());
        let generation = ledger
            .reserve_capacity(&provider, "runtime", "owner", 1, None)
            .await?;
        let create = ProvisionAttempt {
            runtime: "runtime",
            generation: &generation,
            operation: "create",
        };
        let load = ProvisionAttempt {
            operation: "load",
            ..create
        };
        ledger
            .provision_dispatch(&provider, create, Some("request"))
            .await?;
        ledger
            .verify_provision_correlation(&provider, create, "request")
            .await?;
        assert!(matches!(
            ledger
                .verify_provision_correlation(&provider, load, "request")
                .await,
            Err(ProviderControlError::Conflict { .. })
        ));
        assert!(matches!(
            ledger
                .provision_dispatch(&provider, load, Some("request"))
                .await,
            Err(ProviderControlError::Conflict { .. })
        ));
        Ok(())
    }

    #[test]
    fn rejects_capacity_without_recorded_generations_without_rewriting_the_ledger() {
        for generation_column in ["", ", generation TEXT"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("ledger.sqlite");
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE provider_capacity (
                    provider TEXT NOT NULL, scope TEXT NOT NULL, runtime_id TEXT NOT NULL,
                    owner_ref TEXT NOT NULL, created_at_ms INTEGER NOT NULL {generation_column},
                    PRIMARY KEY (scope, runtime_id)
                );
                INSERT INTO provider_capacity (provider, scope, runtime_id, owner_ref, created_at_ms)
                    VALUES ('e2b', '', 'instance', 'owner', 1);",
            ))
            .unwrap();
            drop(conn);

            let before = std::fs::read(&path).unwrap();
            assert!(SqliteProviderInstanceLedger::open(&path).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
    }
}
