use std::sync::Mutex;

use orchestration_contract::execution::*;
use platform_sandbox::valid_resource_identifier;
use platform_storage::{configure_connection, ConnectionMode};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

use crate::{error, internal};

pub(super) fn accepts_reclamation_receipt(method: &str, e2b: bool) -> bool {
    method == "host.fork" || (e2b && matches!(method, "host.prepare_root" | "host.release"))
}

fn validate_object(kind: &str, id: &str, body: &Value) -> BackendResult<()> {
    let optional_id = |name: &str| {
        body[name].is_null() || body[name].as_str().is_some_and(valid_resource_identifier)
    };
    let valid = valid_resource_identifier(kind)
        && valid_resource_identifier(id)
        && match kind {
            "provision" => ["resolved_instance", "observed_generation", "provider_step"]
                .into_iter()
                .all(optional_id),
            "capture" => {
                body["source"]
                    .as_str()
                    .is_some_and(valid_resource_identifier)
                    && ["snapshot", "provider_step"].into_iter().all(optional_id)
            }
            _ => true,
        };
    if valid {
        Ok(())
    } else {
        Err(error(
            ErrorCode::InvalidParams,
            "invalid managed resource identity",
        ))
    }
}

fn decode_object<T: DeserializeOwned>(kind: &str, id: &str, body: &str) -> BackendResult<T> {
    let body = serde_json::from_str(body).map_err(internal)?;
    validate_object(kind, id, &body)?;
    serde_json::from_value(body).map_err(internal)
}

fn encode_object<T: Serialize>(kind: &str, id: &str, body: &T) -> BackendResult<String> {
    let body = serde_json::to_value(body).map_err(internal)?;
    validate_object(kind, id, &body)?;
    Ok(body.to_string())
}

/// Run-private durable identities. An unresolved row survives process loss;
/// callers must reclaim it rather than dispatching a replacement mutation.
pub(crate) struct Store(Mutex<Connection>);
impl Store {
    pub fn open(path: &std::path::Path) -> BackendResult<Self> {
        let db = Connection::open(path).map_err(internal)?;
        configure_connection(
            &db,
            ConnectionMode::Write,
            std::time::Duration::from_secs(5),
        )
        .map_err(internal)?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS own_objects (kind TEXT, id TEXT, body TEXT NOT NULL, PRIMARY KEY(kind,id));
            CREATE TABLE IF NOT EXISTS own_mutations (method TEXT, key TEXT, args TEXT NOT NULL, result TEXT, PRIMARY KEY(method,key));")
            .map_err(internal)?;
        Ok(Self(Mutex::new(db)))
    }
    pub fn open_existing(path: &std::path::Path) -> BackendResult<Self> {
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(internal)?;
        configure_connection(
            &db,
            ConnectionMode::Write,
            std::time::Duration::from_secs(5),
        )
        .map_err(internal)?;
        Ok(Self(Mutex::new(db)))
    }

    pub fn get<T: DeserializeOwned>(&self, kind: &str, id: &str) -> BackendResult<Option<T>> {
        self.read_object(kind, id)?
            .map(|body| decode_object(kind, id, &body))
            .transpose()
    }

    pub(super) fn read_object(&self, kind: &str, id: &str) -> BackendResult<Option<String>> {
        self.0
            .lock()
            .unwrap()
            .query_row(
                "SELECT body FROM own_objects WHERE kind=?1 AND id=?2",
                params![kind, id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)
    }
    pub fn put<T: Serialize>(&self, kind: &str, id: &str, value: &T) -> BackendResult<()> {
        self.0.lock().unwrap().execute("INSERT INTO own_objects VALUES (?1,?2,?3) ON CONFLICT(kind,id) DO UPDATE SET body=excluded.body",
            params![kind,id,encode_object(kind, id, value)?]).map_err(internal)?;
        Ok(())
    }
    pub fn insert<T: Serialize>(&self, kind: &str, id: &str, value: &T) -> BackendResult<()> {
        self.0
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO own_objects VALUES (?1,?2,?3)",
                params![kind, id, encode_object(kind, id, value)?],
            )
            .map_err(internal)?;
        Ok(())
    }

    pub fn remove(&self, kind: &str, id: &str) -> BackendResult<()> {
        self.0
            .lock()
            .unwrap()
            .execute(
                "DELETE FROM own_objects WHERE kind=?1 AND id=?2",
                params![kind, id],
            )
            .map_err(internal)?;
        Ok(())
    }

    pub fn update<T: DeserializeOwned + Serialize>(
        &self,
        kind: &str,
        id: &str,
        update: impl FnOnce(&mut T),
    ) -> BackendResult<T> {
        let db = self.0.lock().unwrap();
        let value: String = db
            .query_row(
                "SELECT body FROM own_objects WHERE kind=?1 AND id=?2",
                params![kind, id],
                |r| r.get(0),
            )
            .map_err(internal)?;
        let mut value: T = decode_object(kind, id, &value)?;
        update(&mut value);
        db.execute(
            "UPDATE own_objects SET body=?3 WHERE kind=?1 AND id=?2",
            params![kind, id, encode_object(kind, id, &value)?],
        )
        .map_err(internal)?;
        Ok(value)
    }
    pub fn list<T: DeserializeOwned>(&self, kind: &str) -> BackendResult<Vec<(String, T)>> {
        self.scan(kind).map(|(records, _)| records)
    }

    pub fn scan<T: DeserializeOwned>(
        &self,
        kind: &str,
    ) -> BackendResult<(Vec<(String, T)>, Vec<String>)> {
        let db = self.0.lock().unwrap();
        let mut statement = db
            .prepare("SELECT id,body FROM own_objects WHERE kind=?1")
            .map_err(internal)?;
        let mut rows = statement.query([kind]).map_err(internal)?;
        let mut records = Vec::new();
        let mut quarantined = Vec::new();
        while let Some(row) = rows.next().map_err(internal)? {
            match row.get::<_, String>(0) {
                Ok(id) => match row
                    .get::<_, String>(1)
                    .ok()
                    .and_then(|body| decode_object(kind, &id, &body).ok())
                {
                    Some(body) => records.push((id, body)),
                    None => {
                        eprintln!("skipped unreadable managed resource {kind:?}/{id:?}");
                        quarantined.push(id);
                    }
                },
                Err(_) => {
                    eprintln!("skipped managed resource with unreadable ID in {kind:?}");
                    quarantined.push(String::new());
                }
            }
        }
        Ok((records, quarantined))
    }
    pub fn begin(
        &self,
        method: &str,
        key: &str,
        args: Value,
    ) -> BackendResult<Option<Result<MutationResult, BackendError>>> {
        self.mutation_entry(method, key, args, true)
    }

    pub fn lookup(
        &self,
        method: &str,
        key: &str,
        args: Value,
    ) -> BackendResult<Option<BackendResult<MutationResult>>> {
        self.mutation_entry(method, key, args, false)
    }

    fn mutation_entry(
        &self,
        method: &str,
        key: &str,
        args: Value,
        reserve: bool,
    ) -> BackendResult<Option<BackendResult<MutationResult>>> {
        if key.trim().is_empty() || !valid_resource_identifier(key) {
            return Err(error(ErrorCode::InvalidParams, "invalid idempotency key"));
        }
        let db = self.0.lock().unwrap();
        let existing: Option<(String, Option<String>)> = db
            .query_row(
                "SELECT args,result FROM own_mutations WHERE method=?1 AND key=?2",
                params![method, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(internal)?;
        let mut args = args;
        // The wait budget may change on retry; the dispatched payload may not.
        args.as_object_mut().unwrap().remove("timeout_ms");
        let args = serde_json::to_string(&args).map_err(internal)?;
        let previous = if let Some((original, result)) = existing {
            if original != args {
                return Err(error(
                    ErrorCode::IdempotencyConflict,
                    "idempotency arguments changed",
                ));
            }
            let receipt = result
                .as_deref()
                .map(|v| serde_json::from_str(v).map_err(internal))
                .transpose()?
                .unwrap_or_else(|| Err(error(ErrorCode::BranchBusy, "operation pending")));
            // Older snapshots recorded this rejection before capture started.
            if !pre_capture_rejection(method, &receipt) {
                return Ok(Some(receipt));
            }
            result
        } else {
            None
        };
        if reserve {
            db.query_row(
                "INSERT INTO own_mutations VALUES (?1,?2,?3,NULL)
                 ON CONFLICT(method,key) DO UPDATE SET result=NULL
                 WHERE own_mutations.args=?3 AND own_mutations.result=?4
                 RETURNING 1",
                params![method, key, args, previous],
                |_| Ok(()),
            )
            .map_err(internal)?;
        }
        Ok(None)
    }
    pub fn finish(
        &self,
        op: &OperationIdentity,
        result: &Result<MutationResult, BackendError>,
    ) -> BackendResult<()> {
        self.0
            .lock()
            .unwrap()
            .execute(
                "UPDATE own_mutations SET result=?3 WHERE method=?1 AND key=?2",
                params![
                    op.method,
                    op.idempotency_key,
                    serde_json::to_string(result).map_err(internal)?
                ],
            )
            .map_err(internal)?;
        Ok(())
    }
    pub fn unresolved(&self) -> BackendResult<Vec<String>> {
        let db = self.0.lock().unwrap();
        let mut statement = db
            .prepare(
                "SELECT method,key,result FROM own_mutations WHERE method != 'host.reclaim_run'",
            )
            .map_err(internal)?;
        let rows = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(internal)?;
        let mut unresolved = Vec::new();
        for row in rows {
            let (method, key, result) = match row {
                Ok(row) => row,
                Err(error) => {
                    eprintln!("unreadable managed operation record: {error}");
                    unresolved.push("quarantined".into());
                    continue;
                }
            };
            let pending = match result {
                Some(result) => {
                    match serde_json::from_str::<Result<MutationResult, BackendError>>(&result) {
                        Ok(result) => matches!(result, Err(BackendError::OutcomeUnknown { .. })),
                        Err(_) => {
                            eprintln!("unreadable managed operation result {method:?}/{key:?}");
                            unresolved.push(format!("quarantined:{method}:{key}"));
                            continue;
                        }
                    }
                }
                None => true,
            };
            if pending {
                let identity = format!("{method}:{key}");
                let reclaimed: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM own_objects WHERE kind='reclaimed_operation' AND id=?1)",
                    [&identity], |r| r.get(0),
                ).map_err(internal)?;
                if !accepts_reclamation_receipt(&method, true) || !reclaimed {
                    unresolved.push(identity);
                }
            }
        }
        Ok(unresolved)
    }
    pub(super) fn release_branch(&self, key: &str) -> BackendResult<Option<String>> {
        self.0
            .lock()
            .unwrap()
            .query_row(
                "SELECT json_extract(args, '$.branch_id') FROM own_mutations
                 WHERE method='host.release' AND key=?1",
                [key],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
            .map_err(internal)
    }

    pub fn resolution(&self, op: &OperationIdentity) -> BackendResult<OperationResolution> {
        let value: Option<Option<String>> = self
            .0
            .lock()
            .unwrap()
            .query_row(
                "SELECT result FROM own_mutations WHERE method=?1 AND key=?2",
                params![op.method, op.idempotency_key],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        Ok(match value {
            None => OperationResolution::NotStarted,
            Some(None) => OperationResolution::Unknown,
            Some(Some(v)) => {
                let result =
                    serde_json::from_str::<BackendResult<MutationResult>>(&v).map_err(internal)?;
                if pre_capture_rejection(&op.method, &result) {
                    return Ok(OperationResolution::NotStarted);
                }
                match result {
                    Ok(result) => OperationResolution::Succeeded(result),
                    Err(BackendError::Rejected { code, message }) => {
                        OperationResolution::Rejected { code, message }
                    }
                    Err(BackendError::OutcomeUnknown { .. }) => OperationResolution::Unknown,
                }
            }
        })
    }
}

fn pre_capture_rejection(method: &str, result: &BackendResult<MutationResult>) -> bool {
    method == "host.snapshot"
        && matches!(result, Err(BackendError::Rejected { code: ErrorCode::BranchBusy, message })
            if message == "branch has an unresolved job")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_keep_unreadable_resources_and_operations_visible() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        store.put("branch", "healthy", &true).unwrap();
        let invalid = serde_json::json!({"source": "branch\u{0}suffix"});
        assert!(store.put("capture", "invalid", &invalid).is_err());
        let db = store.0.lock().unwrap();
        db.execute(
            "INSERT INTO own_objects(kind,id,body) VALUES('capture','invalid',?1)",
            [invalid.to_string()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO own_objects(kind,id,body) VALUES('branch','bad','{')",
            [],
        )
        .unwrap();
        drop(db);
        let (records, damaged) = store.scan::<bool>("branch").unwrap();
        assert_eq!(records, vec![("healthy".into(), true)]);
        assert_eq!(damaged, vec!["bad"]);
        let (captures, damaged) = store.scan::<Value>("capture").unwrap();
        assert!(captures.is_empty());
        assert_eq!(damaged, vec!["invalid"]);
        assert!(store.get::<bool>("branch", "bad").is_err());
        store
            .begin("host.fork", "bad", serde_json::json!({}))
            .unwrap();
        store
            .0
            .lock()
            .unwrap()
            .execute("UPDATE own_mutations SET result='{' WHERE key='bad'", [])
            .unwrap();
        assert_eq!(
            store.unresolved().unwrap(),
            vec!["quarantined:host.fork:bad"]
        );
    }
}
