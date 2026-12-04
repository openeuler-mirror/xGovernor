use std::fs::{File, OpenOptions};
use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
use std::path::Path;

use platform_contracts_sandbox::BackendId;
use platform_storage::{configure_connection, ConnectionMode};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};

use super::{conflict, io, Id, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Phase {
    Creating,
    Ready,
    Deleting,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Resource {
    Instance { restored_from: Option<Id> },
    Snapshot { source: Id },
}

impl Resource {
    fn category(&self) -> &'static str {
        match self {
            Self::Instance { .. } => "instances",
            Self::Snapshot { .. } => "snapshots",
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Record {
    pub id: Id,
    pub backend: BackendId,
    pub owner: String,
    pub request: Option<String>,
    pub resource: Resource,
    pub phase: Phase,
    pub commit: Option<String>,
    pub created_at_ms: u64,
}

impl Record {
    pub fn git_ref(&self) -> String {
        format!("refs/xgovernor/{}/{}", self.resource.category(), self.id)
    }
}

pub(super) struct Ledger {
    db: Connection,
    _lock: File,
}

impl Ledger {
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_with_flags(root, true)
    }

    pub fn open_existing(root: &Path) -> Result<Option<Self>> {
        match std::fs::symlink_metadata(root.join("ledger.sqlite")) {
            Ok(metadata) if metadata.is_file() => Self::open_with_flags(root, false).map(Some),
            Ok(_) => Err(conflict("worktree ledger must be a regular file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io(error)),
        }
    }

    fn open_with_flags(root: &Path, create: bool) -> Result<Self> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW)
            .open(root.join("state.lock"))
            .map_err(io)?;
        // Keep Git operations and committed intent records under the same
        // process-shared lock, including across provider restarts.
        loop {
            if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } == 0 {
                break;
            }
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(io(error));
            }
        }
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        if create {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let db = Connection::open_with_flags(root.join("ledger.sqlite"), flags).map_err(io)?;
        configure_connection(
            &db,
            ConnectionMode::Write,
            std::time::Duration::from_secs(5),
        )
        .map_err(io)?;
        Ok(Self { db, _lock: lock })
    }

    pub fn initialize(&self, source: &Path, source_exists: bool) -> Result<()> {
        self.db
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS source (id INTEGER PRIMARY KEY CHECK (id=1), path TEXT NOT NULL);
                 CREATE TABLE IF NOT EXISTS resources (id TEXT PRIMARY KEY, body TEXT NOT NULL);",
            )
            .map_err(io)?;
        let source = source
            .to_str()
            .ok_or_else(|| super::invalid("source path must be UTF-8"))?;
        let old: Option<String> = self
            .db
            .query_row("SELECT path FROM source WHERE id = 1", [], |row| row.get(0))
            .optional()
            .map_err(io)?;
        match old.as_deref() {
            Some(path) if path == source => Ok(()),
            Some(_) => Err(conflict(
                "state directory is bound to a different Git source",
            )),
            None if source_exists => {
                self.db
                    .execute("INSERT INTO source VALUES(1, ?1)", [source])
                    .map_err(io)?;
                Ok(())
            }
            None => Err(super::invalid("the configured Git source does not exist")),
        }
    }

    pub fn source(&self) -> Result<std::path::PathBuf> {
        self.db
            .query_row("SELECT path FROM source WHERE id = 1", [], |row| {
                row.get::<_, String>(0)
            })
            .map(Into::into)
            .map_err(io)
    }

    pub fn get(&self, id: Id) -> Result<Option<Record>> {
        let raw: Option<String> = self
            .db
            .query_row(
                "SELECT body FROM resources WHERE id = ?1",
                [id.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io)?;
        raw.map(|raw| serde_json::from_str(&raw).map_err(io))
            .transpose()
    }

    pub fn list(&self) -> Result<Vec<Record>> {
        let mut stmt = self.db.prepare("SELECT body FROM resources").map_err(io)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(io)?;
        rows.map(|row| serde_json::from_str(&row.map_err(io)?).map_err(io))
            .collect()
    }

    pub fn put(&self, record: &Record) -> Result<()> {
        let raw = serde_json::to_string(record).map_err(io)?;
        self.db
            .execute(
                "INSERT INTO resources VALUES(?1, ?2)
                 ON CONFLICT(id) DO UPDATE SET body = excluded.body",
                params![record.id.to_string(), raw],
            )
            .map_err(io)?;
        Ok(())
    }

    pub fn remove(&self, id: Id) -> Result<()> {
        self.db
            .execute("DELETE FROM resources WHERE id = ?1", [id.to_string()])
            .map_err(io)?;
        Ok(())
    }
}
