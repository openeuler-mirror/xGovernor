use std::time::Duration;

use rusqlite::{ffi, Connection};

#[derive(Clone, Copy)]
pub enum ConnectionMode {
    ReadOnly,
    Write,
}

/// Configure a connection before any transactions or schema changes.
pub fn configure_connection(
    connection: &Connection,
    mode: ConnectionMode,
    busy_timeout: Duration,
) -> rusqlite::Result<()> {
    connection.busy_timeout(busy_timeout)?;
    if matches!(mode, ConnectionMode::Write)
        && connection.path().is_some_and(|path| !path.is_empty())
    {
        let journal: String =
            connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        if !journal.eq_ignore_ascii_case("wal") {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::SQLITE_ERROR),
                Some("SQLite could not enable WAL journal mode".into()),
            ));
        }
        connection.pragma_update(None, "synchronous", "FULL")?;
        let synchronous: i64 =
            connection.pragma_query_value(None, "synchronous", |row| row.get(0))?;
        if synchronous != 2 {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(ffi::SQLITE_ERROR),
                Some("SQLite could not enable FULL synchronous mode".into()),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_connection_keeps_its_journal_and_receives_busy_timeout() {
        for connection in [Connection::open_in_memory(), Connection::open(":memory:")] {
            let connection = connection.unwrap();
            configure_connection(&connection, ConnectionMode::Write, Duration::from_secs(5))
                .unwrap();
            let journal: String = connection
                .pragma_query_value(None, "journal_mode", |row| row.get(0))
                .unwrap();
            let timeout: u64 = connection
                .pragma_query_value(None, "busy_timeout", |row| row.get(0))
                .unwrap();
            assert_eq!(journal, "memory");
            assert_eq!(timeout, 5_000);
        }
    }
}
