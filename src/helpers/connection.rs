//! Questions to a `rusqlite` connection, and to an error of one, that need nothing of the crate.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::helpers::sql::schema_sql;
use rusqlite::Connection;
use std::io::ErrorKind;

// ============================================================================
// Connection Definition
// ============================================================================

/// Whether `conn` has a database named `schema`. One it lacks may be a database the writer attached.
#[cfg(any(feature = "backup", feature = "blob", feature = "serialize"))]
pub(crate) fn has_schema(conn: &Connection, schema: &str) -> bool {
    // The indexes run from `main` at 0 with no gap: the first without a name is past the last.
    (0..)
        .map_while(|index| conn.db_name(index).ok())
        .any(|name| name.eq_ignore_ascii_case(schema))
}

/// Brings a reader's copy of the schema of `schema` (of every database it has, for `None`) up to date. SQLite's
/// metadata lookups answer from that copy without checking it, and a reader's may predate the writer's last `CREATE`;
/// running a statement checks it, and reloads it when it is stale.
pub(crate) fn refresh_schema(conn: &Connection, schema: Option<&str>) -> rusqlite::Result<()> {
    if let Some(name) = schema {
        return match refresh_one(conn, name) {
            // BRANCH: a schema this connection may lack (one the writer attached): the writer is asked next. Every
            // connection has `main` and `temp`, so a failure there is a failure.
            Err(_)
                if !name.eq_ignore_ascii_case(constants::MAIN)
                    && !name.eq_ignore_ascii_case(constants::TEMP) =>
            {
                Ok(())
            }
            result => result,
        };
    }
    // The indexes run from `main` at 0 with no gap: the first without a name is past the last.
    for index in 0.. {
        let Ok(name) = conn.db_name(index) else { break };
        refresh_one(conn, &name)?;
    }
    Ok(())
}

fn refresh_one(conn: &Connection, schema: &str) -> rusqlite::Result<()> {
    let sql = schema_sql(
        constants::SELECT_ONE_FROM_PREFIX,
        schema,
        constants::SCHEMA_TABLE_NO_ROWS,
    );
    conn.prepare_cached(&sql)?.raw_query().next().map(drop)
}

/// `query_only` on a reader that was opened able to write (see `open_reader_connection`); nothing for one opened
/// read-only. Asked again after anything of the application's ran on the connection (its pragmas, its hook, a
/// registration), which may have turned it off.
pub(crate) fn keep_from_writing(conn: &Connection) -> rusqlite::Result<()> {
    // `Err`: no such database, which cannot be: taken for read-only, where there is nothing to do.
    if conn.is_readonly(constants::MAIN).unwrap_or(true) {
        return Ok(());
    }
    conn.execute_batch(constants::SQL_QUERY_ONLY_ON)
}

/// Whether SQLite knows the pragma `name`. A build without `pragma_list` (`SQLITE_OMIT_INTROSPECTION_PRAGMAS`) cannot
/// say, and every name passes.
pub(crate) fn is_known_pragma(conn: &Connection, name: &str) -> bool {
    let found = conn.query_row(constants::SQL_PRAGMA_EXISTS, [name], |_| Ok(()));
    !matches!(found, Err(rusqlite::Error::QueryReturnedNoRows))
}

/// Whether `error` is SQLite's plain `SQLITE_ERROR`, which is what a table or column that is not there gives.
#[inline]
pub(crate) fn is_sql_error(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(failure, _)
    if failure.extended_code.get() == rusqlite::ffi::SQLITE_ERROR)
}

/// Whether a `COMMIT` that left no transaction behind failed before it committed: the errors SQLite rolls back on. Any
/// other may be a `wal_hook`'s, which runs after the commit.
pub(crate) fn rolls_back(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(failure, _)
    if failure.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK
        || matches!(
            failure.code,
            rusqlite::ErrorCode::DiskFull
                | rusqlite::ErrorCode::SystemIoFailure
                | rusqlite::ErrorCode::OutOfMemory
        ))
}

/// The rows the connection's last `INSERT`, `UPDATE` or `DELETE` changed, as rusqlite's `changes`, if it ran since the
/// connection's total was `before`; 0 otherwise. The last one may be another caller's, from a batch or an earlier
/// write: a closure or statement that changed nothing reports 0, not that.
#[inline]
pub(crate) fn changes_since(conn: &Connection, before: u64) -> usize {
    if conn.total_changes() == before {
        return 0;
    }
    usize::try_from(conn.changes()).unwrap_or(usize::MAX)
}

/// Whether the open transaction has a foreign key constraint outstanding: a deferred one that a `COMMIT` now would
/// refuse.
pub(crate) fn breaks_a_deferred_key(conn: &Connection) -> bool {
    let (mut current, mut highest) = (0, 0);
    // SAFETY: the handle is the open connection's, used on the thread that owns it, and the two integers outlive
    // the call, which writes nothing else.
    let code = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_DEFERRED_FKS,
            &mut current,
            &mut highest,
            0,
        )
    };
    code == rusqlite::ffi::SQLITE_OK && current != 0
}

/// The kind std would give an error of SQLite's. `Other` for what std has no kind for. So is an interrupted statement: `Interrupted` tells a reader to try again.
pub(crate) fn sqlite_kind(error: &rusqlite::Error) -> ErrorKind {
    use rusqlite::ErrorCode;
    match error {
        rusqlite::Error::QueryReturnedNoRows => ErrorKind::NotFound,
        rusqlite::Error::SqliteFailure(failure, _) => match failure.code {
            ErrorCode::DiskFull => ErrorKind::StorageFull,
            ErrorCode::OutOfMemory => ErrorKind::OutOfMemory,
            ErrorCode::ReadOnly => ErrorKind::ReadOnlyFilesystem,
            ErrorCode::PermissionDenied | ErrorCode::AuthorizationForStatementDenied => {
                ErrorKind::PermissionDenied
            }
            ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase => ErrorKind::InvalidData,
            ErrorCode::DatabaseLocked => ErrorKind::ResourceBusy,
            _ => ErrorKind::Other,
        },
        _ => ErrorKind::Other,
    }
}
