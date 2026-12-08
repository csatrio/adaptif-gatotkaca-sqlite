// ============================================================================
// Import Definition
// ============================================================================

use crate::SqliteFastU64Map;
use crate::config::GkConnectionOptions;
use crate::counter::GkSqliteParams;
use crate::error::{GkPanicError, GkSqliteErrorEnum};
use rusqlite::{Connection, OpenFlags, Params, Row, Rows};
use std::{cell::RefCell, collections::hash_map::Entry};

// ============================================================================
// Thread-Local Readers Map
// ============================================================================

thread_local! {
    static READERS: RefCell<SqliteFastU64Map<Connection>> = RefCell::new(SqliteFastU64Map::new());
}

pub struct GkSqliteReader;

impl GkSqliteReader {
    /// Executes a closure using the thread-local read-only connection for `db_id`.
    /// Lazily opens and initializes the connection with query_only, mmap, and autocommit assertions.
    ///
    /// `f` (and any row callback under it) must not read through this again on the same thread: that is an error.
    /// A connection that `f` leaves inside a transaction is closed, which rolls it back.
    pub fn with_connection<F, R>(
        db_id: u64,
        path: &str,
        options: &GkConnectionOptions,
        f: F,
    ) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&Connection) -> Result<R, GkSqliteErrorEnum>,
    {
        let read = |cell: &RefCell<SqliteFastU64Map<Connection>>| {
            // BRANCH: an outer read on this thread holds the connections
            let Ok(mut map) = cell.try_borrow_mut() else {
                return Err(GkSqliteErrorEnum::InvalidInput(
                    "a read callback must not read from the database again",
                ));
            };
            let conn = match map.entry(db_id) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(open_reader_connection(path, options)?),
            };
            // BRANCH: a callback that panicked left a transaction open
            if !conn.is_autocommit() {
                *conn = open_reader_connection(path, options)?;
            }

            let result = f(conn);

            // Invariant check: Reader must strictly be in autocommit mode after query
            if !conn.is_autocommit() {
                map.remove(&db_id);
                // `f`'s own error says more than the open transaction it led to.
                return result.and(Err(GkSqliteErrorEnum::NotAutocommit));
            }

            result
        };
        // BRANCH: called from a thread-local destructor, after the readers are gone
        READERS
            .try_with(read)
            .unwrap_or(Err(GkSqliteErrorEnum::Panic(GkPanicError::THREAD_EXITING)))
    }

    /// Completely closes and removes the cached reader connection for `db_id` on this thread.
    ///
    /// Does nothing from inside a read callback, or while the thread is exiting (which closes it anyway).
    pub fn close_thread_reader(db_id: u64) {
        // This runs from `Drop`, so neither case may panic.
        let _ = READERS.try_with(|cell| {
            if let Ok(mut map) = cell.try_borrow_mut() {
                map.remove(&db_id);
            }
        });
    }

    /// Completely clears all cached reader connections on this thread. Does nothing from inside a read callback, or
    /// while the thread is exiting.
    pub fn clear_thread_readers() {
        let _ = READERS.try_with(|cell| {
            if let Ok(mut map) = cell.try_borrow_mut() {
                map.clear();
            }
        });
    }
}

fn open_reader_connection(
    path: &str,
    options: &GkConnectionOptions,
) -> Result<Connection, GkSqliteErrorEnum> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )?;
    options.initialise(&conn)?;
    Ok(conn)
}

// ============================================================================
// Query Helpers
// ============================================================================

/// Executes a query expecting exactly one row.
/// Invariant: `Rows` is dropped before return, which ends the statement.
pub fn query_row<T, P, F>(
    conn: &Connection,
    sql: &str,
    params: P,
    f: F,
) -> Result<T, GkSqliteErrorEnum>
where
    P: Params,
    F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
{
    let mut stmt = conn.prepare_cached(sql)?;
    first_row(stmt.query(params)?, f)
}

/// Executes a query mapping over all rows into a vector.
/// Invariant: `Rows` iterator is guaranteed to be fully consumed and dropped before return.
pub fn query_map<T, P, F>(
    conn: &Connection,
    sql: &str,
    params: P,
    f: F,
) -> Result<Vec<T>, GkSqliteErrorEnum>
where
    P: Params,
    F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
{
    let mut stmt = conn.prepare_cached(sql)?;
    all_rows(stmt.query(params)?, f)
}

/// [`query_row`] with this crate's parameters, which may be named.
pub(crate) fn query_row_bound<T>(
    conn: &Connection,
    sql: &str,
    params: &GkSqliteParams,
    f: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let bound = params.bound_to(&stmt)?;
    first_row(stmt.query(bound)?, f)
}

/// [`query_map`] with this crate's parameters, which may be named.
pub(crate) fn query_map_bound<T>(
    conn: &Connection,
    sql: &str,
    params: &GkSqliteParams,
    f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let bound = params.bound_to(&stmt)?;
    all_rows(stmt.query(bound)?, f)
}

fn first_row<T>(
    mut rows: Rows<'_>,
    f: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T, GkSqliteErrorEnum> {
    let Some(row) = rows.next()? else {
        return Err(GkSqliteErrorEnum::SqliteError(
            rusqlite::Error::QueryReturnedNoRows,
        ));
    };
    Ok(f(row)?)
}

fn all_rows<T>(
    mut rows: Rows<'_>,
    mut f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, GkSqliteErrorEnum> {
    let mut results = Vec::new();
    while let Some(row) = rows.next()? {
        results.push(f(row)?);
    }
    Ok(results)
}
