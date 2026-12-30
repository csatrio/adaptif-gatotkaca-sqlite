//! The contract of the thread-local readers.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkSqliteErrorEnum;
use rusqlite::{Connection, Params, Row};

// ============================================================================
// Contract Definition
// ============================================================================

/// The readers of the calling thread, and queries on a connection the caller has.
pub trait GkReaders {
    /// Closes this thread's reader of database `db_id`; the next read opens a new one.
    ///
    /// Does nothing from inside a read callback of that database, or while the thread is exiting (which closes it
    /// anyway).
    fn close_thread_reader(db_id: u64);

    /// Closes every reader of this thread; the next read of each database opens a new one. A reader a read callback is
    /// using stays open; does nothing while the thread is exiting.
    fn clear_thread_readers();

    /// The first row of a query on `conn`. The statement has ended when it returns.
    fn query_row<T, P, F>(
        conn: &Connection,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;

    /// Every row of a query on `conn`. The statement has ended when it returns.
    fn query_map<T, P, F>(
        conn: &Connection,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}
