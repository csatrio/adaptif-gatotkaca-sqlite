//! What a connection is opened with, and what runs on it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{GkSqliteErrorEnum, GkSqlitePragmas};
use crate::helpers::erased::erased_closure;
use crate::{GkArc, Intrusive};
use rusqlite::Connection;
use std::time::Duration;

// ============================================================================
// Type Definition
// ============================================================================

/// Statement-cache capacity for the writer and reader connections. rusqlite's default (16) thrashes
/// as soon as an application has more distinct hot statements than that.
pub const STATEMENT_CACHE_CAPACITY: usize = 256;

/// Which of the two connection kinds a hook is running for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GkConnectionRole {
    /// The connection owned by the dedicated writer thread.
    Writer,
    /// A thread-local read-only connection.
    Reader,
}

erased_closure!(
    /// Callback run once on every freshly opened connection, after the pragmas are applied.
    /// Use it to register custom SQL functions, collations or extensions. `new` returns it shared.
    pub struct GkConnectionHook: Fn(conn: &Connection, role: GkConnectionRole) -> rusqlite::Result<()>
);

/// Everything needed to open and initialise one connection kind. Built from [`GkSqliteConfig`](crate::GkSqliteConfig).
#[derive(Debug, Clone)]
pub struct GkConnectionOptions {
    /// The pragmas applied to it.
    pub pragmas: GkSqlitePragmas,
    /// How long SQLite waits for a file lock.
    pub busy_timeout: Duration,
    /// Runs on it after the pragmas.
    pub hook: Option<GkArc<GkConnectionHook>>,
    /// Which kind of connection it is.
    pub role: GkConnectionRole,
}

erased_closure!(
    /// One registration, applied to every connection it is for. `new` returns it shared.
    pub(crate) struct GkConnectionSetup: Fn(conn: &mut Connection, role: GkConnectionRole) -> rusqlite::Result<()>
);

// ============================================================================
// Contract Definition
// ============================================================================

/// A closure run on every connection that opens, in shared storage.
pub trait GkConnectionCallback: Intrusive + Sized {
    /// Stores `f`, shared.
    fn new<F>(f: F) -> GkArc<Self>
    where
        F: Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static;

    /// Runs it on `conn`.
    fn call(&self, conn: &Connection, role: GkConnectionRole) -> rusqlite::Result<()>;
}

/// Preparing a connection that was just opened.
pub trait GkConnectionInit {
    /// Runs the post-open initialisation shared by writer and reader connections.
    fn initialise(&self, conn: &Connection) -> Result<(), GkSqliteErrorEnum>;
}
