//! What a connection is opened with, and what runs on it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::GkSqlitePragmas;
use crate::{GkArc, GkCount, Intrusive};
use rusqlite::Connection;
use std::io;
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

/// The closure in a [`GkConnectionHook`].
type GkHookFn = dyn Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync;

/// Callback run once on every freshly opened connection, after the pragmas are applied.
/// Use it to register custom SQL functions, collations or extensions. `new` returns it shared.
pub struct GkConnectionHook {
    pub(crate) f: Box<GkHookFn>,
    pub(crate) refs: GkCount,
}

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
    /// Whether the writer connection joins its writes to the WAL:
    /// [`GkSqliteConfig::join_wal_writes`](crate::GkSqliteConfig::join_wal_writes). A reader writes none.
    pub join_wal_writes: bool,
}

/// The closure in a [`GkConnectionSetup`].
type GkSetupFn = dyn Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync;

/// One registration, applied to every connection it is for. `new` returns it shared.
pub(crate) struct GkConnectionSetup {
    pub(crate) f: Box<GkSetupFn>,
    pub(crate) refs: GkCount,
}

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
    /// Runs the post-open initialisation shared by writer and reader connections. It turns foreign keys on, whatever the
    /// default of the SQLite that is linked, unless the pragmas turn them off.
    fn initialise(&self, conn: &Connection) -> io::Result<()>;
}
