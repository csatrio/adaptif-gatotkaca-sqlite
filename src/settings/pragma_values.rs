//! The values a pragma can have. `pragma` re-exports them.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::helpers::constants;
use crate::sqltext::GkCompactStr;

// ============================================================================
// Values Definition
// ============================================================================

/// `PRAGMA journal_mode`. Default: `Wal`.
///
/// WAL needs a database file: an in-memory database cannot have it, and keeps its journal in memory
/// ([`Memory`](Self::Memory)), which `GkSqliteDb::open(":memory:")` asks for by itself. A mode SQLite refuses fails the
/// open with [`JournalModeRefused`](crate::GkSqliteErrorEnum::JournalModeRefused), whose message says why.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkJournalMode {
    /// Write-ahead log (readers and the writer do not block each other). Needs a database file on a filesystem with
    /// shared memory: not an in-memory database, not a network filesystem.
    #[default]
    Wal,
    /// Rollback journal, deleted after each transaction.
    Delete,
    /// Rollback journal, truncated to zero length after each transaction.
    Truncate,
    /// Rollback journal, header zeroed after each transaction.
    Persist,
    /// Rollback journal kept in memory.
    Memory,
    /// No rollback journal (no atomic rollback).
    Off,
}

impl GkPragmaKeyword for GkJournalMode {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per mode
        match self {
            Self::Wal => constants::WAL,
            Self::Delete => constants::DELETE,
            Self::Truncate => constants::TRUNCATE,
            Self::Persist => constants::PERSIST,
            Self::Memory => constants::MEMORY,
            Self::Off => constants::OFF,
        }
    }
}

/// `PRAGMA synchronous`. Default: `Full` (SQLite's own default); the writer preset uses `Normal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkSynchronous {
    /// No fsync (fastest, can corrupt on power loss).
    Off,
    /// Fewer fsyncs; safe against corruption in WAL mode.
    Normal,
    /// fsync at every commit.
    #[default]
    Full,
    /// `Full` plus an fsync of the directory.
    Extra,
}

impl GkPragmaKeyword for GkSynchronous {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per level
        match self {
            Self::Off => constants::OFF,
            Self::Normal => constants::NORMAL,
            Self::Full => constants::FULL,
            Self::Extra => constants::EXTRA,
        }
    }
}

/// `PRAGMA temp_store`. Default: `Default` (compile-time choice of SQLite).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkTempStore {
    /// Use the compile-time default.
    #[default]
    Default,
    /// Temporary tables and indices in files.
    File,
    /// Temporary tables and indices in memory.
    Memory,
}

impl GkPragmaKeyword for GkTempStore {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per store
        match self {
            Self::Default => constants::DEFAULT,
            Self::File => constants::FILE,
            Self::Memory => constants::MEMORY,
        }
    }
}

/// `PRAGMA locking_mode`. Default: `Normal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkLockingMode {
    /// Release locks at the end of each transaction.
    #[default]
    Normal,
    /// Keep locks once taken (other connections are locked out).
    Exclusive,
}

impl GkPragmaKeyword for GkLockingMode {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per mode
        match self {
            Self::Normal => constants::NORMAL,
            Self::Exclusive => constants::EXCLUSIVE,
        }
    }
}

/// Value of an `extra` pragma. Values cannot be bound in `PRAGMA`, so `Text` is restricted by `validate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GkPragmaValue {
    /// An integer, emitted as is.
    Int(i64),
    /// A boolean, emitted as `1` / `0`.
    Bool(bool),
    /// Text of at most 64 characters from `[A-Za-z0-9_.-]`.
    Text(GkCompactStr),
}
