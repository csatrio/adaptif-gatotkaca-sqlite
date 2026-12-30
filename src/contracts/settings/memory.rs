//! How much memory a connection may use.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{GkSqliteErrorEnum, GkSqlitePragmas};

// ============================================================================
// Type Definition
// ============================================================================

/// How much memory one connection may use for the database's pages: its memory map and its page cache. Every reader
/// has its own of each, and so does the writer, so a database with N reading threads uses up to N + 1 of them.
///
/// By default ([`GkMemorySizing::Auto`]) both are sized from the database when it opens: see
/// [`sized_for`](Self::sized_for). Set them yourself with [`GkSqliteConfigBuilder::memory`](crate::GkConfigurationBuilder::memory) (or `reader_memory`,
/// `writer_memory`) when opening, [`GkSqliteDb::set_memory`](crate::GkConnectionSettings::set_memory) and its siblings at run
/// time, and [`GkSqliteDb::set_thread_reader_memory`](crate::GkConnectionSettings::set_thread_reader_memory) for one thread's
/// reader. Less cache means more reads from the file (or the OS cache); no mmap means every page is copied into the
/// cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GkMemoryBudget {
    /// The memory map in bytes (`PRAGMA mmap_size`). 0 turns it off.
    pub mmap_size: i64,
    /// The page cache in KiB (`PRAGMA cache_size = -cache_size_kib`). At least 1.
    pub cache_size_kib: i64,
}

/// How a connection's memory map and page cache are chosen when the database opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkMemorySizing {
    /// From the database: [`GkMemoryBudget::sized_for`] its file's size, or [`GkMemoryBudget::IN_MEMORY`] when it
    /// has none. An `mmap_size` or `cache_size_kib` set in the pragmas goes over it.
    #[default]
    Auto,
    /// These, over what the pragmas say.
    Fixed(GkMemoryBudget),
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Making a memory budget and turning it into pragmas.
pub trait GkBudget: Sized {
    /// A budget of `mmap_size` bytes of memory map and `cache_size_kib` KiB of page cache.
    fn new(mmap_size: i64, cache_size_kib: i64) -> Self;

    /// The budget [`GkMemorySizing::Auto`] gives a database whose file is `file_len` bytes long, or that has no file
    /// (`None`): [`IN_MEMORY`](crate::GkMemoryBudget::IN_MEMORY). So does an empty file (`Some(0)`), which a new
    /// database is, and a file whose size cannot be read (a [background error](crate::GkBackgroundError::SIZE_UNKNOWN)). `open` counts the `-wal` file in the
    /// size.
    ///
    /// For a file, the memory map is the file's size rounded up to a power of two of whole MB (at least 1 MB): a 4 MB
    /// database gets 4 MB, a 5 MB one 8 MB, so the whole file fits and no more is reserved. The page cache is a quarter
    /// of the map, at most `max_cache_kib` (by default
    /// [`MAX_SIZED_CACHE_KIB`](crate::GkMemoryBudget::MAX_SIZED_CACHE_KIB), set with
    /// [`GkSqliteConfigBuilder::max_auto_cache_kib`](crate::GkConfigurationBuilder::max_auto_cache_kib); it also caps the cache of a database with no file). It is sized
    /// once, when the database opens: one that grows much keeps what it had until it is opened again, or until
    /// [`GkSqliteDb::set_memory`](crate::GkConnectionSettings::set_memory). (SQLite caps the map at its own limit,
    /// about 2 GB.)
    fn sized_for(file_len: Option<u64>, max_cache_kib: i64) -> Self;

    /// The two pragmas that set it.
    fn pragmas(self) -> GkSqlitePragmas;

    /// Checks the values: mmap at least 0, cache from 1 KiB to `i32::MAX` KiB.
    fn validate(self) -> Result<(), GkSqliteErrorEnum>;
}
