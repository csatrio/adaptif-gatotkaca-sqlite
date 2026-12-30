//! Where a test's files go.

// ============================================================================
// Import Definition
// ============================================================================

use std::path::Path;
use tempfile::TempDir;

// ============================================================================
// Folder Definition
// ============================================================================

/// A folder in memory, where the system has one that is mounted as such: SQLite waits for the disk at every checkpoint
/// and close. With `TMPDIR` set, a folder there instead (`TMPDIR=/tmp` runs the tests on the disk).
pub fn tempdir() -> TempDir {
    let memory = Path::new("/dev/shm");
    if cfg!(target_os = "linux")
        && std::env::var_os("TMPDIR").is_none()
        && let Ok(dir) = tempfile::tempdir_in(memory)
    {
        return dir;
    }
    tempfile::tempdir().unwrap()
}
