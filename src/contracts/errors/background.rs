//! What went wrong with no call to answer, and the contract of asking for it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkCount;
use std::sync::atomic::AtomicU32;

// ============================================================================
// Type Definition
// ============================================================================

/// What failed, or was undone, where no call was waiting to be told: in a destructor, or on the writer thread after the
/// answer was sent or with nobody to answer. One byte, with a fixed message ([`GkErrorCode`](crate::GkErrorCode)).
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkBackgroundError(pub(crate) u8);

/// The background errors of one database that nobody has taken yet. Each kind is kept once, however often it happened,
/// so it never grows.
///
/// [`GkDatabase::background_errors`](crate::GkDatabase::background_errors) gives it. A clone of that handle outlives the
/// database, and then tells how its closing went.
pub struct GkBackgroundErrors {
    pub(crate) refs: GkCount,
    /// Bit `n`: the error with code `n` has happened and was not taken.
    pub(crate) waiting: AtomicU32,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Asking for errors that no call returned.
pub trait GkErrorInbox {
    /// Takes one error out, the gravest first. `None`: there is none. It never waits.
    fn take(&self) -> Option<GkBackgroundError>;
}
