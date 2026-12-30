//! What went wrong with no call to answer, and the contract of asking for it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkCount;
use crate::contracts::GkSqliteError;
use crate::error::GkShelf;
use std::sync::atomic::AtomicU32;

// ============================================================================
// Type Definition
// ============================================================================

/// The background errors of one database that nobody has been given yet, at most 64 of them: the later ones are dropped,
/// except that the writer has stopped. Each is a [`GkSqliteError`](crate::GkSqliteError) that a later call returns
/// ([`is_background`](crate::GkErrorOrigin::is_background)).
///
/// [`GkDatabase::background_errors`](crate::GkDatabase::background_errors) gives it. A clone of that handle outlives the
/// database, and then tells how its closing went.
pub struct GkBackgroundErrors {
    pub(crate) reports: GkShelf<GkReport>,
    pub(crate) refs: GkCount,
    /// How many of `reports` a call is still to return: 0 nearly always, so that a call looks no further.
    pub(crate) owed: AtomicU32,
}

/// A background error, and whose call returns it.
pub(crate) struct GkReport {
    pub(crate) error: GkSqliteError,
    /// A [`GkCallerId`](crate::GkCallerId)'s number, or one of [`TO_ANYONE`] and [`TO_NOBODY`].
    pub(crate) to: u64,
}

/// The next call of any thread returns it. The number of `GkCallerId::NOBODY`: work no thread sent.
pub(crate) const TO_ANYONE: u64 = 0;
/// No call returns it: who it concerns has been told in another way, or has exited.
pub(crate) const TO_NOBODY: u64 = u64::MAX;

// ============================================================================
// Contract Definition
// ============================================================================

/// Background errors, for who does not wait for a call to return them.
pub trait GkErrorInbox {
    /// Takes the oldest one out: no call will return it. `None`: there is none.
    fn take(&self) -> Option<GkSqliteError>;
}
