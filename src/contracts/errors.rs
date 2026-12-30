//! The contracts of errors.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkSqliteErrorEnum;

// ============================================================================
// Contract Definition
// ============================================================================

/// `optional()` on a result of this crate, as rusqlite's `OptionalExtension` gives on one of its own: no row becomes
/// `Ok(None)`.
pub trait GkOptionalExtension<T> {
    /// `Ok(None)` for no row; every other error stays.
    fn optional(self) -> Result<Option<T>, GkSqliteErrorEnum>;
}

/// An error that is a number, with a fixed message.
pub trait GkErrorCode {
    /// The raw error code.
    fn code(self) -> u8;

    /// A static, human readable description of the error.
    fn message(self) -> &'static str;
}
