//! Errors that are a number, and the contract they keep.

// ============================================================================
// Type Definition
// ============================================================================

/// The refusal of a parameter that is a pointer, for rusqlite's boxed error: with no size, boxing it allocates nothing.
#[derive(Debug)]
pub(crate) struct GkPointerParameter;

// ============================================================================
// Contract Definition
// ============================================================================

/// An error that is a number, with a fixed message.
pub trait GkErrorCode {
    /// The raw error code.
    fn code(self) -> u8;

    /// A static, human readable description of the error.
    fn message(self) -> &'static str;
}
