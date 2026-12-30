//! An integer as text, on the stack.

// ============================================================================
// Type Definition
// ============================================================================

/// The longest text of a 64-bit integer: `u64::MAX`, or `i64::MIN` with its sign.
pub(crate) const DECIMAL_LEN: usize = 20;

/// An integer in decimal, on the stack: `["_gk_sp_", GkDecimal::from(depth).as_str()].concat()`.
pub(crate) struct GkDecimal {
    /// The text is at the end, from `start`.
    pub(crate) digits: [u8; DECIMAL_LEN],
    pub(crate) start: u8,
}
