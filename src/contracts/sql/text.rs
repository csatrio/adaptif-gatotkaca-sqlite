//! The text of a statement.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{GkArc, GkCount, Intrusive};

// ============================================================================
// Type Definition
// ============================================================================

/// Owned text: names, values and SQL.
pub type GkCompactStr = String;

/// Heap SQL text that counts its own owners, shared as `GkArc<GkSqlString>`.
pub struct GkSqlString {
    pub(crate) text: Box<str>,
    pub(crate) refs: GkCount,
}

/// SQL text handed to the engine. A `&'static str` is carried as is (no copy, no allocation). SQL that is owned
/// is a `String`. SQL that is cloned many times (one statement for many rows) is shared, and a clone of it is a
/// reference-count increment; a clone of owned SQL copies it.
#[derive(Clone)]
pub enum GkSqlText {
    /// Constant SQL: zero allocation.
    Static(&'static str),
    /// The SQL of one call, owned.
    Owned(GkCompactStr),
    /// Heap SQL, shared between its clones: two allocations (the text and the struct that counts its owners), then
    /// none per clone.
    Shared(GkArc<GkSqlString>),
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Making SQL text that is shared.
pub trait GkSharedSql: Intrusive + Sized {
    /// Puts `text` in shared storage.
    fn new(text: impl Into<Box<str>>) -> GkArc<Self>;
}

/// SQL text, from a borrowed one and as one.
pub trait GkSqlSource: Sized {
    /// Copies a borrowed `&str`.
    fn from_copy(sql: &str) -> Self;

    /// Copies a borrowed `&str` into shared storage, for SQL that will be cloned many times.
    fn shared(sql: &str) -> Self;

    /// The text.
    fn as_str(&self) -> &str;
}
