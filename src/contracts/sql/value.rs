//! One value, as SQLite stores it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::GkCompactStr;
use rusqlite::types::ToSql;

// ============================================================================
// Type Definition
// ============================================================================

/// Concrete SQL value.
#[derive(Debug, Clone, PartialEq)]
pub enum GkSqliteValue {
    /// `NULL`.
    Null,
    /// A 64-bit integer.
    Integer(i64),
    /// A 64-bit floating-point number.
    Real(f64),
    /// UTF-8 text.
    Text(GkCompactStr),
    /// Bytes.
    Blob(Vec<u8>),
}

// ============================================================================
// Contract Definition
// ============================================================================

/// A value from anything rusqlite can bind.
pub trait GkFromToSql: Sized {
    /// A parameter from anything rusqlite can bind, such as the types its `chrono`, `uuid` or `serde_json` features
    /// add, or a type of your own. The value is bound to an in-memory connection of the calling thread and read back,
    /// which costs a statement: a type with a [`GkParam`](crate::GkParam) implementation converts without it. A pointer
    /// (rusqlite's `pointer` and `array` features) is an error.
    fn from_to_sql(value: &impl ToSql) -> rusqlite::Result<Self>;
}
