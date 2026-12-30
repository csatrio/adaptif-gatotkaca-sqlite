//! The rows a statement gives, as values.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{GkCompactStr, GkSqliteValue, GkSqliteWriteOutcome};
use crate::{GkArc, GkCount, Intrusive};

// ============================================================================
// Type Definition
// ============================================================================

/// The column names of one result set, shared by its rows as `GkArc<GkColumnNames>`.
pub struct GkColumnNames {
    pub(crate) names: Box<[GkCompactStr]>,
    pub(crate) refs: GkCount,
}

/// What a statement run on the writer through `query_*` gave back: its rows, and, when it wrote (`INSERT ...
/// RETURNING`), what `execute` would have reported.
#[derive(Debug, Clone)]
pub struct GkSqliteRows {
    /// The write, as an `execute` of it reports it; `None` for a statement that only read.
    pub write: Option<GkSqliteWriteOutcome>,
    /// The rows, in the order SQLite gave them.
    pub records: Vec<GkSqliteRowRecord>,
}

/// One row, as values.
#[derive(Clone)]
pub struct GkSqliteRowRecord {
    /// The values, one for each column.
    pub values: Vec<GkSqliteValue>,
    /// The names of the columns, shared by the rows of the result set.
    pub column_names: GkArc<GkColumnNames>,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Making the column names of a result set.
pub trait GkColumns: Intrusive + Sized {
    /// Shares `names` between the rows of one result set.
    fn new(names: Box<[GkCompactStr]>) -> GkArc<Self>;
}
