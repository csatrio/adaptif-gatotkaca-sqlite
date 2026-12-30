//! The rows a statement gives, as values.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::counter::{GkSqliteValue, GkSqliteWriteOutcome};
use crate::helpers::{constants, refcount::intrusive_refcount};
use crate::sqltext::GkCompactStr;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use std::{fmt, ops::Deref};

// ============================================================================
// Rows Definition
// ============================================================================

/// The column names of one result set, shared by its rows as `GkArc<GkColumnNames>`.
pub struct GkColumnNames {
    names: Box<[GkCompactStr]>,
    refs: GkCount,
}

intrusive_refcount!(GkColumnNames);

impl GkColumns for GkColumnNames {
    fn new(names: Box<[GkCompactStr]>) -> GkArc<Self> {
        Self {
            refs: GkCount::new(),
            names,
        }
        .into_counted()
    }
}

impl Deref for GkColumnNames {
    type Target = [GkCompactStr];
    #[inline]
    fn deref(&self) -> &[GkCompactStr] {
        &self.names
    }
}

impl fmt::Debug for GkColumnNames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.names, f)
    }
}

/// What a statement run on the writer through `query_*` gave back: its rows, and, when it wrote (`INSERT ...
/// RETURNING`), what `execute` would have reported.
#[derive(Debug, Clone)]
pub struct GkSqliteRows {
    /// The write, as an `execute` of it reports it; `None` for a statement that only read.
    pub write: Option<GkSqliteWriteOutcome>,
    pub records: Vec<GkSqliteRowRecord>,
}

#[derive(Clone)]
pub struct GkSqliteRowRecord {
    pub values: Vec<GkSqliteValue>,
    pub column_names: GkArc<GkColumnNames>,
}

impl fmt::Debug for GkSqliteRowRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(constants::GK_SQLITE_ROW_RECORD)
            .field(constants::COLUMN_NAMES, &*self.column_names)
            .field(constants::VALUES, &self.values)
            .finish()
    }
}
