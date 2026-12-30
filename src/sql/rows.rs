//! The rows a statement gives, as values.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::helpers::refcount::intrusive_refcount;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use std::{fmt, ops::Deref};

// ============================================================================
// Rows Definition
// ============================================================================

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

impl fmt::Debug for GkSqliteRowRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(constants::GK_SQLITE_ROW_RECORD)
            .field(constants::COLUMN_NAMES, &*self.column_names)
            .field(constants::VALUES, &self.values)
            .finish()
    }
}
