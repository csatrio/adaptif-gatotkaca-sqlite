// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::helpers::constants;
use crate::helpers::refcount::intrusive_refcount;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use std::{fmt, ops::Deref};

// ============================================================================
// Text Definition
// ============================================================================

/// Owned text: names, values and SQL.
pub type GkCompactStr = String;

// ============================================================================
// Shared SQL String Definition
// ============================================================================

/// Heap SQL text that counts its own owners, shared as `GkArc<GkSqlString>`.
pub struct GkSqlString {
    text: Box<str>,
    refs: GkCount,
}

intrusive_refcount!(GkSqlString);

impl GkSharedSql for GkSqlString {
    fn new(text: impl Into<Box<str>>) -> GkArc<Self> {
        Self {
            refs: GkCount::new(),
            text: text.into(),
        }
        .into_counted()
    }
}

impl Deref for GkSqlString {
    type Target = str;
    #[inline]
    fn deref(&self) -> &str {
        &self.text
    }
}

// ============================================================================
// SQL Text Definition
// ============================================================================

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

impl GkSqlSource for GkSqlText {
    #[inline]
    fn from_copy(sql: &str) -> Self {
        Self::Owned(sql.to_owned())
    }

    #[inline]
    fn shared(sql: &str) -> Self {
        Self::Shared(GkSqlString::new(sql))
    }

    #[inline]
    fn as_str(&self) -> &str {
        // BRANCH: static, owned or shared storage
        match self {
            Self::Static(s) => s,
            Self::Owned(s) => s,
            Self::Shared(s) => s,
        }
    }
}

impl fmt::Debug for GkSqlText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // BRANCH: the variant is part of the output, and the handle alone would print as a pointer
        let variant = match self {
            Self::Static(_) => constants::VARIANT_STATIC,
            Self::Owned(_) => constants::VARIANT_OWNED,
            Self::Shared(_) => constants::VARIANT_SHARED,
        };
        f.debug_tuple(variant).field(&self.as_str()).finish()
    }
}

impl Deref for GkSqlText {
    type Target = str;
    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl From<&'static str> for GkSqlText {
    #[inline]
    fn from(sql: &'static str) -> Self {
        Self::Static(sql)
    }
}

impl From<String> for GkSqlText {
    #[inline]
    fn from(sql: String) -> Self {
        Self::Owned(sql)
    }
}

impl From<GkArc<GkSqlString>> for GkSqlText {
    #[inline]
    fn from(sql: GkArc<GkSqlString>) -> Self {
        Self::Shared(sql)
    }
}
