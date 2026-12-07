// ============================================================================
// Import Definition
// ============================================================================

use crate::refcount::intrusive_refcount;
use adaptif_gatotkaca_utils::GkRefCounted;
use std::{fmt, ops::Deref, sync::atomic::AtomicU32};

// ============================================================================
// Shared SQL String Definition
// ============================================================================

/// Heap SQL text that counts its own owners, shared as `GkRefCounted<GkSqlString>`.
pub struct GkSqlString {
    refs: AtomicU32,
    text: Box<str>,
}

intrusive_refcount!(GkSqlString);

impl GkSqlString {
    pub fn new(text: impl Into<Box<str>>) -> GkRefCounted<Self> {
        Self {
            refs: AtomicU32::new(0),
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

/// SQL text handed to the engine. A `&'static str` is carried as is (no copy, no allocation); anything
/// else is copied once and shared. Cloning is at most a reference-count increment.
#[derive(Clone)]
pub enum GkSqlText {
    /// Constant SQL: zero allocation.
    Static(&'static str),
    /// Heap SQL, shared between the caller, the queue and the statement lookups.
    Shared(GkRefCounted<GkSqlString>),
}

impl GkSqlText {
    /// Copies a borrowed `&str` into shared storage: two allocations (the text and the struct that counts its owners),
    /// which a `&'static str` avoids.
    #[inline]
    pub fn from_copy(sql: &str) -> Self {
        Self::Shared(GkSqlString::new(sql))
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        // BRANCH: static or shared storage
        match self {
            Self::Static(s) => s,
            Self::Shared(s) => s,
        }
    }
}

impl fmt::Debug for GkSqlText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // BRANCH: the variant is part of the output, and the handle alone would print as a pointer
        let variant = match self {
            Self::Static(_) => "Static",
            Self::Shared(_) => "Shared",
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
        Self::Shared(GkSqlString::new(sql))
    }
}

impl From<GkRefCounted<GkSqlString>> for GkSqlText {
    #[inline]
    fn from(sql: GkRefCounted<GkSqlString>) -> Self {
        Self::Shared(sql)
    }
}
