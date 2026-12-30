//! The values a pragma can have. `pragma` re-exports them.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;

// ============================================================================
// Values Definition
// ============================================================================

impl GkPragmaKeyword for GkJournalMode {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per mode
        match self {
            Self::Wal => constants::WAL,
            Self::Delete => constants::DELETE,
            Self::Truncate => constants::TRUNCATE,
            Self::Persist => constants::PERSIST,
            Self::Memory => constants::MEMORY,
            Self::Off => constants::OFF,
        }
    }
}

impl GkPragmaKeyword for GkSynchronous {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per level
        match self {
            Self::Off => constants::OFF,
            Self::Normal => constants::NORMAL,
            Self::Full => constants::FULL,
            Self::Extra => constants::EXTRA,
        }
    }
}

impl GkPragmaKeyword for GkTempStore {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per store
        match self {
            Self::Default => constants::DEFAULT,
            Self::File => constants::FILE,
            Self::Memory => constants::MEMORY,
        }
    }
}

impl GkPragmaKeyword for GkLockingMode {
    fn as_str(&self) -> &'static str {
        // BRANCH: one keyword per mode
        match self {
            Self::Normal => constants::NORMAL,
            Self::Exclusive => constants::EXCLUSIVE,
        }
    }
}
