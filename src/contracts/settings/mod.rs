//! What a database is opened with: what `src/settings/` implements.

mod config;
mod connection;
mod memory;
mod pragma;
mod thread;

pub use config::{
    GkConfiguration, GkConfigurationBuilder, GkSpinOptions, GkSqliteConfig, GkSqliteConfigBuilder,
};
pub(crate) use connection::GkConnectionSetup;
pub use connection::{
    GkConnectionCallback, GkConnectionHook, GkConnectionInit, GkConnectionOptions,
    GkConnectionRole, STATEMENT_CACHE_CAPACITY,
};
pub use memory::{GkBudget, GkMemoryBudget, GkMemorySizing};
pub use pragma::{
    GkJournalMode, GkLockingMode, GkPragmaError, GkPragmaKeyword, GkPragmaSet, GkPragmaValue,
    GkSqlitePragmas, GkSynchronous, GkTempStore,
};
pub use thread::{GkThreadOptions, GkThreadSettings};
