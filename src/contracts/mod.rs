//! The contracts of the crate: every function and method that crosses its boundary is a method of a trait here, and is
//! reached through it. The types are in the other modules, and only carry data; what they can do is said here.
//!
//! Bring them into scope together:
//!
//! ```
//! use adaptif_gatotkaca_sqlite::{GkSqliteConfig, GkSqliteDb, contracts::*};
//!
//! let db = GkSqliteDb::open(":memory:", GkSqliteConfig::default())?;
//! db.execute("CREATE TABLE t (x INTEGER)", ())?;
//! # Ok::<(), adaptif_gatotkaca_sqlite::GkSqliteErrorEnum>(())
//! ```
//!
//! Code that takes a contract instead of a type runs on every type that keeps it. This inserts through a database, a
//! transaction or a savepoint:
//!
//! ```
//! use adaptif_gatotkaca_sqlite::{GkSqliteErrorEnum, contracts::GkStatements};
//!
//! fn add(to: &impl GkStatements, x: i64) -> Result<i64, GkSqliteErrorEnum> {
//!     to.execute_insert("INSERT INTO t (x) VALUES (?1)", (x,))
//! }
//! ```

#![deny(missing_docs)]

mod asynchronous;
mod connection;
mod database;
mod errors;
mod features;
mod maps;
mod reading;
mod settings;
mod statements;
mod transactions;
mod values;
mod writer;

pub use asynchronous::{
    GkAsyncDatabase, GkAsyncGuard, GkAsyncSavepointGuard, GkAsyncStatements,
    GkAsyncTransactionGuard, GkAsyncTransactions, GkDbAsyncRead, GkPooledReads, GkPooling,
};
pub use connection::{
    GkConnectionAccess, GkConnectionSettings, GkConnectionState, GkPragmaStatements,
};
pub use database::GkDatabase;
pub use errors::{GkErrorCode, GkOptionalExtension};
#[cfg(feature = "backup")]
pub use features::GkBackups;
#[cfg(feature = "blob")]
pub use features::GkBlobs;
#[cfg(feature = "collation")]
pub use features::GkCollations;
#[cfg(feature = "load_extension")]
pub use features::GkExtensions;
#[cfg(feature = "hooks")]
pub use features::GkHooks;
#[cfg(feature = "limits")]
pub use features::GkLimits;
#[cfg(feature = "preupdate_hook")]
pub use features::GkPreupdateHook;
#[cfg(feature = "serialize")]
pub use features::GkSerialization;
#[cfg(feature = "functions")]
pub use features::GkSqlFunctions;
#[cfg(feature = "trace")]
pub use features::GkTracing;
#[cfg(feature = "window")]
pub use features::GkWindowFunctions;
pub use maps::GkU64Map;
pub use reading::GkReaders;
pub use settings::{
    GkBudget, GkConfiguration, GkConfigurationBuilder, GkConnectionCallback, GkConnectionInit,
    GkPragmaKeyword, GkPragmaSet, GkThreadSettings,
};
pub use statements::{GkDatabaseStatements, GkStatements};
pub use transactions::{GkGuard, GkSavepointGuard, GkSessions, GkTransactionGuard, GkTransactions};
pub use values::{
    GkColumns, GkFromToSql, GkIntoParams, GkParam, GkParamList, GkParams, GkSharedSql,
    GkSqlClassification, GkSqlSource,
};
pub use writer::{
    GkCaller, GkCommitCounter, GkQueueConfiguration, GkQueueReceiver, GkQueueSender,
    GkReplyReceive, GkReplySend, GkWriterBody, GkWriterControl, GkWriterHandle,
};
