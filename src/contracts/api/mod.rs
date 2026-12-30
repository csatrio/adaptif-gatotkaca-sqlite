//! The contracts of a database: what `src/api/` implements.

mod asynchronous;
mod connection;
mod database;
mod features;
mod statements;
mod transactions;

pub use asynchronous::{
    GkAsyncDatabase, GkAsyncGuard, GkAsyncSavepoint, GkAsyncSavepointGuard, GkAsyncStatements,
    GkAsyncTransaction, GkAsyncTransactionGuard, GkAsyncTransactions, GkBeginFuture, GkPooledReads,
    GkRowFuture, GkRowsFuture, GkSqliteFuture,
};
pub use connection::{
    GkConnectionAccess, GkConnectionSettings, GkConnectionState, GkPragmaStatements,
};
pub use database::{GkDatabase, GkSqliteDb};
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
pub use statements::{GkDatabaseStatements, GkStatements};
pub use transactions::{
    GkGuard, GkSavepoint, GkSavepointGuard, GkSessions, GkTransaction, GkTransactionGuard,
    GkTransactions,
};
