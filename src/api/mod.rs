//! The methods of `GkSqliteDb`, by kind: opening and closing, where a call runs, synchronous, async, rusqlite's `Connection`, and the guards.

pub(crate) mod async_api;
pub(crate) mod async_transaction;
pub(crate) mod connection_api;
pub(crate) mod database;
pub(crate) mod dispatch;
pub(crate) mod sync_api;
pub(crate) mod transaction_api;
