//! The contracts of the crate: every type and every trait it shares. A function or method that crosses the crate's
//! boundary is a method of a trait here, and is reached through it; the types carry the data. Each is at the crate's root
//! too, and has no other path.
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

mod api;
pub(crate) mod constants;
mod errors;
mod helpers;
mod reading;
mod settings;
mod sql;
mod writing;

pub use api::*;
pub use errors::*;
pub use helpers::*;
pub use reading::*;
pub use settings::*;
pub use sql::*;
pub use writing::*;
