// No inner attribute and no `//!` here: `tests/unit_suite.rs` takes this file in with `include!`, which allows neither.

// ============================================================================
// Import Definition
// ============================================================================

mod api;
pub mod contracts;
mod error;
mod error_codes;
mod helpers;
mod reading;
mod settings;
mod sql;
mod writing;

// Everything shared is in `contracts`, and at the root through it; the other modules hold only what is private.
// Inside the crate a module's path is `writer`, not `writing::writer`.
use api::{async_api, async_transaction, sync_api};
use reading::reader;
use settings::{config, setup};
use sql::router;
use writing::{queue, reply, spin, writer};

pub use adaptif_gatotkaca_arc::{GkArc, GkCount, Intrusive};
pub use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;
pub use adaptif_gatotkaca_utils::Backoff;
pub use contracts::*;
pub use rusqlite;
