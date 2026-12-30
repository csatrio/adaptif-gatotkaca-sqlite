//! What the tests of the suite share: a folder in memory, a database of a test's own, waits with a deadline, and one
//! engine that is loaded once for the whole run.
//!
//! [`shared`] is for a test that only reads, or writes to tables of its own name. Any other opens its own with [`open`]
//! or [`open_with`]: one that begins a transaction or a session (it holds the one writer, and every other test with
//! it), sets anything, registers or attaches anything, counts what the connection has done (`changes()` in SQL,
//! commits), needs the writer idle, or closes the database. That costs about a millisecond.

mod child;
mod databases;
mod engine;
mod folder;
mod waits;

pub use child::in_child;
pub use databases::{int, ints, open, open_in, open_with};
pub use engine::shared;
pub use folder::tempdir;
pub use waits::block_on;
