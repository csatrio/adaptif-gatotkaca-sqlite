//! The integration tests, one folder per category, in one binary: they run beside each other (cargo runs one binary after
//! another) and share the engine of `fixtures`, which is loaded once. A folder and a file are modules, so a filter takes
//! either: `parity::`, `writer::queue::`.
//!
//! Not in it: `process/`, whose tests each need a process to themselves, and `bench/`, the measurements.

mod fixtures;

mod api;
mod goals;
mod parity;
mod pool;
mod transactions;
mod writer;
