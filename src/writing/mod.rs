//! The way of a write: the queue, the writer thread, the reply, and how each side waits.

pub mod caller;
pub mod queue;
pub mod reply;
pub(crate) mod spin;
pub mod writer;
