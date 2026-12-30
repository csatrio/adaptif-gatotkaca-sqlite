//! The way of a read: each thread's own reader, and reads handed to a pool.

pub(crate) mod read_pool;
pub(crate) mod reader;
