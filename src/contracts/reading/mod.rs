//! The way of a read: what `src/reading/` implements.

mod pool;
mod readers;

pub use pool::{GkDbAsyncRead, GkPooling, GkReadPool};
pub(crate) use readers::GkReaderTarget;
pub use readers::{GkReaders, GkSqliteReader};
