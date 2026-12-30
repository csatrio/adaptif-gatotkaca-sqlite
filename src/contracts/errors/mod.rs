//! The errors of the crate: `src/error.rs` implements them.

mod codes;
mod error;

pub(crate) use codes::GkPointerParameter;
pub use codes::{GkErrorCode, GkPanicError};
pub use error::{GkOptionalExtension, GkSqliteError, GkSqliteErrorEnum};
