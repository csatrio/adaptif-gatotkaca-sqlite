//! The errors of the crate: `src/error.rs` implements them.

mod background;
mod codes;
mod error;

pub use background::{GkBackgroundError, GkBackgroundErrors, GkErrorInbox};
pub(crate) use codes::GkPointerParameter;
pub use codes::{GkErrorCode, GkPanicError};
pub use error::{GkOptionalExtension, GkSqliteError, GkSqliteErrorEnum};
