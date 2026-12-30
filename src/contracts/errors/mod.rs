//! The errors of the crate: `src/error.rs` and `src/error_codes.rs` implement them.

mod background;
mod codes;
mod error;

pub use background::{GkBackgroundErrors, GkErrorInbox};
pub(crate) use background::{GkReport, TO_ANYONE, TO_NOBODY};
pub use codes::GkErrorCode;
pub(crate) use codes::{GkPointerParameter, GkThreadNameHasNul};
pub(crate) use error::{GkErrorCause, GkFault};
pub use error::{GkErrorInfo, GkOptionalExtension, GkSqliteError, GkSqliteErrorCode};
