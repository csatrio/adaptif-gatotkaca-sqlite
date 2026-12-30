//! The errors of the crate: `src/error.rs` implements them.

mod background;
mod codes;
mod error;

pub use background::{GkBackgroundErrors, GkErrorInbox};
pub(crate) use background::{GkReport, TO_ANYONE, TO_NOBODY};
pub use codes::GkErrorCode;
pub(crate) use codes::{GkPointerParameter, GkThreadNameHasNul};
pub use error::{
    GkErrorCause, GkErrorOrigin, GkOptionalExtension, GkSqliteError, GkSqliteErrorCode,
};
