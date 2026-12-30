//! The errors of the crate: declared here, and unlike the other contracts implemented here too.

mod background;
pub(crate) mod error;
mod error_codes;

pub use background::{GkBackgroundErrors, GkErrorInbox};
pub(crate) use background::{TO_ANYONE, TO_NOBODY};
pub(crate) use error::{GkErrorCause, GkPointerParameter, GkThreadNameHasNul};
pub use error::{GkErrorInfo, GkOptionalExtension, GkSqliteError};
pub use error_codes::{GkErrorCode, GkSqliteErrorCode};
