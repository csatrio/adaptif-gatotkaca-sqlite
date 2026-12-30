//! The parameters of a statement.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::GkSqliteValue;
use std::borrow::Cow;

// ============================================================================
// Type Definition
// ============================================================================

/// Parameter storage for a statement.
///
/// Positional by default; [`named`](Self::named) (or [`gk_named_params!`](crate::gk_named_params)) binds by name.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct GkSqliteParams(
    pub Vec<GkSqliteValue>,
    /// For named parameters, the name of each value. Empty for positional ones.
    pub(crate) Box<[Cow<'static, str>]>,
);

/// Binds anything rusqlite's `ToSql` covers, through [`GkSqliteValue::from_to_sql`](crate::GkFromToSql::from_to_sql): `(GkToSql(id), "name")`.
#[derive(Debug, Clone, Copy)]
pub struct GkToSql<T>(pub T);

/// Positional parameters from an iterator, as rusqlite's `params_from_iter`.
pub struct GkParamsFromIter<I>(pub(crate) I);

// ============================================================================
// Contract Definition
// ============================================================================

/// One value a statement can bind: numbers, `bool`, text, bytes, `Option` of these, `rusqlite`'s `Value`, and
/// references to them. Any other `ToSql` type, those of rusqlite's `chrono`, `uuid`, `time`, `url` and
/// `jiff` features included, binds wrapped in [`GkToSql`](crate::GkToSql). A type of your own may implement this
/// instead. A conversion that fails comes back as the error of the call.
pub trait GkParam {
    /// The value, or why it cannot be bound.
    fn into_value(self) -> rusqlite::Result<GkSqliteValue>;
}

/// The parameters of a statement, as rusqlite's `Params`: `()`, a tuple of up to 16 values, an array, a slice or a
/// `Vec` of values, [`into_gk_params`](GkIntoParams::into_gk_params), the [`gk_params!`](crate::gk_params) and
/// [`gk_named_params!`](crate::gk_named_params) macros, or a built [`GkSqliteParams`]. Each value is a [`GkParam`].
pub trait GkParams {
    /// The parameters, or why one cannot be bound.
    fn into_params(self) -> rusqlite::Result<GkSqliteParams>;
}

/// Positional parameters from any iterator of values, as rusqlite's `params_from_iter`.
pub trait GkIntoParams: IntoIterator + Sized
where
    Self::Item: GkParam,
{
    /// The items, as the parameters of a statement.
    fn into_gk_params(self) -> GkParamsFromIter<Self>;
}

/// Building the parameters of a statement.
pub trait GkParamList: Sized {
    /// No parameters.
    fn new() -> Self;

    /// Parameters bound by name. A name carries its prefix, as in the SQL: `":id"`, `"@id"` or `"$id"`. A parameter
    /// of the statement that is not named here is bound to `NULL`; a name the statement lacks is an error.
    /// A name is a constant, which is not copied, or a `String`.
    fn named<N: Into<Cow<'static, str>>>(
        pairs: impl IntoIterator<Item = (N, GkSqliteValue)>,
    ) -> Self;

    /// Adds a positional value. Named parameters are built all at once with [`named`](Self::named): a value added to
    /// them has no name, and binding them then fails.
    fn push(&mut self, val: impl Into<GkSqliteValue>);

    /// The values, in the order they were added.
    fn as_slice(&self) -> &[GkSqliteValue];

    /// Positional parameters from values of any [`GkParam`] type; the first conversion that fails is the error.
    fn try_from_values<T: GkParam>(values: impl IntoIterator<Item = T>) -> rusqlite::Result<Self>;

    /// Named parameters from converted values: what [`gk_named_params!`](crate::gk_named_params) builds.
    #[doc(hidden)]
    fn try_named<const N: usize>(
        pairs: [(&'static str, rusqlite::Result<GkSqliteValue>); N],
    ) -> rusqlite::Result<Self>;

    /// Positional parameters from converted values: what [`gk_params!`](crate::gk_params) builds.
    #[doc(hidden)]
    fn try_positional<const N: usize>(
        values: [rusqlite::Result<GkSqliteValue>; N],
    ) -> rusqlite::Result<Self>;
}
