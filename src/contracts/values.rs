//! The contracts of what a statement is given: its text and its parameters.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkArc, GkCompactStr, GkParamsFromIter, GkSqliteErrorEnum, GkSqliteParams, GkSqliteValue,
    Intrusive,
};
use rusqlite::{Connection, types::ToSql};

// ============================================================================
// Contract Definition
// ============================================================================

/// One value a statement can bind: numbers, `bool`, text, bytes, `Option` of these, `rusqlite`'s `Value`, and
/// references to them. Any other `ToSql` type, those of rusqlite's `chrono`, `uuid`, `serde_json`, `time`, `url` and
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

/// What the crate can tell of a statement: where it runs, and whether it writes.
pub trait GkSqlClassification {
    /// Returns true if the statement is transaction control: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` or
    /// `RELEASE`. It runs on the writer.
    fn is_explicit_transaction_sql(&self) -> bool;

    /// Returns true if the statement is a PRAGMA that belongs to the writer connection: one that sets or does
    /// something, or reads a setting of the writer.
    fn is_state_modifying_pragma(&self) -> bool;

    /// The answer [`is_readonly_statement`](Self::is_readonly_statement) gave on this thread, if it was asked before.
    fn cached_readonly(&self) -> Option<bool>;

    /// Whether the statement only reads, as SQLite says when it prepares it on `conn`. The answer is remembered for
    /// the thread.
    fn is_readonly_statement(&self, conn: &Connection) -> Result<bool, GkSqliteErrorEnum>;

    /// Whether every statement of a batch only reads. `false` too, without a look at it, for a batch that mentions
    /// `PRAGMA`, `ATTACH`, `DETACH` or `VACUUM`, or calls `last_insert_rowid()`, `changes()` or `total_changes()`.
    fn is_readonly_batch(&self, conn: &Connection) -> Result<bool, GkSqliteErrorEnum>;
}

/// A value from anything rusqlite can bind.
pub trait GkFromToSql: Sized {
    /// A parameter from anything rusqlite can bind, such as the types its `chrono`, `uuid` or `serde_json` features
    /// add, or a type of your own. The value is bound to an in-memory connection of the calling thread and read back,
    /// which costs a statement: a type with a [`GkParam`] implementation converts without it. A pointer
    /// (rusqlite's `pointer` and `array` features) is an error.
    fn from_to_sql(value: &impl ToSql) -> rusqlite::Result<Self>;
}

/// Building the parameters of a statement.
pub trait GkParamList: Sized {
    /// No parameters.
    fn new() -> Self;

    /// Parameters bound by name. A name carries its prefix, as in the SQL: `":id"`, `"@id"` or `"$id"`. A parameter
    /// of the statement that is not named here is bound to `NULL`; a name the statement lacks is an error.
    fn named<N: Into<GkCompactStr>>(pairs: impl IntoIterator<Item = (N, GkSqliteValue)>) -> Self;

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
        pairs: [(&str, rusqlite::Result<GkSqliteValue>); N],
    ) -> rusqlite::Result<Self>;

    /// Positional parameters from converted values: what [`gk_params!`](crate::gk_params) builds.
    #[doc(hidden)]
    fn try_positional<const N: usize>(
        values: [rusqlite::Result<GkSqliteValue>; N],
    ) -> rusqlite::Result<Self>;
}

/// Making the column names of a result set.
pub trait GkColumns: Intrusive + Sized {
    /// Shares `names` between the rows of one result set.
    fn new(names: Box<[GkCompactStr]>) -> GkArc<Self>;
}

/// Making SQL text that is shared.
pub trait GkSharedSql: Intrusive + Sized {
    /// Puts `text` in shared storage.
    fn new(text: impl Into<Box<str>>) -> GkArc<Self>;
}

/// SQL text, from a borrowed one and as one.
pub trait GkSqlSource: Sized {
    /// Copies a borrowed `&str`.
    fn from_copy(sql: &str) -> Self;

    /// Copies a borrowed `&str` into shared storage, for SQL that will be cloned many times.
    fn shared(sql: &str) -> Self;

    /// The text.
    fn as_str(&self) -> &str;
}
