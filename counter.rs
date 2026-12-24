// ============================================================================
// Import Definition
// ============================================================================

pub use compact_str::CompactString;
pub type GkCompactStr = CompactString;
use crate::refcount::intrusive_refcount;
use adaptif_gatotkaca_threadpool::{GkArc, GkCount};
use rusqlite::types::{Assign, FromSql, FromSqlError, FromSqlResult, Null, ToSql, Value, ValueRef};
use rusqlite::{Connection, ParamsFromIter, Statement, params_from_iter};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

// ============================================================================
// Concrete SQL Parameter Values
// ============================================================================

/// Concrete SQL value with Small-String Optimization (SSO).
/// Strings up to 24 bytes require zero heap allocation.
#[derive(Debug, Clone, PartialEq)]
pub enum GkSqliteValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(GkCompactStr),
    Blob(SmallVec<[u8; 24]>),
}

impl ToSql for GkSqliteValue {
    fn to_sql(&self, to: Assign<'_>) -> rusqlite::Result<()> {
        // BRANCH: Match and assign the value
        match self {
            Self::Null => to.assign_null(),
            Self::Integer(i) => to.assign_int(*i),
            Self::Real(f) => to.assign_real(*f),
            Self::Text(s) => to.assign_transient_text(s.as_str()),
            Self::Blob(b) => to.assign_transient_blob(b.as_slice()),
        }
    }
}

impl FromSql for GkSqliteValue {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        // BRANCH: Match and parse column value
        match value {
            ValueRef::Null => Ok(Self::Null),
            ValueRef::Integer(i) => Ok(Self::Integer(i)),
            ValueRef::Real(f) => Ok(Self::Real(f)),
            ValueRef::Text(s) => {
                let s_str =
                    crate::sqlscan::utf8(s).map_err(|e| FromSqlError::Other(Box::new(e)))?;
                Ok(Self::Text(GkCompactStr::new(s_str)))
            }
            ValueRef::Blob(b) => Ok(Self::Blob(SmallVec::from_slice(b))),
        }
    }
}

/// The integer types SQLite holds without loss, with `bool` as 0 or 1: those rusqlite binds without a feature.
macro_rules! integer_values {
    ($($int:ty),+) => {$(
        impl From<$int> for GkSqliteValue {
            fn from(v: $int) -> Self {
                Self::Integer(v as i64)
            }
        }
    )+};
}

integer_values!(bool, i8, i16, i32, i64, isize, u8, u16, u32);

/// The unsigned integers that may not fit in SQLite's `i64`. One that does not is an error, as rusqlite's
/// `fallible_uint` feature makes it, instead of a negative number.
macro_rules! fallible_integer_values {
    ($($int:ty),+) => {$(
        impl TryFrom<$int> for GkSqliteValue {
            type Error = rusqlite::Error;

            fn try_from(v: $int) -> Result<Self, Self::Error> {
                i64::try_from(v)
                    .map(Self::Integer)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
            }
        }
    )+};
}

fallible_integer_values!(u64, usize);

impl From<f64> for GkSqliteValue {
    fn from(v: f64) -> Self {
        Self::Real(v)
    }
}

impl From<f32> for GkSqliteValue {
    fn from(v: f32) -> Self {
        Self::Real(f64::from(v))
    }
}

impl From<&str> for GkSqliteValue {
    fn from(v: &str) -> Self {
        Self::Text(GkCompactStr::new(v))
    }
}

impl From<String> for GkSqliteValue {
    fn from(v: String) -> Self {
        Self::Text(GkCompactStr::new(v))
    }
}

impl From<GkCompactStr> for GkSqliteValue {
    fn from(v: GkCompactStr) -> Self {
        Self::Text(v)
    }
}

impl From<&String> for GkSqliteValue {
    fn from(v: &String) -> Self {
        Self::Text(GkCompactStr::new(v))
    }
}

impl From<Box<str>> for GkSqliteValue {
    fn from(v: Box<str>) -> Self {
        Self::Text(GkCompactStr::new(v))
    }
}

impl From<Cow<'_, str>> for GkSqliteValue {
    fn from(v: Cow<'_, str>) -> Self {
        Self::Text(GkCompactStr::new(v))
    }
}

impl From<&[u8]> for GkSqliteValue {
    fn from(v: &[u8]) -> Self {
        Self::Blob(SmallVec::from_slice(v))
    }
}

impl<const N: usize> From<&[u8; N]> for GkSqliteValue {
    fn from(v: &[u8; N]) -> Self {
        Self::Blob(SmallVec::from_slice(v))
    }
}

impl From<Vec<u8>> for GkSqliteValue {
    fn from(v: Vec<u8>) -> Self {
        Self::Blob(SmallVec::from_vec(v))
    }
}

impl From<SmallVec<[u8; 24]>> for GkSqliteValue {
    fn from(v: SmallVec<[u8; 24]>) -> Self {
        Self::Blob(v)
    }
}

impl From<Null> for GkSqliteValue {
    fn from(_: Null) -> Self {
        Self::Null
    }
}

impl<T: Into<GkSqliteValue>> From<Option<T>> for GkSqliteValue {
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Null, Into::into)
    }
}

impl From<Value> for GkSqliteValue {
    fn from(v: Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Integer(i) => Self::Integer(i),
            Value::Real(f) => Self::Real(f),
            Value::Text(s) => Self::from(s),
            Value::Blob(b) => Self::from(b),
        }
    }
}

/// What `sqlite3_value_subtype` says of a value bound with `sqlite3_bind_pointer` (`'p'`). SQL reads such a value as
/// `NULL`.
const POINTER_SUBTYPE: i64 = b'p' as i64;

thread_local! {
    /// The connection [`GkSqliteValue::from_to_sql`] binds on, opened at a thread's first use and closed when the
    /// thread exits. It holds no statement and no value between calls.
    static SCRATCH: Cell<Option<Connection>> = const { Cell::new(None) };
}

/// Binds `value` to a statement of `scratch` and reads back what SQLite got.
fn read_back(scratch: &Connection, value: &impl ToSql) -> rusqlite::Result<GkSqliteValue> {
    // Prepared anew each time: dropping the statement frees what was bound to it.
    let mut stmt = scratch.prepare("SELECT ?1, subtype(?1)")?;
    stmt.raw_bind_parameter(1, value)?;
    let mut rows = stmt.raw_query();
    let row = rows.next()?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if row.get::<_, i64>(1)? == POINTER_SUBTYPE {
        return Err(rusqlite::Error::ToSqlConversionFailure(
            "this parameter is a pointer, not a plain SQL value".into(),
        ));
    }
    Ok(GkSqliteValue::column_result(row.get_ref(0)?)?)
}

impl GkSqliteValue {
    /// A parameter from anything rusqlite can bind, such as the types its `chrono`, `uuid` or `serde_json` features
    /// add, or a type of your own. The value is bound to an in-memory connection of the calling thread and read back,
    /// which costs a statement: a type with a [`GkParam`] implementation converts without it. A pointer
    /// (rusqlite's `pointer` and `array` features) is an error.
    pub fn from_to_sql(value: &impl ToSql) -> rusqlite::Result<Self> {
        // Taken, not borrowed: a `to_sql` that comes back here gets a connection of its own. `try_with` fails only
        // while the thread is exiting.
        let scratch = match SCRATCH.try_with(Cell::take) {
            Ok(Some(scratch)) => scratch,
            _ => Connection::open_in_memory()?,
        };
        let read = read_back(&scratch, value);
        let _ = SCRATCH.try_with(|slot| slot.set(Some(scratch)));
        read
    }
}

/// Zero-allocation parameter storage for <= 4 parameters (covers ~90% of OLTP queries, inline < 140 bytes),
/// with standard library drop/move semantics via SmallVec and transparent spill for larger queries.
///
/// Positional by default; [`named`](Self::named) (or [`gk_named_params!`](crate::gk_named_params)) binds by name.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct GkSqliteParams(
    pub SmallVec<[GkSqliteValue; 4]>,
    /// For named parameters, the name of each value. Empty for positional ones.
    Box<[GkCompactStr]>,
);

impl std::ops::Deref for GkSqliteParams {
    type Target = [GkSqliteValue];
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for GkSqliteParams {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl GkSqliteParams {
    #[inline(always)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Parameters bound by name. A name carries its prefix, as in the SQL: `":id"`, `"@id"` or `"$id"`. A parameter
    /// of the statement that is not named here is bound to `NULL`; a name the statement lacks is an error.
    pub fn named<N: Into<GkCompactStr>>(
        pairs: impl IntoIterator<Item = (N, GkSqliteValue)>,
    ) -> Self {
        let mut values = SmallVec::new();
        let mut names = Vec::new();
        for (name, value) in pairs {
            values.push(value);
            names.push(name.into());
        }
        Self(values, names.into_boxed_slice())
    }

    /// Adds a positional value. Named parameters are built all at once with [`named`](Self::named): a value added to
    /// them has no name, and binding them then fails.
    #[inline(always)]
    pub fn push(&mut self, val: impl Into<GkSqliteValue>) {
        self.0.push(val.into());
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[GkSqliteValue] {
        self.0.as_slice()
    }

    /// The values in the order of the parameters of `stmt`.
    pub(crate) fn bound_to(
        &self,
        stmt: &Statement<'_>,
    ) -> rusqlite::Result<ParamsFromIter<SmallVec<[&GkSqliteValue; 8]>>> {
        // BRANCH: positional, where rusqlite checks that the count is right
        if self.1.is_empty() {
            return Ok(params_from_iter(self.0.iter().collect()));
        }
        if self.1.len() != self.0.len() {
            return Err(rusqlite::Error::InvalidParameterCount(
                self.0.len(),
                self.1.len(),
            ));
        }
        let mut bound = SmallVec::from_elem(&GkSqliteValue::Null, stmt.parameter_count());
        for (name, value) in self.1.iter().zip(&self.0) {
            let index = stmt
                .parameter_index(name)?
                .ok_or_else(|| rusqlite::Error::InvalidParameterName(name.to_string()))?;
            bound[index - 1] = value;
        }
        Ok(params_from_iter(bound))
    }
}

// ============================================================================
// Parameter Conversion Definition
// ============================================================================

/// One value a statement can bind: numbers, `bool`, text, bytes, `Option` of these, `rusqlite`'s `Value`, and
/// references to them. Any other `ToSql` type, those of rusqlite's `chrono`, `uuid`, `serde_json`, `time`, `url` and
/// `jiff` features included, binds wrapped in [`GkToSql`]. A type of your own may implement this instead. A conversion
/// that fails comes back as the error of the call.
pub trait GkParam {
    fn into_value(self) -> rusqlite::Result<GkSqliteValue>;
}

/// Binds anything rusqlite's `ToSql` covers, through [`GkSqliteValue::from_to_sql`]: `(GkToSql(id), "name")`.
#[derive(Debug, Clone, Copy)]
pub struct GkToSql<T>(pub T);

impl<T: ToSql> GkParam for GkToSql<T> {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        GkSqliteValue::from_to_sql(&self.0)
    }
}

impl<T: GkParam + Clone> GkParam for &T {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        self.clone().into_value()
    }
}

impl<T: GkParam> GkParam for Option<T> {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        self.map_or(Ok(GkSqliteValue::Null), GkParam::into_value)
    }
}

/// The types that convert without fail, through `From`.
macro_rules! plain_params {
    ($($ty:ty),+) => {$(
        impl GkParam for $ty {
            #[inline]
            fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
                Ok(GkSqliteValue::from(self))
            }
        }
    )+};
}

plain_params!(
    GkSqliteValue,
    Value,
    Null,
    bool,
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    f32,
    f64
);
plain_params!(&str, String, Box<str>, Cow<'_, str>, GkCompactStr);
plain_params!(&[u8], Vec<u8>, SmallVec<[u8; 24]>);

impl<const N: usize> GkParam for [u8; N] {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        Ok(GkSqliteValue::from(&self))
    }
}

impl GkParam for Cow<'_, [u8]> {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        Ok(GkSqliteValue::from(self.as_ref()))
    }
}

impl GkParam for ValueRef<'_> {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        Ok(GkSqliteValue::column_result(self)?)
    }
}

/// The integers that may not fit in SQLite's `i64`.
macro_rules! fallible_params {
    ($($ty:ty),+) => {$(
        impl GkParam for $ty {
            #[inline]
            fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
                i64::try_from(self)
                    .map(GkSqliteValue::Integer)
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
            }
        }
    )+};
}

fallible_params!(isize, u64, usize);

/// The non-zero integers, as the integers they hold.
macro_rules! non_zero_params {
    ($($ty:ident),+) => {$(
        impl GkParam for std::num::$ty {
            #[inline]
            fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
                self.get().into_value()
            }
        }
    )+};
}

non_zero_params!(
    NonZeroI8,
    NonZeroI16,
    NonZeroI32,
    NonZeroI64,
    NonZeroIsize,
    NonZeroU8,
    NonZeroU16,
    NonZeroU32,
    NonZeroU64,
    NonZeroUsize
);

/// As rusqlite stores it: 16 big-endian bytes with the sign bit flipped, so that the blobs sort as the numbers do.
#[cfg(feature = "i128_blob")]
impl GkParam for i128 {
    #[inline]
    fn into_value(self) -> rusqlite::Result<GkSqliteValue> {
        Ok(GkSqliteValue::from(&(self ^ (1_i128 << 127)).to_be_bytes()))
    }
}

#[cfg(feature = "i128_blob")]
non_zero_params!(NonZeroI128);

/// The parameters of a statement, as rusqlite's `Params`: `()`, a tuple of up to 16 values, an array, a slice or a
/// `Vec` of values, [`gk_params_from_iter`], the [`gk_params!`](crate::gk_params) and
/// [`gk_named_params!`](crate::gk_named_params) macros, or a built [`GkSqliteParams`]. Each value is a [`GkParam`].
pub trait GkParams {
    fn into_params(self) -> rusqlite::Result<GkSqliteParams>;
}

impl GkParams for GkSqliteParams {
    #[inline(always)]
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        Ok(self)
    }
}

impl GkParams for &GkSqliteParams {
    #[inline]
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        Ok(self.clone())
    }
}

/// What the macros give: the conversion of every value, or the first that failed.
impl GkParams for rusqlite::Result<GkSqliteParams> {
    #[inline(always)]
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        self
    }
}

impl GkParams for () {
    #[inline(always)]
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        Ok(GkSqliteParams::new())
    }
}

/// Tuples of up to 16 values, as far as rusqlite takes them.
macro_rules! tuple_params {
    ($($ty:ident $value:ident),+) => {
        impl<$($ty: GkParam),+> GkParams for ($($ty,)+) {
            #[inline]
            fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
                let ($($value,)+) = self;
                Ok(GkSqliteParams::from(SmallVec::<[GkSqliteValue; 4]>::from_iter([
                    $($value.into_value()?),+
                ])))
            }
        }
    };
}

tuple_params!(A a);
tuple_params!(A a, B b);
tuple_params!(A a, B b, C c);
tuple_params!(A a, B b, C c, D d);
tuple_params!(A a, B b, C c, D d, E e);
tuple_params!(A a, B b, C c, D d, E e, F f);
tuple_params!(A a, B b, C c, D d, E e, F f, G g);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j, K k);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j, K k, L l);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j, K k, L l, M m);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j, K k, L l, M m, N n);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j, K k, L l, M m, N n, O o);
tuple_params!(A a, B b, C c, D d, E e, F f, G g, H h, I i, J j, K k, L l, M m, N n, O o, P p);

impl<T: GkParam, const N: usize> GkParams for [T; N] {
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        GkSqliteParams::try_from_values(self)
    }
}

impl<T: GkParam + Clone> GkParams for &[T] {
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        GkSqliteParams::try_from_values(self)
    }
}

impl<T: GkParam> GkParams for Vec<T> {
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        GkSqliteParams::try_from_values(self)
    }
}

/// Positional parameters from an iterator, as rusqlite's `params_from_iter`.
pub struct GkParamsFromIter<I>(I);

/// Positional parameters from any iterator of values, as rusqlite's `params_from_iter`.
#[inline]
pub fn gk_params_from_iter<I>(iter: I) -> GkParamsFromIter<I>
where
    I: IntoIterator,
    I::Item: GkParam,
{
    GkParamsFromIter(iter)
}

impl<I> GkParams for GkParamsFromIter<I>
where
    I: IntoIterator,
    I::Item: GkParam,
{
    fn into_params(self) -> rusqlite::Result<GkSqliteParams> {
        GkSqliteParams::try_from_values(self.0)
    }
}

impl GkSqliteParams {
    /// Positional parameters from values of any [`GkParam`] type; the first conversion that fails is the error.
    pub fn try_from_values<T: GkParam>(
        values: impl IntoIterator<Item = T>,
    ) -> rusqlite::Result<Self> {
        values
            .into_iter()
            .map(GkParam::into_value)
            .collect::<rusqlite::Result<SmallVec<[GkSqliteValue; 4]>>>()
            .map(Self::from)
    }

    /// Named parameters from converted values: what [`gk_named_params!`](crate::gk_named_params) builds.
    #[doc(hidden)]
    pub fn try_named<const N: usize>(
        pairs: [(&str, rusqlite::Result<GkSqliteValue>); N],
    ) -> rusqlite::Result<Self> {
        let mut values = SmallVec::new();
        let mut names = Vec::with_capacity(N);
        for (name, value) in pairs {
            values.push(value?);
            names.push(GkCompactStr::new(name));
        }
        Ok(Self(values, names.into_boxed_slice()))
    }

    /// Positional parameters from converted values: what [`gk_params!`](crate::gk_params) builds.
    #[doc(hidden)]
    pub fn try_positional<const N: usize>(
        values: [rusqlite::Result<GkSqliteValue>; N],
    ) -> rusqlite::Result<Self> {
        values
            .into_iter()
            .collect::<rusqlite::Result<SmallVec<[GkSqliteValue; 4]>>>()
            .map(Self::from)
    }
}

/// Positional parameters of any number and mix of types, as rusqlite's `params!`. Each value is a [`GkParam`]; the
/// result is a `rusqlite::Result<GkSqliteParams>`, which every method takes as it is.
#[macro_export]
macro_rules! gk_params {
    ($($value:expr),* $(,)?) => {
        $crate::GkSqliteParams::try_positional([$($crate::GkParam::into_value($value)),*])
    };
}

/// Named parameters, as rusqlite's `named_params!`: `gk_named_params! { ":id": 1, ":name": "ann" }`. Each value is a
/// [`GkParam`]; the result is a `rusqlite::Result<GkSqliteParams>`, which every method takes as it is.
#[macro_export]
macro_rules! gk_named_params {
    () => {
        ::std::result::Result::<$crate::GkSqliteParams, $crate::rusqlite::Error>::Ok(
            $crate::GkSqliteParams::new(),
        )
    };
    ($($name:literal: $value:expr),+ $(,)?) => {
        $crate::GkSqliteParams::try_named([$(($name, $crate::GkParam::into_value($value))),+])
    };
}

impl From<SmallVec<[GkSqliteValue; 4]>> for GkSqliteParams {
    #[inline(always)]
    fn from(v: SmallVec<[GkSqliteValue; 4]>) -> Self {
        Self(v, Box::default())
    }
}

impl From<Vec<GkSqliteValue>> for GkSqliteParams {
    #[inline(always)]
    fn from(v: Vec<GkSqliteValue>) -> Self {
        Self::from(SmallVec::<[GkSqliteValue; 4]>::from_vec(v))
    }
}

impl<T: Into<GkSqliteValue>> FromIterator<T> for GkSqliteParams {
    fn from_iter<I: IntoIterator<Item = T>>(values: I) -> Self {
        Self::from(
            values
                .into_iter()
                .map(Into::into)
                .collect::<SmallVec<[GkSqliteValue; 4]>>(),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GkSqliteWriteOutcome {
    /// Number of rows modified by the write statement
    pub rows: usize,
    /// The write's sequence token: strictly increasing, never handed out twice. Once `last_committed()` has reached
    /// it, the write is settled: committed, or (inside a transaction that was rolled back) known not to be
    pub seq: u64,
    /// Last inserted row ID on the writer connection
    pub last_insert_rowid: i64,
}

// ============================================================================
// Atomic Commit Counter
// ============================================================================

/// Atomic counter of the highest sequence number that is settled: its `COMMIT` has returned, or the transaction it
/// was numbered in is rolled back. It never goes back. The database and the writer thread
/// share it as `GkArc<GkSqliteCommitCounter>`.
#[derive(Debug)]
pub struct GkSqliteCommitCounter {
    value: AtomicU64,
    refs: GkCount,
}

intrusive_refcount!(GkSqliteCommitCounter);

impl GkSqliteCommitCounter {
    pub fn new(initial: u64) -> GkArc<Self> {
        Self {
            refs: GkCount::new(),
            value: AtomicU64::new(initial),
        }
        .into_counted()
    }

    #[inline(always)]
    pub fn load(&self, ordering: Ordering) -> u64 {
        self.value.load(ordering)
    }

    #[inline(always)]
    pub fn store(&self, val: u64, ordering: Ordering) {
        self.value.store(val, ordering);
    }
}
