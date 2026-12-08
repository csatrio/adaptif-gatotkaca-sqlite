// ============================================================================
// Import Definition
// ============================================================================

pub use compact_str::CompactString;
pub type GkCompactStr = CompactString;
use crate::refcount::intrusive_refcount;
use adaptif_gatotkaca_utils::GkRefCounted;
use rusqlite::types::{
    FromSql, FromSqlError, FromSqlResult, Null, ToSql, ToSqlOutput, Value, ValueRef,
};
use rusqlite::{ParamsFromIter, Statement, params_from_iter};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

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
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        // BRANCH: Match and convert value reference
        match self {
            Self::Null => Ok(ToSqlOutput::from(Null)),
            Self::Integer(i) => Ok(ToSqlOutput::from(*i)),
            Self::Real(f) => Ok(ToSqlOutput::from(*f)),
            Self::Text(s) => Ok(ToSqlOutput::from(s.as_str())),
            Self::Blob(b) => Ok(ToSqlOutput::from(b.as_slice())),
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

impl From<Null> for GkSqliteValue {
    fn from(_: Null) -> Self {
        Self::Null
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

impl GkSqliteValue {
    /// A parameter from anything rusqlite can bind, such as the types its `chrono`, `uuid` or `serde_json` features
    /// add.
    pub fn from_to_sql(value: &impl ToSql) -> rusqlite::Result<Self> {
        match value.to_sql()? {
            ToSqlOutput::Borrowed(borrowed) => Ok(Self::column_result(borrowed)?),
            ToSqlOutput::Owned(owned) => Ok(Self::from(owned)),
            // Kinds that rusqlite's features add and that are not a value, such as a zeroed blob.
            _ => Err(rusqlite::Error::ToSqlConversionFailure(
                "this parameter is not a plain SQL value".into(),
            )),
        }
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

impl<T: Into<GkSqliteValue>> From<Option<T>> for GkSqliteValue {
    fn from(v: Option<T>) -> Self {
        v.map_or(Self::Null, Into::into)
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
        let names = pairs
            .into_iter()
            .map(|(name, value)| {
                values.push(value);
                name.into()
            })
            .collect();
        Self(values, names)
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

/// Positional parameters of any number and mix of types, as rusqlite's `params!`.
#[macro_export]
macro_rules! gk_params {
    ($($value:expr),* $(,)?) => {
        <$crate::GkSqliteParams as ::std::iter::FromIterator<$crate::GkSqliteValue>>::from_iter(
            [$($crate::GkSqliteValue::from($value)),*],
        )
    };
}

/// Named parameters, as rusqlite's `named_params!`: `gk_named_params! { ":id": 1, ":name": "ann" }`.
#[macro_export]
macro_rules! gk_named_params {
    () => {
        $crate::GkSqliteParams::new()
    };
    ($($name:literal: $value:expr),+ $(,)?) => {
        $crate::GkSqliteParams::named([$(($name, $crate::GkSqliteValue::from($value))),+])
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

impl From<()> for GkSqliteParams {
    #[inline(always)]
    fn from(_: ()) -> Self {
        Self::new()
    }
}

/// Tuples of up to 16 values, as far as rusqlite takes them.
macro_rules! tuple_params {
    ($($ty:ident $value:ident),+) => {
        impl<$($ty: Into<GkSqliteValue>),+> From<($($ty,)+)> for GkSqliteParams {
            #[inline(always)]
            fn from(($($value,)+): ($($ty,)+)) -> Self {
                Self::from(SmallVec::<[GkSqliteValue; 4]>::from_iter([$($value.into()),+]))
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

impl<T: Into<GkSqliteValue>, const N: usize> From<[T; N]> for GkSqliteParams {
    fn from(arr: [T; N]) -> Self {
        arr.into_iter().collect()
    }
}

impl<T: Into<GkSqliteValue> + Clone> From<&[T]> for GkSqliteParams {
    fn from(slice: &[T]) -> Self {
        slice.iter().cloned().collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GkSqliteWriteOutcome {
    /// Number of rows modified by the write statement
    pub rows: usize,
    /// Strictly increasing sequence token from `committed` atomic counter
    pub seq: u64,
    /// Last inserted row ID on the writer connection
    pub last_insert_rowid: i64,
}

// ============================================================================
// Atomic Commit Counter
// ============================================================================

/// Atomic counter tracking the highest sequence number whose COMMIT has returned. The database and the writer thread
/// share it as `GkRefCounted<GkSqliteCommitCounter>`.
#[derive(Debug)]
pub struct GkSqliteCommitCounter {
    refs: AtomicU32,
    value: AtomicU64,
}

intrusive_refcount!(GkSqliteCommitCounter);

impl GkSqliteCommitCounter {
    pub fn new(initial: u64) -> GkRefCounted<Self> {
        Self {
            refs: AtomicU32::new(0),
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
