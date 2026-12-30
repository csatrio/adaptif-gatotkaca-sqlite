//! Statements and values: what `src/sql/` implements.

mod classification;
mod outcome;
mod params;
mod rows;
mod text;
mod value;

pub use classification::GkSqlClassification;
pub(crate) use classification::GkTxnVerb;
pub use outcome::{GkCommitCounter, GkSqliteCommitCounter, GkSqliteWriteOutcome};
pub use params::{
    GkIntoParams, GkParam, GkParamList, GkParams, GkParamsFromIter, GkSqliteParams, GkToSql,
};
pub use rows::{GkColumnNames, GkColumns, GkSqliteRowRecord, GkSqliteRows};
pub use text::{GkCompactStr, GkSharedSql, GkSqlSource, GkSqlString, GkSqlText};
pub use value::{GkFromToSql, GkSqliteValue};
