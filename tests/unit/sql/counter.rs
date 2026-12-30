//! `src/sql/counter.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;

// ============================================================================
// Tests
// ============================================================================

#[test]
fn literals_are_written_as_sql_reads_them() {
    let mut out = String::new();
    for value in [
        GkSqliteValue::Null,
        GkSqliteValue::Integer(-3),
        GkSqliteValue::Real(1.5),
        GkSqliteValue::from("it's"),
        GkSqliteValue::from(vec![0xab_u8, 1]),
    ] {
        value.push_literal(&mut out).unwrap();
        out.push(' ');
    }
    assert_eq!(out, "NULL -3 1.5 'it''s' X'AB01' ");
    assert!(
        GkSqliteValue::Real(f64::NAN)
            .push_literal(&mut out)
            .is_err()
    );
}
