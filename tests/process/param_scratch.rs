//! The connection `GkSqliteValue::from_to_sql` keeps for each thread goes away with the thread and holds no value.
//! Its own test program: it measures all the memory SQLite has in use.

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkSqliteValue, rusqlite};
use std::thread;

fn sqlite_memory() -> i64 {
    // SAFETY: a call with no preconditions.
    unsafe { rusqlite::ffi::sqlite3_memory_used() }
}

fn convert(len: usize) {
    let value = vec![7_u8; len];
    assert_eq!(
        GkSqliteValue::from_to_sql(&value).unwrap(),
        GkSqliteValue::from(value)
    );
}

#[test]
fn the_conversion_connection_is_freed_with_its_thread_and_keeps_no_value() {
    // What SQLite allocates once for the process.
    thread::spawn(|| convert(1)).join().unwrap();
    let before = sqlite_memory();

    convert(1);
    let one_connection = sqlite_memory() - before;
    assert!(one_connection > 0, "SQLite is not counting its memory");
    convert(8 << 20);
    assert!(sqlite_memory() - before < 1 << 20, "a bound value was kept");

    let before = sqlite_memory();
    for _ in 0..64 {
        thread::spawn(|| convert(1 << 16)).join().unwrap();
    }
    let grown = sqlite_memory() - before;
    assert!(grown < one_connection * 4, "{grown} bytes after 64 threads");
}
