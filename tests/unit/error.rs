//! `src/contracts/errors/`: the background errors, reported and taken by several threads at once, and what an error is made of.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use std::{
    io::{self, ErrorKind},
    sync::atomic::Ordering,
    thread,
};

// ============================================================================
// Tests
// ============================================================================

#[test]
fn each_error_is_given_once_and_to_whom_it_is_owed() {
    let errors = GkBackgroundErrors::new();
    let given: usize = thread::scope(|scope| {
        let threads: Vec<_> = (1..=3)
            .map(|me: u64| {
                let errors = &errors;
                scope.spawn(move || {
                    for n in 0..10 {
                        let cause = GkErrorCause::from(format!("{me}.{n}"));
                        errors.report(me, GkSqliteErrorCode::WAL_HOOK_FAILED, cause);
                    }
                    let mine: Vec<_> = std::iter::from_fn(|| errors.owed_to(me)).collect();
                    // In order, all of them, and nobody else's.
                    for (n, error) in mine.iter().enumerate() {
                        assert!(error.to_string().ends_with(&format!(": {me}.{n}")));
                    }
                    mine.len()
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    });
    assert_eq!(given, 30);
    assert!(!errors.any_owed() && errors.take().is_none());
}

#[test]
fn what_a_thread_that_exited_was_owed_no_call_returns() {
    let errors = GkBackgroundErrors::new();
    errors.report(
        7,
        GkSqliteErrorCode::TRANSACTION_NOT_ENDED,
        GkErrorCause::None,
    );
    errors.disown(|caller| caller == 7);
    assert_eq!(errors.owed.load(Ordering::SeqCst), 0);
    assert!(errors.owed_to(7).is_none());
    assert!(errors.take().is_some());
}

/// Every error of SQLite's comes out with its own number, words and kind; a busy database alone is told as `TIMEOUT`.
#[test]
fn an_error_of_sqlites_keeps_its_number_and_a_busy_one_is_a_timeout() {
    use rusqlite::ffi;
    let made = |code| {
        GkSqliteError::from(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None)).into()
    };
    for (code, kind) in [
        (ffi::SQLITE_CONSTRAINT_UNIQUE, ErrorKind::AlreadyExists),
        (ffi::SQLITE_FULL, ErrorKind::StorageFull),
        (ffi::SQLITE_IOERR_NOMEM, ErrorKind::OutOfMemory),
        (ffi::SQLITE_READONLY_DBMOVED, ErrorKind::ReadOnlyFilesystem),
        (ffi::SQLITE_INTERRUPT, ErrorKind::Other),
        // An extended code no table has: as its primary one.
        (ffi::SQLITE_CORRUPT | 200 << 8, ErrorKind::InvalidData),
    ] {
        let error: io::Error = made(code);
        assert_eq!((error.error_code().code(), error.kind()), (code, kind));
        // Never as a number of the system's, which it is not.
        assert_eq!(error.raw_os_error(), None);
    }
    for busy in [
        ffi::SQLITE_BUSY,
        ffi::SQLITE_BUSY_SNAPSHOT,
        ffi::SQLITE_BUSY_RECOVERY,
        ffi::SQLITE_BUSY | 200 << 8,
    ] {
        let error: io::Error = made(busy);
        assert_eq!(error.error_code(), GkSqliteErrorCode::TIMEOUT);
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert!(error.sqlite_error().is_none());
    }
}

/// The table says of each code what SQLite says, where SQLite has words for it (`SQLITE_NOLFS` only in some builds).
#[test]
fn the_table_has_sqlites_own_words() {
    let mut known = 0;
    for code in 1..=0xffff {
        let row = GkSqliteErrorCode(code).row();
        if row.code != code {
            continue;
        }
        known += 1;
        let sqlites = rusqlite::ffi::code_to_str(code);
        if sqlites != "unknown error" {
            assert_eq!(row.message, sqlites, "{}", row.name);
        }
    }
    assert_eq!(known, 111);
    assert_eq!(
        format!(
            "{:?}",
            GkSqliteErrorCode(rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE)
        ),
        "SQLITE_CONSTRAINT_UNIQUE"
    );
    assert_eq!(format!("{:?}", GkSqliteErrorCode::TIMEOUT), "TIMEOUT");
}

/// An error of the application's passes through as it is; a cause gives its kind to a code that has none.
#[test]
fn what_is_not_the_crates_stays_as_it_came() {
    let foreign = GkSqliteError::from(io::Error::from_raw_os_error(2));
    assert_eq!(foreign.error_code(), GkSqliteErrorCode::IO);
    let foreign = io::Error::from(foreign);
    assert_eq!(foreign.raw_os_error(), Some(2));
    let spawn = GkSqliteErrorCode::WRITER_SPAWN.because(GkErrorCause::Io(foreign));
    assert!(std::error::Error::source(&spawn).is_some());
    let spawn = io::Error::from(spawn);
    assert_eq!(spawn.kind(), ErrorKind::NotFound);
    assert_eq!(spawn.error_code(), GkSqliteErrorCode::WRITER_SPAWN);
}
