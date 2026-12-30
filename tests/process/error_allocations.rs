//! What an error costs in allocations, from where it is made to where a future returns it. Its own test program: it counts
//! in the allocator of the process (each thread for itself).

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkSqliteDb, GkSqliteError, GkSqliteErrorCode, gk_named_params, rusqlite,
};
use rusqlite::Connection;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    hint::black_box,
    io,
    pin::pin,
    task::{Context, Poll, Waker},
};

thread_local! {
    static MADE: Cell<usize> = const { Cell::new(0) };
}

struct GkCounting;

// SAFETY: every call goes to `System` as it came; the count allocates nothing.
unsafe impl GlobalAlloc for GkCounting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = MADE.try_with(|made| made.set(made.get() + 1));
        // SAFETY: the caller's promise.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // SAFETY: the caller's promise.
        unsafe { System.dealloc(block, layout) }
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = MADE.try_with(|made| made.set(made.get() + 1));
        // SAFETY: the caller's promise.
        unsafe { System.realloc(block, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: GkCounting = GkCounting;

/// What `f` gives, and the allocations this thread made for it.
fn counted<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = MADE.get();
    let value = black_box(f());
    (value, MADE.get() - before)
}

/// The error of a future that is finished at its first poll.
fn error_of<T>(future: impl Future<Output = io::Result<T>>) -> io::Error {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Err(error)) => error,
        _ => panic!("not a finished failure"),
    }
}

/// What std takes for any error with a message: the error, and std's box around it. The crate adds none.
const OF_STD: usize = 2;

#[test]
fn an_error_costs_what_std_takes_and_passing_it_on_nothing() {
    let (error, made) = counted(|| GkSqliteError::from(GkSqliteErrorCode::WRITER_DEAD));
    assert_eq!(made, OF_STD);
    let (error, made) = counted(|| io::Error::from(error));
    assert_eq!(made, 0);
    let (error, made) = counted(|| GkSqliteError::from(error));
    assert_eq!(made, 0);
    let (code, made) = counted(|| error.error_code());
    assert_eq!((code, made), (GkSqliteErrorCode::WRITER_DEAD, 0));
    let (_, made) = counted(|| GkSqliteError::from(rusqlite::Error::InvalidQuery));
    assert_eq!(made, OF_STD);
}

/// An error is made when it happens, not kept ready (`ok_or`): a call that works pays for none.
#[test]
fn a_call_that_works_makes_no_error() {
    let db = GkSqliteDb::open_in_memory().unwrap();
    let read = || {
        db.query_row("SELECT 1", (), |row| row.get::<_, i64>(0))
            .unwrap()
    };
    read();
    // rusqlite's own, for the statement it keeps.
    let plain = Connection::open_in_memory().unwrap();
    let plain_read = || {
        let mut statement = plain.prepare_cached("SELECT 1").unwrap();
        statement.query_row((), |row| row.get::<_, i64>(0)).unwrap()
    };
    plain_read();
    let rusqlites = counted(plain_read).1;
    assert_eq!(counted(read), (1, rusqlites));
    let nothing = || {
        db.query_row("SELECT 1 WHERE 0", (), |row| row.get::<_, i64>(0))
            .optional()
            .unwrap()
    };
    nothing();
    assert_eq!(counted(nothing), (None, rusqlites + OF_STD));
}

#[test]
fn a_future_carries_a_refusal_as_it_is() {
    let db = GkSqliteDb::open_in_memory().unwrap();
    db.execute("BEGIN", ()).unwrap();
    // What the first call sets up for the thread is not the error's.
    let refused = || error_of(db.query_row_async("SELECT 1", (), |row| row.get::<_, i64>(0)));
    refused();
    let (error, made) = counted(refused);
    assert_eq!(error.error_code(), GkSqliteErrorCode::INVALID_INPUT);
    assert_eq!(made, OF_STD);
    db.execute("ROLLBACK", ()).unwrap();

    let mut done = pin!(db.query_row_async("SELECT 1", (), |row| row.get::<_, i64>(0)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        done.as_mut().poll(&mut context),
        Poll::Ready(Ok(1))
    ));
    assert!(matches!(
        done.as_mut().poll(&mut context),
        Poll::Ready(Err(e)) if e.error_code() == GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN
    ));
}

/// The panic is caught on the writer thread, and its text reaches the caller as it was.
#[test]
fn a_panicking_closure_tells_its_message() {
    let db = GkSqliteDb::open_in_memory().unwrap();
    for (panics, text) in [
        (
            (|| panic!("expected by the test")) as fn(),
            ": expected by the test",
        ),
        (|| panic!("expected: {}", black_box(7)), ": expected: 7"),
    ] {
        let told = db
            .transaction(move |_| -> Result<(), GkSqliteError> {
                panics();
                Ok(())
            })
            .unwrap_err();
        assert_eq!(told.error_code(), GkSqliteErrorCode::PANIC_TRANSACTION_BODY);
        assert!(told.to_string().ends_with(text), "{told}");
    }
}

/// The names are constants, held as they are: only the two lists are allocated.
#[test]
fn a_named_parameter_costs_no_copy_of_its_name() {
    let (params, made) = counted(|| gk_named_params! { ":first": 1, ":second": 2 });
    assert_eq!(params.unwrap().as_slice(), [1.into(), 2.into()]);
    assert_eq!(made, 2);
}
