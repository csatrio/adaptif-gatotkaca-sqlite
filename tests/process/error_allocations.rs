//! What an error costs in allocations, from where it is made to where a future returns it. Its own test program: it counts
//! in the allocator of the process (each thread for itself).

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkErrorCause, GkSqliteDb, GkSqliteError, GkSqliteErrorCode};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    borrow::Cow,
    cell::Cell,
    hint::black_box,
    io::{self, ErrorKind},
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
fn error_of<T>(future: impl Future<Output = Result<T, GkSqliteError>>) -> GkSqliteError {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Err(error)) => error,
        _ => panic!("not a finished failure"),
    }
}

#[test]
fn the_crates_own_errors_allocate_nothing_and_conversions_the_least() {
    let (error, made) = counted(|| GkSqliteError::from(GkSqliteErrorCode::WRITER_DEAD));
    assert_eq!(made, 0);
    // As the cause of another: the code goes over, and the kind with it.
    let (cause, made) = counted(|| GkErrorCause::from(error));
    assert_eq!(made, 0);
    assert!(matches!(
        cause,
        GkErrorCause::Code(GkSqliteErrorCode::WRITER_DEAD)
    ));
    let background = GkSqliteError {
        cause,
        code: GkSqliteErrorCode::TRANSACTION_NOT_ENDED,
    };
    // Into std's error: the box of the error, and std's own around it. Out again: none.
    let (std_error, made) = counted(|| io::Error::from(background));
    assert_eq!(made, 2);
    assert_eq!(std_error.kind(), ErrorKind::NotConnected);
    let (error, made) = counted(|| GkSqliteError::from(std_error));
    assert_eq!(made, 0);
    assert_eq!(error.code, GkSqliteErrorCode::TRANSACTION_NOT_ENDED);

    // The message of a panic is taken over.
    let text = String::from("taken over");
    let (_, made) = counted(|| GkErrorCause::from(text));
    assert_eq!(made, 0);
    let (cause, made) = counted(|| GkErrorCause::from(Cow::Borrowed("fixed")));
    assert_eq!(made, 0);
    assert!(matches!(cause, GkErrorCause::Text("fixed")));
}

#[test]
fn a_future_carries_a_refusal_without_an_allocation() {
    let db = GkSqliteDb::open_in_memory().unwrap();
    db.execute("BEGIN", ()).unwrap();
    // What the first call sets up for the thread is not the error's.
    let refused = || error_of(db.query_row_async("SELECT 1", (), |row| row.get::<_, i64>(0)));
    refused();
    let (error, made) = counted(refused);
    assert_eq!(error.code, GkSqliteErrorCode::INVALID_INPUT);
    assert_eq!(made, 0);
    db.execute("ROLLBACK", ()).unwrap();

    let mut done = pin!(db.query_row_async("SELECT 1", (), |row| row.get::<_, i64>(0)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        done.as_mut().poll(&mut context),
        Poll::Ready(Ok(1))
    ));
    let (again, made) = counted(|| done.as_mut().poll(&mut context));
    assert!(matches!(
        again,
        Poll::Ready(Err(GkSqliteError {
            code: GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN,
            ..
        }))
    ));
    assert_eq!(made, 0);
}

/// The panic is caught on the writer thread, and its text reaches the caller as it was: the fixed one without a copy.
#[test]
fn a_panicking_closure_tells_its_message() {
    let db = GkSqliteDb::open_in_memory().unwrap();
    let fixed = db.transaction(|_| -> Result<(), GkSqliteError> { panic!("expected by the test") });
    assert!(
        matches!(
            fixed,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_TRANSACTION_BODY,
                cause: GkErrorCause::Text("expected by the test"),
            })
        ),
        "{fixed:?}"
    );
    let built =
        db.transaction(|_| -> Result<(), GkSqliteError> { panic!("expected: {}", black_box(7)) });
    assert!(
        matches!(
            &built,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_TRANSACTION_BODY,
                cause: GkErrorCause::Message(text),
            }) if text == "expected: 7"
        ),
        "{built:?}"
    );
}
