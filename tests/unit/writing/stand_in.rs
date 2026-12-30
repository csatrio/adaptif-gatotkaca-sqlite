//! A stand-in for the writer thread, without SQLite: the queue, the replies and the futures are the library's, and the SQL
//! says what becomes of the call. It opens nothing and runs no C code, so a test takes microseconds, and miri can run it over
//! many interleavings: `just miri-stand-in`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::helpers::contain::contain_message;
use crate::queue::writer_queue;
use crate::reply::{GkPooledReply, survive_panics};
use crate::sync_api::inserted_rowid;
use crate::{GkArc, GkSqliteError, GkSqliteErrorCode};
use std::{
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
    time::{Duration, Instant},
};

// ============================================================================
// Stand-In Definition
// ============================================================================

/// The write is done.
const WORKS: &str = "works";
/// SQLite refuses it.
const FAILS: &str = "fails";
/// SQLite finds the database locked.
const BUSY: &str = "busy";
/// The writer's own code panics in it.
const PANICS: &str = "panics";
/// The writer stops at it, and answers nothing any more.
const STOPS: &str = "stops";

type GkStandInTx = GkArc<GkWriterTx<GkSqliteMsg>>;

/// Runs `callers` beside a writer thread that does what the SQL of each write says, until the last sender is gone.
fn beside_a_writer(callers: impl FnOnce(GkStandInTx)) {
    let (tx, mut rx) = writer_queue(&GkWriterQueueConfig { capacity: 4 }).unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            survive_panics(true);
            let mut seq = 0;
            while let Ok(msg) = rx.recv() {
                rx.taken();
                seq += 1;
                // As the writer's loop does: the reply goes with the panic.
                if contain_message(|| run(msg, seq)) == Ok(false) {
                    break;
                }
            }
            survive_panics(false);
        });
        callers(tx);
    });
}

/// `false`: the writer stops.
fn run(msg: GkSqliteMsg, seq: u64) -> bool {
    let GkSqliteMsg::Write {
        cmd: GkSqliteWriteCommand::ExecuteBatch { sql },
        reply,
        ..
    } = msg
    else {
        panic!("a stand-in runs batches only");
    };
    let failure = |code, message: &str| {
        Err(GkSqliteError::from(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            Some(message.to_owned()),
        )))
    };
    match &*sql {
        WORKS => reply.send(Ok(GkSqliteWriteOutcome {
            rows: 1,
            seq,
            last_insert_rowid: 7,
        })),
        FAILS => reply.send(failure(rusqlite::ffi::SQLITE_CONSTRAINT, "refused")),
        BUSY => reply.send(failure(rusqlite::ffi::SQLITE_BUSY, "database is locked")),
        PANICS => panic!("expected by the test: the writer"),
        STOPS => return false,
        other => panic!("no such behaviour: {other}"),
    }
    true
}

/// As `GkSqliteWriterHandle::submit`, whose handle needs a connection.
fn submit(tx: &GkStandInTx, sql: &'static str) -> GkSqliteFuture<GkSqliteWriteOutcome> {
    let (reply, answer) = <Result<GkSqliteWriteOutcome, GkSqliteError>>::channel();
    let sent = tx.send(GkSqliteMsg::Write {
        caller: GkCallerId::current(),
        cmd: GkSqliteWriteCommand::ExecuteBatch { sql: sql.into() },
        reply,
    });
    GkSqliteFuture::from_writer(
        sent.map(|()| answer)
            .map_err(|_| GkSqliteErrorCode::WRITER_DEAD.error()),
    )
}

struct GkUnpark(Thread);

impl Wake for GkUnpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(GkUnpark(thread::current())));
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return value;
        }
        assert!(Instant::now() < deadline, "the future was never woken");
        thread::park_timeout(Duration::from_secs(1));
    }
}

/// Whether `result` is what a caller is to hear of a write that did `sql`.
fn told_rightly<T>(sql: &str, result: &Result<T, GkSqliteError>) -> bool {
    match (sql, result) {
        (WORKS, Ok(_)) => true,
        (FAILS, Err(error)) => {
            error.code == GkSqliteErrorCode::SQLITE
                && matches!(&error.cause, GkErrorCause::Sqlite(rusqlite::Error::SqliteFailure(_, Some(text))) if text == "refused")
        }
        (BUSY, Err(error)) => error.code == GkSqliteErrorCode::TIMEOUT,
        (PANICS, Err(error)) => error.code == GkSqliteErrorCode::PANIC_WRITER,
        (STOPS, Err(error)) => error.code == GkSqliteErrorCode::WRITER_DEAD,
        _ => false,
    }
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn a_future_ends_in_what_became_of_its_call() {
    beside_a_writer(|tx| {
        for sql in [WORKS, FAILS, BUSY, PANICS, WORKS, STOPS] {
            let answer = block_on(submit(&tx, sql));
            assert!(told_rightly(sql, &answer), "{sql}: {answer:?}");
        }
        // The writer is gone: sent or not, the call says so.
        assert!(told_rightly(STOPS, &block_on(submit(&tx, WORKS))));
    });
}

#[test]
fn an_error_passes_through_a_future_that_changes_the_result() {
    beside_a_writer(|tx| {
        for sql in [WORKS, FAILS, BUSY, PANICS, STOPS] {
            let rowid = GkSqliteFuture::from_outcome(submit(&tx, sql), inserted_rowid);
            let answer = block_on(rowid);
            assert!(told_rightly(sql, &answer), "{sql}: {answer:?}");
        }
    });
}

/// Every caller hears of its own calls, whatever becomes of those between them, and in the order it sent them.
#[test]
fn callers_beside_each_other_hear_each_of_their_own() {
    beside_a_writer(|tx| {
        thread::scope(|scope| {
            for first in 0..3 {
                let tx = &tx;
                scope.spawn(move || {
                    let behaviours = [WORKS, PANICS, FAILS, WORKS, BUSY];
                    let sent: Vec<_> = (0..behaviours.len())
                        .map(|n| behaviours[(first + n) % behaviours.len()])
                        .map(|sql| (sql, submit(tx, sql)))
                        .collect();
                    let mut last = 0;
                    for (sql, future) in sent {
                        let answer = block_on(future);
                        assert!(told_rightly(sql, &answer), "{sql}: {answer:?}");
                        if let Ok(outcome) = answer {
                            assert!(outcome.seq > last);
                            last = outcome.seq;
                        }
                    }
                });
            }
        });
    });
}

/// A future dropped while the writer answers it, or panics in it, costs nobody else an answer.
#[test]
fn a_future_given_up_disturbs_no_other() {
    beside_a_writer(|tx| {
        for sql in [WORKS, FAILS, PANICS] {
            drop(submit(&tx, sql));
            let mut polled = submit(&tx, sql);
            let _ = std::pin::Pin::new(&mut polled).poll(&mut Context::from_waker(Waker::noop()));
            drop(polled);
            assert!(block_on(submit(&tx, WORKS)).is_ok());
        }
    });
}

/// The writer stops with calls behind the one it stops at, or being sent: none waits for ever.
#[test]
fn a_writer_that_stops_answers_all_who_wait() {
    beside_a_writer(|tx| {
        thread::scope(|scope| {
            for _ in 0..2 {
                let tx = &tx;
                scope.spawn(move || {
                    let waiting = [STOPS, WORKS, PANICS].map(|sql| submit(tx, sql));
                    for future in waiting {
                        let answer = block_on(future);
                        assert!(told_rightly(STOPS, &answer), "{answer:?}");
                    }
                });
            }
        });
    });
}
