//! What went wrong with no call to answer, the contract of asking for it, and how it is kept.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{GkErrorCause, GkErrorInfo, GkSqliteError, GkSqliteErrorCode};
use crate::helpers::{contain::contain, refcount::intrusive_refcount};
use crate::{GkArc, GkCount};
use std::{
    cell::UnsafeCell,
    io,
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
};

// ============================================================================
// Type Definition
// ============================================================================

/// The background errors of one database that nobody has been given yet, at most 64 of them: the later ones are dropped,
/// except that the writer has stopped. Each is an error that a later call returns
/// ([`is_background`](crate::GkErrorInfo::is_background)).
///
/// [`GkDatabase::background_errors`](crate::GkDatabase::background_errors) gives it. A clone of that handle outlives the
/// database, and then tells how its closing went.
pub struct GkBackgroundErrors {
    reports: GkShelf<GkReport>,
    pub(crate) refs: GkCount,
    /// How many of `reports` a call is still to return: 0 nearly always, so that a call looks no further.
    pub(crate) owed: AtomicU32,
}

/// A background error, and whose call returns it.
struct GkReport {
    error: GkSqliteError,
    /// A [`GkCallerId`](crate::GkCallerId)'s number, or one of [`TO_ANYONE`] and [`TO_NOBODY`].
    to: u64,
}

/// The next call of any thread returns it. The number of `GkCallerId::NOBODY`: work no thread sent.
pub(crate) const TO_ANYONE: u64 = 0;
/// No call returns it: who it concerns has been told in another way, or has exited.
pub(crate) const TO_NOBODY: u64 = u64::MAX;

// ============================================================================
// Contract Definition
// ============================================================================

/// Background errors, for who does not wait for a call to return them.
pub trait GkErrorInbox {
    /// Takes the oldest one out: no call will return it. `None`: there is none.
    fn take(&self) -> Option<io::Error>;
}

// ============================================================================
// Shelf Definition
// ============================================================================

/// A list one thread at a time may touch, for a rare and short look: the others yield meanwhile. Not for a path that is
/// taken often: ask an atomic first whether there is anything on it.
struct GkShelf<T> {
    items: UnsafeCell<Vec<T>>,
    busy: AtomicBool,
}

// SAFETY: `items` is touched only inside `with`, by the thread that won `busy`; the `Release` that ends its turn is seen by
// the `Acquire` that starts the next. The items move between threads, hence `T: Send`.
unsafe impl<T: Send> Sync for GkShelf<T> {}

/// Ends a turn, one that a panic cut short included.
struct GkTurn<'a>(&'a AtomicBool);

impl Drop for GkTurn<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl<T> GkShelf<T> {
    const fn new() -> Self {
        Self {
            items: UnsafeCell::new(Vec::new()),
            busy: AtomicBool::new(false),
        }
    }

    /// Runs `f` on the items, alone. `f` is short, runs no code of the application's (so it drops no item), and does not
    /// come back here.
    fn with<R>(&self, f: impl FnOnce(&mut Vec<T>) -> R) -> R {
        while self
            .busy
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::thread::yield_now();
        }
        let _turn = GkTurn(&self.busy);
        // SAFETY: this thread won `busy`, and holds it until `_turn` drops, after the reference is gone.
        f(unsafe { &mut *self.items.get() })
    }

    /// The items, for the one owner.
    fn get_mut(&mut self) -> &mut Vec<T> {
        self.items.get_mut()
    }
}

// ============================================================================
// Background Errors Definition
// ============================================================================

intrusive_refcount!(GkBackgroundErrors);

/// Background errors kept for a database at once. With this many untaken, one more says nothing new.
const MAX_REPORTS: usize = 64;

impl GkBackgroundErrors {
    pub(crate) fn new() -> GkArc<Self> {
        Self {
            reports: GkShelf::new(),
            refs: GkCount::new(),
            owed: AtomicU32::new(0),
        }
        .into_counted()
    }

    /// Keeps an error until a call of `to` returns it, or someone takes it. It does not panic: destructors and the writer
    /// thread call it.
    pub(crate) fn report(&self, to: u64, code: GkSqliteErrorCode, cause: GkErrorCause) {
        let report = GkReport {
            error: code.because(cause),
            to,
        };
        // At most one of each: they are kept however many others there are.
        let last_word = matches!(
            code,
            GkSqliteErrorCode::WRITER_DIED | GkSqliteErrorCode::WRITER_STATE_GONE
        );
        let refused = self.reports.with(|reports| {
            if reports.len() >= MAX_REPORTS && !last_word {
                return Some(report);
            }
            if report.to != TO_NOBODY {
                self.owed.fetch_add(1, Ordering::Release);
            }
            reports.push(report);
            None
        });
        // The cause may be the application's, and panic as it drops.
        contain(|| drop(refused));
    }

    /// Whether a call is still to return one.
    #[inline(always)]
    pub(crate) fn any_owed(&self) -> bool {
        self.owed.load(Ordering::Acquire) != 0
    }

    /// The oldest error a call of the thread `caller` is to return.
    pub(crate) fn owed_to(&self, caller: u64) -> Option<GkSqliteError> {
        self.take_first(|report| report.to == caller || report.to == TO_ANYONE)
    }

    /// The oldest error nobody has heard of, in a call or otherwise: for the database's end.
    pub(crate) fn unheard(&self) -> Option<GkSqliteError> {
        self.take_first(|report| {
            report.to != TO_NOBODY
                || matches!(
                    report.error.error_code(),
                    GkSqliteErrorCode::TRANSACTION_ABANDONED
                        | GkSqliteErrorCode::TRANSACTION_LOST_UNTOLD
                )
        })
    }

    /// The thread `caller` has exited: what it was to be told waits for the database's end.
    pub(crate) fn disown(&self, caller: impl Fn(u64) -> bool) {
        if !self.any_owed() {
            return;
        }
        self.reports.with(|reports| {
            for report in reports {
                if report.to != TO_ANYONE && report.to != TO_NOBODY && caller(report.to) {
                    report.to = TO_NOBODY;
                    self.owed.fetch_sub(1, Ordering::Release);
                }
            }
        });
    }

    fn take_first(&self, wanted: impl Fn(&GkReport) -> bool) -> Option<GkSqliteError> {
        self.reports.with(|reports| {
            let report = reports.remove(reports.iter().position(wanted)?);
            if report.to != TO_NOBODY {
                self.owed.fetch_sub(1, Ordering::Release);
            }
            Some(report.error)
        })
    }
}

impl GkErrorInbox for GkBackgroundErrors {
    fn take(&self) -> Option<io::Error> {
        self.take_first(|_| true).map(Into::into)
    }
}

impl Drop for GkBackgroundErrors {
    fn drop(&mut self) {
        // This may be the writer thread, and a cause the application's.
        for report in self.reports.get_mut().drain(..) {
            contain(move || drop(report));
        }
    }
}
