//! `src/error.rs`: the background errors, reported and taken by several threads at once.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use std::{sync::atomic::Ordering, thread};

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
