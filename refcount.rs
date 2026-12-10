//! [`intrusive_refcount!`]: makes a struct count its own owners, so it is shared as `GkArc<ThatStruct>`.

// ============================================================================
// Macro Definition
// ============================================================================

/// Implements `Intrusive` (from `adaptif-gatotkaca-threadpool`) for a struct with a `refs: GkCount` field, and gives
/// it a private `into_counted`, which moves it to the heap and returns the first `GkArc`. A generic struct names its
/// parameters first: `intrusive_refcount!(impl[T: Send] Queue<T>)`.
///
/// `GkArc` aborts the process on a count that would overflow, and frees the value with the last owner.
macro_rules! intrusive_refcount {
    (impl[$($generics:tt)*] $name:ty) => {
        // SAFETY: `gk_count` returns the inline `refs` field on every call, and no code replaces it through `&self`
        // (`GkCount` has no operation that could).
        unsafe impl<$($generics)*> ::adaptif_gatotkaca_threadpool::Intrusive for $name {
            #[inline]
            fn gk_count(&self) -> &::adaptif_gatotkaca_threadpool::GkCount {
                &self.refs
            }
        }

        impl<$($generics)*> $name {
            #[inline]
            fn into_counted(self) -> ::adaptif_gatotkaca_threadpool::GkArc<Self> {
                ::adaptif_gatotkaca_threadpool::GkArc::new(self)
            }
        }
    };

    ($name:ty) => {
        $crate::refcount::intrusive_refcount!(impl[] $name);
    };
}

pub(crate) use intrusive_refcount;

// ============================================================================
// Tests
// ============================================================================

// These need no SQLite, so Miri can run them: `cargo +nightly miri test --lib`.
#[cfg(test)]
mod tests {
    use adaptif_gatotkaca_threadpool::{GkArc, GkCount};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        thread,
    };

    struct GkCountsDrops<'a> {
        refs: GkCount,
        drops: &'a AtomicUsize,
    }

    intrusive_refcount!(impl['a] GkCountsDrops<'a>);

    impl Drop for GkCountsDrops<'_> {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn the_struct_is_dropped_once_with_the_last_handle() {
        let drops = AtomicUsize::new(0);
        let first = GkCountsDrops {
            refs: GkCount::new(),
            drops: &drops,
        }
        .into_counted();
        thread::scope(|scope| {
            for _ in 0..4 {
                let handle = first.clone();
                scope.spawn(move || drop(handle.clone()));
            }
        });
        assert_eq!(GkArc::strong_count(&first), 1);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(first);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}
