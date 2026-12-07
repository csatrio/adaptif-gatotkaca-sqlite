//! [`intrusive_refcount!`]: makes a struct count its own owners, so it is shared as `GkRefCounted<ThatStruct>`.

// ============================================================================
// Macro Definition
// ============================================================================

/// Implements `GkIntrinsicRefCounted` for a struct with a `refs: AtomicU32` field, and gives it a private
/// `into_counted`, which moves it to the heap and returns the first handle. A generic struct names its parameters
/// first: `intrusive_refcount!(impl[T: Send] Queue<T>)`.
macro_rules! intrusive_refcount {
    (impl[$($generics:tt)*] $name:ty) => {
        impl<$($generics)*> ::adaptif_gatotkaca_utils::GkIntrinsicRefCounted for $name {
            #[inline]
            fn set_ref_count(&self, val: u32, ordering: ::std::sync::atomic::Ordering) {
                self.refs.store(val, ordering);
            }

            #[inline]
            fn inc_ref_count(&self, ordering: ::std::sync::atomic::Ordering) -> u32 {
                let previous = self.refs.fetch_add(1, ordering);
                // BRANCH: handles leaked in a loop would wrap the count and free a value still in use
                if previous >= u32::MAX / 2 {
                    ::std::process::abort();
                }
                previous
            }

            #[inline]
            fn dec_ref_count(&self, ordering: ::std::sync::atomic::Ordering) -> u32 {
                self.refs.fetch_sub(1, ordering)
            }

            #[inline]
            fn get_ref_count(&self, ordering: ::std::sync::atomic::Ordering) -> u32 {
                self.refs.load(ordering)
            }
        }

        impl<$($generics)*> $name {
            fn into_counted(self) -> ::adaptif_gatotkaca_utils::GkRefCounted<Self> {
                let ptr = Box::into_raw(Box::new(self));
                // SAFETY: the pointer is fresh from `Box::into_raw`, which the default `release` undoes, and nothing
                // else manages it.
                unsafe { ::adaptif_gatotkaca_utils::GkRefCounted::new(ptr) }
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
    use std::{
        sync::atomic::{AtomicU32, AtomicUsize, Ordering},
        thread,
    };

    struct GkCountsDrops<'a> {
        refs: AtomicU32,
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
            refs: AtomicU32::new(0),
            drops: &drops,
        }
        .into_counted();
        thread::scope(|scope| {
            for _ in 0..4 {
                let handle = first.clone();
                scope.spawn(move || drop(handle.clone()));
            }
        });
        assert_eq!(first.refs.load(Ordering::SeqCst), 1);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(first);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}
