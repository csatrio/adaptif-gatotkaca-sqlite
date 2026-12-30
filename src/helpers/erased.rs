//! Closures whose type the crate cannot name (a caller's hook or transaction), stored without a trait object.
//!
//! [`erased_closure!`] writes out, for one signature, the boxed closure and the functions that call and free it. Those
//! functions are generic, so each is compiled for the concrete closure type. An `Fn` holder counts its own owners.

// ============================================================================
// Macro Definition
// ============================================================================

/// Defines a struct that holds any closure of one signature, with `new(closure)` and `call(args)`.
///
/// `Fn` gives a `Send + Sync` holder that can be called any number of times, and `new` returns it already shared, as
/// `GkArc<Self>`; `FnOnce` gives a `Send` holder that `call` consumes. The methods are the crate's: a holder that is
/// public has a contract with the same two.
macro_rules! erased_closure {
    // The fields and `Drop`: the same for both kinds, apart from the fields in braces.
    (@holder $(#[$meta:meta])* $vis:vis $name:ident ($($arg:ident: $ty:ty),*) -> $ret:ty,
        {$($extra:ident: $extra_ty:ty),*}) => {
        $(#[$meta])*
        $vis struct $name {
            /// The `Box<F>` that `new` leaked.
            data: ::std::ptr::NonNull<()>,
            call_fn: unsafe fn(::std::ptr::NonNull<()>, $($ty),*) -> $ret,
            drop_fn: unsafe fn(::std::ptr::NonNull<()>),
            $($extra: $extra_ty,)*
        }

        impl Drop for $name {
            fn drop(&mut self) {
                // SAFETY: `data` and `drop_fn` were made together in `new`, and nothing has freed the box.
                unsafe { (self.drop_fn)(self.data) }
            }
        }
    };

    (@drop_fn) => {
        /// # Safety
        /// `data` is a leaked `Box<F>`, and is not used again.
        unsafe fn drop_erased<F>(data: ::std::ptr::NonNull<()>) {
            // SAFETY: the caller's contract.
            drop(unsafe { Box::from_raw(data.cast::<F>().as_ptr()) });
        }
    };

    ($(#[$meta:meta])* $vis:vis struct $name:ident: Fn($($arg:ident: $ty:ty),*) -> $ret:ty) => {
        erased_closure!(@holder $(#[$meta])* $vis $name ($($arg: $ty),*) -> $ret,
            {refs: ::adaptif_gatotkaca_arc::GkCount});
        $crate::helpers::refcount::intrusive_refcount!($name);

        // SAFETY: the only thing held is an `F`, which `new` requires to be `Send + Sync`.
        unsafe impl Send for $name {}
        // SAFETY: as above; `call` reaches the `F` only by shared reference.
        unsafe impl Sync for $name {}

        impl $name {
            pub(crate) fn new<F>(f: F) -> ::adaptif_gatotkaca_arc::GkArc<Self>
            where
                F: Fn($($ty),*) -> $ret + Send + Sync + 'static,
            {
                /// # Safety
                /// `data` is a live leaked `Box<F>`.
                unsafe fn call_erased<F: Fn($($ty),*) -> $ret>(
                    data: ::std::ptr::NonNull<()>,
                    $($arg: $ty),*
                ) -> $ret {
                    // SAFETY: the caller's contract.
                    let f = unsafe { data.cast::<F>().as_ref() };
                    f($($arg),*)
                }
                erased_closure!(@drop_fn);
                Self {
                    refs: ::adaptif_gatotkaca_arc::GkCount::new(),
                    data: ::std::ptr::NonNull::from(Box::leak(Box::new(f))).cast(),
                    call_fn: call_erased::<F>,
                    drop_fn: drop_erased::<F>,
                }
                .into_counted()
            }

            pub(crate) fn call(&self, $($arg: $ty),*) -> $ret {
                // SAFETY: `data` holds the `F` that `call_fn` was compiled for, and lives as long as `self`.
                unsafe { (self.call_fn)(self.data, $($arg),*) }
            }
        }
    };

    // `Fn` that returns nothing.
    ($(#[$meta:meta])* $vis:vis struct $name:ident: Fn($($arg:ident: $ty:ty),*)) => {
        erased_closure!($(#[$meta])* $vis struct $name: Fn($($arg: $ty),*) -> ());
    };

    // `FnOnce` that returns nothing.
    ($(#[$meta:meta])* $vis:vis struct $name:ident: FnOnce($($arg:ident: $ty:ty),*)) => {
        erased_closure!($(#[$meta])* $vis struct $name: FnOnce($($arg: $ty),*) -> ());
    };

    ($(#[$meta:meta])* $vis:vis struct $name:ident: FnOnce($($arg:ident: $ty:ty),*) -> $ret:ty) => {
        erased_closure!(@holder $(#[$meta])* $vis $name ($($arg: $ty),*) -> $ret, {});

        // SAFETY: the only thing held is an `F`, which `new` requires to be `Send`.
        unsafe impl Send for $name {}

        impl $name {
            pub(crate) fn new<F>(f: F) -> Self
            where
                F: FnOnce($($ty),*) -> $ret + Send + 'static,
            {
                /// # Safety
                /// `data` is a leaked `Box<F>`, and is not used again.
                unsafe fn call_erased<F: FnOnce($($ty),*) -> $ret>(
                    data: ::std::ptr::NonNull<()>,
                    $($arg: $ty),*
                ) -> $ret {
                    // SAFETY: the caller's contract. The local box frees the closure, also when it panics.
                    let f = unsafe { Box::from_raw(data.cast::<F>().as_ptr()) };
                    f($($arg),*)
                }
                erased_closure!(@drop_fn);
                Self {
                    data: ::std::ptr::NonNull::from(Box::leak(Box::new(f))).cast(),
                    call_fn: call_erased::<F>,
                    drop_fn: drop_erased::<F>,
                }
            }

            pub(crate) fn call(self, $($arg: $ty),*) -> $ret {
                // `call_fn` takes the box over, so `Drop` must not run.
                let this = ::std::mem::ManuallyDrop::new(self);
                // SAFETY: `data` holds the `F` that `call_fn` was compiled for, and this is its last use.
                unsafe { (this.call_fn)(this.data, $($arg),*) }
            }
        }
    };
}

pub(crate) use erased_closure;

// ============================================================================
// Tests
// ============================================================================

// These need no SQLite, so Miri can run them: `cargo +nightly miri test --lib`.
#[cfg(test)]
mod tests {
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::atomic::{AtomicUsize, Ordering},
    };

    erased_closure!(struct GkRepeatable: Fn(out: &mut Vec<u8>, byte: u8) -> usize);
    erased_closure!(struct GkOnce: FnOnce(out: &mut Vec<u8>) -> usize);

    /// Counts its drops, to show when a closure's captures are freed.
    struct GkProbe<'a>(&'a AtomicUsize);

    impl Drop for GkProbe<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_shared_closure_runs_repeatedly_and_keeps_its_captures_until_the_last_handle() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let (probe, base) = (GkProbe(&DROPS), 7u8);
        let erased = GkRepeatable::new(move |out, byte| {
            let _ = &probe;
            out.push(byte + base);
            out.len()
        });
        let second = erased.clone();
        let mut out = Vec::new();
        assert_eq!(erased.call(&mut out, 1), 1);
        assert_eq!(second.call(&mut out, 2), 2);
        assert_eq!(out, [8, 9]);
        drop(erased);
        assert_eq!(DROPS.load(Ordering::SeqCst), 0);
        drop(second);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_once_closure_frees_its_captures_once_whether_run_dropped_or_panicking() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let mut out = Vec::new();

        let probe = GkProbe(&DROPS);
        let run = GkOnce::new(move |out| {
            drop(probe);
            out.push(1);
            out.len()
        });
        assert_eq!(run.call(&mut out), 1);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);

        let probe = GkProbe(&DROPS);
        drop(GkOnce::new(move |_| {
            let _ = &probe;
            0
        }));
        assert_eq!(DROPS.load(Ordering::SeqCst), 2);

        let probe = GkProbe(&DROPS);
        let panics = GkOnce::new(move |_| {
            let _ = &probe;
            panic!("expected by the test")
        });
        assert!(catch_unwind(AssertUnwindSafe(|| panics.call(&mut out))).is_err());
        assert_eq!(DROPS.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn a_closure_without_captures_works() {
        let erased = GkOnce::new(|out| out.len());
        assert_eq!(erased.call(&mut vec![1, 2]), 2);
    }
}
