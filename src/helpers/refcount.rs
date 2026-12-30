//! [`intrusive_refcount!`]: makes a struct count its own owners, so it is shared as `GkArc<ThatStruct>`.

// ============================================================================
// Macro Definition
// ============================================================================

/// Implements `Intrusive` (from `adaptif-gatotkaca-arc`) for a struct with a `refs: GkCount` field, and gives
/// it a private `into_counted`, which moves it to the heap and returns the first `GkArc`. A generic struct names its
/// parameters first: `intrusive_refcount!(impl[T: Send] Queue<T>)`.
///
/// `GkArc` aborts the process on a count that would overflow, and frees the value with the last owner.
macro_rules! intrusive_refcount {
    (impl[$($generics:tt)*] $name:ty) => {
        // SAFETY: `gk_count` returns the inline `refs` field on every call, and no code replaces it through `&self`
        // (`GkCount` has no operation that could).
        unsafe impl<$($generics)*> ::adaptif_gatotkaca_arc::Intrusive for $name {
            #[inline]
            fn gk_count(&self) -> &::adaptif_gatotkaca_arc::GkCount {
                &self.refs
            }
        }

        impl<$($generics)*> $name {
            #[inline]
            fn into_counted(self) -> ::adaptif_gatotkaca_arc::GkArc<Self> {
                ::adaptif_gatotkaca_arc::GkArc::new(self)
            }
        }
    };

    ($name:ty) => {
        $crate::helpers::refcount::intrusive_refcount!(impl[] $name);
    };
}

pub(crate) use intrusive_refcount;
