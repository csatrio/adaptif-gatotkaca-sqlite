//! Registrations made at run time for every connection of a database: functions, collations, limits, hooks and the
//! like, which rusqlite sets on its one connection. The writer applies each at once, as a job; each reader applies the
//! ones it has not seen before its next use.
//!
//! The list is read without a lock: a reader compares the count it has applied with the count of registrations, which
//! is one atomic load per read when nothing is new. Only the writer thread changes it. A registration with a key
//! replaces the one before it with the same key (a second `busy_timeout`, a function registered again or removed): the
//! old node is unlinked, and freed once no reader that may stand on it is walking, so the list holds one node per key,
//! not one per call.
//!
//! Readers count themselves in on one of two counters, the one of the current epoch. The writer frees what was retired
//! in an epoch once it has moved on to the next and that epoch's counter has drained: readers that keep walking, one
//! overlapping the next, hold back two epochs' worth at most, never an ever longer list.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::helpers::contain::contain_message;
use crate::helpers::refcount::intrusive_refcount;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use rusqlite::Connection;
use std::{
    borrow::Cow,
    cell::UnsafeCell,
    ptr,
    sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering},
};

// ============================================================================
// Registration Definition
// ============================================================================

intrusive_refcount!(GkConnectionSetup);

impl GkConnectionSetup {
    pub(crate) fn new<F>(f: F) -> GkArc<Self>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        Self {
            f: Box::new(f),
            refs: GkCount::new(),
        }
        .into_counted()
    }

    pub(crate) fn call(
        &self,
        conn: &mut Connection,
        role: GkConnectionRole,
    ) -> rusqlite::Result<()> {
        (self.f)(conn, role)
    }
}

/// One registration for the readers, and the ones made before it.
struct GkSetupNode {
    /// What it sets, when a later registration of the same key replaces it; `None`: kept for good.
    key: Option<Cow<'static, str>>,
    setup: GkArc<GkConnectionSetup>,
    /// The one made before it that is still in the list, or null.
    older: AtomicPtr<GkSetupNode>,
    /// How many were made before it.
    seq: u64,
}

// ============================================================================
// List Definition
// ============================================================================

/// Nodes unlinked while a reader may still be walking past them, by when they were unlinked.
struct GkRetired {
    /// Unlinked in the current epoch.
    current: Vec<*mut GkSetupNode>,
    /// Unlinked before the epoch began: freed once the previous epoch's counter drains.
    previous: Vec<*mut GkSetupNode>,
}

/// The registrations every reader of one database applies, newest first.
pub(crate) struct GkSetupList {
    /// Touched by the writer thread alone.
    retired: UnsafeCell<GkRetired>,
    newest: AtomicPtr<GkSetupNode>,
    /// Where a registration that panics while it is dropped is reported.
    errors: GkArc<GkBackgroundErrors>,
    /// Registrations made so far: the count a reader has applied once it is up to date.
    count: AtomicU64,
    /// Readers walking the list now, on the counter of the epoch they began in.
    walking: [AtomicU32; 2],
    /// The current epoch, 0 or 1: which of `walking` a reader counts itself in on. Changed by the writer thread alone.
    epoch: AtomicU32,
    refs: GkCount,
}

intrusive_refcount!(GkSetupList);

// SAFETY: the nodes are reached through `newest` and `older`, published with `Release` (unlinked with `SeqCst`) and read
// with `Acquire` (`SeqCst` while walking); a node's fields other than `older` never change once published, and a node
// is freed only by the writer thread when no reader walks, or by `Drop`. `retired` is touched by the writer thread
// alone (`push_over` and `reclaim` require it). The setups in the nodes are `Send + Sync`.
unsafe impl Send for GkSetupList {}
// SAFETY: as above.
unsafe impl Sync for GkSetupList {}

/// Counts a reader out of the list when its walk ends, a panicking registration included.
pub(crate) struct GkWalking<'a>(&'a AtomicU32);

impl Drop for GkWalking<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl GkSetupList {
    pub(crate) fn new(errors: GkArc<GkBackgroundErrors>) -> GkArc<Self> {
        Self {
            errors,
            retired: UnsafeCell::new(GkRetired {
                current: Vec::new(),
                previous: Vec::new(),
            }),
            newest: AtomicPtr::new(ptr::null_mut()),
            count: AtomicU64::new(0),
            walking: [AtomicU32::new(0), AtomicU32::new(0)],
            epoch: AtomicU32::new(0),
            refs: GkCount::new(),
        }
        .into_counted()
    }

    /// How many registrations there are: the number a reader has applied once it is up to date.
    #[inline]
    pub(crate) fn len(&self) -> u64 {
        self.count.load(Ordering::Acquire)
    }

    /// Adds a registration for the readers: each applies it before its next use. With a key, the registration of the
    /// same key before it is unlinked, and freed once no reader walks the list. So are those of the keys `over`: what
    /// it sets undoes or covers what they set (a function registered for every text encoding covers those for one). The new one
    /// stands where the oldest of them stood.
    ///
    /// # Safety
    /// Called on the writer thread only (from a job), so that one thread at a time changes the links and `retired`.
    pub(crate) unsafe fn push_over(
        &self,
        key: Option<Cow<'static, str>>,
        over: &[String],
        setup: GkArc<GkConnectionSetup>,
    ) {
        // SAFETY: the caller's contract: this thread alone touches `retired`.
        let retired = unsafe { &mut *self.retired.get() };
        let replaces = |node: &GkSetupNode| match (&node.key, &key) {
            (Some(theirs), Some(ours)) => theirs == ours || over.iter().any(|key| key == theirs),
            _ => false,
        };
        // BRANCH: with a key. Every one it replaces but the oldest is unlinked first, the newest first: a reader
        // walking meanwhile sees fewer of the old ones, never the new one beside an old one made after its place,
        // which it would apply in the wrong order and keep.
        if key.is_some() {
            loop {
                // The newest replaced node that has another replaced one behind it, and the link that holds it.
                let mut link = &self.newest;
                let mut found: Option<(&AtomicPtr<GkSetupNode>, *mut GkSetupNode)> = None;
                let mut candidate: Option<(&AtomicPtr<GkSetupNode>, *mut GkSetupNode)> = None;
                loop {
                    // The raw pointer is what is kept: it has the provenance of the `Box` that `reclaim` frees.
                    let raw = link.load(Ordering::Acquire);
                    // SAFETY: a linked node is alive: only this thread unlinks and frees.
                    let Some(node) = (unsafe { raw.as_ref() }) else {
                        break;
                    };
                    if replaces(node) {
                        // BRANCH: the second found: the first is not the oldest, and goes
                        if candidate.is_some() {
                            found = candidate;
                            break;
                        }
                        candidate = Some((link, raw));
                    }
                    link = &node.older;
                }
                let Some((link, raw)) = found else {
                    break;
                };
                // SAFETY: linked, so alive; nothing else changes its `older`.
                let older = unsafe { (*raw).older.load(Ordering::Acquire) };
                // `SeqCst`, as below: a reader counted in after this cannot reach the node.
                link.store(older, Ordering::SeqCst);
                retired.current.push(raw);
            }
        }
        // Where the node goes: at the head, or, replacing an earlier one (there is at most one left), in its place. A
        // registration made after the earlier one may depend on what it set (a query of a function, a collation in
        // an index), so a reader that applies both must apply the key's latest before it, as the writer did with
        // the earlier one.
        let mut link = &self.newest;
        let mut replaced: *mut GkSetupNode = ptr::null_mut();
        if key.is_some() {
            loop {
                let raw = link.load(Ordering::Acquire);
                // SAFETY: a linked node is alive: only this thread unlinks and frees.
                let Some(node) = (unsafe { raw.as_ref() }) else {
                    break;
                };
                if replaces(node) {
                    replaced = raw;
                    break;
                }
                link = &node.older;
            }
            if replaced.is_null() {
                link = &self.newest;
            }
        }
        let seq = self.count.load(Ordering::Relaxed);
        // SAFETY: `replaced` is linked, so alive; nothing else changes its `older`.
        let older = match unsafe { replaced.as_ref() } {
            Some(old) => old.older.load(Ordering::Acquire),
            None => self.newest.load(Ordering::Acquire),
        };
        let node = Box::into_raw(Box::new(GkSetupNode {
            key,
            setup,
            older: AtomicPtr::new(older),
            seq,
        }));
        // `SeqCst`, against the `walking` load in `reclaim`: a reader counted in after this sees the replaced node
        // gone. A reader walking already sees the old node or the new one, never neither.
        link.store(node, Ordering::SeqCst);
        if !replaced.is_null() {
            retired.current.push(replaced);
        }
        // After the node: a reader that sees the count finds the node.
        self.count.store(seq + 1, Ordering::Release);
        // SAFETY: the caller's contract.
        unsafe { self.reclaim() };
    }

    /// Frees the retired nodes no reader can stand on any more, and moves to the next epoch when the previous one has
    /// drained; the rest wait for a later call.
    ///
    /// A node unlinked in epoch `e` can be reached only by a reader counted in before the unlink. One counted in on the
    /// other counter had finished by the time the epoch moved on (it moves only once that counter reads 0, after the
    /// unlink); one counted in on `e`'s counter has finished once it reads 0 after the move. A reader counted in on
    /// either after such a load of 0 (`SeqCst`, both sides) loads the links after the unlink, and cannot reach it.
    ///
    /// # Safety
    /// Called on the writer thread only, as [`push_over`](Self::push_over).
    pub(crate) unsafe fn reclaim(&self) {
        // SAFETY: the caller's contract.
        let retired = unsafe { &mut *self.retired.get() };
        // Twice at most: with no reader walking, what was retired is freed at once, not at the next call.
        for _ in 0..2 {
            // BRANCH: nothing waits to be freed
            if retired.current.is_empty() && retired.previous.is_empty() {
                return;
            }
            let epoch = self.epoch.load(Ordering::Relaxed);
            let previous = 1 - epoch;
            // BRANCH: a reader of the previous epoch may still stand on what was retired before this one
            if self.walking[previous as usize].load(Ordering::SeqCst) != 0 {
                return;
            }
            for node in retired.previous.drain(..) {
                // SAFETY: made by `Box::into_raw` in `push_over`, unlinked before this epoch began, and the readers that
                // could reach it have counted out (see above): none can reach it any more.
                let node = unsafe { Box::from_raw(node) };
                // What a registration captured may panic when dropped, and this is the writer thread.
                if let Err(message) = contain_message(|| drop(node)) {
                    self.errors.report(
                        TO_ANYONE,
                        GkSqliteErrorCode::REGISTRATION_DROP_PANICKED,
                        message.into(),
                    );
                }
            }
            // BRANCH: nothing retired in this epoch: no need to move on
            if retired.current.is_empty() {
                return;
            }
            // Readers count in on the drained counter from now on; this epoch's retired wait for its own to drain.
            self.epoch.store(previous, Ordering::SeqCst);
            std::mem::swap(&mut retired.current, &mut retired.previous);
        }
    }

    /// Counts a reader in, until the guard drops: nothing it can reach from now on is freed meanwhile.
    #[inline]
    pub(crate) fn walk(&self) -> GkWalking<'_> {
        let epoch = self.epoch.load(Ordering::SeqCst);
        let walking = &self.walking[epoch as usize];
        walking.fetch_add(1, Ordering::SeqCst);
        GkWalking(walking)
    }

    /// Applies to `conn` the registrations it has not applied, in the list's order (oldest place first), and records
    /// each one done. `applied`: every registration numbered below it is applied, or replaced by one that is listed;
    /// `done`: those numbered at or above it applied since. Stops at the first that fails, which is tried again at the
    /// next use, without applying again the ones done before it.
    pub(crate) fn catch_up(
        &self,
        conn: &mut Connection,
        applied: &mut u64,
        done: &mut Vec<u64>,
    ) -> rusqlite::Result<()> {
        // Before the first load: the writer frees nothing this walk may reach while it lasts.
        let _walking = self.walk();
        // Read before the walk: every registration numbered below it is reachable now, itself or its replacement
        // (`push_over` links before it counts). One made during the walk may or may not be seen: it is numbered at or
        // above it, and recorded in `done` if applied.
        let listed = self.count.load(Ordering::Acquire);
        let mut node = self.newest.load(Ordering::SeqCst);
        let mut missing: Vec<&GkSetupNode> = Vec::new();
        // Of `done`, what is still listed: a replaced number is forgotten, also while a registration keeps failing.
        let mut still_done: Vec<u64> = Vec::new();
        // A replacement takes the place of the one it replaced, so the numbers are not in order along the list: the
        // whole list is walked. It holds one node per key, and is walked only when something changed.
        // SAFETY: a node reached while counted in stays alive until counted out, and only its `older` changes.
        while let Some(current) = unsafe { node.as_ref() } {
            if current.seq >= *applied {
                if done.contains(&current.seq) {
                    still_done.push(current.seq);
                } else {
                    missing.push(current);
                }
            }
            node = current.older.load(Ordering::SeqCst);
        }
        *done = still_done;
        for current in missing.into_iter().rev() {
            current.setup.call(conn, GkConnectionRole::Reader)?;
            done.push(current.seq);
        }
        // Everything numbered below `listed` is applied, or was replaced by what is.
        *applied = (*applied).max(listed);
        done.retain(|seq| *seq >= *applied);
        Ok(())
    }
}

impl Drop for GkSetupList {
    fn drop(&mut self) {
        let retired = self.retired.get_mut();
        for node in retired.current.drain(..).chain(retired.previous.drain(..)) {
            // SAFETY: unlinked by `push_over`, and nobody else holds the list any more.
            drop(unsafe { Box::from_raw(node) });
        }
        let mut node = *self.newest.get_mut();
        while !node.is_null() {
            // SAFETY: made by `Box::into_raw` in `push_over`; nobody else holds the list any more.
            let mut boxed = unsafe { Box::from_raw(node) };
            node = *boxed.older.get_mut();
        }
    }
}
