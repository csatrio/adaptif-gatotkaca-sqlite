//! Registrations made at run time for every connection of a database: functions, collations, limits, hooks and the
//! like, which rusqlite sets on its one connection. The writer applies each at once, as a job; each reader applies the
//! ones it has not seen before its next use.
//!
//! The list is read without a lock: a reader compares the count it has applied with the count of registrations, which
//! is one atomic load per read when nothing is new. Only the writer thread changes it. A registration with a key
//! replaces the one before it with the same key (a second `busy_timeout`, a function registered again or removed): the
//! old node is unlinked, and freed once no reader is walking the list, so the list holds one node per key, not one per
//! call.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkConnectionRole;
use crate::counter::GkCompactStr;
use crate::erased::erased_closure;
use crate::refcount::intrusive_refcount;
use adaptif_gatotkaca_utils::GkRefCounted;
use rusqlite::Connection;
use smallvec::SmallVec;
use std::{
    cell::UnsafeCell,
    ptr,
    sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering},
};

// ============================================================================
// Registration Definition
// ============================================================================

erased_closure!(
    /// One registration, applied to every connection it is for. `new` returns it shared.
    pub struct GkConnectionSetup: Fn(conn: &mut Connection, role: GkConnectionRole) -> rusqlite::Result<()>
);

/// One registration for the readers, and the ones made before it.
struct GkSetupNode {
    /// What it sets, when a later registration of the same key replaces it; `None`: kept for good.
    key: Option<GkCompactStr>,
    setup: GkRefCounted<GkConnectionSetup>,
    /// The one made before it that is still in the list, or null.
    older: AtomicPtr<GkSetupNode>,
    /// How many were made before it.
    seq: u64,
}

// ============================================================================
// List Definition
// ============================================================================

/// The registrations every reader of one database applies, newest first.
pub(crate) struct GkSetupList {
    /// Nodes unlinked while a reader may still be walking past them. Touched by the writer thread alone.
    retired: UnsafeCell<Vec<*mut GkSetupNode>>,
    newest: AtomicPtr<GkSetupNode>,
    /// Registrations made so far: the count a reader has applied once it is up to date.
    count: AtomicU64,
    /// Readers walking the list now. A retired node is freed only when there are none.
    walking: AtomicU32,
    refs: AtomicU32,
}

intrusive_refcount!(GkSetupList);

// SAFETY: the nodes are reached through `newest` and `older`, published with `Release` (unlinked with `SeqCst`) and read
// with `Acquire` (`SeqCst` while walking); a node's fields other than `older` never change once published, and a node
// is freed only by the writer thread when no reader walks, or by `Drop`. `retired` is touched by the writer thread
// alone (`push` and `reclaim` require it). The setups in the nodes are `Send + Sync`.
unsafe impl Send for GkSetupList {}
// SAFETY: as above.
unsafe impl Sync for GkSetupList {}

/// Counts a reader out of the list when its walk ends, a panicking registration included.
struct GkWalking<'a>(&'a AtomicU32);

impl Drop for GkWalking<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl GkSetupList {
    pub(crate) fn new() -> GkRefCounted<Self> {
        Self {
            retired: UnsafeCell::new(Vec::new()),
            newest: AtomicPtr::new(ptr::null_mut()),
            count: AtomicU64::new(0),
            walking: AtomicU32::new(0),
            refs: AtomicU32::new(0),
        }
        .into_counted()
    }

    /// How many registrations there are: the number a reader has applied once it is up to date.
    #[inline]
    pub(crate) fn len(&self) -> u64 {
        self.count.load(Ordering::Acquire)
    }

    /// Adds a registration for the readers: each applies it before its next use. With a key, the registration of the
    /// same key before it is unlinked, and freed once no reader walks the list.
    ///
    /// # Safety
    /// Called on the writer thread only (from a job), so that one thread at a time changes the links and `retired`.
    pub(crate) unsafe fn push(
        &self,
        key: Option<GkCompactStr>,
        setup: GkRefCounted<GkConnectionSetup>,
    ) {
        // SAFETY: the caller's contract: this thread alone touches `retired`.
        let retired = unsafe { &mut *self.retired.get() };
        // BRANCH: a registration that replaces an earlier one of the same key; there is at most one
        if let Some(key) = &key {
            let mut link = &self.newest;
            // SAFETY: a linked node is alive: only this thread unlinks and frees.
            while let Some(node) = unsafe { link.load(Ordering::Acquire).as_ref() } {
                if node.key.as_ref() == Some(key) {
                    // `SeqCst`, against the `walking` load in `reclaim`: a reader counted in after it sees the node
                    // gone.
                    link.store(node.older.load(Ordering::Acquire), Ordering::SeqCst);
                    retired.push(ptr::from_ref(node).cast_mut());
                    break;
                }
                link = &node.older;
            }
        }
        let seq = self.count.load(Ordering::Relaxed);
        let node = Box::into_raw(Box::new(GkSetupNode {
            key,
            setup,
            older: AtomicPtr::new(self.newest.load(Ordering::Acquire)),
            seq,
        }));
        self.newest.store(node, Ordering::SeqCst);
        // After the node: a reader that sees the count finds the node.
        self.count.store(seq + 1, Ordering::Release);
        // SAFETY: the caller's contract.
        unsafe { self.reclaim() };
    }

    /// Frees the retired nodes if no reader is walking the list; otherwise they wait for a later call.
    ///
    /// # Safety
    /// Called on the writer thread only, as [`push`](Self::push).
    pub(crate) unsafe fn reclaim(&self) {
        // SAFETY: the caller's contract.
        let retired = unsafe { &mut *self.retired.get() };
        // BRANCH: nothing to free, or a reader may stand on a retired node
        if retired.is_empty() || self.walking.load(Ordering::SeqCst) != 0 {
            return;
        }
        for node in retired.drain(..) {
            // SAFETY: made by `Box::into_raw` in `push`, unlinked, and no reader walks: none can reach it any more.
            drop(unsafe { Box::from_raw(node) });
        }
    }

    /// Applies to `conn` the registrations after the first `applied`, oldest first, and counts each one done. Stops
    /// at the first that fails, which is tried again at the next use.
    pub(crate) fn catch_up(
        &self,
        conn: &mut Connection,
        applied: &mut u64,
    ) -> rusqlite::Result<()> {
        // Counted in before the first load: the writer frees nothing while this walk lasts.
        self.walking.fetch_add(1, Ordering::SeqCst);
        let _walking = GkWalking(&self.walking);
        let mut node = self.newest.load(Ordering::SeqCst);
        let mut missing: SmallVec<[&GkSetupNode; 4]> = SmallVec::new();
        // SAFETY: a node reached while counted in stays alive until counted out, and only its `older` changes.
        while let Some(current) = unsafe { node.as_ref() }
            && current.seq >= *applied
        {
            missing.push(current);
            node = current.older.load(Ordering::SeqCst);
        }
        for current in missing.into_iter().rev() {
            current.setup.call(conn, GkConnectionRole::Reader)?;
            *applied = current.seq + 1;
        }
        Ok(())
    }

    /// How many nodes the list holds, retired ones included. For tests.
    #[cfg(test)]
    fn nodes(&self) -> usize {
        let mut count = 0;
        let mut node = self.newest.load(Ordering::Acquire);
        // SAFETY: tests call it from the one thread that pushes.
        while let Some(current) = unsafe { node.as_ref() } {
            count += 1;
            node = current.older.load(Ordering::Acquire);
        }
        // SAFETY: as above.
        count + unsafe { &*self.retired.get() }.len()
    }
}

impl Drop for GkSetupList {
    fn drop(&mut self) {
        for node in self.retired.get_mut().drain(..) {
            // SAFETY: unlinked by `push`, and nobody else holds the list any more.
            drop(unsafe { Box::from_raw(node) });
        }
        let mut node = *self.newest.get_mut();
        while !node.is_null() {
            // SAFETY: made by `Box::into_raw` in `push`; nobody else holds the list any more.
            let mut boxed = unsafe { Box::from_raw(node) };
            node = *boxed.older.get_mut();
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn logging(n: i64) -> GkRefCounted<GkConnectionSetup> {
        GkConnectionSetup::new(move |conn: &mut Connection, _| {
            conn.execute("INSERT INTO log VALUES (?1)", [n]).map(drop)
        })
    }

    fn logged(conn: &Connection) -> Vec<i64> {
        let mut stmt = conn.prepare("SELECT n FROM log").unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn log_table() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE log (n INTEGER)").unwrap();
        conn
    }

    #[test]
    fn a_reader_catches_up_in_order_and_only_once() {
        let list = GkSetupList::new();
        let mut conn = log_table();
        let mut applied = 0;
        list.catch_up(&mut conn, &mut applied).unwrap();
        assert_eq!((list.len(), applied), (0, 0));
        // SAFETY: this test is the one thread that pushes.
        unsafe {
            list.push(None, logging(1));
            list.push(None, logging(2));
        }
        list.catch_up(&mut conn, &mut applied).unwrap();
        // SAFETY: as above.
        unsafe { list.push(None, logging(3)) };
        list.catch_up(&mut conn, &mut applied).unwrap();
        list.catch_up(&mut conn, &mut applied).unwrap();
        assert_eq!((list.len(), applied), (3, 3));
        assert_eq!(logged(&conn), [1, 2, 3]);
    }

    #[test]
    fn a_keyed_registration_replaces_the_one_before_it_and_frees_it() {
        let list = GkSetupList::new();
        let key = || Some(GkCompactStr::new("busy"));
        let mut early = log_table();
        let mut early_applied = 0;
        // SAFETY: this test is the one thread that pushes.
        unsafe { list.push(key(), logging(1)) };
        list.catch_up(&mut early, &mut early_applied).unwrap();
        for n in 2..=100 {
            // SAFETY: as above.
            unsafe { list.push(key(), logging(n)) };
        }
        // SAFETY: as above.
        unsafe { list.push(None, logging(1000)) };
        // One node per key, plus the keyless one; nothing retired is left, since no reader walked meanwhile.
        assert_eq!(list.nodes(), 2);
        // A reader that saw the first applies only the latest of the key; a new one, only what is still listed.
        list.catch_up(&mut early, &mut early_applied).unwrap();
        assert_eq!(logged(&early), [1, 100, 1000]);
        let mut late = log_table();
        let mut late_applied = 0;
        list.catch_up(&mut late, &mut late_applied).unwrap();
        assert_eq!(logged(&late), [100, 1000]);
        assert_eq!((early_applied, late_applied), (list.len(), list.len()));
    }

    #[test]
    fn a_node_retired_while_a_reader_walks_waits_for_it() {
        let list = GkSetupList::new();
        let key = || Some(GkCompactStr::new("k"));
        // SAFETY: this test is the one thread that pushes.
        unsafe { list.push(key(), logging(1)) };
        list.walking.fetch_add(1, Ordering::SeqCst);
        // SAFETY: as above.
        unsafe { list.push(key(), logging(2)) };
        assert_eq!(list.nodes(), 2, "kept while a reader walks");
        list.walking.fetch_sub(1, Ordering::SeqCst);
        // SAFETY: as above.
        unsafe { list.reclaim() };
        assert_eq!(list.nodes(), 1, "freed once none does");
    }
}
