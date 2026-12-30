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
use crate::error;
use crate::helpers::contain::contain;
use crate::helpers::refcount::intrusive_refcount;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use rusqlite::Connection;
use std::{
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
    key: Option<GkCompactStr>,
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
    pub(crate) fn new() -> GkArc<Self> {
        Self {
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
    /// same key before it is unlinked, and freed once no reader walks the list.
    ///
    /// # Safety
    /// Called on the writer thread only (from a job), so that one thread at a time changes the links and `retired`.
    #[cfg(test)]
    pub(crate) unsafe fn push(&self, key: Option<GkCompactStr>, setup: GkArc<GkConnectionSetup>) {
        // SAFETY: the caller's contract.
        unsafe { self.push_over(key, &[], setup) }
    }

    /// [`push`](Self::push) of a registration that also takes the place of those of the keys `over`: what it sets
    /// undoes or covers what they set (removing a function removes it for every text encoding). All of them are
    /// unlinked, and the new one stands where the oldest of them stood.
    ///
    /// # Safety
    /// As [`push`](Self::push).
    pub(crate) unsafe fn push_over(
        &self,
        key: Option<GkCompactStr>,
        over: &[GkCompactStr],
        setup: GkArc<GkConnectionSetup>,
    ) {
        // SAFETY: the caller's contract: this thread alone touches `retired`.
        let retired = unsafe { &mut *self.retired.get() };
        let replaces = |node: &GkSetupNode| match (&node.key, &key) {
            (Some(theirs), Some(ours)) => theirs == ours || over.contains(theirs),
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
    /// Called on the writer thread only, as [`push`](Self::push).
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
                // SAFETY: made by `Box::into_raw` in `push`, unlinked before this epoch began, and the readers that
                // could reach it have counted out (see above): none can reach it any more.
                let node = unsafe { Box::from_raw(node) };
                // What a registration captured may panic when dropped, and this is the writer thread.
                if contain(|| drop(node)).is_none() {
                    log::error!("{}", error::REGISTRATION_DROP_PANICKED);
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
        // Counted in before the first load: the writer frees nothing this walk may reach while it lasts.
        let epoch = self.epoch.load(Ordering::SeqCst);
        let walking = &self.walking[epoch as usize];
        walking.fetch_add(1, Ordering::SeqCst);
        let _walking = GkWalking(walking);
        // Read before the walk: every registration numbered below it is reachable now, itself or its replacement
        // (`push` links before it counts). One made during the walk may or may not be seen: it is numbered at or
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
        let retired = unsafe { &*self.retired.get() };
        count + retired.current.len() + retired.previous.len()
    }
}

impl Drop for GkSetupList {
    fn drop(&mut self) {
        let retired = self.retired.get_mut();
        for node in retired.current.drain(..).chain(retired.previous.drain(..)) {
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

    fn logging(n: i64) -> GkArc<GkConnectionSetup> {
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
        list.catch_up(&mut conn, &mut applied, &mut Vec::new())
            .unwrap();
        assert_eq!((list.len(), applied), (0, 0));
        // SAFETY: this test is the one thread that pushes.
        unsafe {
            list.push(None, logging(1));
            list.push(None, logging(2));
        }
        list.catch_up(&mut conn, &mut applied, &mut Vec::new())
            .unwrap();
        // SAFETY: as above.
        unsafe { list.push(None, logging(3)) };
        list.catch_up(&mut conn, &mut applied, &mut Vec::new())
            .unwrap();
        list.catch_up(&mut conn, &mut applied, &mut Vec::new())
            .unwrap();
        assert_eq!((list.len(), applied), (3, 3));
        assert_eq!(logged(&conn), [1, 2, 3]);
    }

    #[test]
    fn a_failing_registration_does_not_grow_what_a_reader_remembers() {
        let list = GkSetupList::new();
        let key = || Some("busy".to_owned());
        let failing = GkConnectionSetup::new(|_: &mut Connection, _| {
            Err(rusqlite::Error::QueryReturnedNoRows)
        });
        // SAFETY: this test is the one thread that pushes.
        unsafe {
            list.push(key(), logging(0));
            list.push(None, failing);
        }
        let mut conn = log_table();
        let (mut applied, mut done) = (0, Vec::new());
        for n in 1..=100 {
            // SAFETY: as above.
            unsafe { list.push(key(), logging(n)) };
            assert!(list.catch_up(&mut conn, &mut applied, &mut done).is_err());
        }
        assert_eq!(done.len(), 1);
    }

    #[test]
    fn a_keyed_registration_replaces_the_one_before_it_and_frees_it() {
        let list = GkSetupList::new();
        let key = || Some("busy".to_owned());
        let mut early = log_table();
        let mut early_applied = 0;
        // SAFETY: this test is the one thread that pushes.
        unsafe { list.push(key(), logging(1)) };
        list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
            .unwrap();
        for n in 2..=100 {
            // SAFETY: as above.
            unsafe { list.push(key(), logging(n)) };
        }
        // SAFETY: as above.
        unsafe { list.push(None, logging(1000)) };
        // One node per key, plus the keyless one; nothing retired is left, since no reader walked meanwhile.
        assert_eq!(list.nodes(), 2);
        // A reader that saw the first applies only the latest of the key; a new one, only what is still listed.
        list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
            .unwrap();
        assert_eq!(logged(&early), [1, 100, 1000]);
        let mut late = log_table();
        let mut late_applied = 0;
        list.catch_up(&mut late, &mut late_applied, &mut Vec::new())
            .unwrap();
        assert_eq!(logged(&late), [100, 1000]);
        assert_eq!((early_applied, late_applied), (list.len(), list.len()));
    }

    #[test]
    fn a_replacement_keeps_the_place_of_the_one_it_replaces() {
        let list = GkSetupList::new();
        let key = || Some("f".to_owned());
        let mut early = log_table();
        let mut early_applied = 0;
        // SAFETY: this test is the one thread that pushes.
        unsafe {
            list.push(key(), logging(1));
            list.push(None, logging(2));
        }
        list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
            .unwrap();
        // SAFETY: as above.
        unsafe { list.push(key(), logging(3)) };
        // A reader that applied the first applies the new one; a new reader applies it before what came after the
        // first, as the writer had.
        list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
            .unwrap();
        assert_eq!(logged(&early), [1, 2, 3]);
        let mut late = log_table();
        let mut late_applied = 0;
        list.catch_up(&mut late, &mut late_applied, &mut Vec::new())
            .unwrap();
        assert_eq!(logged(&late), [3, 2]);
    }

    #[test]
    fn a_reader_that_failed_resumes_without_applying_twice() {
        static FAIL: AtomicU32 = AtomicU32::new(1);
        let list = GkSetupList::new();
        let failing = GkConnectionSetup::new(|conn: &mut Connection, _| {
            if FAIL.load(Ordering::SeqCst) == 1 {
                return Err(rusqlite::Error::InvalidQuery);
            }
            conn.execute("INSERT INTO log VALUES (99)", []).map(drop)
        });
        // SAFETY: this test is the one thread that pushes.
        unsafe {
            list.push(Some("a".to_owned()), logging(1));
            list.push(None, logging(2));
            list.push(Some("a".to_owned()), logging(3));
            list.push(None, failing);
        }
        let mut conn = log_table();
        let (mut applied, mut done) = (0, Vec::new());
        assert!(list.catch_up(&mut conn, &mut applied, &mut done).is_err());
        FAIL.store(0, Ordering::SeqCst);
        list.catch_up(&mut conn, &mut applied, &mut done).unwrap();
        assert_eq!(logged(&conn), [3, 2, 99]);
        assert_eq!((applied, done.len()), (list.len(), 0));
    }

    #[test]
    fn a_node_retired_while_a_reader_walks_waits_for_it() {
        let list = GkSetupList::new();
        let key = || Some("k".to_owned());
        // SAFETY: this test is the one thread that pushes.
        unsafe { list.push(key(), logging(1)) };
        let walker = count_in(&list);
        // SAFETY: as above.
        unsafe { list.push(key(), logging(2)) };
        assert_eq!(list.nodes(), 2, "kept while a reader walks");
        count_out(&list, walker);
        // SAFETY: as above.
        unsafe { list.reclaim() };
        assert_eq!(list.nodes(), 1, "freed once none does");
    }

    /// Counts a reader in as `catch_up` does, and returns the counter it is on.
    fn count_in(list: &GkSetupList) -> usize {
        let epoch = list.epoch.load(Ordering::SeqCst) as usize;
        list.walking[epoch].fetch_add(1, Ordering::SeqCst);
        epoch
    }

    fn count_out(list: &GkSetupList, epoch: usize) {
        list.walking[epoch].fetch_sub(1, Ordering::SeqCst);
    }

    #[test]
    fn readers_that_overlap_without_end_hold_back_two_epochs_at_most() {
        let list = GkSetupList::new();
        let key = || Some("k".to_owned());
        // SAFETY: this test is the one thread that pushes.
        unsafe { list.push(key(), logging(0)) };
        // Some reader is always walking: each counts in before the one before it counts out.
        let mut walker = count_in(&list);
        for n in 1..=1000 {
            // SAFETY: as above.
            unsafe { list.push(key(), logging(n)) };
            let next = count_in(&list);
            count_out(&list, walker);
            walker = next;
            assert!(
                list.nodes() <= 3,
                "{} nodes after {n} changes",
                list.nodes()
            );
        }
        count_out(&list, walker);
        // SAFETY: as above.
        unsafe { list.reclaim() };
        assert_eq!(list.nodes(), 1);
    }
}
