//! Registrations made at run time for every connection of a database: functions, collations, limits, hooks and the
//! like, which rusqlite sets on its one connection. The writer applies each at once, as a job; each reader applies the
//! ones it has not seen before its next use.
//!
//! The list only grows, and is read without a lock: a reader compares the count it has applied with the newest node's
//! number, which is one atomic load per read when nothing is new.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkConnectionRole;
use crate::erased::erased_closure;
use adaptif_gatotkaca_utils::GkRefCounted;
use rusqlite::Connection;
use smallvec::SmallVec;
use std::{
    ptr,
    sync::atomic::{AtomicPtr, Ordering},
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
    setup: GkRefCounted<GkConnectionSetup>,
    /// The one made before, or null.
    older: *mut GkSetupNode,
    /// How many were made before it.
    seq: u64,
}

// ============================================================================
// List Definition
// ============================================================================

/// The registrations every reader of one database applies, newest first.
pub(crate) struct GkSetupList {
    newest: AtomicPtr<GkSetupNode>,
}

// SAFETY: the nodes are reached through `newest`, published with `Release` and read with `Acquire`; a node is never
// changed once published, and only `Drop`, with no other user left, frees them. The setups in them are `Send + Sync`.
unsafe impl Send for GkSetupList {}
// SAFETY: as above.
unsafe impl Sync for GkSetupList {}

impl GkSetupList {
    pub(crate) const fn new() -> Self {
        Self {
            newest: AtomicPtr::new(ptr::null_mut()),
        }
    }

    /// How many registrations there are: the number a reader has applied once it is up to date.
    #[inline]
    pub(crate) fn len(&self) -> u64 {
        let newest = self.newest.load(Ordering::Acquire);
        // SAFETY: a published node lives as long as the list.
        unsafe { newest.as_ref() }.map_or(0, |node| node.seq + 1)
    }

    /// Adds a registration for the readers: each applies it before its next use.
    pub(crate) fn push(&self, setup: GkRefCounted<GkConnectionSetup>) {
        let node = Box::into_raw(Box::new(GkSetupNode {
            setup,
            older: ptr::null_mut(),
            seq: 0,
        }));
        let mut older = self.newest.load(Ordering::Acquire);
        loop {
            // SAFETY: `node` is not published yet, so this thread alone touches it; `older` is published, so alive.
            unsafe {
                (*node).older = older;
                (*node).seq = older.as_ref().map_or(0, |o| o.seq + 1);
            }
            match self.newest.compare_exchange_weak(
                older,
                node,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(now) => older = now,
            }
        }
    }

    /// Applies to `conn` the registrations after the first `applied`, oldest first, and counts each one done. Stops
    /// at the first that fails, which is tried again at the next use.
    pub(crate) fn catch_up(
        &self,
        conn: &mut Connection,
        applied: &mut u64,
    ) -> rusqlite::Result<()> {
        let mut node = self.newest.load(Ordering::Acquire);
        let mut missing: SmallVec<[&GkSetupNode; 4]> = SmallVec::new();
        // SAFETY: published nodes live as long as the list, and are not changed.
        while let Some(current) = unsafe { node.as_ref() }
            && current.seq >= *applied
        {
            missing.push(current);
            node = current.older;
        }
        for current in missing.into_iter().rev() {
            current.setup.call(conn, GkConnectionRole::Reader)?;
            *applied = current.seq + 1;
        }
        Ok(())
    }
}

impl Drop for GkSetupList {
    fn drop(&mut self) {
        let mut node = *self.newest.get_mut();
        while !node.is_null() {
            // SAFETY: made by `Box::into_raw` in `push`; nobody else holds the list any more.
            let boxed = unsafe { Box::from_raw(node) };
            node = boxed.older;
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_catches_up_in_order_and_only_once() {
        let list = GkSetupList::new();
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE log (n INTEGER)").unwrap();
        let logging = |n: i64| {
            GkConnectionSetup::new(move |conn: &mut Connection, _| {
                conn.execute("INSERT INTO log VALUES (?1)", [n]).map(drop)
            })
        };
        let mut applied = 0;
        list.catch_up(&mut conn, &mut applied).unwrap();
        assert_eq!((list.len(), applied), (0, 0));
        list.push(logging(1));
        list.push(logging(2));
        list.catch_up(&mut conn, &mut applied).unwrap();
        list.push(logging(3));
        list.catch_up(&mut conn, &mut applied).unwrap();
        list.catch_up(&mut conn, &mut applied).unwrap();
        assert_eq!((list.len(), applied), (3, 3));
        let mut stmt = conn.prepare("SELECT n FROM log").unwrap();
        let logged: Vec<i64> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(logged, [1, 2, 3]);
    }
}
