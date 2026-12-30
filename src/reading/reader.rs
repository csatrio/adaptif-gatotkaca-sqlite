// ============================================================================
// Import Definition
// ============================================================================

use crate::SqliteFastU64Map;
use crate::config::{GkConnectionOptions, GkMemoryBudget};
use crate::counter::GkSqliteParams;
use crate::error;
use crate::error::{GkPanicError, GkSqliteErrorEnum};
use crate::helpers::constants;
use crate::refcount::intrusive_refcount;
use crate::setup::GkSetupList;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use rusqlite::{Connection, OpenFlags, Params, Row, Rows};
use std::{
    cell::{Cell, RefCell, UnsafeCell},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
    sync::atomic::{AtomicBool, AtomicI64, AtomicPtr, AtomicU8, AtomicU32, AtomicU64, Ordering},
};

// ============================================================================
// Thread Slot Definition
// ============================================================================

/// One thread's reader of one database.
struct GkReaderConn {
    conn: Connection,
    /// The run-time registrations numbered at or above `applied` that it applied before one failed.
    done: Vec<u64>,
    /// Every run-time registration numbered below it is applied (or replaced by one that is).
    applied: u64,
}

impl GkReaderConn {
    fn open(path: &str, options: &GkConnectionOptions) -> Result<Self, GkSqliteErrorEnum> {
        Ok(Self {
            conn: open_reader_connection(path, options)?,
            done: Vec::new(),
            applied: 0,
        })
    }
}

/// What a thread keeps for one database, touched by that thread alone while the slot is open.
pub(crate) struct GkSlotOwned {
    /// The reader, opened at its first use.
    reader: Option<GkReaderConn>,
    /// This thread's own memory map and page cache for its reader, over the database's.
    pub(crate) memory: Option<GkMemoryBudget>,
}

/// The slot is its thread's, idle.
const SLOT_OPEN: u8 = 0;
/// Its thread is using what the slot owns (`GkSlotUse`).
const SLOT_BUSY: u8 = 1;
/// It was closed while busy: the thread closes it when it is done (`GkSlotUse::drop`).
const SLOT_CLOSING: u8 = 2;
/// Its thread exited or its database dropped; its reader is dropped.
const SLOT_CLOSED: u8 = 3;

/// Databases closed, ever: a thread that sees it change sweeps the closed slots out of its map.
static CLOSED_DATABASES: AtomicU64 = AtomicU64::new(0);

/// What one thread keeps for one database: its reader and its last write. The thread holds it in a thread-local map,
/// and the database links it in its [`GkSlotRegistry`], so that a database that drops closes every thread's reader at
/// once, and the writer can tell when a thread is gone.
pub(crate) struct GkThreadSlot {
    /// Touched by the owning thread while the slot is open, then by the one that closed it.
    owned: UnsafeCell<GkSlotOwned>,
    registry: GkArc<GkSlotRegistry>,
    /// The next slot in the registry.
    next: AtomicPtr<GkThreadSlot>,
    /// The owning thread's [`GkCallerId`](crate::GkCallerId).
    caller: u64,
    /// What the writer reported after this thread's last synchronous write: the rowid. Atomics, so that the thread
    /// reaches them while a read of its own holds the slot (a row callback that writes, or asks); no other thread does.
    last_insert_rowid: AtomicI64,
    /// And the rows it changed.
    changes: AtomicU64,
    refs: GkCount,
    state: AtomicU8,
    /// The thread's transaction was rolled back without its asking, and it has not been told: set and cleared by the
    /// writer thread, read by the owner before a read.
    lost: AtomicBool,
}

intrusive_refcount!(GkThreadSlot);

// SAFETY: `owned` is touched only by a thread that won `state` for it: the owner, from open to busy (back to open, or to
// closed if a close came meanwhile, when it is done); or a closer, from open to closed. Each exchange is `AcqRel`, so
// every touch happens after the last one. The `Connection` in it is `Send`. The other fields are atomics, the registry
// handle and a constant.
unsafe impl Send for GkThreadSlot {}
// SAFETY: as above.
unsafe impl Sync for GkThreadSlot {}

impl GkThreadSlot {
    /// Marks, or clears, that the thread's transaction was lost and it is yet to be told. The writer thread's.
    pub(crate) fn set_lost(&self, lost: bool) {
        self.lost.store(lost, Ordering::Release);
    }

    /// Whether its thread still has it: not closed, nor being closed.
    #[inline]
    pub(crate) fn is_open(&self) -> bool {
        matches!(self.state.load(Ordering::Acquire), SLOT_OPEN | SLOT_BUSY)
    }

    /// Closes the slot and drops its reader, at once if its thread is not using it, or when the thread is done. Once:
    /// the thread exiting and the database dropping may race, and one of them closes it.
    fn close(&self) {
        let mut state = self.state.load(Ordering::Acquire);
        loop {
            let next = match state {
                SLOT_OPEN => SLOT_CLOSED,
                SLOT_BUSY => SLOT_CLOSING,
                // Closed already, or the thread will.
                _ => return,
            };
            match self
                .state
                .compare_exchange(state, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) if next == SLOT_CLOSED => return self.drop_owned(),
                Ok(_) => return,
                Err(now) => state = now,
            }
        }
    }

    /// Drops what the slot owns, once it is closed, and counts it for the writer to unlink.
    fn drop_owned(&self) {
        // SAFETY: the caller won the exchange to closed: nothing else touches `owned` any more.
        let reader = unsafe { (*self.owned.get()).reader.take() };
        drop(reader);
        self.registry.closed.fetch_add(1, Ordering::Release);
    }

    /// Closes the thread's reader, unless the slot is in use or closed. The owning thread calls it, with its map of
    /// slots let go: the connection runs destructors as it closes, and they may use a database.
    fn close_reader(&self) {
        let reader = self.enter().and_then(|mut slot| slot.owned().reader.take());
        drop(reader);
    }

    /// The thread takes its slot for a while. `None`: it is closed, or closing.
    fn enter(&self) -> Option<GkSlotUse<'_>> {
        self.state
            .compare_exchange(SLOT_OPEN, SLOT_BUSY, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| GkSlotUse { slot: self })
    }
}

/// The thread's use of its slot: what the slot owns is its alone until this drops.
pub(crate) struct GkSlotUse<'a> {
    slot: &'a GkThreadSlot,
}

impl GkSlotUse<'_> {
    /// What the slot owns.
    pub(crate) fn owned(&mut self) -> &mut GkSlotOwned {
        // SAFETY: the slot is busy, held by this use, so nothing else touches `owned` until it drops.
        unsafe { &mut *self.slot.owned.get() }
    }
}

impl Drop for GkSlotUse<'_> {
    fn drop(&mut self) {
        // BRANCH: a close came while the thread used the slot: it is the thread's to finish
        if self
            .slot
            .state
            .compare_exchange(SLOT_BUSY, SLOT_OPEN, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            self.slot.state.store(SLOT_CLOSED, Ordering::Release);
            self.slot.drop_owned();
        }
    }
}

/// The slots of one database's threads: a list that threads push onto, that only the writer thread unlinks from, and
/// that the database closes whole when it drops.
pub(crate) struct GkSlotRegistry {
    head: AtomicPtr<GkThreadSlot>,
    refs: GkCount,
    /// Slots closed while linked, which the writer has not unlinked yet.
    closed: AtomicU32,
    /// A thread is unlinking them in place of a writer that has stopped.
    pruning: AtomicBool,
}

intrusive_refcount!(GkSlotRegistry);

impl GkSlotRegistry {
    pub(crate) fn new() -> GkArc<Self> {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
            refs: GkCount::new(),
            closed: AtomicU32::new(0),
            pruning: AtomicBool::new(false),
        }
        .into_counted()
    }

    /// Slots closed but still linked: the writer prunes when there are some.
    #[inline]
    pub(crate) fn closed(&self) -> u32 {
        self.closed.load(Ordering::Acquire)
    }

    /// How many slots are linked. For tests, from a thread other than the writer while no prune is running.
    #[cfg(test)]
    pub(crate) fn linked(&self) -> usize {
        let mut count = 0;
        let mut node = self.head.load(Ordering::Acquire);
        // SAFETY: a linked slot is alive until a prune, and the caller keeps the writer from one.
        while let Some(current) = unsafe { node.as_ref() } {
            count += 1;
            node = current.next.load(Ordering::Acquire);
        }
        count
    }

    /// Links a slot, which the registry holds one count of until it unlinks it.
    fn link(&self, slot: &GkArc<GkThreadSlot>) {
        let raw = GkArc::into_raw(slot.clone()).cast_mut();
        let mut head = self.head.load(Ordering::Acquire);
        loop {
            // SAFETY: `raw` is not published yet: this thread alone touches it.
            unsafe { (*raw).next.store(head, Ordering::Relaxed) };
            match self
                .head
                .compare_exchange_weak(head, raw, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return,
                Err(now) => head = now,
            }
        }
    }

    /// Unlinks and releases the closed slots.
    ///
    /// # Safety
    /// Called on the writer thread only, which alone unlinks, and never while `close_all` runs.
    pub(crate) unsafe fn prune(&self) {
        // Taken whole: a slot closed from now on counts for the next prune, even if this one unlinks it already.
        if self.closed.swap(0, Ordering::AcqRel) == 0 {
            return;
        }
        let mut prev: Option<&GkThreadSlot> = None;
        let mut node = self.head.load(Ordering::Acquire);
        // SAFETY: a linked slot is alive: the registry holds a count of it, which only this thread gives up.
        while let Some(current) = unsafe { node.as_ref() } {
            let next = current.next.load(Ordering::Acquire);
            if current.state.load(Ordering::Acquire) != SLOT_CLOSED {
                prev = Some(current);
                node = next;
                continue;
            }
            let unlinked = match prev {
                // The head is where threads push: it moves only if no thread pushed meanwhile.
                None => self
                    .head
                    .compare_exchange(node, next, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok(),
                Some(prev) => {
                    prev.next.store(next, Ordering::Release);
                    true
                }
            };
            if unlinked {
                // SAFETY: the count `link` gave the list; the slot is unreachable from the list now.
                drop(unsafe { GkArc::from_raw(node) });
                node = next;
            } else {
                // A thread pushed in front of it: start again from the new head.
                prev = None;
                node = self.head.load(Ordering::Acquire);
            }
        }
    }

    /// [`prune`](Self::prune) by any thread, once the writer has stopped. One at a time: a thread that finds another at
    /// it leaves what it did not see to the next.
    ///
    /// # Safety
    /// Called only once the writer takes no more messages (it unlinks nothing any more), and never while `close_all`
    /// runs.
    pub(crate) unsafe fn prune_orphaned(&self) {
        if !self.pruning.swap(true, Ordering::Acquire) {
            // SAFETY: from the contract and the flag, this thread alone unlinks.
            unsafe { self.prune() };
            self.pruning.store(false, Ordering::Release);
        }
    }

    /// The open slot of the thread `caller`, if it has one.
    ///
    /// # Safety
    /// As [`prune`](Self::prune): called on the writer thread only.
    pub(crate) unsafe fn find(&self, caller: u64) -> Option<GkArc<GkThreadSlot>> {
        let mut node = self.head.load(Ordering::Acquire);
        // SAFETY: as in `prune`: nothing else unlinks.
        while let Some(current) = unsafe { node.as_ref() } {
            if current.caller == caller && current.is_open() {
                // SAFETY: the count the list holds keeps it alive while a new one is made. `ManuallyDrop`: the
                // list's share is only borrowed here, never given back.
                let found = std::mem::ManuallyDrop::new(unsafe { GkArc::from_raw(node) });
                return Some(GkArc::clone(&found));
            }
            node = current.next.load(Ordering::Acquire);
        }
        None
    }

    /// Closes every slot, dropping each thread's reader, and empties the list. For a database that drops.
    ///
    /// # Safety
    /// Nothing else unlinks meanwhile: the writer thread has stopped, or this is it.
    pub(crate) unsafe fn close_all(&self) {
        let mut node = self.head.swap(ptr::null_mut(), Ordering::AcqRel);
        // SAFETY: the list's count keeps each slot alive until released here, and nothing else unlinks.
        while let Some(current) = unsafe { node.as_ref() } {
            let next = current.next.load(Ordering::Acquire);
            current.close();
            // SAFETY: the count `link` gave the list, given up once.
            drop(unsafe { GkArc::from_raw(node) });
            node = next;
        }
        self.closed.store(0, Ordering::Release);
        // Threads sweep their slots of this database out of their maps at their next use of any.
        CLOSED_DATABASES.fetch_add(1, Ordering::Release);
    }
}

impl Drop for GkSlotRegistry {
    fn drop(&mut self) {
        let mut node = *self.head.get_mut();
        while !node.is_null() {
            // SAFETY: the list's count of each linked slot, given up once; nobody else holds the registry.
            let slot = unsafe { GkArc::from_raw(node) };
            node = slot.next.load(Ordering::Acquire);
        }
    }
}

/// A thread's hold on its slot. Dropping it, when the thread exits, closes the slot.
struct GkSlotHandle(GkArc<GkThreadSlot>);

impl Drop for GkSlotHandle {
    fn drop(&mut self) {
        self.0.close();
    }
}

thread_local! {
    /// This thread's slot of each database it used.
    static SLOTS: RefCell<SqliteFastU64Map<GkSlotHandle>> = RefCell::new(SqliteFastU64Map::new());
    /// `CLOSED_DATABASES` when this thread last swept its map.
    static SWEPT: Cell<u64> = const { Cell::new(0) };
}

/// The database a reader or slot is for.
pub(crate) struct GkReaderTarget<'a> {
    pub(crate) path: &'a str,
    pub(crate) options: &'a GkConnectionOptions,
    pub(crate) setup: &'a GkSetupList,
    pub(crate) registry: &'a GkArc<GkSlotRegistry>,
    pub(crate) id: u64,
}

/// Runs `f` on this thread's slot of database `id`, made and linked first if there is none; `created` says so. `None`:
/// the thread is exiting, or a read callback of this database holds the slot.
pub(crate) fn with_slot<R>(
    id: u64,
    registry: &GkArc<GkSlotRegistry>,
    f: impl FnOnce(&mut GkSlotOwned, bool) -> R,
) -> Option<R> {
    // The map is let go before `f`: it may use another database of this thread.
    let (slot, created) = SLOTS
        .try_with(|cell| Some(slot_in(&mut *cell.try_borrow_mut().ok()?, id, registry)))
        .ok()
        .flatten()?;
    let mut slot = slot.enter()?;
    Some(f(slot.owned(), created))
}

/// Whether `result` is the refusal of a read while another of the same thread and database is under way: its row
/// callback called back.
pub(crate) fn refused_in_callback<T>(result: &Result<T, GkSqliteErrorEnum>) -> bool {
    matches!(result, Err(GkSqliteErrorEnum::InvalidInput(why)) if *why == error::READ_IN_CALLBACK)
}

/// Remembers what this thread's last write of database `id` reported, in its slot, made first if there is none. `None`:
/// the thread is exiting. It does not wait for the slot: a row callback of this thread may hold it.
pub(crate) fn note_last_write(
    id: u64,
    registry: &GkArc<GkSlotRegistry>,
    last_insert_rowid: i64,
    changes: u64,
) -> Option<bool> {
    let (slot, created) = SLOTS
        .try_with(|cell| Some(slot_in(&mut *cell.try_borrow_mut().ok()?, id, registry)))
        .ok()
        .flatten()?;
    // Relaxed: only this thread stores and loads them.
    slot.last_insert_rowid
        .store(last_insert_rowid, Ordering::Relaxed);
    slot.changes.store(changes, Ordering::Relaxed);
    Some(created)
}

/// Whether this thread's transaction on database `id` was rolled back without its asking, and it has yet to be told.
pub(crate) fn transaction_lost(id: u64) -> bool {
    existing_slot(id).is_some_and(|slot| slot.lost.load(Ordering::Acquire))
}

/// Whether a read of this thread on database `id` is under way: the call comes from its row callback.
pub(crate) fn in_row_callback(id: u64) -> bool {
    existing_slot(id).is_some_and(|slot| slot.state.load(Ordering::Acquire) == SLOT_BUSY)
}

/// What [`note_last_write`] remembered: (rowid, changed rows). `None`: the thread has no slot of the database.
pub(crate) fn last_write(id: u64) -> Option<(i64, u64)> {
    let slot = existing_slot(id)?;
    Some((
        slot.last_insert_rowid.load(Ordering::Relaxed),
        slot.changes.load(Ordering::Relaxed),
    ))
}

/// Sets this thread's own memory budget for its reader of database `id`, and applies it to the reader if one is open.
/// `None` goes back to the database's: the reader closes, and the next read opens one with the database's settings.
pub(crate) fn set_thread_memory(
    id: u64,
    registry: &GkArc<GkSlotRegistry>,
    budget: Option<GkMemoryBudget>,
    created: &mut bool,
) -> Result<(), GkSqliteErrorEnum> {
    let applied = with_slot(id, registry, |owned, made| {
        *created = made;
        owned.memory = budget;
        match (budget, &owned.reader) {
            (Some(budget), Some(reader)) => {
                let applied = budget.pragmas().apply(&reader.conn);
                // BRANCH: not applied: the reader goes, and the next read opens one with the budget
                if applied.is_err() {
                    owned.reader = None;
                }
                applied
            }
            (None, Some(_)) => {
                owned.reader = None;
                Ok(())
            }
            (_, None) => Ok(()),
        }
    });
    applied.unwrap_or(Err(GkSqliteErrorEnum::InvalidInput(
        error::MEMORY_CHANGE_IN_CALLBACK,
    )))
}

/// This thread's own memory budget for its reader of database `id`, if it set one.
pub(crate) fn thread_memory(id: u64) -> Option<GkMemoryBudget> {
    let slot = existing_slot(id)?;
    let mut slot = slot.enter()?;
    slot.owned().memory
}

/// This thread's slot of database `id`, if it has made one. The map is let go before it is handed out.
fn existing_slot(id: u64) -> Option<GkArc<GkThreadSlot>> {
    SLOTS
        .try_with(|cell| Some(cell.try_borrow().ok()?.get(&id)?.0.clone()))
        .ok()
        .flatten()
}

/// Drops the slots of databases that closed since this thread last looked, from its map.
fn sweep_closed(map: &mut SqliteFastU64Map<GkSlotHandle>) {
    let closed = CLOSED_DATABASES.load(Ordering::Acquire);
    // BRANCH: no database closed since the last look (the usual case: one load, one compare)
    if SWEPT.try_with(Cell::get).is_ok_and(|swept| swept == closed) {
        return;
    }
    let _ = SWEPT.try_with(|swept| swept.set(closed));
    map.retain(|_, handle| handle.0.is_open());
}

/// The slot of `id` in this thread's map, made if missing (or closed), with whether it was made. The caller takes it for
/// use after letting the map go.
fn slot_in(
    map: &mut SqliteFastU64Map<GkSlotHandle>,
    id: u64,
    registry: &GkArc<GkSlotRegistry>,
) -> (GkArc<GkThreadSlot>, bool) {
    sweep_closed(map);
    // BRANCH: this thread has an open slot (in use or not)
    if let Some(handle) = map.get(&id)
        && handle.0.is_open()
    {
        return (handle.0.clone(), false);
    }
    let handle = new_slot(registry);
    let slot = handle.0.clone();
    map.insert(id, handle);
    (slot, true)
}

/// A new open slot of the database `registry` belongs to, linked into it.
fn new_slot(registry: &GkArc<GkSlotRegistry>) -> GkSlotHandle {
    let slot = GkThreadSlot {
        owned: UnsafeCell::new(GkSlotOwned {
            reader: None,
            memory: None,
        }),
        registry: registry.clone(),
        next: AtomicPtr::new(ptr::null_mut()),
        caller: crate::GkCallerId::current().raw(),
        last_insert_rowid: AtomicI64::new(0),
        changes: AtomicU64::new(0),
        refs: GkCount::new(),
        state: AtomicU8::new(SLOT_OPEN),
        lost: AtomicBool::new(false),
    }
    .into_counted();
    registry.link(&slot);
    GkSlotHandle(slot)
}

// ============================================================================
// Thread-Local Readers
// ============================================================================

pub struct GkSqliteReader;

impl GkSqliteReader {
    /// Runs `f` on this thread's reader of `target`, opened at its first use, after applying the registrations it has
    /// not applied yet. `created`: this thread had no slot of the database before.
    ///
    /// `f` (and any row callback under it) must not read through this again on the same thread: that is an error.
    /// A connection that `f` leaves inside a transaction is closed, which rolls it back.
    pub(crate) fn with_setup<F, R>(
        target: &GkReaderTarget<'_>,
        created: &mut bool,
        f: F,
    ) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut Connection) -> Result<R, GkSqliteErrorEnum>,
    {
        // The map is let go before `f`: a read callback may use another database of this thread.
        // `Err`: called from a thread-local destructor, after the readers are gone. `None`: the map is borrowed
        // already, by a destructor that reads while it changes; an error rather than a panic.
        let (slot, made) = SLOTS
            .try_with(|cell| {
                let mut map = cell.try_borrow_mut().ok()?;
                Some(slot_in(&mut map, target.id, target.registry))
            })
            .map_err(|_| GkSqliteErrorEnum::Panic(GkPanicError::THREAD_EXITING))?
            .ok_or(GkSqliteErrorEnum::InvalidInput(error::READ_IN_CALLBACK))?;
        *created = made;
        // BRANCH: an outer read of this database on this thread holds the connection
        let Some(mut slot) = slot.enter() else {
            return Err(GkSqliteErrorEnum::InvalidInput(error::READ_IN_CALLBACK));
        };
        let owned = slot.owned();
        let memory = owned.memory;
        // Set when the reader is new, or a registration may have set its memory: this thread's own goes over.
        let mut fresh = owned.reader.is_none();
        let reader = match &mut owned.reader {
            Some(reader) => reader,
            slot @ None => slot.insert(GkReaderConn::open(target.path, target.options)?),
        };
        // BRANCH: a callback that panicked left a transaction open
        if !reader.conn.is_autocommit() {
            *reader = GkReaderConn::open(target.path, target.options)?;
            fresh = true;
        }
        // BRANCH: registrations made since this reader's last use
        if reader.applied < target.setup.len() {
            fresh = true;
            let GkReaderConn {
                conn,
                done,
                applied,
            } = reader;
            catch_unwind(AssertUnwindSafe(|| {
                target.setup.catch_up(conn, applied, done)
            }))
            .map_err(|_| GkSqliteErrorEnum::Panic(GkPanicError::REGISTRATION))??;
        }
        // BRANCH: new, or registrations ran on it: the application's own code may have let it write
        if fresh && let Err(e) = keep_from_writing(&reader.conn) {
            owned.reader = None;
            return Err(e.into());
        }
        // BRANCH: this thread's own memory budget, over the database's
        // A reader the budget could not be applied to goes: the next read opens one and tries again.
        if fresh
            && let Some(budget) = memory
            && let Err(e) = budget.pragmas().apply(&reader.conn)
        {
            owned.reader = None;
            return Err(e);
        }
        let conn = &mut reader.conn;
        let result = f(conn);
        // BRANCH: `f` left a transaction open: the reader goes, which rolls it back
        if !conn.is_autocommit() {
            owned.reader = None;
            // `f`'s own error says more than the open transaction it led to.
            return result.and(Err(GkSqliteErrorEnum::NotAutocommit));
        }

        result
    }

    /// Closes this thread's reader of database `db_id`; the next read opens a new one.
    ///
    /// Does nothing from inside a read callback of that database, or while the thread is exiting (which closes it
    /// anyway).
    pub fn close_thread_reader(db_id: u64) {
        // This runs from `Drop`, so neither case may panic.
        if let Some(slot) = existing_slot(db_id) {
            slot.close_reader();
        }
    }

    /// Closes every reader of this thread; the next read of each database opens a new one. A reader a read callback is
    /// using stays open; does nothing while the thread is exiting.
    pub fn clear_thread_readers() {
        let slots: Vec<GkArc<GkThreadSlot>> = SLOTS
            .try_with(|cell| {
                let Ok(map) = cell.try_borrow() else {
                    return Vec::new();
                };
                map.values().map(|handle| handle.0.clone()).collect()
            })
            .unwrap_or_default();
        for slot in slots {
            slot.close_reader();
        }
    }
}

fn open_reader_connection(
    path: &str,
    options: &GkConnectionOptions,
) -> Result<Connection, GkSqliteErrorEnum> {
    let mut conn = Connection::open_with_flags(
        &*read_only_uri(path),
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )?;
    // BRANCH: a rollback journal in a file. A read-only connection that sees the journal of a transaction being
    // rolled back, and then that of the next one, takes it for a crashed writer's and fails the read at once
    // (`SQLITE_READONLY_ROLLBACK`); one that may write looks again, through its busy handler. It is opened so, and
    // kept from writing by `query_only`: it still writes no row, and every write goes through the writer.
    // (One that cannot be opened so, a file this process may only read, stays read-only.)
    if journal_is_a_file(&conn, options)
        && let Ok(patient) = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_URI,
        )
    {
        // Before anything is asked of it: a statement waits as long as every later one does.
        patient.busy_timeout(options.busy_timeout)?;
        // Never left able to write: a failure here fails the open.
        keep_from_writing(&patient)?;
        conn = patient;
    }
    options.initialise(&conn)?;
    Ok(conn)
}

/// `query_only` on a reader that was opened able to write (see `open_reader_connection`); nothing for one opened
/// read-only. Asked again after anything of the application's ran on the connection (its pragmas, its hook, a
/// registration), which may have turned it off.
fn keep_from_writing(conn: &Connection) -> rusqlite::Result<()> {
    // `Err`: no such database, which cannot be: taken for read-only, where there is nothing to do.
    if conn.is_readonly(constants::MAIN).unwrap_or(true) {
        return Ok(());
    }
    conn.execute_batch(constants::SQL_QUERY_ONLY_ON)
}

/// Whether the database keeps a rollback journal in a file (`DELETE`, `TRUNCATE`, `PERSIST`). An answer that cannot be
/// had counts as yes: it is refused by the very race this is asked for.
fn journal_is_a_file(conn: &Connection, options: &GkConnectionOptions) -> bool {
    // Before the question: it reads the file, and waits for a writer as any statement does.
    if conn.busy_timeout(options.busy_timeout).is_err() {
        return false;
    }
    let mode = conn.query_row(constants::SQL_JOURNAL_MODE, [], |row| {
        row.get::<_, String>(0)
    });
    !mode.is_ok_and(|mode| {
        matches!(
            mode.as_str(),
            constants::WAL_LOWER | constants::MEMORY_LOWER | constants::OFF_LOWER
        )
    })
}

/// `path` for a connection that only reads. A URI's `mode=rw` or `mode=rwc` asks for more than a read-only connection
/// may have, and SQLite refuses to open it (`access mode not allowed`): the reader asks for `mode=ro`.
fn read_only_uri(path: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    let Some((before, rest)) = path
        .strip_prefix(constants::URI_FILE_PREFIX)
        .and_then(|_| path.split_once('?'))
    else {
        return Cow::Borrowed(path);
    };
    let (query, fragment) = match rest.split_once('#') {
        Some((query, fragment)) => (query, Some(fragment)),
        None => (rest, None),
    };
    let writes = |param: &str| {
        let (key, value) = param.split_once('=').unwrap_or((param, ""));
        crate::percent_decode(key).as_deref() == Some(constants::MODE)
            && matches!(
                crate::percent_decode(value).as_deref(),
                Some(constants::RW | constants::RWC)
            )
    };
    // BRANCH: nothing to change (the usual case: no copy)
    if !query.split('&').any(writes) {
        return Cow::Borrowed(path);
    }
    let mut uri = String::with_capacity(path.len());
    uri.push_str(before);
    for (i, param) in query.split('&').enumerate() {
        uri.push(if i == 0 { '?' } else { '&' });
        uri.push_str(if writes(param) {
            constants::URI_READ_ONLY
        } else {
            param
        });
    }
    if let Some(fragment) = fragment {
        uri.push('#');
        uri.push_str(fragment);
    }
    Cow::Owned(uri)
}

// ============================================================================
// Query Helpers
// ============================================================================

/// Executes a query expecting exactly one row.
/// Invariant: `Rows` is dropped before return, which ends the statement.
pub fn query_row<T, P, F>(
    conn: &Connection,
    sql: &str,
    params: P,
    f: F,
) -> Result<T, GkSqliteErrorEnum>
where
    P: Params,
    F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
{
    let mut stmt = conn.prepare_cached(sql)?;
    first_row(stmt.query(params)?, f)
}

/// Executes a query mapping over all rows into a vector.
/// Invariant: `Rows` iterator is guaranteed to be fully consumed and dropped before return.
pub fn query_map<T, P, F>(
    conn: &Connection,
    sql: &str,
    params: P,
    f: F,
) -> Result<Vec<T>, GkSqliteErrorEnum>
where
    P: Params,
    F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
{
    let mut stmt = conn.prepare_cached(sql)?;
    all_rows(stmt.query(params)?, f)
}

/// [`query_row`] with this crate's parameters, which may be named.
pub(crate) fn query_row_bound<T>(
    conn: &Connection,
    sql: &str,
    params: &GkSqliteParams,
    f: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let bound = params.bound_to(&stmt)?;
    first_row(stmt.query(bound)?, f)
}

/// [`query_map`] with this crate's parameters, which may be named.
pub(crate) fn query_map_bound<T>(
    conn: &Connection,
    sql: &str,
    params: &GkSqliteParams,
    f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let bound = params.bound_to(&stmt)?;
    all_rows(stmt.query(bound)?, f)
}

fn first_row<T>(
    mut rows: Rows<'_>,
    f: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<T, GkSqliteErrorEnum> {
    let Some(row) = rows.next()? else {
        return Err(GkSqliteErrorEnum::SqliteError(
            rusqlite::Error::QueryReturnedNoRows,
        ));
    };
    Ok(f(row)?)
}

fn all_rows<T>(
    mut rows: Rows<'_>,
    mut f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, GkSqliteErrorEnum> {
    let mut results = Vec::new();
    while let Some(row) = rows.next()? {
        results.push(f(row)?);
    }
    Ok(results)
}

// ============================================================================
// Tests
// ============================================================================

// These open no connection, so Miri can run them: `cargo +nightly miri test --lib reader`.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_unlinks_closed_slots_anywhere_in_the_list() {
        let registry = GkSlotRegistry::new();
        // Pushed at the head: the last is first in the list.
        let slots: Vec<GkSlotHandle> = (0..4).map(|_| new_slot(&registry)).collect();
        slots[1].0.close();
        slots[2].0.close();
        assert_eq!(registry.closed(), 2);
        // SAFETY: the test is the one thread that unlinks.
        unsafe { registry.prune() };
        assert_eq!((registry.linked(), registry.closed()), (2, 0));
        slots[3].0.close();
        // SAFETY: as above.
        unsafe { registry.prune() };
        assert_eq!(registry.linked(), 1, "the head is unlinked too");
        drop(slots);
        // SAFETY: as above.
        unsafe { registry.prune() };
        assert_eq!(registry.linked(), 0);
    }

    #[test]
    fn a_slot_closed_while_its_thread_uses_it_closes_when_the_thread_is_done() {
        let registry = GkSlotRegistry::new();
        let handle = new_slot(&registry);
        let using = handle.0.enter().unwrap();
        handle.0.close();
        assert!(!handle.0.is_open());
        assert_eq!(registry.closed(), 0, "not closed while in use");
        assert!(handle.0.enter().is_none());
        drop(using);
        assert_eq!(registry.closed(), 1);
        handle.0.close();
        assert_eq!(registry.closed(), 1, "closed once");
        // SAFETY: the test is the one thread that unlinks.
        unsafe { registry.close_all() };
    }
}
