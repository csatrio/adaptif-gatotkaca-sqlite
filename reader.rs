// ============================================================================
// Import Definition
// ============================================================================

use crate::SqliteFastU64Map;
use crate::config::GkConnectionOptions;
use crate::counter::GkSqliteParams;
use crate::error::{GkPanicError, GkSqliteErrorEnum};
use crate::refcount::intrusive_refcount;
use crate::setup::GkSetupList;
use adaptif_gatotkaca_utils::GkRefCounted;
use rusqlite::{Connection, OpenFlags, Params, Row, Rows};
use std::{
    cell::{RefCell, UnsafeCell},
    collections::hash_map::Entry,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
    sync::atomic::{AtomicPtr, AtomicU8, AtomicU32, Ordering},
};

// ============================================================================
// Thread Slot Definition
// ============================================================================

/// One thread's reader of one database.
struct GkReaderConn {
    conn: Connection,
    /// How many of the database's run-time registrations it has applied.
    applied: u64,
}

impl GkReaderConn {
    fn open(path: &str, options: &GkConnectionOptions) -> Result<Self, GkSqliteErrorEnum> {
        Ok(Self {
            conn: open_reader_connection(path, options)?,
            applied: 0,
        })
    }
}

/// What a thread keeps for one database, touched by that thread alone while the slot is open.
pub(crate) struct GkSlotOwned {
    /// The reader, opened at its first use.
    reader: Option<GkReaderConn>,
    /// What the writer reported after this thread's last synchronous write: the rowid.
    pub(crate) last_insert_rowid: i64,
    /// And the rows it changed.
    pub(crate) changes: u64,
}

/// The slot is in use by its thread.
const SLOT_OPEN: u8 = 0;
/// Its thread exited or its database dropped; whoever closed it dropped its reader.
const SLOT_CLOSED: u8 = 1;

/// What one thread keeps for one database: its reader and its last write. The thread holds it in a thread-local map,
/// and the database links it in its [`GkSlotRegistry`], so that a database that drops closes every thread's reader at
/// once, and the writer can tell when a thread is gone.
pub(crate) struct GkThreadSlot {
    /// Touched by the owning thread while the slot is open, then by the one that closed it.
    owned: UnsafeCell<GkSlotOwned>,
    registry: GkRefCounted<GkSlotRegistry>,
    /// The next slot in the registry.
    next: AtomicPtr<GkThreadSlot>,
    /// The owning thread's [`GkCallerId`](crate::GkCallerId).
    caller: u64,
    refs: AtomicU32,
    state: AtomicU8,
}

intrusive_refcount!(GkThreadSlot);

// SAFETY: `owned` is touched by the owning thread while `state` is open, and by the one thread that wins the exchange to
// closed, after the owner is done with it: the owner closes its own slot, and a database closes the slots only when it
// drops, when no thread can be using its reader. The `Connection` in it is `Send`. The other fields are atomics, the
// registry handle and a constant.
unsafe impl Send for GkThreadSlot {}
// SAFETY: as above.
unsafe impl Sync for GkThreadSlot {}

impl GkThreadSlot {
    /// Whether its thread still uses it.
    #[inline]
    pub(crate) fn is_open(&self) -> bool {
        self.state.load(Ordering::Acquire) == SLOT_OPEN
    }

    /// Closes the slot and its reader. Once: the owning thread exiting and the database dropping may race, and one
    /// of them wins.
    fn close(&self) {
        if self
            .state
            .compare_exchange(SLOT_OPEN, SLOT_CLOSED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            // SAFETY: the exchange was won, so the owner is done with `owned` (see the `Sync` impl), and nothing
            // else touches it.
            let reader = unsafe { (*self.owned.get()).reader.take() };
            drop(reader);
            self.registry.closed.fetch_add(1, Ordering::Release);
        }
    }
}

/// The slots of one database's threads: a list that threads push onto, that only the writer thread unlinks from, and
/// that the database closes whole when it drops.
pub(crate) struct GkSlotRegistry {
    head: AtomicPtr<GkThreadSlot>,
    refs: AtomicU32,
    /// Slots closed while linked, which the writer has not unlinked yet.
    closed: AtomicU32,
}

intrusive_refcount!(GkSlotRegistry);

// SAFETY: the list holds one count of each linked slot, which is `Send + Sync`. Threads only push at the head; only the
// writer thread unlinks (`prune`, `find`), and `close_all` runs once nobody else can touch the list.
unsafe impl Send for GkSlotRegistry {}
// SAFETY: as above.
unsafe impl Sync for GkSlotRegistry {}

impl GkSlotRegistry {
    pub(crate) fn new() -> GkRefCounted<Self> {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
            refs: AtomicU32::new(0),
            closed: AtomicU32::new(0),
        }
        .into_counted()
    }

    /// Slots closed but still linked: the writer prunes when there are some.
    #[inline]
    pub(crate) fn closed(&self) -> u32 {
        self.closed.load(Ordering::Acquire)
    }

    /// Links a slot, which the registry holds one count of until it unlinks it.
    fn link(&self, slot: &GkRefCounted<GkThreadSlot>) {
        let raw = slot.clone().into_raw().cast_mut();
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
        if self.closed() == 0 {
            return;
        }
        let mut prev: Option<&GkThreadSlot> = None;
        let mut node = self.head.load(Ordering::Acquire);
        // SAFETY: a linked slot is alive: the registry holds a count of it, which only this thread gives up.
        while let Some(current) = unsafe { node.as_ref() } {
            let next = current.next.load(Ordering::Acquire);
            if current.is_open() {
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
                self.closed.fetch_sub(1, Ordering::AcqRel);
                // SAFETY: the count `link` gave the list; the slot is unreachable from the list now.
                drop(unsafe { GkRefCounted::from_raw(node) });
                node = next;
            } else {
                // A thread pushed in front of it: start again from the new head.
                prev = None;
                node = self.head.load(Ordering::Acquire);
            }
        }
    }

    /// The open slot of the thread `caller`, if it has one.
    ///
    /// # Safety
    /// As [`prune`](Self::prune): called on the writer thread only.
    pub(crate) unsafe fn find(&self, caller: u64) -> Option<GkRefCounted<GkThreadSlot>> {
        let mut node = self.head.load(Ordering::Acquire);
        // SAFETY: as in `prune`: nothing else unlinks.
        while let Some(current) = unsafe { node.as_ref() } {
            if current.caller == caller && current.is_open() {
                // SAFETY: the count the list holds keeps it alive while a new one is made.
                let found = unsafe { GkRefCounted::from_raw(node) };
                let clone = found.clone();
                let _ = found.into_raw();
                return Some(clone);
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
            drop(unsafe { GkRefCounted::from_raw(node) });
            node = next;
        }
        self.closed.store(0, Ordering::Release);
    }
}

impl Drop for GkSlotRegistry {
    fn drop(&mut self) {
        let mut node = *self.head.get_mut();
        while !node.is_null() {
            // SAFETY: the list's count of each linked slot, given up once; nobody else holds the registry.
            let slot = unsafe { GkRefCounted::from_raw(node) };
            node = slot.next.load(Ordering::Acquire);
        }
    }
}

/// A thread's hold on its slot. Dropping it, when the thread exits, closes the slot.
struct GkSlotHandle(GkRefCounted<GkThreadSlot>);

impl Drop for GkSlotHandle {
    fn drop(&mut self) {
        self.0.close();
    }
}

thread_local! {
    /// This thread's slot of each database it used.
    static SLOTS: RefCell<SqliteFastU64Map<GkSlotHandle>> = RefCell::new(SqliteFastU64Map::new());
}

/// The database a reader or slot is for.
pub(crate) struct GkReaderTarget<'a> {
    pub(crate) path: &'a str,
    pub(crate) options: &'a GkConnectionOptions,
    pub(crate) setup: &'a GkSetupList,
    pub(crate) registry: &'a GkRefCounted<GkSlotRegistry>,
    pub(crate) id: u64,
}

/// Runs `f` on this thread's slot of database `id`, made and linked first if there is none; `created` says so. A slot
/// a database closed is a leftover of one that dropped: such leftovers are swept when a slot is made. `None`: the
/// thread is exiting, or a read callback holds the slots.
pub(crate) fn with_slot<R>(
    id: u64,
    registry: &GkRefCounted<GkSlotRegistry>,
    f: impl FnOnce(&mut GkSlotOwned, bool) -> R,
) -> Option<R> {
    SLOTS
        .try_with(|cell| {
            let mut map = cell.try_borrow_mut().ok()?;
            let (owned, created) = slot_in(&mut map, id, registry);
            Some(f(owned, created))
        })
        .ok()
        .flatten()
}

/// What this thread's slot of database `id` holds, without making one. `None`: it has none.
pub(crate) fn peek_slot<R>(id: u64, f: impl FnOnce(&GkSlotOwned) -> R) -> Option<R> {
    SLOTS
        .try_with(|cell| {
            let map = cell.try_borrow().ok()?;
            let handle = map.get(&id).filter(|handle| handle.0.is_open())?;
            // SAFETY: this thread owns the slot, which is open.
            Some(f(unsafe { &*handle.0.owned.get() }))
        })
        .ok()
        .flatten()
}

/// The slot of `id` in this thread's map, made if missing (or closed), with whether it was made.
fn slot_in<'m>(
    map: &'m mut SqliteFastU64Map<GkSlotHandle>,
    id: u64,
    registry: &GkRefCounted<GkSlotRegistry>,
) -> (&'m mut GkSlotOwned, bool) {
    let missing = map.get(&id).is_none_or(|handle| !handle.0.is_open());
    if missing {
        // The leftovers of databases that dropped go now, while the map changes anyway.
        map.retain(|_, handle| handle.0.is_open());
        let slot = GkThreadSlot {
            owned: UnsafeCell::new(GkSlotOwned {
                reader: None,
                last_insert_rowid: 0,
                changes: 0,
            }),
            registry: registry.clone(),
            next: AtomicPtr::new(ptr::null_mut()),
            caller: crate::GkCallerId::current().raw(),
            refs: AtomicU32::new(0),
            state: AtomicU8::new(SLOT_OPEN),
        }
        .into_counted();
        registry.link(&slot);
        map.insert(id, GkSlotHandle(slot));
    }
    let handle = match map.entry(id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(_) => unreachable!("inserted above"),
    };
    // SAFETY: this thread owns the slot, which is open (just checked or made), and the map's borrow is exclusive.
    (unsafe { &mut *handle.0.owned.get() }, missing)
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
        let read = |cell: &RefCell<SqliteFastU64Map<GkSlotHandle>>| {
            // BRANCH: an outer read on this thread holds the connections
            let Ok(mut map) = cell.try_borrow_mut() else {
                return Err(GkSqliteErrorEnum::InvalidInput(
                    "a read callback must not read from the database again",
                ));
            };
            let (owned, made) = slot_in(&mut map, target.id, target.registry);
            *created = made;
            let reader = match &mut owned.reader {
                Some(reader) => reader,
                slot @ None => slot.insert(GkReaderConn::open(target.path, target.options)?),
            };
            // BRANCH: a callback that panicked left a transaction open
            if !reader.conn.is_autocommit() {
                *reader = GkReaderConn::open(target.path, target.options)?;
            }
            // BRANCH: registrations made since this reader's last use
            if reader.applied < target.setup.len() {
                let GkReaderConn { conn, applied } = reader;
                catch_unwind(AssertUnwindSafe(|| target.setup.catch_up(conn, applied)))
                    .map_err(|_| GkSqliteErrorEnum::Panic(GkPanicError::CONNECTION_HOOK))??;
            }
            let conn = &mut reader.conn;

            let result = f(conn);

            // Invariant check: Reader must strictly be in autocommit mode after query
            if !conn.is_autocommit() {
                owned.reader = None;
                // `f`'s own error says more than the open transaction it led to.
                return result.and(Err(GkSqliteErrorEnum::NotAutocommit));
            }

            result
        };
        // BRANCH: called from a thread-local destructor, after the readers are gone
        SLOTS
            .try_with(read)
            .unwrap_or(Err(GkSqliteErrorEnum::Panic(GkPanicError::THREAD_EXITING)))
    }

    /// Closes this thread's reader of database `db_id`; the next read opens a new one.
    ///
    /// Does nothing from inside a read callback, or while the thread is exiting (which closes it anyway).
    pub fn close_thread_reader(db_id: u64) {
        // This runs from `Drop`, so neither case may panic.
        let _ = SLOTS.try_with(|cell| {
            if let Ok(map) = cell.try_borrow_mut()
                && let Some(handle) = map.get(&db_id)
                && handle.0.is_open()
            {
                // SAFETY: this thread owns the slot, which is open, and holds the map exclusively.
                drop(unsafe { (*handle.0.owned.get()).reader.take() });
            }
        });
    }

    /// Closes every reader of this thread; the next read of each database opens a new one. Does nothing from inside
    /// a read callback, or while the thread is exiting.
    pub fn clear_thread_readers() {
        let _ = SLOTS.try_with(|cell| {
            if let Ok(map) = cell.try_borrow_mut() {
                for handle in map.values().filter(|handle| handle.0.is_open()) {
                    // SAFETY: as in `close_thread_reader`.
                    drop(unsafe { (*handle.0.owned.get()).reader.take() });
                }
            }
        });
    }
}

fn open_reader_connection(
    path: &str,
    options: &GkConnectionOptions,
) -> Result<Connection, GkSqliteErrorEnum> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )?;
    options.initialise(&conn)?;
    Ok(conn)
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
