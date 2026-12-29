// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::crossbeam_utils::Backoff;
use adaptif_gatotkaca_sqlite::smallvec::SmallVec;
use adaptif_gatotkaca_sqlite::{
    FastU64Map, GkArc, GkBuildU64Hasher, GkCompactStr, GkCount, GkSavepointAction, GkSqliteConfig,
    GkSqliteDb, GkSqliteErrorEnum, GkSqliteMsg, GkSqliteParams, GkSqliteReader, GkSqliteRowRecord,
    GkSqliteValue, GkToSql, GkU64Hasher, SqliteFastU64Map, rusqlite,
};

// The paths below are the ones the main repository's Python glue (src/ffi/python/{sqlite,security}) imports from this crate.
// A rename or removal makes this file stop compiling; it asserts nothing at run time beyond a few cheap sanity checks.

/// The smallest [`BlockingExecutor`](adaptif_gatotkaca_sqlite::BlockingExecutor): it runs on the spot.
struct GkStubExecutor;
impl adaptif_gatotkaca_sqlite::BlockingExecutor for GkStubExecutor {
    type Error = std::convert::Infallible;
    type Handle<R: Send + 'static> = std::future::Ready<Result<R, Self::Error>>;

    fn spawn<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        std::future::ready(Ok(func()))
    }

    fn is_my_pool(&self) -> bool {
        false
    }

    fn is_shutdown(&self) -> bool {
        false
    }
}

#[test]
fn public_paths_used_by_the_python_glue_resolve() {
    // BRANCH: type names are only referenced, never constructed, where construction needs a database
    fn name_of<T>() -> &'static str {
        std::any::type_name::<T>()
    }
    let names = [
        name_of::<GkCompactStr>(),
        name_of::<GkSavepointAction>(),
        name_of::<GkSqliteConfig>(),
        name_of::<GkSqliteDb>(),
        name_of::<GkSqliteMsg>(),
        name_of::<GkSqliteParams>(),
        name_of::<GkSqliteReader>(),
        name_of::<GkSqliteRowRecord>(),
        name_of::<GkSqliteValue>(),
        name_of::<GkToSql<i64>>(),
        name_of::<SqliteFastU64Map<u8>>(),
        name_of::<FastU64Map<u8>>(),
        name_of::<GkArc<GkSqliteDb>>(),
        name_of::<GkCount>(),
        name_of::<GkU64Hasher>(),
        name_of::<GkBuildU64Hasher>(),
    ];
    // `GkArc` (from `adaptif-gatotkaca-arc`) is what `open` returns, and `Intrusive` what it needs.
    fn intrusive<T: adaptif_gatotkaca_sqlite::Intrusive>() {}
    intrusive::<GkSqliteDb>();
    assert!(names.iter().all(|n| !n.is_empty()));

    // BRANCH: GkSqliteErrorEnum::SqliteError wraps a rusqlite error (used as a map_err function in the glue)
    let wrap: fn(rusqlite::Error) -> GkSqliteErrorEnum = GkSqliteErrorEnum::SqliteError;
    let _ = wrap;

    // BRANCH: crossbeam_utils, smallvec and rusqlite are re-exported as the same crates
    let _backoff = Backoff::new();
    let sv: SmallVec<[u8; 4]> = SmallVec::new();
    assert!(sv.is_empty());
    assert!(!rusqlite::version().is_empty());
}

#[test]
fn the_parameter_and_optional_helpers_resolve() {
    use adaptif_gatotkaca_sqlite::{GkOptionalExtension, gk_named_params, gk_params};

    assert!(gk_params![].unwrap().is_empty() && gk_named_params! {}.unwrap().is_empty());
    assert_eq!(gk_params![1, "two"].unwrap().len(), 2);
    assert_eq!(
        gk_named_params! { ":a": true }.unwrap(),
        GkSqliteParams::named([(":a", 1.into())])
    );
    let missing: Result<(), GkSqliteErrorEnum> = Err(rusqlite::Error::QueryReturnedNoRows.into());
    assert!(missing.optional().is_ok_and(|row| row.is_none()));
    let invalid: GkSqliteErrorEnum =
        adaptif_gatotkaca_sqlite::pragma::GkPragmaError::INVALID_NAME.into();
    assert!(matches!(invalid, GkSqliteErrorEnum::InvalidInput(_)));
}

#[test]
fn batching_rows_and_journal_mode_paths_resolve() {
    use adaptif_gatotkaca_sqlite::{GkJournalMode, GkSqliteRows};

    let config = GkSqliteConfig::builder().autobatch(false).build().unwrap();
    assert!(!config.autobatch);
    let rows = GkSqliteRows {
        write: None,
        records: Vec::new(),
    };
    assert!(rows.records.is_empty());
    let refused = GkSqliteErrorEnum::JournalModeRefused {
        kept: "memory".into(),
        requested: GkJournalMode::Wal,
    };
    assert!(refused.to_string().contains("in-memory database"));
    let spawn = GkSqliteErrorEnum::WriterSpawn(std::io::Error::other("no threads"));
    assert!(std::error::Error::source(&spawn).is_some());
    let set: fn(&GkSqliteDb, bool) -> Result<(), GkSqliteErrorEnum> = GkSqliteDb::set_autobatch;
    let _ = set;
    let budget = adaptif_gatotkaca_sqlite::GkMemoryBudget::SMALL;
    assert!(budget.validate().is_ok());
    let set_memory: fn(
        &GkSqliteDb,
        adaptif_gatotkaca_sqlite::GkMemoryBudget,
    ) -> Result<(), GkSqliteErrorEnum> = GkSqliteDb::set_memory;
    let _ = set_memory;
}

#[test]
fn async_guards_and_pooled_reads_resolve_and_are_send() {
    use adaptif_gatotkaca_sqlite::{
        GkAsyncSavepoint, GkAsyncTransaction, GkBeginFuture, GkDbAsyncRead, GkReadPool,
        GkSqliteFuture,
    };
    fn send<T: Send>() {}
    fn send_static<T: Send + 'static>() {}
    fn send_sync<T: Send + Sync>() {}
    send_static::<GkAsyncTransaction>();
    send_static::<GkBeginFuture>();
    send::<GkAsyncSavepoint<'static>>();
    send_sync::<GkReadPool<GkStubExecutor>>();
    send_static::<GkSqliteFuture<Vec<i64>>>();
    fn row(
        r: &adaptif_gatotkaca_sqlite::rusqlite::Row<'_>,
    ) -> adaptif_gatotkaca_sqlite::rusqlite::Result<i64> {
        r.get(0)
    }
    send_static::<
        adaptif_gatotkaca_sqlite::GkRowFuture<
            i64,
            fn(
                &adaptif_gatotkaca_sqlite::rusqlite::Row<'_>,
            ) -> adaptif_gatotkaca_sqlite::rusqlite::Result<i64>,
        >,
    >();
    send_static::<
        adaptif_gatotkaca_sqlite::GkRowsFuture<
            i64,
            fn(
                &adaptif_gatotkaca_sqlite::rusqlite::Row<'_>,
            ) -> adaptif_gatotkaca_sqlite::rusqlite::Result<i64>,
        >,
    >();
    let _ = row;

    // A pool of the caller's own: it runs a closure and gives a future of what it returned.
    struct GkInline;
    impl GkDbAsyncRead for GkInline {
        fn spawn_read<R: Send + 'static>(
            &self,
            read: impl FnOnce() -> R + Send + 'static,
        ) -> impl std::future::Future<Output = Option<R>> + Send + 'static {
            std::future::ready(Some(read()))
        }
    }
    let begin: fn(&GkSqliteDb) -> GkBeginFuture = GkSqliteDb::transaction_async;
    let _ = begin;
    // The pool is the interface: any `BlockingExecutor` goes in, and the same type comes back out.
    let shared: fn(GkStubExecutor) -> GkReadPool<GkStubExecutor> = GkReadPool::with_pool;
    let get: fn(&GkReadPool<GkStubExecutor>) -> &GkStubExecutor = GkReadPool::get_threadpool;
    let _ = (shared, get);
    let db = GkSqliteDb::open(":memory:", GkSqliteConfig::default()).unwrap();
    let read = db.read_on(&GkInline, |conn| {
        Ok(conn.query_row("SELECT 7", [], |r| r.get::<_, i64>(0))?)
    });
    let mut read = std::pin::pin!(read);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(matches!(
        std::future::Future::poll(read.as_mut(), &mut cx),
        std::task::Poll::Ready(Ok(7))
    ));
    let _ = GkSqliteErrorEnum::ReadNotRun;
}
