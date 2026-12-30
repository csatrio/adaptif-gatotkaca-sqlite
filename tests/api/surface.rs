// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::Backoff;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    FastU64Map, GkArc, GkBuildU64Hasher, GkCompactStr, GkCount, GkSavepointAction, GkSqliteConfig,
    GkSqliteDb, GkSqliteError, GkSqliteMsg, GkSqliteParams, GkSqliteReader, GkSqliteRowRecord,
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

    // BRANCH: GkSqliteError::from wraps a rusqlite error (used as a map_err function in the glue)
    let wrap: fn(rusqlite::Error) -> GkSqliteError = GkSqliteError::from;
    let _ = wrap;

    // BRANCH: Backoff and rusqlite are re-exported
    let _backoff = Backoff::new();
    assert!(!rusqlite::version().is_empty());
}

#[test]
fn the_parameter_and_optional_helpers_resolve() {
    use adaptif_gatotkaca_sqlite::{gk_named_params, gk_params};

    assert!(gk_params![].unwrap().is_empty() && gk_named_params! {}.unwrap().is_empty());
    assert_eq!(gk_params![1, "two"].unwrap().len(), 2);
    assert_eq!(
        gk_named_params! { ":a": true }.unwrap(),
        GkSqliteParams::named([(":a", 1.into())])
    );
    let missing: Result<(), GkSqliteError> = Err(rusqlite::Error::QueryReturnedNoRows.into());
    assert!(missing.optional().is_ok_and(|row| row.is_none()));
    let invalid: GkSqliteError = adaptif_gatotkaca_sqlite::GkPragmaError::INVALID_NAME.into();
    assert!(matches!(
        invalid,
        GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        }
    ));
}

#[test]
fn batching_rows_and_journal_mode_paths_resolve() {
    use adaptif_gatotkaca_sqlite::{GkErrorCause, GkSqliteErrorCode, GkSqliteRows};

    let config = GkSqliteConfig::builder().autobatch(false).build().unwrap();
    assert!(!config.autobatch);
    let rows = GkSqliteRows {
        write: None,
        records: Vec::new(),
    };
    assert!(rows.records.is_empty());
    let spawn = GkSqliteError {
        code: GkSqliteErrorCode::WRITER_SPAWN,
        cause: GkErrorCause::Io(std::io::Error::other("no threads")),
    };
    assert!(std::error::Error::source(&spawn).is_some());
    let set: fn(&GkSqliteDb, bool) -> Result<(), GkSqliteError> = GkSqliteDb::set_autobatch;
    let _ = set;
    let budget = adaptif_gatotkaca_sqlite::GkMemoryBudget::SMALL;
    assert!(budget.validate().is_ok());
    let set_memory: fn(
        &GkSqliteDb,
        adaptif_gatotkaca_sqlite::GkMemoryBudget,
    ) -> Result<(), GkSqliteError> = GkSqliteDb::set_memory;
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
    let _ = GkSqliteError::from(GkSqliteErrorCode::READ_NOT_RUN);
}

/// Every contract by its name, on the type that keeps it: one renamed, removed or no longer kept stops this compiling.
#[test]
fn every_type_keeps_its_contracts() {
    use adaptif_gatotkaca_sqlite::{
        GkAsyncSavepoint, GkAsyncTransaction, GkBackgroundErrors, GkCallerId, GkColumnNames,
        GkConnectionHook, GkConnectionOptions, GkJournalMode, GkLockingMode, GkMemoryBudget,
        GkPragmaError, GkQueueError, GkReadPool, GkReplyError, GkReplyReceiver, GkReplySender,
        GkSavepoint, GkSqlString, GkSqlText, GkSqliteCommitCounter, GkSqliteConfigBuilder,
        GkSqliteError, GkSqliteErrorCode, GkSqlitePragmas, GkSqliteWriterHandle, GkSynchronous,
        GkTempStore, GkThreadOptions, GkTransaction, GkTransactionBody, GkWriterQueueConfig,
        GkWriterRx, GkWriterTx, contracts,
    };

    fn database<T>()
    where
        T: contracts::GkDatabase
            + contracts::GkStatements
            + contracts::GkDatabaseStatements
            + contracts::GkTransactions
            + contracts::GkSessions
            + contracts::GkAsyncDatabase
            + contracts::GkAsyncTransactions
            + contracts::GkPooledReads
            + contracts::GkConnectionAccess
            + contracts::GkConnectionState
            + contracts::GkConnectionSettings
            + contracts::GkPragmaStatements
            + contracts::GkWriterControl,
    {
    }
    fn keyword<T: contracts::GkPragmaKeyword>() {}
    fn code<T: contracts::GkErrorCode>() {}
    code::<GkSqliteErrorCode>();
    fn origin<T: contracts::GkErrorOrigin>() {}
    origin::<GkSqliteError>();
    fn inbox<T: contracts::GkErrorInbox>() {}
    inbox::<GkBackgroundErrors>();
    fn params<T: contracts::GkParams>() {}
    fn iterator<T: contracts::GkIntoParams>()
    where
        T::Item: contracts::GkParam,
    {
    }
    database::<GkSqliteDb>();
    fn guard<T: contracts::GkTransactionGuard>() {}
    guard::<GkTransaction<'_>>();
    fn savepoint<T: contracts::GkSavepointGuard>() {}
    savepoint::<GkSavepoint<'_>>();
    fn async_guard<T: contracts::GkAsyncTransactionGuard>() {}
    async_guard::<GkAsyncTransaction>();
    fn async_savepoint<T: contracts::GkAsyncSavepointGuard>() {}
    async_savepoint::<GkAsyncSavepoint<'_>>();
    fn pool<T: contracts::GkPooling>() {}
    pool::<GkReadPool<GkStubExecutor>>();
    fn configuration<T: contracts::GkConfiguration>() {}
    configuration::<GkSqliteConfig>();
    fn builder<T: contracts::GkConfigurationBuilder>() {}
    builder::<GkSqliteConfigBuilder>();
    fn budget<T: contracts::GkBudget>() {}
    budget::<GkMemoryBudget>();
    fn init<T: contracts::GkConnectionInit>() {}
    init::<GkConnectionOptions>();
    fn callback<T: contracts::GkConnectionCallback>() {}
    callback::<GkConnectionHook>();
    fn pragmas<T: contracts::GkPragmaSet>() {}
    pragmas::<GkSqlitePragmas>();
    keyword::<GkJournalMode>();
    keyword::<GkSynchronous>();
    keyword::<GkTempStore>();
    keyword::<GkLockingMode>();
    fn thread<T: contracts::GkThreadSettings>() {}
    thread::<GkThreadOptions>();
    fn handle<T: contracts::GkWriterHandle>() {}
    handle::<GkSqliteWriterHandle>();
    fn body<T: contracts::GkWriterBody>() {}
    body::<GkTransactionBody>();
    fn queue<T: contracts::GkQueueConfiguration>() {}
    queue::<GkWriterQueueConfig>();
    fn sender<T: contracts::GkQueueSender<u8>>() {}
    sender::<GkWriterTx<u8>>();
    fn receiver<T: contracts::GkQueueReceiver<u8>>() {}
    receiver::<GkWriterRx<u8>>();
    fn reply<T: contracts::GkReplySend<u8>>() {}
    reply::<GkReplySender<u8>>();
    fn answer<T: contracts::GkReplyReceive<u8>>() {}
    answer::<GkReplyReceiver<u8>>();
    fn counter<T: contracts::GkCommitCounter>() {}
    counter::<GkSqliteCommitCounter>();
    fn caller<T: contracts::GkCaller>() {}
    caller::<GkCallerId>();
    fn value<T: contracts::GkFromToSql>() {}
    value::<GkSqliteValue>();
    fn list<T: contracts::GkParamList>() {}
    list::<GkSqliteParams>();
    params::<GkSqliteParams>();
    iterator::<Vec<i64>>();
    fn columns<T: contracts::GkColumns>() {}
    columns::<GkColumnNames>();
    fn shared<T: contracts::GkSharedSql>() {}
    shared::<GkSqlString>();
    fn text<T: contracts::GkSqlSource>() {}
    text::<GkSqlText>();
    fn sql<T: contracts::GkSqlClassification + ?Sized>() {}
    sql::<str>();
    fn readers<T: contracts::GkReaders>() {}
    readers::<GkSqliteReader>();
    fn map<T: contracts::GkU64Map<u8>>() {}
    map::<FastU64Map<u8>>();
    fn optional<T: contracts::GkOptionalExtension<u8>>() {}
    optional::<Result<u8, GkSqliteError>>();
    code::<GkSqliteErrorCode>();
    code::<GkPragmaError>();
    code::<GkQueueError>();
    code::<GkReplyError>();
}

/// Those behind a feature: a trait for each, there when the feature is.
#[cfg(feature = "modern-full")]
#[test]
fn a_database_keeps_the_contracts_of_the_features() {
    fn features<T>()
    where
        T: GkSqlFunctions
            + GkWindowFunctions
            + GkCollations
            + GkLimits
            + GkExtensions
            + GkTracing
            + GkHooks
            + GkBackups
            + GkBlobs
            + GkSerialization,
    {
    }
    features::<GkSqliteDb>();
}

/// Code that names only contracts runs on a database, a transaction and a savepoint, and nests them.
#[test]
fn code_over_the_contracts_runs_on_every_type_that_keeps_them() {
    fn add(to: &impl GkStatements, x: i64) -> Result<i64, GkSqliteError> {
        to.execute_insert("INSERT INTO t (x) VALUES (?1)", (x,))
    }
    fn nested<D: GkTransactions + GkStatements>(db: &D) -> Result<i64, GkSqliteError> {
        add(db, 1)?;
        let mut tx = db.unchecked_transaction()?;
        add(&tx, 2)?;
        let kept = tx.savepoint()?;
        add(&kept, 3)?;
        kept.commit()?;
        let mut undone = tx.savepoint()?;
        add(&undone, 4)?;
        undone.rollback()?;
        drop(undone);
        tx.commit()?;
        db.query_row("SELECT sum(x) FROM t", (), |r| r.get(0))
    }
    async fn asynchronous<D: GkAsyncTransactions>(db: &D) -> Result<(), GkSqliteError> {
        let mut tx = db.transaction_async().await?;
        tx.execute("INSERT INTO t (x) VALUES (10)", ()).await?;
        let mut undone = tx.savepoint().await?;
        undone.execute("INSERT INTO t (x) VALUES (100)", ()).await?;
        drop(undone);
        tx.commit().await?;
        Ok(())
    }
    let db = GkSqliteDb::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (x INTEGER)", ()).unwrap();
    assert_eq!(nested(&*db).unwrap(), 6);
    crate::fixtures::block_on(asynchronous(&*db)).unwrap();
    let sum: i64 = db
        .query_row("SELECT sum(x) FROM t", (), |r| r.get(0))
        .unwrap();
    assert_eq!(sum, 16);
}

#[test]
fn a_u64_hashes_to_itself_and_the_map_finds_it() {
    use std::hash::BuildHasher;
    assert_eq!(GkBuildU64Hasher::default().hash_one(42u64), 42);
    let mut map = FastU64Map::new();
    for key in 0..1000u64 {
        map.insert(key, key * 2);
    }
    assert_eq!(map.get(&999), Some(&1998));
    map.retain(|key, _| key % 2 == 0);
    assert_eq!(map.len(), 500);
}
