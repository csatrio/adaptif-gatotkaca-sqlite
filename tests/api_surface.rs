// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::crossbeam_utils::Backoff;
use adaptif_gatotkaca_sqlite::smallvec::SmallVec;
use adaptif_gatotkaca_sqlite::{
    FastU64Map, GkCompactStr, GkSavepointAction, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum,
    GkSqliteMsg, GkSqliteParams, GkSqliteReader, GkSqliteRowRecord, GkSqliteValue,
    SqliteFastU64Map, rusqlite,
};

// The paths below are the ones the main repository's Python glue (src/ffi/python/{sqlite,security}) imports from this crate.
// A rename or removal makes this file stop compiling; it asserts nothing at run time beyond a few cheap sanity checks.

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
        name_of::<SqliteFastU64Map<u8>>(),
        name_of::<FastU64Map<u8>>(),
    ];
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
