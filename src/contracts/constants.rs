//! Every constant string of the crate, once. A string literal anywhere else is one of: an error message (`error.rs`), the
//! format of a panic (a macro takes only a literal), an attribute, the empty string, or a test's.

// ============================================================================
// Statements Definition
// ============================================================================

// Whole statements the crate runs itself. Constant text, so that the statement cache finds them by the same key each
// time.
pub(crate) const SQL_CACHE_SIZE: &str = "PRAGMA cache_size";
#[cfg(feature = "functions")]
pub(crate) const SQL_FUNCTION_IS_BUILT_IN: &str = "SELECT min(builtin) FROM pragma_function_list \
     WHERE name = ?1 COLLATE NOCASE AND narg = ?2 AND enc = 'utf8'";
pub(crate) const SQL_READ_BACK: &str = "SELECT ?1, subtype(?1)";
pub(crate) const SQL_PRAGMA_EXISTS: &str =
    "SELECT 1 FROM pragma_pragma_list WHERE name = lower(?1)";
pub(crate) const SQL_QUERY_ONLY_ON: &str = "PRAGMA query_only = ON";
pub(crate) const SQL_JOURNAL_MODE: &str = "PRAGMA journal_mode";
pub(crate) const SQL_BEGIN_IMMEDIATE: &str = "BEGIN IMMEDIATE";
pub(crate) const SQL_BEGIN_EXCLUSIVE: &str = "BEGIN EXCLUSIVE";
pub(crate) const SQL_SAVEPOINT: &str = "SAVEPOINT _gk_writer";
pub(crate) const SQL_RELEASE: &str = "RELEASE _gk_writer";
pub(crate) const SQL_ROLLBACK_TO: &str = "ROLLBACK TO _gk_writer";
pub(crate) const SQL_CHECKPOINT: &str = "PRAGMA wal_checkpoint(PASSIVE)";
pub(crate) const SQL_HAS_TEMP_SCHEMA: &str = "SELECT EXISTS(SELECT 1 FROM temp.sqlite_schema)";
pub(crate) const SQL_BUSY_TIMEOUT: &str = "PRAGMA busy_timeout";

// ============================================================================
// Pieces Of Statements Definition
// ============================================================================

// What a statement is put together from, around a name or a value.
pub(crate) const PRAGMA_PREFIX: &str = "PRAGMA ";
pub(crate) const SELECT_PREFIX: &str = "SELECT ";
pub(crate) const SELECT_ONE_FROM_PREFIX: &str = "SELECT 1 FROM ";
pub(crate) const SAVEPOINT_PREFIX: &str = "SAVEPOINT ";
pub(crate) const RELEASE_PREFIX: &str = "RELEASE ";
pub(crate) const ROLLBACK_TO_PREFIX: &str = "ROLLBACK TO ";
pub(crate) const THEN_ROLLBACK: &str = "; ROLLBACK";
#[cfg(any(feature = "backup", feature = "serialize"))]
pub(crate) const SCHEMA_TABLE_ONE_ROW: &str = ".sqlite_schema LIMIT 1";
pub(crate) const SCHEMA_TABLE_NO_ROWS: &str = ".sqlite_schema LIMIT 0";
#[cfg(feature = "backup")]
pub(crate) const JOURNAL_MODE_SUFFIX: &str = ".journal_mode";
#[cfg(feature = "serialize")]
pub(crate) const PAGE_COUNT_SUFFIX: &str = ".page_count";
pub(crate) const AS_INFIX: &str = " AS ";
pub(crate) const SAVEPOINT_NAME_PREFIX: &str = "_gk_sp_";
pub(crate) const SAVEPOINT_NAME_FIRST: &str = "_gk_sp_1";
pub(crate) const NULL: &str = "NULL";
pub(crate) const BLOB_LITERAL_START: &str = "X'";
pub(crate) const WHOLE_REAL_SUFFIX: &str = ".0";
pub(crate) const LINE_COMMENT_START: &[u8] = b"--";
pub(crate) const BLOCK_COMMENT_START: &[u8] = b"/*";
pub(crate) const BLOCK_COMMENT_END: &[u8] = b"*/";
pub(crate) const BYTE_ORDER_MARK: &str = "\u{FEFF}";

// ============================================================================
// Punctuation Definition
// ============================================================================

pub(crate) const OPEN_PAREN: &str = "(";
pub(crate) const CLOSE_PAREN: &str = ")";
#[cfg(feature = "functions")]
pub(crate) const SLASH: &str = "/";
#[cfg(feature = "load_extension")]
pub(crate) const COLON: &str = ":";
pub(crate) const COLON_SPACE: &str = ": ";
pub(crate) const COMMA_SPACE: &str = ", ";
pub(crate) const EQUALS: &str = "=";
pub(crate) const SPACED_EQUALS: &str = " = ";
pub(crate) const HYPHEN: &str = "-";
pub(crate) const DOUBLE_QUOTE: &str = "\"";

// ============================================================================
// Keywords Definition
// ============================================================================

// Compared in any case.
pub(crate) const BEGIN: &str = "BEGIN";
pub(crate) const COMMIT: &str = "COMMIT";
pub(crate) const END: &str = "END";
pub(crate) const ROLLBACK: &str = "ROLLBACK";
pub(crate) const SAVEPOINT: &str = "SAVEPOINT";
pub(crate) const RELEASE: &str = "RELEASE";
pub(crate) const TRANSACTION: &str = "TRANSACTION";
pub(crate) const TO: &str = "TO";
pub(crate) const PRAGMA: &str = "PRAGMA";
pub(crate) const ATTACH: &str = "ATTACH";
pub(crate) const DETACH: &str = "DETACH";
pub(crate) const VACUUM: &str = "VACUUM";
pub(crate) const CREATE: &str = "CREATE";
pub(crate) const DROP: &str = "DROP";
pub(crate) const REINDEX: &str = "REINDEX";
pub(crate) const EXPLAIN: &str = "EXPLAIN";
pub(crate) const QUERY: &str = "QUERY";
pub(crate) const PLAN: &str = "PLAN";
pub(crate) const IMMEDIATE: &str = "immediate";

// ============================================================================
// Lowercase Words Definition
// ============================================================================

// What `sql_words!` looks for must be in lowercase. `_LOWER` marks a name whose uppercase text is a constant too.
pub(crate) const WAL_LOWER: &str = "wal";
pub(crate) const MEMORY_LOWER: &str = "memory";
pub(crate) const OFF_LOWER: &str = "off";
pub(crate) const BEGIN_LOWER: &str = "begin";
pub(crate) const COMMIT_LOWER: &str = "commit";
pub(crate) const END_LOWER: &str = "end";
pub(crate) const ROLLBACK_LOWER: &str = "rollback";
pub(crate) const SAVEPOINT_LOWER: &str = "savepoint";
pub(crate) const RELEASE_LOWER: &str = "release";
pub(crate) const PRAGMA_LOWER: &str = "pragma";
pub(crate) const ATTACH_LOWER: &str = "attach";
pub(crate) const DETACH_LOWER: &str = "detach";
pub(crate) const VACUUM_LOWER: &str = "vacuum";
pub(crate) const CREATE_LOWER: &str = "create";
pub(crate) const DROP_LOWER: &str = "drop";
pub(crate) const REINDEX_LOWER: &str = "reindex";
pub(crate) const INSERT_LOWER: &str = "insert";
pub(crate) const REPLACE_LOWER: &str = "replace";
pub(crate) const UPDATE_LOWER: &str = "update";
pub(crate) const DELETE_LOWER: &str = "delete";
pub(crate) const EXCLUSIVE_LOWER: &str = "exclusive";
pub(crate) const TEMPORARY: &str = "temporary";
pub(crate) const CHANGES: &str = "changes";
pub(crate) const LAST_INSERT_ROWID: &str = "last_insert_rowid";
pub(crate) const TOTAL_CHANGES: &str = "total_changes";

// ============================================================================
// Pragma Names Definition
// ============================================================================

pub(crate) const JOURNAL_MODE: &str = "journal_mode";
pub(crate) const SYNCHRONOUS: &str = "synchronous";
pub(crate) const CACHE_SIZE: &str = "cache_size";
pub(crate) const CACHE_SIZE_KIB: &str = "cache_size_kib";
pub(crate) const MMAP_SIZE: &str = "mmap_size";
pub(crate) const TEMP_STORE: &str = "temp_store";
pub(crate) const WAL_AUTOCHECKPOINT: &str = "wal_autocheckpoint";
pub(crate) const WAL_CHECKPOINT: &str = "wal_checkpoint";
pub(crate) const JOURNAL_SIZE_LIMIT: &str = "journal_size_limit";
pub(crate) const FOREIGN_KEYS: &str = "foreign_keys";
pub(crate) const DEFER_FOREIGN_KEYS: &str = "defer_foreign_keys";
pub(crate) const LOCKING_MODE: &str = "locking_mode";
pub(crate) const QUERY_ONLY: &str = "query_only";
pub(crate) const BUSY_TIMEOUT: &str = "busy_timeout";
pub(crate) const TABLE_INFO: &str = "table_info";
pub(crate) const TABLE_XINFO: &str = "table_xinfo";
pub(crate) const TABLE_LIST: &str = "table_list";
pub(crate) const INDEX_INFO: &str = "index_info";
pub(crate) const INDEX_LIST: &str = "index_list";
pub(crate) const INDEX_XINFO: &str = "index_xinfo";
pub(crate) const FOREIGN_KEY_LIST: &str = "foreign_key_list";
pub(crate) const FOREIGN_KEY_CHECK: &str = "foreign_key_check";
pub(crate) const INTEGRITY_CHECK: &str = "integrity_check";
pub(crate) const QUICK_CHECK: &str = "quick_check";
pub(crate) const OPTIMIZE: &str = "optimize";
pub(crate) const INCREMENTAL_VACUUM: &str = "incremental_vacuum";
pub(crate) const SHRINK_MEMORY: &str = "shrink_memory";
pub(crate) const APPLICATION_ID: &str = "application_id";
pub(crate) const AUTO_VACUUM: &str = "auto_vacuum";
pub(crate) const COLLATION_LIST: &str = "collation_list";
pub(crate) const COMPILE_OPTIONS: &str = "compile_options";
pub(crate) const DATA_VERSION: &str = "data_version";
pub(crate) const ENCODING: &str = "encoding";
pub(crate) const FREELIST_COUNT: &str = "freelist_count";
pub(crate) const FUNCTION_LIST: &str = "function_list";
pub(crate) const MODULE_LIST: &str = "module_list";
pub(crate) const PAGE_COUNT: &str = "page_count";
pub(crate) const PAGE_SIZE: &str = "page_size";
pub(crate) const PRAGMA_LIST: &str = "pragma_list";
pub(crate) const SCHEMA_VERSION: &str = "schema_version";
pub(crate) const USER_VERSION: &str = "user_version";

// ============================================================================
// Pragma Values Definition
// ============================================================================

pub(crate) const WAL: &str = "WAL";
pub(crate) const DELETE: &str = "DELETE";
pub(crate) const TRUNCATE: &str = "TRUNCATE";
pub(crate) const PERSIST: &str = "PERSIST";
pub(crate) const MEMORY: &str = "MEMORY";
pub(crate) const OFF: &str = "OFF";
pub(crate) const NORMAL: &str = "NORMAL";
pub(crate) const FULL: &str = "FULL";
pub(crate) const EXTRA: &str = "EXTRA";
pub(crate) const DEFAULT: &str = "DEFAULT";
pub(crate) const FILE: &str = "FILE";
pub(crate) const EXCLUSIVE: &str = "EXCLUSIVE";

// ============================================================================
// Schemas And Their Tables Definition
// ============================================================================

pub(crate) const MAIN: &str = "main";
pub(crate) const TEMP: &str = "temp";
pub(crate) const SQLITE_SCHEMA: &str = "sqlite_schema";
pub(crate) const SQLITE_MASTER: &str = "sqlite_master";
pub(crate) const SQLITE_TEMP_SCHEMA: &str = "sqlite_temp_schema";
pub(crate) const SQLITE_TEMP_MASTER: &str = "sqlite_temp_master";
pub(crate) const PRAGMA_TABLE_PREFIX: &[u8] = b"pragma_";
pub(crate) const PRAGMA_DATABASE_LIST: &str = "pragma_database_list";
pub(crate) const PRAGMA_FOREIGN_KEY_CHECK: &str = "pragma_foreign_key_check";
pub(crate) const PRAGMA_FOREIGN_KEY_LIST: &str = "pragma_foreign_key_list";
pub(crate) const PRAGMA_INDEX_INFO: &str = "pragma_index_info";
pub(crate) const PRAGMA_INDEX_LIST: &str = "pragma_index_list";
pub(crate) const PRAGMA_INDEX_XINFO: &str = "pragma_index_xinfo";
pub(crate) const PRAGMA_TABLE_INFO: &str = "pragma_table_info";
pub(crate) const PRAGMA_TABLE_LIST: &str = "pragma_table_list";
pub(crate) const PRAGMA_TABLE_XINFO: &str = "pragma_table_xinfo";

// ============================================================================
// Paths And URIs Definition
// ============================================================================

pub(crate) const MEMORY_PATH: &str = ":memory:";
pub(crate) const MEMORY_URI_PREFIX: &str = "file:/gk_mem_";
pub(crate) const MEMORY_URI_SUFFIX: &str = "?vfs=memdb";
/// The VFS of `writing/wal_file.rs`. With the version: two versions of the crate in one program have one each.
pub(crate) const WAL_FRAMES_VFS: &std::ffi::CStr = match std::ffi::CStr::from_bytes_with_nul(
    concat!("gk-wal-frames-", env!("CARGO_PKG_VERSION"), "\0").as_bytes(),
) {
    Ok(name) => name,
    Err(_) => c"gk-wal-frames",
};
pub(crate) const WAL_FILE_SUFFIX: &str = "-wal";
pub(crate) const URI_FILE_PREFIX: &str = "file:";
pub(crate) const URI_AUTHORITY_START: &str = "//";
pub(crate) const LOCALHOST: &str = "localhost";
pub(crate) const MODE: &str = "mode";
pub(crate) const RW: &str = "rw";
pub(crate) const RWC: &str = "rwc";
pub(crate) const URI_READ_ONLY: &str = "mode=ro";
pub(crate) const CACHE: &str = "cache";
pub(crate) const SHARED: &str = "shared";
pub(crate) const VFS: &str = "vfs";
pub(crate) const MEMDB: &str = "memdb";
pub(crate) const UNIX: &str = "unix";
pub(crate) const UNIX_EXCL: &str = "unix-excl";
pub(crate) const UNIX_NONE: &str = "unix-none";
pub(crate) const UNIX_DOTFILE: &str = "unix-dotfile";
pub(crate) const ESCAPED_PERCENT: &str = "%25";
pub(crate) const ESCAPED_QUESTION_MARK: &str = "%3F";
pub(crate) const ESCAPED_HASH: &str = "%23";

// ============================================================================
// Registration Keys Definition
// ============================================================================

// The keys of the settings applied to every connection: one registered with a key replaces the one before it.
#[cfg(feature = "functions")]
pub(crate) const KEY_FUNCTION_PREFIX: &str = "function:";
#[cfg(feature = "functions")]
pub(crate) const ENCODING_UTF8: &str = "utf8";
#[cfg(feature = "functions")]
pub(crate) const ENCODING_UTF16LE: &str = "utf16le";
#[cfg(feature = "functions")]
pub(crate) const ENCODING_UTF16BE: &str = "utf16be";
#[cfg(feature = "functions")]
pub(crate) const ENCODING_ANY: &str = "any";
#[cfg(feature = "functions")]
pub(crate) const ENCODING_REMOVED: &str = "removed";
#[cfg(feature = "functions")]
pub(crate) const ENCODING_BUILT_IN_REMOVED: &str = "built-in removed";
#[cfg(feature = "collation")]
pub(crate) const KEY_COLLATION_PREFIX: &str = "collation:";
pub(crate) const KEY_USER_PREFIX: &str = "user:";
pub(crate) const KEY_READER_MEMORY: &str = "memory:reader";
pub(crate) const KEY_BUSY: &str = "busy";
pub(crate) const KEY_CACHE_CAPACITY: &str = "statement_cache_capacity";
pub(crate) const KEY_CACHE_FLUSH: &str = "statement_cache_flush";
pub(crate) const KEY_DB_CONFIG_PREFIX: &str = "db_config:";
#[cfg(feature = "collation")]
pub(crate) const KEY_COLLATION_NEEDED: &str = "collation_needed";
#[cfg(feature = "limits")]
pub(crate) const KEY_LIMIT_PREFIX: &str = "limit:";
#[cfg(feature = "load_extension")]
pub(crate) const KEY_EXTENSION_PREFIX: &str = "extension:";
#[cfg(feature = "trace")]
pub(crate) const KEY_TRACE: &str = "trace";
#[cfg(feature = "hooks")]
pub(crate) const KEY_PROGRESS: &str = "progress";
#[cfg(feature = "hooks")]
pub(crate) const KEY_AUTHORIZER: &str = "authorizer";

// ============================================================================
// Calls And Guards Definition
// ============================================================================

// What a report calls a method, what to use instead of it, and who it speaks of.
pub(crate) const CALL_WRITER_WAIT: &str = "a method that waits for the SQLite writer";
pub(crate) const INSTEAD_ASYNC_API: &str = "the async API";
pub(crate) const CALL_REPLY_WAIT: &str = "GkReplyReceiver::wait";
pub(crate) const INSTEAD_AWAIT: &str = ".await on the receiver";
pub(crate) const CALL_TRANSACTION: &str = "GkSqliteDb::transaction";
pub(crate) const INSTEAD_TRANSACTION_ASYNC: &str = "transaction_async";
pub(crate) const CALL_BEGIN_SESSION: &str = "GkSqliteDb::begin_session";
pub(crate) const CALL_SAVEPOINT: &str = "GkSqliteDb::savepoint";
pub(crate) const SESSION: &str = "session";

// ============================================================================
// Threads Definition
// ============================================================================

pub(crate) const WRITER_THREAD_NAME: &str = "sqlite-writer";
pub(crate) const DEFAULT_THREAD_NAME: &str = "worker";

// ============================================================================
// Debug Output Definition
// ============================================================================

// The names of types, fields and states in what `Debug` prints.
pub(crate) const GK_SQLITE_FUTURE: &str = "GkSqliteFuture";
pub(crate) const GK_ASYNC_TRANSACTION: &str = "GkAsyncTransaction";
pub(crate) const GK_ASYNC_SAVEPOINT: &str = "GkAsyncSavepoint";
pub(crate) const GK_ROW_FUTURE: &str = "GkRowFuture";
pub(crate) const GK_ROWS_FUTURE: &str = "GkRowsFuture";
pub(crate) const GK_BEGIN_FUTURE: &str = "GkBeginFuture";
pub(crate) const GK_WRITER_TX: &str = "GkWriterTx";
pub(crate) const GK_WRITER_RX: &str = "GkWriterRx";
pub(crate) const GK_READ_POOL: &str = "GkReadPool";
pub(crate) const GK_SQLITE_ROW_RECORD: &str = "GkSqliteRowRecord";
pub(crate) const CONNECTION_HOOK_DEBUG: &str = "GkConnectionHook(..)";
pub(crate) const QUEUE_ERROR_DEBUG_START: &str = "GkQueueError(";
pub(crate) const STATE: &str = "state";
pub(crate) const READY: &str = "ready";
pub(crate) const TAKEN: &str = "taken";
pub(crate) const PENDING: &str = "pending";
pub(crate) const DONE: &str = "done";
pub(crate) const UNSENT: &str = "unsent";
pub(crate) const SENT: &str = "sent";
pub(crate) const FAILED: &str = "failed";
pub(crate) const NAME: &str = "name";
pub(crate) const RECORDS: &str = "records";
pub(crate) const QUEUE_ID: &str = "queue_id";
pub(crate) const IS_SHUTDOWN: &str = "is_shutdown";
pub(crate) const COLUMN_NAMES: &str = "column_names";
pub(crate) const VALUES: &str = "values";
/// Of a panic whose payload is no text.
pub(crate) const PANIC_WITHOUT_MESSAGE: &str = "a panic without a message";
