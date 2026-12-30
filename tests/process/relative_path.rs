//! A database opened by a relative path stays that file when the process changes its directory. Alone in its test
//! binary: it changes the directory of the whole process.

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkSqliteConfig, GkSqliteDb, rusqlite};
use std::thread;

fn int(db: &GkSqliteDb, sql: &str) -> i64 {
    db.query_row(sql, (), |r| r.get(0)).unwrap()
}

/// Every reader opens the path when its thread first reads. After a `chdir`, that must still be the file the writer
/// opened: not another of the same name in the new directory (whose rows would be read while writes go to the real
/// one), and not `unable to open database file`.
#[test]
fn a_relative_path_names_one_file_wherever_the_process_goes() {
    let home = std::env::current_dir().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    {
        let other = rusqlite::Connection::open(second.path().join("rel.db")).unwrap();
        other
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(a); INSERT INTO t VALUES (666)")
            .unwrap();
    }
    std::env::set_current_dir(first.path()).unwrap();
    let db = GkSqliteDb::open("rel.db", GkSqliteConfig::default()).unwrap();
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    assert_eq!(int(&db, "SELECT a FROM t"), 1);

    std::env::set_current_dir(second.path()).unwrap();
    let (elsewhere, written) = thread::scope(|s| {
        s.spawn(|| {
            (
                db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0)),
                db.execute("UPDATE t SET a = a + 1", ()).map(|o| o.rows),
            )
        })
        .join()
        .unwrap()
    });
    std::env::set_current_dir("/").unwrap();
    let nowhere = thread::scope(|s| {
        s.spawn(|| db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0)))
            .join()
            .unwrap()
    });
    std::env::set_current_dir(&home).unwrap();

    assert!(
        matches!(elsewhere, Ok(1)),
        "a new thread read another database: {elsewhere:?}"
    );
    assert!(matches!(written, Ok(1)), "{written:?}");
    assert!(matches!(nowhere, Ok(2)), "{nowhere:?}");
    // The same for a `file:` URI.
    std::env::set_current_dir(first.path()).unwrap();
    let db =
        GkSqliteDb::open("file:uri%20rel.db?cache=private", GkSqliteConfig::default()).unwrap();
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    db.execute("INSERT INTO t VALUES (7)", ()).unwrap();
    std::env::set_current_dir("/").unwrap();
    let read = thread::scope(|s| {
        s.spawn(|| db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0)))
            .join()
            .unwrap()
    });
    std::env::set_current_dir(&home).unwrap();
    assert!(matches!(read, Ok(7)), "{read:?}");
    assert!(first.path().join("uri rel.db").exists());
    relative_uris_name_the_file_rusqlite_opens();
}

/// A relative URI that names one of SQLite's own VFSes, or has `%00` in its name, is made absolute too; one whose
/// leading `/` is written `%2F` is absolute already, and is left as it is.
fn relative_uris_name_the_file_rusqlite_opens() {
    let home = std::env::current_dir().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let mut wrong = Vec::new();
    for uri in ["file:vfs_rel.db?vfs=unix", "file:nul_rel%00.db"] {
        let name = if uri.contains("vfs") {
            "vfs_rel.db"
        } else {
            "nul_rel"
        };
        {
            // Another database of the same name where the process goes next.
            let other = rusqlite::Connection::open(second.path().join(name)).unwrap();
            other
                .execute_batch(
                    "PRAGMA journal_mode=WAL; CREATE TABLE t(a); INSERT INTO t VALUES (666)",
                )
                .unwrap();
        }
        std::env::set_current_dir(first.path()).unwrap();
        let db = GkSqliteDb::open(uri, GkSqliteConfig::default()).unwrap();
        db.execute("CREATE TABLE t(a)", ()).unwrap();
        db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        std::env::set_current_dir(second.path()).unwrap();
        let elsewhere = thread::scope(|s| {
            s.spawn(|| db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0)))
                .join()
                .unwrap()
        });
        std::env::set_current_dir(&home).unwrap();
        if !matches!(elsewhere, Ok(1)) {
            wrong.push(format!(
                "{uri}: a new thread read {elsewhere:?} after the chdir, not Ok(1)"
            ));
        }
    }

    // `%2F` first: absolute for SQLite.
    let target = first.path().canonicalize().unwrap();
    let uri = format!("file:%2F{}/encoded.db", &target.to_str().unwrap()[1..]);
    std::env::set_current_dir(second.path()).unwrap();
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
        | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
        | rusqlite::OpenFlags::SQLITE_OPEN_URI;
    let plain = rusqlite::Connection::open_with_flags(&uri, flags).unwrap();
    plain.execute_batch("CREATE TABLE marker(a)").unwrap();
    drop(plain);
    assert!(
        target.join("encoded.db").exists(),
        "rusqlite opens the absolute file"
    );
    let opened = GkSqliteDb::open(&uri, GkSqliteConfig::default());
    let sees = opened.as_ref().map(|db| {
        db.query_row("SELECT count(*) FROM marker", (), |r| r.get::<_, i64>(0))
            .is_ok()
    });
    std::env::set_current_dir(&home).unwrap();
    if !matches!(sees, Ok(true)) {
        wrong.push(format!(
            "{uri}: rusqlite opens {}/encoded.db; the crate: {}",
            target.display(),
            match &opened {
                Ok(db) => format!("opened {}, which has no table `marker`", db.path()),
                Err(e) => format!("Err({e})"),
            }
        ));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
