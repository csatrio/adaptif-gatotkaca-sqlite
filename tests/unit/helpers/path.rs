//! `src/helpers/path.rs`, held against the SQLite it is linked with.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::path::{
    database_file_len, gives_each_connection_its_own, read_only_uri, resolved_once,
};
use rusqlite::{Connection, OpenFlags};

// ============================================================================
// Tests
// ============================================================================

/// Whether a connection `b` opens on the same database sees the table: `None` when it does not open.
fn sees_the_table(b: rusqlite::Result<Connection>) -> Option<bool> {
    let read = b.ok()?.query_row("SELECT count(*) FROM t", [], |_| Ok(()));
    Some(read.is_ok())
}

/// Every name with every one and two of the parameters: SQLite itself says whether two connections share the database, and
/// where its file is.
#[test]
fn a_uri_is_read_as_sqlite_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a").to_str().unwrap().to_owned();
    let names = [
        "",
        "%00x",
        "//",
        "//localhost",
        ":memory:",
        "%3Amemory%3A",
        "/",
        "///",
        &file,
        &format!("//{file}"),
        &format!("//localhost{file}"),
        &format!("%2F{}", &file[1..]),
        &format!("{file}%00rest"),
    ];
    let params = [
        "mode=memory",
        "%6Dode=memory",
        "mode=rwc",
        "cache=shared",
        "cache=private",
        "vfs=memdb",
        "vfs=unix",
        "vfs",
        "=x",
    ];
    let mut queries = vec![String::new()];
    for a in params {
        queries.push(format!("?{a}"));
        queries.extend(params.map(|b| format!("?{a}&{b}#f?mode=rwc")));
    }
    let (mut private, mut shared) = (0, 0);
    for (name, query) in names
        .iter()
        .flat_map(|name| queries.iter().map(move |query| (name, query)))
    {
        let uri = format!("file:{name}{query}");
        // What SQLite refuses to open, `open` refuses with SQLite's error.
        let Ok(first) = Connection::open(&uri) else {
            continue;
        };
        if first.execute_batch("CREATE TABLE t(a)").is_err() {
            continue;
        }
        let same = sees_the_table(Connection::open(&uri)).unwrap();
        assert_eq!(gives_each_connection_its_own(&uri), !same, "{uri}");
        if same {
            shared += 1;
            let on_disk = std::fs::metadata(&file).ok().map(|meta| meta.len());
            assert_eq!(database_file_len(&uri).unwrap(), on_disk, "{uri}");
            let reader = Connection::open_with_flags(
                &*read_only_uri(&resolved_once(&uri)),
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
            );
            assert_eq!(sees_the_table(reader), Some(true), "{uri}");
        } else {
            private += 1;
        }
        drop(first);
        let _ = std::fs::remove_file(&file);
    }
    assert!(private > 100 && shared > 100, "{private} {shared}");
}

/// The `vfs` SQLite takes, the last one, decides whether the name is a file's.
#[cfg(unix)]
#[test]
fn a_relative_uri_is_resolved_for_the_vfs_that_opens_it() {
    assert!(resolved_once("file:x?vfs=memdb&vfs=unix").starts_with("file:/"));
    assert_eq!(
        &*resolved_once("file:x?vfs=unix&vfs=memdb"),
        "file:x?vfs=unix&vfs=memdb"
    );
}

/// SQLite follows a symbolic link, and keeps the WAL beside the file.
#[cfg(unix)]
#[test]
fn the_wal_of_a_linked_file_is_counted() {
    let dir = tempfile::tempdir().unwrap();
    let (file, link) = (dir.path().join("real.db"), dir.path().join("link.db"));
    let conn = Connection::open(&file).unwrap();
    conn.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t(a)")
        .unwrap();
    std::os::unix::fs::symlink(&file, &link).unwrap();
    let len = |path: &std::path::Path| database_file_len(path.to_str().unwrap()).unwrap();
    assert!(len(&file) > Some(std::fs::metadata(&file).unwrap().len()));
    assert_eq!(len(&link), len(&file));
}
