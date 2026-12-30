//! `join_wal_writes`: a frame of the WAL in one write, and what a process that dies inside it leaves behind.

// ============================================================================
// Import Definition
// ============================================================================

use crate::fixtures::{int, ints, tempdir};
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::rusqlite::Connection;
use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb, GkSqlitePragmas, GkSynchronous};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

// ============================================================================
// Fixtures
// ============================================================================

const TABLE: &str = "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)";

fn joined(path: &Path, pragmas: GkSqlitePragmas) -> GkArc<GkSqliteDb> {
    let config = GkSqliteConfig::builder()
        .join_wal_writes(true)
        .writer_pragmas(pragmas)
        .build()
        .unwrap();
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    db.execute(TABLE, ()).unwrap();
    db
}

fn ids_as_plain_sqlite_reads_them(path: &Path) -> Vec<i64> {
    let conn = Connection::open(path).unwrap();
    let check: String = conn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    let mut all = conn.prepare("SELECT id FROM t ORDER BY id").unwrap();
    all.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn it_is_off_unless_asked_for_and_only_the_writer_is_told() {
    assert!(!GkSqliteConfig::default().join_wal_writes);
    let config = GkSqliteConfig::builder()
        .join_wal_writes(true)
        .build()
        .unwrap();
    assert!(config.join_wal_writes);
    let dir = tempdir();
    let vfs = |db: &GkSqliteDb| {
        db.writer_connection(|conn| {
            let mut vfs: *mut adaptif_gatotkaca_sqlite::rusqlite::ffi::sqlite3_vfs =
                std::ptr::null_mut();
            // SAFETY: the connection is open; the call answers with a pointer to its VFS, whose name is a constant.
            let name = unsafe {
                adaptif_gatotkaca_sqlite::rusqlite::ffi::sqlite3_file_control(
                    conn.handle(),
                    c"main".as_ptr(),
                    adaptif_gatotkaca_sqlite::rusqlite::ffi::SQLITE_FCNTL_VFS_POINTER,
                    (&raw mut vfs).cast(),
                );
                std::ffi::CStr::from_ptr((*vfs).zName)
            };
            Ok(name.to_string_lossy().starts_with("gk-wal-frames"))
        })
        .unwrap()
    };
    let path = dir.path().join("a.db");
    let path = path.to_str().unwrap();
    assert!(vfs(&GkSqliteDb::open(path, config.clone()).unwrap()));
    assert!(!vfs(
        &GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap()
    ));
    // A database in memory has no WAL: it opens and works all the same.
    let memory = GkSqliteDb::open(":memory:", config).unwrap();
    memory.execute(TABLE, ()).unwrap();
    memory.execute("INSERT INTO t VALUES (1, 'x')", ()).unwrap();
    assert_eq!(int(&memory, "SELECT count(*) FROM t"), 1);
}

#[test]
fn another_connection_and_the_readers_see_what_is_written() {
    let dir = tempdir();
    let path = dir.path().join("shared.db");
    let full = GkSqlitePragmas::writer_default().with_synchronous(GkSynchronous::Full);
    for pragmas in [GkSqlitePragmas::writer_default(), full] {
        let db = joined(&path, pragmas.with_wal_autocheckpoint(20));
        let other = Connection::open(&path).unwrap();
        other
            .busy_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let before = int(&db, "SELECT count(*) FROM t");
        // The two take turns, so that the place of the next frame moves under the layer.
        for _ in 0..60 {
            db.execute("INSERT INTO t(v) VALUES (?1)", ("ours",))
                .unwrap();
            db.execute("INSERT INTO t(v) VALUES (?1)", ("ours",))
                .unwrap();
            other
                .execute("INSERT INTO t(v) VALUES ('theirs')", [])
                .unwrap();
        }
        assert_eq!(int(&db, "SELECT count(*) FROM t"), before + 180);
        let seen: i64 = other
            .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(seen, before + 180);
    }
    assert_eq!(ids_as_plain_sqlite_reads_them(&path).len(), 360);
}

/// A process that dies inside the one write leaves the start of it in the file, with what was there before behind it. The
/// commit is cut at every byte: plain SQLite opens each file with all that was committed before, and the cut commit is
/// there only once it is whole.
#[test]
fn a_commit_cut_at_any_byte_is_whole_or_gone() {
    let dir = tempdir();
    let path = dir.path().join("live.db");
    let wal = dir.path().join("live.db-wal");
    let db = joined(
        &path,
        GkSqlitePragmas::writer_default().with_wal_autocheckpoint(0),
    );
    // The frames of an earlier round of the file are what lies behind the cut: the same pages, almost the same bytes.
    for id in 1..=8 {
        db.execute("INSERT INTO t VALUES (?1, 'earlier')", (id,))
            .unwrap();
    }
    db.checkpoint().unwrap();
    for id in 9..=11 {
        db.execute("INSERT INTO t VALUES (?1, 'later')", (id,))
            .unwrap();
    }
    let before = std::fs::read(&wal).unwrap();
    db.execute("INSERT INTO t VALUES (12, 'cut')", ()).unwrap();
    let after = std::fs::read(&wal).unwrap();
    let main = std::fs::read(&path).unwrap();
    assert_eq!(before.len(), after.len(), "written over the earlier round");
    let first = (0..before.len()).find(|i| before[*i] != after[*i]).unwrap();
    let start = 32 + (first - 32) / 4120 * 4120;
    assert_eq!(before[..start], after[..start]);
    assert_eq!(before[start + 4120..], after[start + 4120..], "one frame");

    let torn = dir.path().join("torn.db");
    let torn_wal = dir.path().join("torn.db-wal");
    std::fs::write(&torn, &main).unwrap();
    let (mut gone, mut whole) = (0, 0);
    // From the last byte that differs on, the file is that of the whole commit.
    let last = (0..before.len())
        .rfind(|i| before[*i] != after[*i])
        .unwrap();
    for cut in start..=start + 4120 {
        let file = [&after[..cut], &before[cut..]].concat();
        std::fs::write(&torn_wal, file).unwrap();
        let conn = Connection::open(&torn).unwrap();
        // Closing would write the WAL into the database, which every cut starts from.
        conn.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
        conn.set_db_config(
            adaptif_gatotkaca_sqlite::rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
        let (rows, newest): (i64, i64) = conn
            .query_row("SELECT count(*), max(id) FROM t", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(rows, newest, "cut at {cut}");
        if cut > last {
            assert_eq!(rows, 12, "cut at {cut}: it is whole");
            whole += 1;
        } else {
            assert_eq!(rows, 11, "cut at {cut}: of {start}..={last}");
            gone += 1;
        }
        drop(conn);
        let _ = std::fs::remove_file(dir.path().join("torn.db-shm"));
    }
    assert!(gone > 24 && whole >= 1, "{gone} gone, {whole} whole");
    assert_eq!(std::fs::read(&torn).unwrap(), main);
    drop(db);
    assert_eq!(ids_as_plain_sqlite_reads_them(&path).len(), 12);
}

/// Where the child writes. Set in the child only.
const WRITES_TO: &str = "GK_TEST_WRITES_TO";

/// The child of the next test: inserts and says so, until it is killed. Alone, it does nothing.
#[test]
fn child_that_writes_until_it_is_killed() {
    let Some(path) = std::env::var_os(WRITES_TO) else {
        return;
    };
    let db = joined(
        Path::new(&path),
        GkSqlitePragmas::writer_default().with_wal_autocheckpoint(30),
    );
    let first = int(&db, "SELECT coalesce(max(id), 0) FROM t") + 1;
    // Bounded: a child nobody kills ends.
    for id in first..first + 1_000_000 {
        db.execute("INSERT INTO t VALUES (?1, 'written')", (id,))
            .unwrap();
        println!("\nkept {id}");
    }
}

#[test]
fn what_was_answered_is_there_after_the_process_is_killed() {
    let dir = tempdir();
    let path = dir.path().join("killed.db");
    let mut newest = 0;
    for round in 0..12 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "writer::wal_frames::child_that_writes_until_it_is_killed",
                "--nocapture",
            ])
            .env(WRITES_TO, &path)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap()).lines();
        let kept =
            |line: std::io::Result<String>| line.ok()?.strip_prefix("kept ")?.parse::<i64>().ok();
        let mut heard = 0;
        while heard < 40 + round * 23 {
            let line = said.next().expect("the child writes until it is killed");
            if let Some(id) = kept(line) {
                newest = id;
                heard += 1;
            }
        }
        child.kill().unwrap();
        // What it said before it died; the last line may be cut, and then is a shorter number.
        newest = said.filter_map(kept).fold(newest, i64::max);
        child.wait().unwrap();
        let ids = ids_as_plain_sqlite_reads_them(&path);
        let last = *ids.last().unwrap();
        assert!(last >= newest, "{newest} was answered, {last} is there");
        assert_eq!(ids, (1..=last).collect::<Vec<_>>(), "none is missing");
    }
    // And the database goes on.
    let db = joined(&path, GkSqlitePragmas::writer_default());
    db.execute("INSERT INTO t(v) VALUES ('after')", ()).unwrap();
    let ids = ints(&db, "SELECT id FROM t ORDER BY id DESC LIMIT 1");
    assert!(ids[0] > newest);
}
