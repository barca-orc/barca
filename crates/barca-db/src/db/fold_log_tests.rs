use super::{acquire_file_lock, connect, copy_for_backup, create_run, init_db, lock_db};
use libsql::Builder;

/// A backup leaves barca's lock while it hashes and copies: a run's writes go on beside it,
/// and the copy is still one whole database whose digest is the one returned.
#[tokio::test]
async fn a_backup_copies_beside_writes_without_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    {
        // Some megabytes of history, so the copy lasts while the run below writes.
        let _lock = lock_db(&path).await.unwrap();
        let (_db, conn) = connect(&path).await.unwrap();
        conn.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 2000) \
             INSERT INTO runs (run_id, command, files, status) \
             SELECT 'old-' || i, 'get', printf('%.2000c', 'p'), 'complete' FROM n",
            (),
        )
        .await
        .unwrap();
    }
    let writer = {
        let path = path.clone();
        tokio::spawn(async move {
            for i in 0..200 {
                create_run(&path, &format!("new-{i}"), "get", "p.py", None, None)
                    .await
                    .unwrap();
            }
        })
    };
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let copy = dir.path().join("backup.db");
    let digest = copy_for_backup(&path, &copy, None, barca_model::process::Until::done())
        .await
        .unwrap()
        .unwrap();
    writer.await.unwrap();
    assert_eq!(
        std::fs::metadata(&copy).unwrap().permissions().mode() & 0o777,
        0o640
    );
    assert_eq!(barca_model::hash::file_sha256(&copy).unwrap(), digest);
    // One committed prefix with every pre-existing row intact. A broad
    // count range alone would also accept missing or reordered history.
    let saved = Builder::new_local(&copy).build().await.unwrap();
    let conn = saved.connect().unwrap();
    let mut rows = conn
        .query("SELECT run_id FROM runs ORDER BY id", ())
        .await
        .unwrap();
    for i in 1..=2000 {
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            format!("old-{i}")
        );
    }
    let mut new = 0;
    while let Some(row) = rows.next().await.unwrap() {
        assert_eq!(row.get::<String>(0).unwrap(), format!("new-{new}"));
        new += 1;
    }
    assert!(new <= 200);
    assert_eq!(open_and_count(&path, "runs").await, 2200);
    // Nothing is held after the backup: the lock is free at once.
    acquire_file_lock(&path, std::time::Duration::from_millis(100))
        .await
        .unwrap();
}

async fn open_and_count(db_path: &str, table: &str) -> u64 {
    let db = Builder::new_local(db_path).build().await.unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query(&format!("SELECT COUNT(*) FROM {table}"), ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    row.get_value(0).unwrap().as_integer().copied().unwrap() as u64
}

/// The load-bearing spike for metadata backups: after
/// wal_checkpoint(TRUNCATE), the -wal sidecar must be empty/absent and
/// all rows must be readable from the main file alone.
#[tokio::test]
async fn folding_the_log_leaves_every_row_in_the_main_file() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();

    // Keep an idle connection open so SQLite's last-close checkpoint cannot hide
    // whether fold_log actually folds a nonempty WAL.
    let held_db = Builder::new_local(&db_path).build().await.unwrap();
    let held = held_db.connect().unwrap();
    // Create a table and write enough rows that data definitely lives in the WAL.
    {
        let db = Builder::new_local(&db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        let mut mode = conn.query("PRAGMA journal_mode=WAL", ()).await.unwrap();
        while mode.next().await.unwrap().is_some() {}
        drop(mode);
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
            (),
        )
        .await
        .unwrap();
        for i in 0..200 {
            conn.execute("INSERT INTO t (v) VALUES (?1)", [format!("value-{i}")])
                .await
                .unwrap();
        }
        let mut read = held.query("SELECT COUNT(*) FROM t", ()).await.unwrap();
        assert_eq!(
            read.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            200
        );
        while read.next().await.unwrap().is_some() {}
    }

    // Sanity: without a checkpoint the WAL holds the data.
    let wal = format!("{db_path}-wal");
    let wal_size_before = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
    assert!(
        wal_size_before > 0,
        "expected data in the WAL before checkpoint (got {wal_size_before} bytes) — \
         the fixture must leave committed frames pending before fold_log"
    );

    super::fold_log(&db_path).await.unwrap();
    assert!(
        super::wal_is_clean(&db_path),
        "WAL must be empty after checkpoint"
    );

    // The main file alone (as a backup copies it: without the WAL)
    // must contain every row.
    let copy = dir.path().join("uploaded.db").to_string_lossy().to_string();
    std::fs::copy(&db_path, &copy).unwrap();
    assert_eq!(open_and_count(&copy, "t").await, 200);
}
