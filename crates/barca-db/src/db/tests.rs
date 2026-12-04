#[tokio::test]
async fn with_tx_commits_a_body_that_succeeds_and_rolls_back_one_that_fails() {
    use barca_model::BarcaError;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let _guard = super::db_guard().await;
    let (_db, conn) = super::open_conn(&path).await.unwrap();
    let insert = |key: &'static str| {
        let conn = &conn;
        async move {
            conn.execute(
                "INSERT INTO logs (run_id, node_id, seq, line) VALUES (?1, 'n', 0, 'l')",
                [key],
            )
            .await
            .map_err(|e| BarcaError::Db(e.to_string()))
        }
    };
    let kept = super::with_tx(&conn, "BEGIN", "test", async {
        insert("kept").await?;
        Ok(7)
    })
    .await;
    assert!(matches!(kept, Ok(7)));
    let failed = super::with_tx(&conn, "BEGIN IMMEDIATE", "test", async {
        insert("dropped").await?;
        Err::<(), _>(BarcaError::Other("body failed".into()))
    })
    .await;
    assert!(matches!(failed, Err(BarcaError::Other(ref m)) if m == "body failed"));
    let mut rows = conn
        .query("SELECT run_id FROM logs ORDER BY run_id", ())
        .await
        .unwrap();
    let mut keys = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        keys.push(row.get::<String>(0).unwrap());
    }
    assert_eq!(keys, ["kept"]);
}

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writes_are_serialized_safely() {
    // Eight tasks write runs at once. The process-wide DB lock must keep
    // them from racing on the SQLite file — all rows land, none error.
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();

    let mut handles = vec![];
    for i in 0..8 {
        let p = db_path.clone();
        handles.push(tokio::spawn(async move {
            let rid = format!("run{i:02}");
            create_run(&p, &rid, "get", "f.py", None, Some(1))
                .await
                .unwrap();
            finish_run(&p, &rid, "success", 1, 0, 0.1).await.unwrap();
            upsert_schedule_state(&p, &format!("f.py:node{i}"), i)
                .await
                .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(get_recent_runs(&db_path, 100).await.unwrap().len(), 8);
    assert_eq!(count_runs(&db_path).await.unwrap(), 8);
    assert_eq!(get_schedule_state(&db_path).await.unwrap().len(), 8);
}

// ─── Cross-process lock ─────────────────────────────────────────────────

#[tokio::test]
async fn file_lock_excludes_a_second_holder_until_released() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();

    let first = acquire_file_lock(&db_path, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    // A second handle (another process behaves the same) must wait, then give up loudly.
    let err = acquire_file_lock(&db_path, std::time::Duration::from_millis(150))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("metadata.db.lock"), "{err}");
    assert!(err.contains("another barca process"), "{err}");
    // The kernel's lock table names the holder (this process, on another descriptor).
    if cfg!(target_os = "linux") && std::path::Path::new("/proc/locks").exists() {
        assert!(
            err.contains(&format!("held now by pid {}", std::process::id())),
            "{err}"
        );
    }
    assert!(err.contains("barca docs server-mode"), "{err}");

    drop(first);
    acquire_file_lock(&db_path, std::time::Duration::from_secs(1))
        .await
        .expect("lock is free again once the holder drops it");
}

#[test]
fn the_lock_table_names_another_holder_before_this_process() {
    let table = "1: POSIX  ADVISORY  WRITE 900 00:2a:77 0 EOF\n\
                 2: FLOCK  ADVISORY  WRITE 41 00:2a:77 0 EOF\n\
                 3: -> FLOCK  ADVISORY  WRITE 43 00:2a:77 0 EOF\n\
                 4: FLOCK  ADVISORY  WRITE 42 00:2a:77 0 EOF\n\
                 5: FLOCK  ADVISORY  WRITE 50 00:2a:78 0 EOF\n";
    let open = |_| Some(true);
    assert_eq!(holder_pid(table, 77, 41, open), Some(42));
    assert_eq!(holder_pid(table, 77, 7, open), Some(41));
    assert_eq!(holder_pid(table, 78, 50, open), Some(50));
    assert_eq!(holder_pid(table, 79, 7, open), None);
}

#[test]
fn a_lock_on_the_same_inode_of_another_filesystem_is_not_the_holder() {
    // 41 holds inode 77 of another filesystem; 42 holds this file.
    let table = "1: FLOCK  ADVISORY  WRITE 41 00:19:77 0 EOF\n\
                 2: FLOCK  ADVISORY  WRITE 42 00:23:77 0 EOF\n";
    assert_eq!(holder_pid(table, 77, 7, |pid| Some(pid == 42)), Some(42));
    assert_eq!(holder_pid(table, 77, 7, |pid| Some(pid == 41)), Some(41));
    // Only the other filesystem's is listed (this read skipped the holder's line).
    assert_eq!(holder_pid(table, 77, 7, |_| Some(false)), None);
    // A process that cannot be asked is named when it is the only one in doubt,
    assert_eq!(
        holder_pid(table, 77, 7, |pid| (pid == 41).then_some(false)),
        Some(42)
    );
    // and not when two are: either could be the other filesystem's.
    assert_eq!(holder_pid(table, 77, 7, |_| None), None);
    // A holder in a pid namespace this process cannot see is listed as pid 0.
    let hidden = "1: FLOCK  ADVISORY  WRITE 0 00:23:77 0 EOF\n";
    assert_eq!(holder_pid(hidden, 77, 7, |_| Some(true)), None);
}

#[test]
fn a_process_is_asked_whether_it_has_a_file_open() {
    if !std::path::Path::new("/proc/self/fd").exists() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let open = fs::File::create(dir.path().join("open")).unwrap();
    fs::write(dir.path().join("closed"), b"").unwrap();
    let closed = file_id(&dir.path().join("closed").to_string_lossy()).unwrap();
    let me = std::process::id();
    assert_eq!(has_open(me, file_id_of(&open).unwrap()), Some(true));
    assert_eq!(has_open(me, closed), Some(false));
    assert_eq!(has_open(u32::MAX, closed), None, "no such process");
}

/// One read of `/proc/locks` can skip a lock that is held throughout, when other locks
/// are taken and released between the pages the kernel hands out (about 1 read in 100
/// here, which failed `file_lock_excludes_a_second_holder_until_released` on a busy
/// machine, and fails this test with `HOLDER_LOOKS` at 1). The holder is named every time
/// all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_holder_is_named_while_other_locks_come_and_go() {
    if !std::path::Path::new("/proc/locks").exists() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();
    let _held = acquire_file_lock(&db_path, Duration::from_secs(1))
        .await
        .unwrap();
    let waiter = fs::OpenOptions::new()
        .write(true)
        .open(format!("{db_path}.lock"))
        .unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let churn: Vec<_> = (0..4)
        .map(|i| {
            let stop = stop.clone();
            let files: Vec<fs::File> = (0..40)
                .map(|j| fs::File::create(dir.path().join(format!("churn-{i}-{j}"))).unwrap())
                .collect();
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    for file in &files {
                        file.lock().unwrap();
                    }
                    for file in &files {
                        file.unlock().unwrap();
                    }
                }
            })
        })
        .collect();
    let me = format!("pid {}", std::process::id());
    let mut unnamed = 0;
    for _ in 0..1000 {
        match lock_holder(&waiter).await {
            Holder::Named(holder) if holder.starts_with(&me) => {}
            _ => unnamed += 1,
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for thread in churn {
        thread.join().unwrap();
    }
    assert_eq!(unnamed, 0, "of 1000 looks");
}

#[tokio::test]
async fn a_lock_released_while_its_holder_is_looked_up_is_taken() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();
    drop(
        acquire_file_lock(&db_path, Duration::from_secs(1))
            .await
            .unwrap(),
    );
    let waiter = fs::OpenOptions::new()
        .write(true)
        .open(format!("{db_path}.lock"))
        .unwrap();
    if std::path::Path::new("/proc/locks").exists() {
        assert!(matches!(lock_holder(&waiter).await, Holder::Gone));
        assert!(matches!(
            fs::File::open(format!("{db_path}.lock"))
                .unwrap()
                .try_lock(),
            Err(fs::TryLockError::WouldBlock)
        ));
    }
}

#[tokio::test]
async fn a_contended_acquisition_is_counted_with_its_wait() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();
    let before = lock_waits();
    let held = acquire_file_lock(&db_path, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    // Uncontended: not counted (other tests of this process may add their own waits).
    let waiter_path = db_path.clone();
    let waiter = tokio::spawn(async move {
        acquire_file_lock(&waiter_path, std::time::Duration::from_secs(5)).await
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    drop(held);
    waiter.await.unwrap().unwrap();
    let after = lock_waits();
    assert!(after.waits > before.waits, "{before:?} {after:?}");
    assert!(
        after.total >= before.total + std::time::Duration::from_millis(50),
        "{before:?} {after:?}"
    );
    assert!(after.longest >= std::time::Duration::from_millis(50));
}

/// A holder that takes the lock again the moment it releases it (a trim's batches, a run
/// recording step after step) left a waiter gaps of microseconds between holds of
/// milliseconds, and the waiter's tries almost never landed in one: `barca gc` beside a
/// busy server timed out after 60 s (#1054). The waiter now stamps the lock file and the
/// holder, seeing the stamp, leaves the lock free for a moment before its next hold.
#[tokio::test]
async fn a_holder_that_takes_the_lock_again_at_once_gives_a_waiter_its_turn() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Stops the holder however this test ends.
    struct Stop(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let _stop = Stop(stop.clone());
    // On a thread and a runtime of its own, as another process is.
    let holder = std::thread::spawn({
        let (db_path, stop) = (db_path.clone(), stop.clone());
        move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut holds = 0u32;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let held = acquire_file_lock(&db_path, Duration::from_secs(5))
                        .await
                        .unwrap();
                    // The work of one batch: no pause the waiter could use.
                    std::thread::sleep(Duration::from_millis(20));
                    drop(held);
                    holds += 1;
                }
                holds
            })
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let given = turns_given();
    let mut waits = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        let lock = acquire_file_lock(&db_path, Duration::from_secs(10))
            .await
            .expect("the waiter gets a turn");
        waits.push(started.elapsed());
        drop(lock);
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let holds = holder.join().unwrap();
    // One hold of the holder, the turn it then leaves, and the scheduler's slack: far from
    // the seconds a waiter spent finding a gap by chance.
    let longest = waits.iter().max().unwrap();
    assert!(*longest < Duration::from_millis(1500), "{waits:?}");
    assert!(turns_given() > given, "the holder gave way");
    assert!(holds >= 5, "the holder went on between the turns: {holds}");
}

/// Nobody waiting: taking the lock again costs no pause.
#[tokio::test]
async fn a_holder_alone_never_pauses_between_holds() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();
    let started = Instant::now();
    for _ in 0..200 {
        let held = acquire_file_lock(&db_path, Duration::from_secs(1))
            .await
            .unwrap();
        assert!(!waiter_seen(&held.lock_path, &held._file));
        drop(held);
    }
    // 200 turns given would be 1.6 s.
    assert!(started.elapsed() < Duration::from_millis(800));
    let lock_path = format!("{db_path}.lock");
    assert_eq!(std::fs::metadata(&lock_path).unwrap().len(), 0);
}

#[tokio::test]
async fn file_lock_waiter_proceeds_as_soon_as_the_holder_releases() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("metadata.db").to_string_lossy().to_string();

    let held = acquire_file_lock(&db_path, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    let waiter_path = db_path.clone();
    let waiter = tokio::spawn(async move {
        let t0 = std::time::Instant::now();
        acquire_file_lock(&waiter_path, std::time::Duration::from_secs(5))
            .await
            .map(|_| t0.elapsed())
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    drop(held);
    let waited = waiter.await.unwrap().expect("waiter acquires the lock");
    assert!(
        waited >= std::time::Duration::from_millis(150),
        "waited {waited:?}"
    );
    assert!(
        waited < std::time::Duration::from_secs(2),
        "waited {waited:?}"
    );
}

#[test]
fn database_lock_errors_get_an_actionable_hint() {
    let hinted = db_open_error(
        "Locking error: Failed locking file '.barca/metadata.db'. File is locked by another process",
    )
    .to_string();
    assert!(hinted.contains("File is locked by another process"));
    assert!(hinted.contains("outside barca"), "{hinted}");
    let other = db_open_error("disk I/O error").to_string();
    assert!(!other.contains("outside barca"), "{other}");
}
