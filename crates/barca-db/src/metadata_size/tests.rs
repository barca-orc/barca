use super::*;

async fn exec(path: &str, sql: &str) {
    let (_handle, conn) = db::open_conn(path).await.unwrap();
    conn.execute(sql, ()).await.unwrap();
}

async fn count(path: &str, sql: &str) -> i64 {
    let (_handle, conn) = db::open_conn(path).await.unwrap();
    scalar(&conn, sql).await.unwrap()
}

fn rows_sql(from: u32, to: u32, node: &str, extra: &str) -> String {
    format!(
        "WITH RECURSIVE n(i) AS (SELECT {from} UNION ALL SELECT i + 1 FROM n WHERE i < {to}) \
         INSERT INTO materializations (node_id, run_hash, artifact_path, status, run_id, \
         components, evicted_at, bytes_changed) SELECT '{node}', 'h' || i, 'a/' || i, \
         'success', 'r', printf('%.*c', 30000, 'x'), {extra} FROM n"
    )
}

/// A database well over its allowance, with one run still `running` when `alive`. The test
/// is alone with it ([`db::isolate_thread`]): a pass with a budget gives up when the
/// process's lock is not free within [`LOCK_WAIT`], and in one test process the other
/// tests' operations hold that lock.
async fn bloated(path: &str, runs: u32) {
    db::isolate_thread();
    db::init_db(path).await.unwrap();
    exec(path, &rows_sql(1, 2000, "p.py:old", "datetime('now'), 0")).await;
    exec(path, &rows_sql(2001, 2100, "p.py:live", "NULL, 0")).await;
    exec(
        path,
        &rows_sql(2101, 2101, "p.py:old", "datetime('now'), 1"),
    )
    .await;
    exec(path, &rows_sql(2102, 2102, "p.py:old", "NULL, 0")).await;
    exec(
        path,
        &format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {runs}) \
             INSERT INTO runs (run_id, command, files, status, outcome_json) SELECT 'r' || i, \
             'get', 'p.py', 'success', printf('%.*c', 2000, 'y') FROM n"
        ),
    )
    .await;
    exec(
        path,
        "INSERT INTO logs (run_id, node_id, seq, line) VALUES ('r1','n',0,'old')",
    )
    .await;
}

#[tokio::test]
async fn archived_executions_follow_their_parents_retention() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    db::init_db(&path).await.unwrap();
    exec(&path, "INSERT INTO runs (run_id, command, files, status, parent_run_id, run_attempt) VALUES ('attempt', 'get', '[]', 'interrupted', 'parent', 1)").await;
    exec(
        &path,
        "INSERT INTO logs (run_id, node_id, seq, line) VALUES ('attempt', 'n', 0, 'evidence')",
    )
    .await;
    exec(&path, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1001) INSERT INTO runs (run_id, command, files, status) SELECT 'r' || i, 'get', '[]', 'success' FROM n").await;
    exec(&path, "INSERT INTO runs (run_id, command, files, status) VALUES ('parent', 'get', '[]', 'success')").await;
    {
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        run_batch(&conn).await.unwrap();
    }
    assert_eq!(
        count(&path, "SELECT COUNT(*) FROM logs WHERE run_id = 'attempt'").await,
        1
    );
    assert_eq!(
        count(
            &path,
            "SELECT COUNT(*) FROM runs WHERE parent_run_id = 'parent'"
        )
        .await,
        1
    );
    // The parent falls out of the logical run window; its attempt and logs go with it.
    exec(&path, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) INSERT INTO runs (run_id, command, files, status) SELECT 'new' || i, 'get', '[]', 'success' FROM n").await;
    {
        let (_db, conn) = db::open_conn(&path).await.unwrap();
        while run_batch(&conn).await.unwrap() != 0 {}
    }
    assert_eq!(
        count(
            &path,
            "SELECT COUNT(*) FROM runs WHERE run_id IN ('parent', 'attempt')"
        )
        .await,
        0
    );
    assert_eq!(
        count(&path, "SELECT COUNT(*) FROM logs WHERE run_id = 'attempt'").await,
        0
    );
}

#[test]
fn the_allowance_is_a_tenth_of_the_limit_up_to_a_gigabyte() {
    assert_eq!(allowance(Some(1_000_000_000)), 100_000_000);
    assert_eq!(allowance(Some(100_000_000_000)), LARGEST_ALLOWANCE);
    assert_eq!(allowance(None), LARGEST_ALLOWANCE);
}

#[tokio::test]
async fn a_database_within_its_allowance_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    db::init_db(&path).await.unwrap();
    assert_eq!(trim(&path, u64::MAX, None).await.unwrap(), None);
}

/// Clearing what only explains history is enough here, so no history is deleted: page counts
/// alone would have said otherwise, since a row that lost its text leaves its page half empty.
#[tokio::test]
async fn history_stays_when_clearing_components_is_enough() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    let before = file_bytes(&path);
    let done = trim(&path, 8_000_000, None).await.unwrap().unwrap();
    assert!(done.finished);
    assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
    assert!(done.components >= 2000, "{done:?}");
    assert!(file_bytes(&path) < before / 4, "{done:?}");
    assert_eq!(
        count(&path, "SELECT count(*) FROM materializations").await,
        2102
    );
}

#[tokio::test]
async fn past_that_it_removes_what_no_decision_reads_and_keeps_what_one_does() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    let done = trim(&path, 8192, None).await.unwrap().unwrap();
    assert!(done.finished, "{done:?}");
    assert!(done.after_bytes < done.before_bytes);
    // An evicted row older than its node's latest success goes; a file's row, the latest
    // success and the newest byte change stay.
    for (sql, want) in [
        (
            "SELECT count(*) FROM materializations WHERE node_id = 'p.py:old' AND id < 2101",
            0,
        ),
        (
            "SELECT count(*) FROM materializations WHERE node_id = 'p.py:live'",
            100,
        ),
        (
            "SELECT count(*) FROM materializations WHERE bytes_changed = 1",
            1,
        ),
        (
            "SELECT count(*) FROM materializations WHERE run_hash = 'h2102'",
            1,
        ),
        ("SELECT count(*) FROM runs", KEPT_RUNS),
        (
            "SELECT count(*) FROM runs WHERE outcome_json IS NOT NULL",
            KEPT_OUTCOMES,
        ),
        ("SELECT count(*) FROM runs WHERE run_id = 'r1500'", 1),
        ("SELECT count(*) FROM logs", 0),
    ] {
        assert_eq!(count(&path, sql).await, want, "{sql}");
    }
}

/// `VACUUM` cannot run beside a live run, and deleting history waits for it.
#[tokio::test]
async fn with_a_run_alive_no_history_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    db::create_run(&path, "alive", "get", "p.py", None, Some(1))
        .await
        .unwrap();
    let done = trim(&path, 8192, None).await.unwrap().unwrap();
    assert!(!done.finished, "{done:?}");
    assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
    assert!(done.components > 0);
    exec(
        &path,
        "UPDATE runs SET status = 'success' WHERE run_id = 'alive'",
    )
    .await;
    let done = trim(&path, 8192, None).await.unwrap().unwrap();
    assert!(done.finished, "{done:?}");
    assert!(done.rows > 0, "{done:?}");
}

/// A pass with a time budget never runs `VACUUM`: it clears records and says it deferred
/// one. `barca gc` (no budget) runs it, and the file shrinks.
#[tokio::test]
async fn a_budgeted_pass_never_runs_vacuum_and_gc_does() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    let done = trim(&path, 8_000_000, Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();
    assert!(done.vacuum_deferred && !done.vacuumed, "{done:?}");
    assert!(done.components >= 2000, "{done:?}");
    assert!(
        done.after_bytes >= done.before_bytes,
        "no VACUUM, no shrink: {done:?}"
    );
    assert!(done.progressed());
    let done = trim(&path, 8_000_000, None).await.unwrap().unwrap();
    assert!(done.vacuumed && !done.vacuum_deferred, "{done:?}");
    assert!(done.after_bytes <= 8_000_000, "{done:?}");
    eprintln!("gc pass: longest lock hold {} ms", done.longest_hold_ms);
    assert!(done.longest_hold_ms > 0);
}

/// #750: a pass told to stop does so between two batches, runs no `VACUUM`, and says it
/// stopped; the next pass goes on and finishes.
#[tokio::test]
async fn a_pass_told_to_stop_stops_before_the_next_batch_and_the_next_pass_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let watch = Watch {
        progress: false,
        stop: Some(stop.clone()),
        held: None,
    };
    let done = trim_as(&path, 8_000_000, None, false, &watch)
        .await
        .unwrap()
        .unwrap();
    assert!(done.stopped && !done.finished && !done.vacuumed, "{done:?}");
    assert!(!done.removed(), "{done:?}");
    stop.store(false, Ordering::Relaxed);
    let done = trim_as(&path, 8_000_000, None, false, &watch)
        .await
        .unwrap()
        .unwrap();
    assert!(done.finished && done.vacuumed && !done.stopped, "{done:?}");
    assert!(done.after_bytes <= 8_000_000, "{done:?}");
}

/// #750: a rewrite of the file needs the live data's size again in free space, with a
/// margin; a pass that lacks it does not start one.
#[test]
fn a_vacuum_needs_the_live_data_again_with_a_margin() {
    assert_eq!(vacuum_needs(0), 64 << 20);
    assert_eq!(vacuum_needs(10 << 30), (11 << 30) + (64 << 20));
}

/// A pass with a time budget works to the used size and deletes eligible history without a
/// `VACUUM`: the pages its deletes free are reused, and the file keeps its length.
#[tokio::test]
async fn a_budgeted_pass_deletes_eligible_history_without_vacuum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    let done = trim(&path, 8192, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert!(
        done.finished && !done.vacuumed && done.vacuum_deferred,
        "{done:?}"
    );
    assert!(
        done.rows > 0 && done.runs > 0 && done.progressed(),
        "{done:?}"
    );
    assert!(done.used_after_bytes < done.used_before_bytes, "{done:?}");
    assert!(
        done.after_bytes >= done.before_bytes,
        "the file keeps its length: {done:?}"
    );
    assert_eq!(count(&path, "SELECT count(*) FROM runs").await, KEPT_RUNS);
    assert_eq!(
        count(
            &path,
            "SELECT count(*) FROM materializations WHERE node_id = 'p.py:live'"
        )
        .await,
        100
    );
}

/// Once the data fits, the file is long only until `barca gc`: the next budgeted pass changes
/// nothing and says so.
#[tokio::test]
async fn a_file_longer_than_its_data_waits_for_gc() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    trim(&path, 8_000_000, Some(Duration::from_secs(60)))
        .await
        .unwrap();
    let again = trim(&path, 8_000_000, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert!(
        again.used_after_bytes <= 8_000_000 && again.after_bytes > 8_000_000,
        "{again:?}"
    );
    assert!(
        again.vacuum_deferred && !again.vacuumed && !again.progressed(),
        "{again:?}"
    );
}

/// A `running` row of any owner (here one nothing can judge) keeps a pass with a budget from
/// deleting history; the tiers that main ran beside a live run still run.
#[tokio::test]
async fn with_a_run_running_a_budgeted_pass_deletes_no_history_and_says_live_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    exec(
        &path,
        "INSERT INTO runs (run_id, command, files, status) \
         VALUES ('foreign', 'get', 'p.py', 'running')",
    )
    .await;
    let done = trim(&path, 8192, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.live_run.as_deref(), Some("foreign"), "{done:?}");
    assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
    assert!(done.components > 0, "components are not history: {done:?}");
    assert!(!done.vacuumed && !done.finished, "{done:?}");
    // The guard did not leave step 2 as the resume point: the next pass starts over.
    assert_eq!(resume_at(&path), (0, 0));
    for (sql, want) in [
        ("SELECT count(*) FROM runs", 1501),
        (
            "SELECT count(*) FROM materializations WHERE node_id = 'p.py:old'",
            2002,
        ),
    ] {
        assert_eq!(count(&path, sql).await, want, "{sql}");
    }
    // The run ends: the next pass deletes the history.
    exec(
        &path,
        "UPDATE runs SET status = 'success' WHERE run_id = 'foreign'",
    )
    .await;
    let done = trim(&path, 8192, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert!(
        done.live_run.is_none() && done.rows > 0 && done.runs > 0,
        "{done:?}"
    );
}

fn held(runs: &[&str], hashes: &[&str], unresolved: bool) -> Watch {
    let held = Held {
        run_ids: runs.iter().map(|r| r.to_string()).collect(),
        run_hashes: hashes.iter().map(|h| h.to_string()).collect(),
        unresolved,
    };
    Watch {
        held: Some(HeldBy(std::sync::Arc::new(move || held.clone()))),
        ..Watch::default()
    }
}

/// #1082: a server's pass knows what its own runs hold, so it deletes old history beside
/// them and leaves their rows and the results they decided on.
#[tokio::test]
async fn beside_its_own_run_a_servers_pass_deletes_history_and_leaves_what_the_run_holds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    exec(
        &path,
        "INSERT INTO runs (run_id, command, files, status) \
         VALUES ('mine', 'get', 'p.py', 'running')",
    )
    .await;
    // Ten old rows the live run wrote, and one old result it decided on (by its hash).
    exec(
        &path,
        "UPDATE materializations SET run_id = 'mine' WHERE id <= 10",
    )
    .await;
    let watch = held(&["mine"], &["h20"], false);
    let done = trim_as(&path, 8192, Some(Duration::from_secs(60)), true, &watch)
        .await
        .unwrap()
        .unwrap();
    assert!(done.live_run.is_none(), "{done:?}");
    assert!(done.rows > 1900 && done.runs > 0, "{done:?}");
    assert!(
        !done.vacuumed,
        "a pass with a budget never compacts: {done:?}"
    );
    for (sql, want) in [
        (
            "SELECT count(*) FROM materializations WHERE run_id = 'mine'",
            10,
        ),
        (
            "SELECT count(*) FROM materializations WHERE run_hash = 'h20'",
            1,
        ),
        (
            "SELECT count(*) FROM materializations WHERE run_hash = 'h21'",
            0,
        ),
        ("SELECT count(*) FROM runs WHERE run_id = 'mine'", 1),
        (
            "SELECT count(*) FROM materializations WHERE node_id = 'p.py:live'",
            100,
        ),
    ] {
        assert_eq!(count(&path, sql).await, want, "{sql}");
    }
}

/// A run of another process, or one of its own that has not planned, still stops it: what
/// such a run reads cannot be asked.
#[tokio::test]
async fn a_servers_pass_still_waits_for_a_run_it_cannot_ask() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    exec(
        &path,
        "INSERT INTO runs (run_id, command, files, status) VALUES \
         ('mine', 'get', 'p.py', 'running'), ('foreign', 'get', 'p.py', 'running')",
    )
    .await;
    for (watch, stopped_by) in [
        (held(&["mine"], &[], false), "foreign"),
        (held(&["mine", "foreign"], &[], true), "unplanned"),
    ] {
        let done = trim_as(&path, 8192, Some(Duration::from_secs(60)), true, &watch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.live_run.as_deref(), Some(stopped_by), "{done:?}");
        assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
    }
}

/// The cross-process lock held by another connection: a pass with a budget gives up within
/// a fraction of a second, with the process lock held no longer than that.
#[tokio::test]
async fn a_budgeted_pass_that_cannot_get_the_lock_is_busy_within_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    let other = std::fs::OpenOptions::new()
        .write(true)
        .open(format!("{path}.lock"))
        .unwrap();
    other.lock().unwrap();
    let started = Instant::now();
    let done = trim(&path, 8192, Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();
    let took = started.elapsed();
    eprintln!(
        "busy pass: {took:?}, longest hold {} ms",
        done.longest_hold_ms
    );
    assert!(done.busy && !done.progressed(), "{done:?}");
    assert!(took < Duration::from_secs(1), "{took:?}");
    // Another test may hold this process's lock for the whole wait (a hold of 0 here), so
    // only the bound is asserted.
    assert!(done.longest_hold_ms < 1000, "{done:?}");
    // Released: the same pass works.
    other.unlock().unwrap();
    let done = trim(&path, 8192, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert!(!done.busy && done.components > 0, "{done:?}");
}

/// A query that fails is not "no run alive": history stays. The check is made to fail with
/// a query on a table that does not exist, on a database that is otherwise complete.
#[tokio::test]
async fn a_failed_check_for_live_runs_counts_as_a_live_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 1500).await;
    LIVE_SQL
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .insert(path.clone(), "SELECT run_id FROM no_such_table");
    let done = trim(&path, 8192, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.live_run.as_deref(), Some("unknown"), "{done:?}");
    assert!(!done.needs_gc, "{done:?}");
    assert_eq!((done.rows, done.runs), (0, 0), "{done:?}");
    assert_eq!(count(&path, "SELECT count(*) FROM runs").await, 1500);
}

/// A database without the indexes an online pass reads through is skipped and remembered, not
/// an error of every command; `barca gc` (which opens it fully) migrates it.
#[tokio::test]
async fn an_older_database_without_its_indexes_needs_gc_instead_of_failing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    exec(&path, "DROP INDEX idx_mat_node_latest").await;
    let done = trim(&path, 8192, Some(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    assert!(
        done.needs_gc && !done.busy && !done.progressed(),
        "{done:?}"
    );
    let done = trim(&path, 8192, None).await.unwrap().unwrap();
    assert!(!done.needs_gc && done.vacuumed, "{done:?}");
}

/// Outside `barca serve` a pass with a budget is as it was on main: it compacts when no run
/// is alive, and then history the compaction makes unnecessary to delete stays.
#[tokio::test]
async fn outside_a_server_a_budgeted_pass_may_vacuum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db").display().to_string();
    bloated(&path, 10).await;
    let done = trim_as(
        &path,
        8_000_000,
        Some(Duration::from_secs(60)),
        false,
        &Watch::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(done.vacuumed && !done.vacuum_deferred, "{done:?}");
    assert!(
        done.after_bytes <= 8_000_000 && (done.rows, done.runs) == (0, 0),
        "{done:?}"
    );
}

#[tokio::test]
async fn the_breakdown_names_every_table_with_its_rows_indexes_and_free_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db");
    let path = path.to_str().unwrap();
    db::isolate_thread();
    db::init_db(path).await.unwrap();
    exec(path, &rows_sql(1, 300, "p.py:a", "NULL, 0")).await;
    let before = breakdown(path).await.unwrap();
    let results = &before.tables[0];
    assert_eq!(results.table, "materializations", "{:?}", before.tables);
    assert_eq!(results.rows, 300);
    // 300 rows of 30,000 bytes each, in the table's own pages and not in its indexes.
    assert!(results.bytes > 300 * 30_000, "{results:?}");
    assert!(
        results.index_bytes > 0 && results.index_bytes < results.bytes / 10,
        "{results:?}"
    );
    assert!(
        before
            .tables
            .iter()
            .any(|t| t.table == "runs" && t.rows == 0)
    );
    // Every page is a table's, an index's or free: the parts are the file (and its log,
    // which holds what is not folded into it yet).
    let parts: u64 = before.tables.iter().map(|t| t.bytes + t.index_bytes).sum();
    assert!(
        parts + before.free_bytes <= before.file_bytes + before.wal_bytes,
        "{before:?}"
    );
    assert!(parts > 300 * 30_000);

    exec(path, "DELETE FROM materializations WHERE id <= 200").await;
    let after = breakdown(path).await.unwrap();
    let results = after
        .tables
        .iter()
        .find(|t| t.table == "materializations")
        .unwrap();
    assert_eq!(results.rows, 100);
    // The deleted rows' pages are free, and still in the file.
    assert!(after.free_bytes > 200 * 30_000, "{after:?}");
}
