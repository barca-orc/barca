use super::*;

async fn insert_rows(path: &str, rows: &[(&str, &str, &str, Option<i64>)]) {
    let _g = db_guard().await;
    let (_db, conn) = open_conn(path).await.unwrap();
    for (run, node, status, count) in rows {
        conn.execute(
            "INSERT INTO materializations (run_id, node_id, status, artifact_path, rows) \
             VALUES (?1, ?2, ?3, 'a.parquet', ?4)",
            libsql::params![*run, *node, *status, *count],
        )
        .await
        .unwrap();
    }
}

/// Row counts (#925): each key's latest success against the one before it, read in full
/// and again after a run recorded more rows; unknown counts are left out; the newest tick
/// of each schedule is read from `runs`.
#[tokio::test]
async fn row_facts_compare_each_keys_latest_success_with_the_one_before() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    insert_rows(
        &path,
        &[
            ("r1", "p.py:a", "success", Some(100)),
            ("r1", "p.py:k[d=1]", "success", Some(10)),
            ("r1", "p.py:k[d=2]", "success", Some(0)),
            ("r1", "p.py:k[d=3]", "success", Some(10)),
            ("r1", "p.py:unknown", "success", None),
            ("r2", "p.py:a", "success", Some(140)),
            ("r2", "p.py:k[d=1]", "success", Some(0)),
            ("r2", "p.py:k[d=2]", "success", Some(4)),
            ("r2", "p.py:k[d=4]", "success", Some(0)),
            ("r2", "p.py:k[d=3]", "failed", None),
        ],
    )
    .await;
    let mut index = NodeAgesIndex::default();
    let ages = index.read(&path).await.unwrap();
    let a = ages["p.py:a"].rows.clone().unwrap();
    assert_eq!((a.partitioned, a.counted, a.empty), (false, 1, 0));
    assert_eq!(a.previous_empty, Some(0));
    assert_eq!(
        (a.changed, a.largest_change),
        (0, None),
        "+40% is not a change"
    );
    let k = ages["p.py:k"].rows.clone().unwrap();
    // d=1 and d=4 empty now; before r2 only d=2 was (d=4 is new, d=3 kept r1's 10).
    assert_eq!((k.partitioned, k.counted, k.empty), (true, 4, 2));
    assert_eq!(k.previous_empty, Some(1));
    // d=1 10 -> 0 and d=2 0 -> 4 both moved; 0 -> 4 is the larger relative change.
    assert_eq!(k.changed, 2);
    assert_eq!(
        k.largest_change,
        Some(RowChange {
            key: Some("d=2".into()),
            rows: 4,
            previous_rows: 0
        })
    );
    let unknown = ages["p.py:unknown"].rows.clone().unwrap();
    assert_eq!(
        (unknown.counted, unknown.empty, unknown.previous_empty),
        (0, 0, None)
    );

    // A third run halves `a` and fills d=1: only the touched node is folded again.
    insert_rows(
        &path,
        &[
            ("r3", "p.py:a", "success", Some(60)),
            ("r3", "p.py:k[d=1]", "success", Some(12)),
        ],
    )
    .await;
    let ages = index.read(&path).await.unwrap();
    let a = ages["p.py:a"].rows.clone().unwrap();
    assert_eq!(
        (a.changed, a.largest_change),
        (
            1,
            Some(RowChange {
                key: None,
                rows: 60,
                previous_rows: 140
            })
        )
    );
    assert_eq!(a.newest.1.as_deref(), Some("r3"));
    let k = ages["p.py:k"].rows.clone().unwrap();
    // Before r3: d=1 empty (r2) and d=4 empty; now only d=4.
    assert_eq!((k.empty, k.previous_empty), (1, Some(2)));
    // Read in full, the same facts.
    let full = node_ages(&path).await.unwrap();
    assert_eq!(full["p.py:k"].rows, ages["p.py:k"].rows);
}

#[test]
fn a_change_is_more_than_half_of_the_count_before() {
    assert!(!rows_changed(150, 100));
    assert!(rows_changed(151, 100));
    assert!(rows_changed(49, 100));
    assert!(!rows_changed(50, 100));
    assert!(rows_changed(1, 0), "rows after an empty result");
    assert!(!rows_changed(0, 0));
}

/// Age is counted in runs: a run with a failed key is one failed attempt, a clean run ends
/// the streak, and a key's row counts toward its base node.
#[tokio::test]
async fn a_nodes_age_counts_failed_runs_since_its_last_clean_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    {
        let _g = db_guard().await;
        let (_db, conn) = open_conn(&path).await.unwrap();
        for (run, node, status, at) in [
            ("r1", "p.py:recovered", "failed", "2026-01-01 00:00:00"),
            ("r2", "p.py:recovered", "success", "2026-01-02 00:00:00"),
            ("r1", "p.py:failing", "success", "2026-01-01 00:00:00"),
            ("r2", "p.py:failing", "failed", "2026-01-02 00:00:00"),
            ("r3", "p.py:failing", "failed", "2026-01-03 00:00:00"),
            ("r1", "p.py:keys[d=1]", "success", "2026-01-01 00:00:00"),
            ("r1", "p.py:keys[d=2]", "success", "2026-01-01 00:00:00"),
            ("r2", "p.py:keys[d=1]", "failed", "2026-01-02 00:00:00"),
            ("r2", "p.py:keys[d=2]", "success", "2026-01-02 12:00:00"),
            ("r2", "p.py:keys[d=3]", "failed", "2026-01-02 13:00:00"),
            ("r1", "p.py:never", "failed", "2026-01-01 00:00:00"),
        ] {
            conn.execute(
                "INSERT INTO materializations (run_id, node_id, status, created_at) \
                 VALUES (?1, ?2, ?3, ?4)",
                [run, node, status, at],
            )
            .await
            .unwrap();
        }
    }
    let ages = node_ages(&path).await.unwrap();
    let age = |id: &str, ok: Option<&str>, since: Option<&str>, n: u32| {
        assert_eq!(
            (
                ages[id].last_success_at.as_deref(),
                ages[id].failing_since.as_deref(),
                ages[id].consecutive_failures
            ),
            (ok, since, n),
            "{id}"
        );
    };
    assert_eq!(
        ages["p.py:recovered"].recovered_at.as_deref(),
        Some("2026-01-02 00:00:00")
    );
    assert_eq!(ages["p.py:keys"].recovered_at, None);
    age("p.py:recovered", Some("2026-01-02 00:00:00"), None, 0);
    age(
        "p.py:failing",
        Some("2026-01-01 00:00:00"),
        Some("2026-01-02 00:00:00"),
        2,
    );
    age(
        "p.py:keys",
        Some("2026-01-02 12:00:00"),
        Some("2026-01-02 00:00:00"),
        1,
    );
    age("p.py:never", None, Some("2026-01-01 00:00:00"), 1);
    // The newest run as a whole: its keys, how many failed, and (none recorded a time) no
    // duration rather than zero.
    assert_eq!(
        ages["p.py:keys"].last_run,
        Some(RunTotals {
            run_id: "r2".into(),
            elapsed_seconds: None,
            keys: 3,
            calls: 0,
            failed: 2,
        })
    );
    assert_eq!(
        ages["p.py:recovered"].last_run.as_ref().unwrap().run_id,
        "r2"
    );
}

/// A batched node's last run costs what its keys' rows add up to, over the calls they ran in.
#[tokio::test]
async fn a_nodes_last_run_sums_its_keys_over_their_batched_calls() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    {
        let _g = db_guard().await;
        let (_db, conn) = open_conn(&path).await.unwrap();
        for (run, node, elapsed, batch) in [
            ("r1", "p.py:keys[d=1]", 9.0, "old"),
            ("r2", "p.py:keys[d=1]", 0.5, "b1"),
            ("r2", "p.py:keys[d=2]", 0.25, "b1"),
            ("r2", "p.py:keys[d=3]", 1.0, "b2"),
            ("r2", "p.py:plain", 2.0, ""),
        ] {
            conn.execute(
                "INSERT INTO materializations (run_id, node_id, status, elapsed_seconds, \
                 batch_id) VALUES (?1, ?2, 'success', ?3, NULLIF(?4, ''))",
                libsql::params![run, node, elapsed, batch],
            )
            .await
            .unwrap();
        }
    }
    let ages = node_ages(&path).await.unwrap();
    assert_eq!(
        ages["p.py:keys"].last_run,
        Some(RunTotals {
            run_id: "r2".into(),
            elapsed_seconds: Some(1.75),
            keys: 3,
            calls: 2,
            failed: 0,
        })
    );
    assert_eq!(
        ages["p.py:plain"].last_run,
        Some(RunTotals {
            run_id: "r2".into(),
            elapsed_seconds: Some(2.0),
            keys: 1,
            calls: 0,
            failed: 0,
        })
    );
}

/// The plan of `q`'s details, as `EXPLAIN QUERY PLAN` lists them.
async fn plan(conn: &libsql::Connection, q: &str) -> Vec<String> {
    let mut rows = conn
        .query(
            &format!("EXPLAIN QUERY PLAN {q}"),
            libsql::params!["r", "n", "n[", "n\\"],
        )
        .await
        .unwrap();
    let mut details = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        details.push(row.get::<String>(3).unwrap());
    }
    details
}

/// A node's newest run is totalled from `idx_mat_run_node`, one seek for the node and one
/// for its keys: with `idx_mat_run` alone it read every row of the run, once per node (1.3 s
/// per `GET /state` for a run of 95k rows across 295 nodes).
#[tokio::test]
async fn a_nodes_last_run_is_read_by_seeks_of_the_run_and_node_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    let (_db, conn) = open_conn(&path).await.unwrap();
    let details = plan(&conn, LAST_RUN_TOTALS).await;
    let seeks = details
        .iter()
        .filter(|d| d.contains("idx_mat_run_node (run_id=? AND node_id"))
        .count();
    assert_eq!(seeks, 2, "{details:?}");
    assert!(
        !details
            .iter()
            .any(|d| d.starts_with("SCAN materializations")),
        "{details:?}"
    );
}

/// Failed keys are found through `idx_mat_failed`, the failed rows only, not a walk of a
/// `node_id` index over every row (160 ms for 470k rows on each status read).
#[tokio::test]
async fn failed_keys_are_read_from_the_failure_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    let (_db, conn) = open_conn(&path).await.unwrap();
    let sql = super::super::partition_keys::FAILED_KEYS;
    let mut rows = conn
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), ())
        .await
        .unwrap();
    let mut details = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        details.push(row.get::<String>(3).unwrap());
    }
    assert!(
        details
            .iter()
            .any(|d| d.contains("SCAN f USING INDEX idx_mat_failed")),
        "{details:?}"
    );
}
