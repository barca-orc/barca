use super::*;

#[tokio::test]
async fn interrupted_age_scan_rebuilds_the_same_index_on_a_private_copy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    init_db(&path).await.unwrap();
    {
        let (_handle, conn) = open_conn(&path).await.unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, status, rows) VALUES ('p.py:a', 'success', 7)",
            (),
        )
        .await
        .unwrap();
    }
    let expected = node_ages(&path).await.unwrap();
    assert!(expected.contains_key("p.py:a"));
    let view = ReadView::open(&path).await.unwrap().unwrap();
    let mut index = NodeAgesIndex::default();
    crate::db::read_activity::EXPIRE_NEXT_AGE_READ.set(true);
    assert_eq!(index.read(view.path()).await.unwrap(), expected);
    assert!(!crate::db::read_activity::EXPIRE_NEXT_AGE_READ.get());
    assert_eq!(index.read(view.path()).await.unwrap(), expected);
}

/// A small deterministic generator, so a failing seed can be replayed.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

/// A count is reused while the database files stay as they were, and taken again after any
/// commit, also a delete that leaves the highest id and (after a checkpoint) the log's size
/// as they were.
#[tokio::test]
async fn a_count_is_reused_only_while_the_database_is_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let file = std::fs::canonicalize(&path).unwrap();
    // Open throughout, as a server's are: the last connection to close folds the log in.
    let held = libsql::Builder::new_local(&path).build().await.unwrap();
    let held = held.connect().unwrap();
    held.query("SELECT 1 FROM materializations", ())
        .await
        .unwrap();
    let sql = |q: &'static str| {
        let path = path.clone();
        async move {
            let _guard = super::db_guard().await;
            let (_db, conn) = super::open_conn(&path).await.unwrap();
            conn.execute_batch(q).await.unwrap();
        }
    };
    let mark = || async {
        let (_db, conn) = super::open_conn(&path).await.unwrap();
        conn.execute("BEGIN", ()).await.unwrap();
        let mark = read_mark(&conn, &path).await.unwrap();
        conn.execute("COMMIT", ()).await.unwrap();
        mark
    };
    let insert = "INSERT INTO materializations (node_id, run_hash, status, created_at) \
                  VALUES ('p.py:a', 'rh', 'success', 't');";
    for _ in 0..4 {
        sql(insert).await;
    }
    assert_eq!(mark().await, Mark { max_id: 4, rows: 4 });
    // Proof that an unchanged database is answered from the kept count, not counted.
    let pretend = |rows| {
        let mut counted = COUNTED.lock().unwrap();
        let kept = counted.get_mut(&file).expect("the count was kept");
        kept.1.rows = rows;
    };
    pretend(99);
    assert_eq!(mark().await.rows, 99);

    sql("DELETE FROM materializations WHERE id = 2;").await;
    assert_eq!(mark().await, Mark { max_id: 4, rows: 3 });

    sql("PRAGMA wal_checkpoint(RESTART);").await;
    assert_eq!(mark().await, Mark { max_id: 4, rows: 3 });
    pretend(99);
    sql("DELETE FROM materializations WHERE id = 3;").await;
    assert_eq!(mark().await, Mark { max_id: 4, rows: 2 });
}

#[tokio::test]
async fn uncounted_partition_history_retains_only_logical_summaries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    {
        let (_db, conn) = super::open_conn(&path).await.unwrap();
        conn.execute("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 1000) INSERT INTO materializations(node_id, run_hash, status) SELECT 'p.py:a[k=' || i || ']', 'h', 'success' FROM n", ()).await.unwrap();
    }
    let mut index = NodeAgesIndex::default();
    let ages = index.read(&path).await.unwrap();
    assert_eq!(ages["p.py:a"].rows.as_ref().unwrap().counted, 0);
    assert!(index.successes.values().map(HashMap::len).sum::<usize>() <= 1);
}

/// A partitioned node's first results change every key, at a different time each: the
/// index keeps a time per second they were recorded in, not one per key (#656). Read in
/// full or folded in as added, the answer is the same.
#[tokio::test]
async fn changes_of_many_keys_keep_one_time_per_second() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let insert = |from: u32, to: u32| {
        let path = path.clone();
        async move {
            let (_db, conn) = super::open_conn(&path).await.unwrap();
            // Keys 1..=2000 in two seconds, each at its own fraction of it.
            conn.execute(
                &format!(
                    "WITH RECURSIVE n(i) AS (VALUES({from}) UNION ALL SELECT i+1 FROM n \
                     WHERE i < {to}) INSERT INTO materializations(node_id, run_hash, \
                     status, artifact_path, created_at) SELECT 'p.py:a[k=' || i || ']', \
                     'h' || i, 'success', 'a/' || i, '2026-01-01 00:00:0' || (i / 1001) \
                     || '.' || printf('%06d', i) FROM n"
                ),
                (),
            )
            .await
            .unwrap();
        }
    };
    insert(1, 1000).await;
    let mut kept = NodeAgesIndex::default();
    kept.read(&path).await.unwrap();
    insert(1001, 2000).await;
    let folded = kept.read(&path).await.unwrap();
    let full = node_ages(&path).await.unwrap();
    assert_eq!(folded, full);
    assert_eq!(
        *full["p.py:a"].changed_at,
        vec![
            "2026-01-01 00:00:00.000001".to_string(),
            "2026-01-01 00:00:01.001001".to_string()
        ]
    );
}

#[test]
fn same_second_compares_whole_seconds_of_recorded_times() {
    assert!(same_second(
        "2026-01-01 00:00:00.1",
        "2026-01-01 00:00:00.999999"
    ));
    assert!(same_second("2026-01-01 00:00:00", "2026-01-01 00:00:00.5"));
    assert!(!same_second(
        "2026-01-01 00:00:00.9",
        "2026-01-01 00:00:01.0"
    ));
    // Not a recorded time: only the same text is the same.
    assert!(same_second("t", "t"));
    assert!(!same_second(
        "2026-01-01 00:00:00x",
        "2026-01-01 00:00:00.5"
    ));
    assert!(!same_second(
        "2026-01-01T00:00:00.1",
        "2026-01-01T00:00:00.2"
    ));
}

/// Kept histories, ages and durations answer what reading every row answers, after each of
/// many random changes: rows added (plain and keyed nodes, several runs, rows without a run,
/// failures after successes in the same run), rows deleted, and digests recorded on old rows.
#[tokio::test]
async fn kept_reads_match_reading_every_row_after_random_changes() {
    let bases = ["p.py:a", "p.py:b", "p.py:k"];
    let ids: Vec<String> = bases.iter().map(|b| b.to_string()).collect();
    for seed in 1..=12u64 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        super::init_db(&path).await.unwrap();
        let mut rng = Lcg(seed);
        let mut ages = NodeAgesIndex::default();
        for step in 0..60 {
            {
                let _guard = super::db_guard().await;
                let (_db, conn) = super::open_conn(&path).await.unwrap();
                let roll = rng.next(10);
                if roll == 0 {
                    conn.execute(
                        "DELETE FROM materializations WHERE id = (SELECT id FROM materializations \
                         ORDER BY id LIMIT 1 OFFSET ?1)",
                        [rng.next(8) as i64],
                    )
                    .await
                    .unwrap();
                } else if roll == 1 {
                    // A digest recorded later on the row a history reports (the newest of a
                    // node, or its newest whose bytes changed), and a column another writer
                    // changed on it.
                    let changed = if rng.next(2) == 0 {
                        ""
                    } else {
                        "AND bytes_changed = 1"
                    };
                    let base = bases[rng.next(3) as usize];
                    conn.execute(
                        &format!(
                            "UPDATE materializations SET output_hash = ?1, \
                             artifact_size_bytes = length(?1) WHERE id = (SELECT \
                             max(id) FROM materializations WHERE node_id >= ?2 AND node_id < ?3 \
                             {changed})"
                        ),
                        libsql::params![format!("d{step}"), base, format!("{base}\\")],
                    )
                    .await
                    .unwrap();
                } else {
                    for _ in 0..=rng.next(5) {
                        let base = bases[rng.next(3) as usize];
                        let node = if base == "p.py:k" {
                            format!("{base}[r={}]", rng.next(4))
                        } else {
                            base.to_string()
                        };
                        let run = match rng.next(6) {
                            0 => libsql::Value::Null,
                            n => libsql::Value::Text(format!("run{}", step / 4 + n as usize % 2)),
                        };
                        let status = if rng.next(5) == 0 {
                            "failed"
                        } else {
                            "success"
                        };
                        let elapsed = match rng.next(4) {
                            0 => libsql::Value::Null,
                            n => libsql::Value::Real(n as f64 + step as f64 / 10.0),
                        };
                        let hash = match rng.next(3) {
                            0 => libsql::Value::Null,
                            n => libsql::Value::Text(format!("h{n}")),
                        };
                        conn.execute(
                            "INSERT INTO materializations (node_id, run_id, run_hash, status, \
                             elapsed_seconds, output_hash, bytes_changed, batch_id, artifact_path, \
                             created_at) VALUES (?1, ?2, 'rh', ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                            vec![
                                libsql::Value::Text(node.clone()),
                                run,
                                libsql::Value::Text(status.into()),
                                elapsed,
                                hash,
                                libsql::Value::Integer(rng.next(3) as i64 / 2),
                                libsql::Value::Text(format!("b{}", rng.next(2))),
                                libsql::Value::Text(format!("art/{node}/{step}")),
                                libsql::Value::Text(format!("2026-11-13 10:{:02}:00", step)),
                            ],
                        )
                        .await
                        .unwrap();
                    }
                }
            }
            let context = format!("seed {seed}, step {step}");
            assert_eq!(
                ages.read(&path).await.unwrap(),
                NodeAgesIndex::default().read(&path).await.unwrap(),
                "ages, {context}"
            );
            let kept = super::node_histories(&path, &ids).await.unwrap();
            let durations = super::recent_durations(&path, &ids, 3).await.unwrap();
            let (_db, conn) = super::open_conn(&path).await.unwrap();
            for base in &ids {
                let fresh = node_history(&conn, base).await.unwrap();
                assert_eq!(
                    format!("{:?}", kept.get(base)),
                    format!("{:?}", Some(&fresh)),
                    "history of {base}, {context}"
                );
            }
            for base in &ids {
                let fresh = super::super::stats::durations_of(&conn, base, 3)
                    .await
                    .unwrap();
                assert_eq!(
                    durations.get(base).cloned().unwrap_or_default(),
                    fresh,
                    "durations of {base}, {context}"
                );
            }
        }
    }
}

#[tokio::test]
async fn last_materialization_of_a_partitioned_node_does_not_depend_on_completion_order() {
    let mut picked = Vec::new();
    for order in [["b", "a"], ["a", "b"]] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        super::init_db(&path).await.unwrap();
        {
            let _guard = super::db_guard().await;
            let (_db, conn) = super::open_conn(&path).await.unwrap();
            let mut rows = vec![("r0", "p.py:t[region=0]".to_string())];
            rows.extend(order.iter().map(|k| ("r1", format!("p.py:t[region={k}]"))));
            for (run, node) in rows {
                conn.execute(
                    "INSERT INTO materializations (run_id, node_id, run_hash, status) VALUES (?1, ?2, 'h', 'success')",
                    [run, node.as_str()],
                )
                .await
                .unwrap();
            }
        }
        let ids = vec!["p.py:t".to_string()];
        let first = super::node_histories(&path, &ids).await.unwrap();
        let again = super::node_histories(&path, &ids).await.unwrap();
        let node = |h: &HashMap<String, super::NodeHistory>| {
            h["p.py:t"].latest.as_ref().unwrap().node_id.clone()
        };
        assert_eq!(node(&first), node(&again));
        picked.push(node(&first));
    }
    assert_eq!(picked, ["p.py:t[region=a]", "p.py:t[region=a]"]);

    // Rows an older barca wrote without a run id: the latest row, as before.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    {
        let _guard = super::db_guard().await;
        let (_db, conn) = super::open_conn(&path).await.unwrap();
        for node in ["p.py:t[region=a]", "p.py:t[region=b]"] {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash) VALUES (?1, 'h')",
                [node],
            )
            .await
            .unwrap();
        }
    }
    let h = super::node_histories(&path, &["p.py:t".to_string()])
        .await
        .unwrap();
    assert_eq!(
        h["p.py:t"].latest.as_ref().unwrap().node_id,
        "p.py:t[region=b]"
    );
}
