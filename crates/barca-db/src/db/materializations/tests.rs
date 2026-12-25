use super::*;

#[tokio::test]
async fn status_history_queries_are_bounded_and_keep_each_partition() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    // Filled outside the process-wide guard: the 500k rows take seconds to write, and a
    // concurrent test's timed read must not wait for them.
    let db = libsql::Builder::new_local(&path).build().await.unwrap();
    let fill = db.connect().unwrap();
    fill.execute(
        "WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n < 500000) \
         INSERT INTO materializations(node_id, run_hash, output_hash, artifact_path, evicted_at) \
         SELECT 'sensor', 'run', 'old', 'restored', 'yesterday' FROM history", (),
    ).await.unwrap();
    fill.execute(
        "INSERT INTO materializations(node_id, output_hash, observation_hash, artifact_path, evicted_at) VALUES \
         ('sensor', 'bytes', 'revision', 'restored', NULL), \
         ('sensor[key=a]', 'a-old', NULL, 'a', NULL), \
         ('sensor[key=b]', 'b', NULL, 'b', 'yesterday'), \
         ('sensor[key=a]', 'a', NULL, 'a', NULL), \
         ('other', 'other', NULL, 'other', NULL)", (),
    ).await.unwrap();
    drop(fill);
    drop(db);
    let cache = super::CacheReader::open(&path).await.unwrap();
    let started = std::time::Instant::now();
    let hashes = super::last_output_hashes(&cache, &["sensor"])
        .await
        .unwrap();
    assert_eq!(
        hashes,
        std::collections::HashMap::from([
            ("sensor".into(), "revision".into()),
            ("sensor[key=a]".into(), "a".into()),
            ("sensor[key=b]".into(), "b".into()),
        ])
    );
    assert_eq!(
        super::evicted_among_on(cache.conn(), &["a", "b"]).await,
        std::collections::HashSet::from(["b".into()])
    );
    assert!(
        started.elapsed() < std::time::Duration::from_millis(500),
        "status queries took {:?} for 500k historical rows",
        started.elapsed()
    );
}

/// #576: the store copy's digest is recorded on the latest successful row at its location,
/// and on no other row.
#[tokio::test]
async fn an_adopted_store_digest_is_recorded_on_the_latest_row_at_that_location() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let rows = [
        ("s3://b/a/n/h.json", "success", "first"),
        ("s3://b/a/n/h.json", "success", "second"),
        ("s3://b/a/n/h.json", "failed", ""),
        ("s3://b/a/m/h.json", "success", "other"),
    ];
    {
        let _guard = super::db_guard().await;
        let (_db, conn) = super::open_conn(&path).await.unwrap();
        for (at, status, hash) in rows {
            conn.execute(
                "INSERT INTO materializations (node_id, run_hash, artifact_path, status, \
                     output_hash) VALUES ('p.py:n', 'h', ?1, ?2, NULLIF(?3, ''))",
                [at, status, hash],
            )
            .await
            .unwrap();
        }
    }
    let proofs = |path: String| async move {
        let _guard = super::db_guard().await;
        let (_db, conn) = super::open_conn(&path).await.unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO freshness_proofs (id, generation, snapshot) \
             VALUES ('k', 1, '{}')",
            (),
        )
        .await
        .unwrap();
    };
    let count = |path: String| async move {
        let _guard = super::db_guard().await;
        let (_db, conn) = super::open_conn(&path).await.unwrap();
        let mut rows = conn
            .query("SELECT count(*) FROM freshness_proofs", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };
    proofs(path.clone()).await;
    let adopted = [("s3://b/a/n/h.json".to_string(), "new".to_string())];
    super::adopt_store_digests(&path, &adopted).await;
    // A digest changed with no new row: no proof outlives it (#951).
    assert_eq!(count(path.clone()).await, 0);
    // The same digest again changes nothing, and leaves the proofs.
    proofs(path.clone()).await;
    super::adopt_store_digests(&path, &adopted).await;
    assert_eq!(count(path.clone()).await, 1);
    let _guard = super::db_guard().await;
    let (_db, conn) = super::open_conn(&path).await.unwrap();
    let mut found = conn
        .query(
            "SELECT COALESCE(output_hash, '') FROM materializations ORDER BY id",
            (),
        )
        .await
        .unwrap();
    let mut hashes = Vec::new();
    while let Some(row) = found.next().await.unwrap() {
        hashes.push(row.get::<String>(0).unwrap());
    }
    assert_eq!(hashes, ["first", "new", "", "other"]);
}

#[tokio::test]
async fn round_trip_persist_and_query() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();

    init_db(&db_path).await.unwrap();

    let mut outputs: HashMap<String, OutputRef> = HashMap::new();
    outputs.insert(
        "test.py:foo".to_string(),
        OutputRef {
            path: ".barca/artifacts/test.py--foo.json".to_string(),
            format: "json".to_string(),
            size_bytes: 15,
            elapsed_seconds: None,
            content_hash: None,
        },
    );
    persist_outputs(&db_path, &outputs, &HashMap::new())
        .await
        .unwrap();

    // Read it back.
    let (_db, conn) = open_conn(&db_path).await.unwrap();
    let mut rows = conn
        .query(
            "SELECT artifact_path, artifact_format, artifact_size_bytes FROM materializations WHERE node_id = ?1",
            ["test.py:foo".to_string()],
        )
        .await
        .unwrap();
    let result = rows.next().await.unwrap().map(|row| {
        (
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<i64>(2).unwrap(),
        )
    });

    let (path, format, size) = result.unwrap();
    assert_eq!(path, ".barca/artifacts/test.py--foo.json");
    assert_eq!(format, "json");
    assert_eq!(size, 15);
}

// ─── OutputRef artifact persistence tests ────────────────────────────────

#[tokio::test]
async fn round_trip_persist_output_ref() {
    use barca_model::step_result::OutputRef;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();

    let mut outputs: HashMap<String, OutputRef> = HashMap::new();
    outputs.insert(
        "test.py:foo".to_string(),
        OutputRef {
            path: ".barca/artifacts/test.py--foo.json".to_string(),
            format: "json".to_string(),
            size_bytes: 42,
            elapsed_seconds: None,
            content_hash: None,
        },
    );

    persist_outputs(&db_path, &outputs, &HashMap::new())
        .await
        .unwrap();

    let (_db, conn) = open_conn(&db_path).await.unwrap();
    let mut rows = conn
        .query(
            "SELECT artifact_path, artifact_format, artifact_size_bytes FROM materializations WHERE node_id = ?1",
            ["test.py:foo".to_string()],
        )
        .await
        .unwrap();
    let result = rows.next().await.unwrap().map(|row| {
        (
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<i64>(2).unwrap(),
        )
    });

    let (path, format, size) = result.unwrap();
    assert_eq!(path, ".barca/artifacts/test.py--foo.json");
    assert_eq!(format, "json");
    assert_eq!(size, 42);
}

#[tokio::test]
async fn persist_multiple_output_refs() {
    use barca_model::step_result::OutputRef;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();

    let mut outputs: HashMap<String, OutputRef> = HashMap::new();
    outputs.insert(
        "a.py:json_asset".to_string(),
        OutputRef {
            path: ".barca/artifacts/a--json_asset.json".to_string(),
            format: "json".to_string(),
            size_bytes: 100,
            elapsed_seconds: None,
            content_hash: None,
        },
    );
    outputs.insert(
        "a.py:df_asset".to_string(),
        OutputRef {
            path: ".barca/artifacts/a--df_asset.parquet".to_string(),
            format: "parquet".to_string(),
            size_bytes: 8192,
            elapsed_seconds: None,
            content_hash: None,
        },
    );
    outputs.insert(
        "a.py:obj_asset".to_string(),
        OutputRef {
            path: ".barca/artifacts/a--obj_asset.pkl".to_string(),
            format: "pickle".to_string(),
            size_bytes: 512,
            elapsed_seconds: None,
            content_hash: None,
        },
    );

    persist_outputs(&db_path, &outputs, &HashMap::new())
        .await
        .unwrap();

    let (_db, conn) = open_conn(&db_path).await.unwrap();
    let mut rows = conn
        .query("SELECT COUNT(*) FROM materializations", ())
        .await
        .unwrap();
    let count = rows
        .next()
        .await
        .unwrap()
        .map(|row| row.get::<i64>(0).unwrap())
        .unwrap();

    assert_eq!(count, 3);
}

#[tokio::test]
async fn failed_row_round_trips_and_is_excluded_from_cache() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();

    let (_db, conn) = open_conn(&db_path).await.unwrap();
    // Insert a failed materialization.
    conn.execute(
        "INSERT INTO materializations (node_id, run_hash, status, error_message, error_traceback, attempts) VALUES (?1, ?2, 'failed', ?3, ?4, ?5)",
        ["f:boom".to_string(), "rh1".to_string(), "kaboom".to_string(), "Traceback…".to_string(), "3".to_string()],
    )
    .await
    .unwrap();

    // Read it back.
    let mut rows = conn
        .query(
            "SELECT status, error_message, attempts FROM materializations WHERE node_id = ?1",
            ["f:boom".to_string()],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let status = row.get::<String>(0).unwrap();
    let msg = row.get::<String>(1).unwrap();
    let attempts = row.get::<i64>(2).unwrap();

    // The cache lookup filters on status='success' — a failed row is never served.
    let mut hit_rows = conn
        .query(
            "SELECT artifact_path FROM materializations WHERE node_id = ?1 AND run_hash = ?2 AND status = 'success' ORDER BY id DESC LIMIT 1",
            ["f:boom".to_string(), "rh1".to_string()],
        )
        .await
        .unwrap();
    let success_hits = hit_rows.next().await.unwrap().is_some();

    assert_eq!(status, "failed");
    assert_eq!(msg, "kaboom");
    assert_eq!(attempts, 3);
    assert!(
        !success_hits,
        "failed rows must not satisfy the cache lookup"
    );
}

#[tokio::test]
async fn cache_lookup_returns_output_ref() {
    use barca_model::step_result::OutputRef;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db").to_string_lossy().to_string();
    init_db(&db_path).await.unwrap();

    // Persist with a run_hash.
    {
        let (_db, conn) = open_conn(&db_path).await.unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, artifact_size_bytes) VALUES (?1, ?2, ?3, ?4, ?5)",
            [
                "test.py:foo".to_string(),
                "abc123".to_string(),
                ".barca/artifacts/test.py--foo.parquet".to_string(),
                "parquet".to_string(),
                "4096".to_string(),
            ],
        )
        .await
        .unwrap();
    }

    // Look it up by node_id + run_hash — should return OutputRef.
    let (_db, conn) = open_conn(&db_path).await.unwrap();
    let mut rows = conn
        .query(
            "SELECT artifact_path, artifact_format, artifact_size_bytes FROM materializations WHERE node_id = ?1 AND run_hash = ?2 ORDER BY id DESC LIMIT 1",
            ["test.py:foo".to_string(), "abc123".to_string()],
        )
        .await
        .unwrap();
    let result = rows.next().await.unwrap().map(|row| OutputRef {
        path: row.get::<String>(0).unwrap(),
        format: row.get::<String>(1).unwrap(),
        size_bytes: row.get::<i64>(2).unwrap() as u64,
        elapsed_seconds: None,
        content_hash: None,
    });

    let output_ref = result.unwrap();
    assert_eq!(output_ref.path, ".barca/artifacts/test.py--foo.parquet");
    assert_eq!(output_ref.format, "parquet");
    assert_eq!(output_ref.size_bytes, 4096);
}

#[tokio::test]
async fn output_evidence_reads_only_requested_ids_and_latest_successful_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let database = libsql::Builder::new_local(&path).build().await.unwrap();
    let connection = database.connect().unwrap();
    connection
        .execute(
            "INSERT INTO materializations(node_id, output_hash, observation_hash, status) VALUES \
         ('manual[key=a]', 'old', NULL, 'success'), \
         ('manual[key=a]', 'bytes', 'revision', 'success'), \
         ('manual[key=a]', 'failed', NULL, 'failed'), \
         ('manual[key=b]', 'b', NULL, 'success'), \
         ('manual[key=c]', NULL, 'no-bytes', 'success')",
            (),
        )
        .await
        .unwrap();
    let cache = super::CacheReader::open(&path).await.unwrap();
    let ids = ["manual[key=a]", "manual[key=c]", "missing"].map(str::to_owned);
    assert_eq!(
        super::output_hashes_for(&cache, &ids).await.unwrap(),
        HashMap::from([("manual[key=a]".into(), "revision".into())])
    );
    assert_eq!(
        super::output_hash_bases(&cache, &["manual", "missing", "manual[key=b]"])
            .await
            .unwrap(),
        HashSet::from(["manual".into(), "manual[key=b]".into()])
    );
    assert!(
        super::output_hash_bases(&cache, &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        super::output_hashes_for(&cache, &[])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn output_evidence_keeps_opaque_ids_and_revisions_in_both_read_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let database = libsql::Builder::new_local(&path).build().await.unwrap();
    let connection = database.connect().unwrap();
    let id = "sensor[key=nul\0key]";
    let revision = "revision\0tail";
    connection.execute(
        "INSERT INTO materializations(node_id, output_hash, observation_hash) VALUES (?1, 'bytes', ?2)",
        [id, revision],
    ).await.unwrap();
    let cache = super::CacheReader::open(&path).await.unwrap();
    let expected = HashMap::from([(id.to_owned(), revision.to_owned())]);
    assert_eq!(
        super::last_output_hashes(&cache, &["sensor"])
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        super::output_hashes_for(&cache, &[id.to_owned()])
            .await
            .unwrap(),
        expected
    );
}

/// #1388: a key is read at the cache hit for its expected run hash, as a run finds it (the
/// newest success at that hash no refresh invalidated), and at its latest success otherwise.
#[tokio::test]
async fn a_partition_key_is_read_at_its_expected_run_hash_else_its_latest_success() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let db = libsql::Builder::new_local(&path).build().await.unwrap();
    let fill = db.connect().unwrap();
    fill.execute(
        "INSERT INTO materializations(node_id, run_hash, status, artifact_path, artifact_format, refresh_invalidated_by) VALUES \
         ('p[k=a]', 'A', 'success', 'a-A', 'json', NULL), \
         ('p[k=a]', 'B', 'success', 'a-B', 'json', NULL), \
         ('p[k=b]', 'A', 'success', 'b-A-old', 'json', 'refresh'), \
         ('p[k=b]', 'A', 'success', 'b-A', 'json', NULL), \
         ('p[k=b]', 'B', 'success', 'b-B', 'json', NULL), \
         ('p[k=c]', 'A', 'success', 'c-A', 'json', 'refresh'), \
         ('p[k=c]', 'B', 'success', 'c-B', 'json', NULL), \
         ('p[k=d]', 'A', 'failed', 'd-A', 'json', NULL), \
         ('p[k=d]', 'B', 'success', 'd-B', 'json', NULL), \
         ('p[k=e]', 'B', 'success', 'e-B', 'json', NULL), \
         ('pq[k=a]', 'A', 'success', 'other', 'json', NULL)",
        (),
    )
    .await
    .unwrap();
    drop(fill);
    drop(db);
    let expected: std::collections::HashMap<String, String> = ["a", "b", "c", "d"]
        .iter()
        .map(|k| (format!("p[k={k}]"), "A".to_string()))
        .collect();
    let read = |expected| {
        let path = path.clone();
        async move {
            super::partition_artifacts_scoped(&path, "p", None, &expected, false)
                .await
                .unwrap()
                .into_iter()
                .map(|a| (a.node_id, a.path, a.matched))
                .collect::<Vec<_>>()
        }
    };
    let row = |k: &str, path: &str, matched| (format!("p[k={k}]"), path.to_string(), matched);
    assert_eq!(
        read(expected).await,
        [
            row("a", "a-A", true),
            row("b", "b-A", true),
            // Its result at A was invalidated by a refresh, a failed one is no result, and
            // `e` has no expected hash: the latest success.
            row("c", "c-B", false),
            row("d", "d-B", false),
            row("e", "e-B", false),
        ]
    );
    assert_eq!(
        read(Default::default()).await,
        ["a", "b", "c", "d", "e"].map(|k| row(k, &format!("{k}-B"), false))
    );
}

/// A result `barca gc` evicted has no file on a machine without an artifact store: a key is
/// not read at it, whether it is the one at the expected hash or the latest, and a key whose
/// results were all evicted has none. With a store an evicted result is fetched, so it counts.
#[tokio::test]
async fn an_evicted_result_is_read_only_where_a_store_can_bring_it_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.db").display().to_string();
    super::init_db(&path).await.unwrap();
    let db = libsql::Builder::new_local(&path).build().await.unwrap();
    let fill = db.connect().unwrap();
    fill.execute(
        "INSERT INTO materializations(node_id, run_hash, status, artifact_path, artifact_format, evicted_at) VALUES \
         ('p[k=a]', 'A', 'success', 'a-A', 'json', datetime('now')), \
         ('p[k=a]', 'B', 'success', 'a-B', 'json', NULL), \
         ('p[k=b]', 'A', 'success', 'b-A', 'json', NULL), \
         ('p[k=b]', 'B', 'success', 'b-B', 'json', datetime('now')), \
         ('p[k=c]', 'A', 'success', 'c-A', 'json', datetime('now')), \
         ('p[k=c]', 'B', 'success', 'c-B', 'json', datetime('now'))",
        (),
    )
    .await
    .unwrap();
    drop(fill);
    drop(db);
    let expected: std::collections::HashMap<String, String> = ["a", "b", "c"]
        .iter()
        .map(|k| (format!("p[k={k}]"), "A".to_string()))
        .collect();
    let read = |expected, store| {
        let path = path.clone();
        async move {
            super::partition_artifacts_scoped(&path, "p", None, &expected, store)
                .await
                .unwrap()
                .into_iter()
                .map(|a| (a.node_id, a.path, a.matched))
                .collect::<Vec<_>>()
        }
    };
    let row = |k: &str, path: &str, matched| (format!("p[k={k}]"), path.to_string(), matched);
    assert_eq!(
        read(expected.clone(), false).await,
        [row("a", "a-B", false), row("b", "b-A", true)]
    );
    // No expected hash: the latest result that was not evicted.
    assert_eq!(
        read(Default::default(), false).await,
        [row("a", "a-B", false), row("b", "b-A", false)]
    );
    assert_eq!(
        read(expected, true).await,
        ["a", "b", "c"].map(|k| row(k, &format!("{k}-A"), true))
    );
}
