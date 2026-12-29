//! The size limit on a real `.barca/` in a temporary directory: measuring, planning and
//! deleting together (the order itself is tested on [`plan::plan`] alone).

use super::*;

/// The reader the commands pass: the Python frontend's.
const MANUAL: ManualNodes = barca_python::manual::manual_nodes;

/// A project root with an initialized metadata DB.
struct Fixture {
    _dir: tempfile::TempDir,
    project: Project,
    db: String,
}

impl Fixture {
    async fn new() -> Self {
        // Alone with its database, as a `gc` in a process of its own: a walk closes the
        // process's kept connections (folding each log into its database), and another test's
        // walk would do that to this one between two of its measurements.
        barca_db::db::isolate_thread();
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap().join("proj");
        std::fs::create_dir_all(root.join(".barca/artifacts")).unwrap();
        let db = root.join(".barca/metadata.db").display().to_string();
        barca_db::db::init_db(&db).await.unwrap();
        Self {
            project: Project::at(root),
            _dir: dir,
            db,
        }
    }

    fn root(&self) -> &Path {
        &self.project.root
    }

    /// An artifact file of `bytes` bytes and its successful row, written at `created`.
    async fn result(&self, node: &str, hash: &str, bytes: usize, created: &str) -> String {
        let rel = format!(".barca/artifacts/{}/{hash}.json", node.replace(':', "--"));
        let path = self.root().join(&rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, vec![b'x'; bytes]).unwrap();
        self.row(node, hash, &rel, bytes, created).await;
        rel
    }

    async fn row(&self, node: &str, hash: &str, recorded: &str, bytes: usize, created: &str) {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&self.db).await.unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, \
             artifact_size_bytes, status, created_at) VALUES (?1, ?2, ?3, 'json', ?4, 'success', ?5)",
            libsql::params![node, hash, recorded, bytes as i64, created],
        )
        .await
        .unwrap();
    }

    async fn sql(&self, sql: &str) {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&self.db).await.unwrap();
        conn.execute(sql, ()).await.unwrap();
    }

    async fn evicted_at(&self, recorded: &str) -> Option<String> {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&self.db).await.unwrap();
        let mut rows = conn
            .query(
                "SELECT evicted_at FROM materializations WHERE artifact_path = ?1",
                [recorded],
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<String>(0).ok()
    }

    fn exists(&self, rel: &str) -> bool {
        self.root().join(rel).exists()
    }

    async fn total(&self) -> u64 {
        survey(&self.project, &envs(&self.project))
            .await
            .unwrap()
            .total
    }

    /// A limit whose low watermark is exactly `target` bytes.
    fn limit_for(target: u64) -> MaxSize {
        MaxSize::Bytes(target * 100 / LOW_WATERMARK_PERCENT)
    }

    async fn gc(&self, max_size: MaxSize, dry_run: bool) -> GcResult {
        let opts = GcOptions {
            max_size: Some(max_size),
            dry_run,
            env: None,
            ..Default::default()
        };
        gc_in(&self.project, MANUAL, MaxSize::Off, &opts)
            .await
            .unwrap()
    }
}

fn paths(result: &GcResult) -> Vec<(String, String)> {
    result
        .evicted
        .iter()
        .map(|e| (e.tier.clone(), e.path.clone()))
        .collect()
}

/// Leftovers, a superseded result, a store-less current result read long ago, and one read
/// recently: the four kinds a plan orders.
async fn project() -> (Fixture, Vec<String>) {
    let f = Fixture::new().await;
    let aside = f
        .root()
        .join(".barca/artifacts/p.py--a/h0.json.moved-aside");
    std::fs::create_dir_all(&aside).unwrap();
    std::fs::write(aside.join("junk"), vec![b'x'; 1000]).unwrap();
    let old = f.result("p.py:a", "h1", 1000, "2026-10-01 00:00:00").await;
    let current = f.result("p.py:a", "h2", 1000, "2026-10-02 00:00:00").await;
    let cold = f.result("p.py:b", "hb", 1000, "2026-10-01 00:00:00").await;
    let hot = f.result("p.py:c", "hc", 1000, "2026-09-01 00:00:00").await;
    f.sql(
        "UPDATE materializations SET last_read_at = '2026-10-19 00:00:00' WHERE node_id = 'p.py:c'",
    )
    .await;
    (f, vec![old, current, cold, hot])
}

#[tokio::test]
async fn gc_evicts_tier_by_tier_and_stops_at_the_low_watermark() {
    let (f, files) = project().await;
    let [old, current, cold, hot] = files.try_into().unwrap();
    let total = f.total().await;
    // Room for everything but the leftover, the superseded result and one current result.
    let result = f.gc(Fixture::limit_for(total - 3000), false).await;
    assert_eq!(
        paths(&result),
        [
            (
                "leftovers".to_string(),
                ".barca/artifacts/p.py--a/h0.json.moved-aside".to_string()
            ),
            ("superseded".to_string(), old.clone()),
            // The least recently used of the current results: `b` (never read since it was
            // written on 10-01) before `a` (written 10-02) and `c` (read 10-19).
            ("current".to_string(), cold.clone()),
        ]
    );
    assert_eq!(result.after_bytes, total - 3000);
    assert!(!f.exists(&old) && !f.exists(&cold));
    assert!(f.exists(&current) && f.exists(&hot));
    assert!(f.evicted_at(&old).await.is_some());
    assert!(f.evicted_at(&cold).await.is_some());
    assert!(f.evicted_at(&current).await.is_none());
}

#[tokio::test]
async fn a_dry_run_lists_exactly_what_gc_then_deletes() {
    let (f, _) = project().await;
    let total = f.total().await;
    let limit = Fixture::limit_for(total - 2500);
    let predicted = f.gc(limit, true).await;
    assert!(predicted.dry_run);
    assert_eq!(predicted.evicted_files, 3, "{predicted:?}");
    // Nothing was deleted by the dry run.
    assert_eq!(f.total().await, total);
    let done = f.gc(limit, false).await;
    assert_eq!(paths(&predicted), paths(&done));
    assert_eq!(predicted.after_bytes, done.after_bytes);
}

#[tokio::test]
async fn with_the_limit_off_gc_evicts_every_leftover_and_superseded_result_only() {
    let (f, files) = project().await;
    let result = f.gc(MaxSize::Off, false).await;
    assert_eq!(result.limit_bytes, None);
    assert_eq!(
        result
            .evicted
            .iter()
            .map(|e| e.tier.as_str())
            .collect::<Vec<_>>(),
        ["leftovers", "superseded"]
    );
    assert!(f.exists(&files[1]) && f.exists(&files[2]) && f.exists(&files[3]));
}

#[tokio::test]
async fn the_estimate_after_a_walk_is_the_walked_size() {
    let (f, files) = project().await;
    let all = envs(&f.project);
    let walked = survey(&f.project, &all).await.unwrap().total;
    let state = read_state(&f.project).unwrap();
    assert_eq!(
        estimate(&f.project, &all, &state).await.unwrap().size_bytes,
        walked
    );
    // An eviction recorded in the DB is reflected without another walk.
    let gone = f.root().join(&files[0]);
    let bytes = std::fs::metadata(&gone).unwrap().len();
    std::fs::remove_file(&gone).unwrap();
    mark_evicted(&f.db, &[files[0].as_str()]).await;
    let now = walk(&f.project, true);
    assert_eq!(
        estimate(&f.project, &all, &state).await.unwrap().size_bytes,
        now.other + now.artifacts
    );
    assert!(now.other + now.artifacts < walked + 64 * 1024 - bytes);
}

#[tokio::test]
async fn the_check_after_a_command_keeps_what_the_command_produced_and_read() {
    let (f, files) = project().await;
    let own = Own {
        recorded: files.iter().cloned().collect(),
        ..Default::default()
    };
    let report = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &own, None)
        .await
        .unwrap()
        .unwrap();
    // Only the leftover could go; the command's own results all stay.
    assert_eq!(report.evicted_files, 1);
    assert!(files.iter().all(|rel| f.exists(rel)));
}

#[tokio::test]
async fn a_result_whose_upload_is_pending_is_never_evicted() {
    // The local copy of a result whose upload failed (#390) is the only copy: neither a
    // superseded nor a current one is evicted while its upload is pending.
    let (f, files) = project().await;
    let [old, _current, cold, _hot] = files.try_into().unwrap();
    let pending = |rel: &str, node: &str| barca_db::pending_uploads::PendingUpload {
        store_path: rel.to_string(),
        node_id: node.to_string(),
        run_hash: None,
        run_id: None,
        local_path: f.root().join(rel).display().to_string(),
        error: Some("upload failed".into()),
    };
    barca_db::pending_uploads::record(&f.db, &[pending(&old, "p.py:a"), pending(&cold, "p.py:b")])
        .await
        .unwrap();
    let result = f.gc(MaxSize::Bytes(1), false).await;
    let evicted: Vec<String> = paths(&result).into_iter().map(|(_, p)| p).collect();
    assert!(
        !evicted.contains(&old) && !evicted.contains(&cold),
        "{evicted:?}"
    );
    assert!(f.exists(&old) && f.exists(&cold));
    assert!(!evicted.is_empty(), "the rest is still evicted");
}

#[tokio::test]
async fn a_database_past_its_share_does_not_evict_artifacts_that_fit() {
    let (f, _files) = project().await;
    {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&f.db).await.unwrap();
        conn.execute(
            "INSERT INTO runs (run_id, command, files, outcome_json) \
             VALUES ('big', 'get', 'p.py', zeroblob(50000000))",
            (),
        )
        .await
        .unwrap();
    }
    // The dry run trims nothing, so the database is still past its 2 MB share.
    let result = f.gc(MaxSize::Bytes(20_000_000), true).await;
    assert!(result.size_bytes > 50_000_000);
    assert!(result.evicted.is_empty(), "{:?}", result.evicted);
}

#[tokio::test]
async fn metadata_backups_are_counted_and_never_evicted() {
    // `barca state restore` (#471) needs its copies: `.barca/backups/` and a named
    // environment's `backups/` count toward the physical total, outside the cache budget.
    let (f, _files) = project().await;
    let before = f.total().await;
    let backups = [
        ".barca/backups/2026-10-20T00-00-00Z.db",
        ".barca/backups/2026-10-20T00-00-00Z.json",
        ".barca/backups/2026-10-20T00-01-00Z.unsent",
        ".barca/envs/dev/backups/2026-10-20T00-00-00Z.db",
    ];
    for rel in backups {
        let path = f.root().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, vec![b'x'; 500]).unwrap();
    }
    assert_eq!(f.total().await, before + 2000);
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(result.backup_bytes, 2000);
    assert_eq!(result.pressure.budget_bytes, result.budget_after_bytes);
    assert_eq!(
        result.pressure.protected_bytes + result.pressure.evictable_bytes,
        result.budget_after_bytes
    );
    assert_eq!(
        result.budget_before_bytes + result.backup_bytes,
        result.size_bytes
    );
    assert_eq!(
        result.budget_after_bytes + result.backup_bytes,
        result.after_bytes
    );
    assert!(!result.evicted.is_empty());
    for rel in backups {
        assert!(f.exists(rel), "{rel} was evicted");
        assert!(paths(&result).iter().all(|(_, p)| !p.contains("backups")));
    }
}

#[tokio::test]
async fn backup_growth_does_not_evict_artifacts_and_unrelated_files_still_count() {
    let (f, _) = project().await;
    let initial = f.total().await;
    let backup = f.root().join(".barca/backups/2026-10-20T00-00-00Z.db");
    std::fs::create_dir_all(backup.parent().unwrap()).unwrap();
    std::fs::write(&backup, vec![0; initial as usize * 10]).unwrap();
    let limit = initial * 2;
    assert!(
        check_in(
            &f.project,
            MANUAL,
            MaxSize::Bytes(limit),
            &Own::default(),
            None
        )
        .await
        .unwrap()
        .is_none()
    );
    let result = f.gc(MaxSize::Bytes(limit), false).await;
    assert!(result.size_bytes > limit && result.budget_before_bytes < result.target_bytes.unwrap());
    assert_eq!(result.evicted_files, 0);
    assert_eq!(result.backup_bytes, initial * 10);
    // Merely using the backup directory/name somewhere else is no quota bypass.
    for rel in [
        ".barca/backups/unrelated.bin",
        ".barca/other/backups/2026-10-20T00-00-00Z.db",
    ] {
        let path = f.root().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, [0; 1000]).unwrap();
    }
    let after = f.gc(MaxSize::Bytes(limit), true).await;
    assert_eq!(after.backup_bytes, result.backup_bytes);
    assert_eq!(after.budget_before_bytes, result.budget_before_bytes + 2000);
}

#[tokio::test]
async fn legacy_quota_evidence_is_not_reused_with_the_new_budget_meaning() {
    let (f, _) = project().await;
    f.total().await;
    let mut state = read_state(&f.project).unwrap();
    state.accounting_version = 0;
    state.measurement = None;
    state.checked_size = 1;
    state.checked_limit = 1;
    state.short_at = now_secs();
    state.short_size = u64::MAX;
    write_state(&f.project, &state);
    let own = Own {
        wrote_nothing: true,
        ..Default::default()
    };
    let result = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &own, None)
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.evicted_files > 0,
        "legacy physical evidence incorrectly skipped budget enforcement"
    );
    assert_eq!(read_state(&f.project).unwrap().accounting_version, 1);
}

#[tokio::test]
async fn status_disk_usage_is_read_only_uses_maintained_budget_and_counts_all_backup_envs() {
    let f = Fixture::new().await;
    let unknown = disk_usage_in(&f.project, MaxSize::Bytes(1000));
    assert!(unknown.budget_bytes.is_none() && unknown.size_bytes.is_none());
    assert_eq!(unknown.backup_bytes, Some(0));
    let measured = f.total().await;
    for rel in [
        ".barca/backups/2026-10-20T00-00-00Z.db",
        ".barca/envs/test/backups/2026-10-20T00-00-00Z.db",
        ".barca/envs/test/backups/.backup-123.tmp",
        ".barca/backups/.backup-123.pages.tmp",
        ".barca/backups/.backup-123.pages-json.tmp",
    ] {
        let path = f.root().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, [0; 1000]).unwrap();
    }
    let before = std::fs::read(f.project.barca.join(STATE_FILE)).unwrap();
    let usage = disk_usage_in(&f.project, MaxSize::Bytes(1000));
    assert_eq!(usage.budget_bytes, Some(measured));
    assert_eq!(usage.backup_bytes, Some(5000));
    assert_eq!(usage.size_bytes, Some(measured + 5000));
    assert_eq!(
        before,
        std::fs::read(f.project.barca.join(STATE_FILE)).unwrap()
    );
}

#[tokio::test]
async fn bounded_backup_measurement_reports_unknown_instead_of_walking_arbitrarily() {
    let f = Fixture::new().await;
    let dir = f.project.barca.join("backups");
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..4097 {
        std::fs::write(dir.join(format!("unrelated-{i}")), []).unwrap();
    }
    let usage = disk_usage_in(&f.project, MaxSize::Off);
    assert!(usage.backup_bytes.is_none() && usage.size_bytes.is_none());
}

#[tokio::test]
async fn a_writing_servers_own_lock_is_metadata_like_the_serve_lock() {
    let f = Fixture::new().await;
    let barca = &f.project.barca;
    let lock = barca.join("servers/4242.1700000000000.lock");
    assert_eq!(outside_kind(barca, &lock), Held::Metadata);
    assert_eq!(
        outside_kind(barca, &barca.join("serve.lock")),
        Held::Metadata
    );
    // Only directly under `servers/`.
    assert_eq!(
        outside_kind(barca, &barca.join("elsewhere/4242.lock")),
        Held::Other
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_backup_named_symlink_does_not_exempt_its_target_or_follow_it() {
    let f = Fixture::new().await;
    let target = f.root().join("external");
    std::fs::write(&target, vec![0; 1000]).unwrap();
    let path = f.project.barca.join("backups/2026-10-20T00-00-00Z.db");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&target, &path).unwrap();
    assert_eq!(outside_kind(&f.project.barca, &path), Held::Other);
    assert_eq!(measure_backups(&f.project), Some(0));
}

#[tokio::test]
async fn runs_in_flight_in_this_process_hold_their_results() {
    let (f, files) = project().await;
    let pin = pin_at("other-run", f.root());
    // Before its plan is known, only leftovers and superseded results may go.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(
        result
            .evicted
            .iter()
            .map(|e| e.tier.as_str())
            .collect::<Vec<_>>(),
        ["leftovers", "superseded"]
    );
    assert!(result.restricted.is_some());
    // Planned: its nodes' current results, and its run hashes, stay.
    pin.nodes(["p.py:b".to_string()]);
    pin.run_hashes([&"hc".to_string()]);
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(paths(&result), [("current".to_string(), files[1].clone())]);
    assert!(f.exists(&files[2]) && f.exists(&files[3]));
    drop(pin);
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(result.evicted_files, 2);
}

#[tokio::test]
async fn a_live_run_in_another_process_limits_eviction_to_tiers_1_and_2() {
    let (f, files) = project().await;
    f.sql(&format!(
        "INSERT INTO runs (run_id, command, files, status, pid, host) VALUES \
         ('elsewhere', 'get', '[]', 'running', {}, '{}')",
        std::process::id(),
        barca_model::process::local_host()
    ))
    .await;
    let predicted = f.gc(MaxSize::Bytes(1), true).await;
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(
        result.restricted.as_deref(),
        Some("run elsewhere is in progress")
    );
    assert_eq!(
        result
            .evicted
            .iter()
            .map(|e| e.tier.as_str())
            .collect::<Vec<_>>(),
        ["leftovers", "superseded"]
    );
    assert_eq!(paths(&predicted), paths(&result));
    assert!(files[1..].iter().all(|rel| f.exists(rel)));
    // Once it has finished, the rest may go.
    f.sql("UPDATE runs SET status = 'success' WHERE run_id = 'elsewhere'")
        .await;
    assert_eq!(f.gc(MaxSize::Bytes(1), false).await.evicted_files, 3);
}

#[tokio::test]
async fn a_manual_node_keeps_its_current_result_without_a_store_copy() {
    let f = Fixture::new().await;
    std::fs::write(
        f.root().join("p.py"),
        "from barca import asset, Manual\n\n@asset(freshness=Manual)\ndef m() -> int:\n    return 1\n\n@asset()\ndef a() -> int:\n    return 2\n",
    )
    .unwrap();
    let manual = f.result("p.py:m", "hm", 100, "2026-10-01 00:00:00").await;
    let older = f.result("p.py:m", "hm0", 100, "2026-09-01 00:00:00").await;
    f.sql("UPDATE materializations SET id = 0 WHERE run_hash = 'hm0'")
        .await;
    let plain = f.result("p.py:a", "ha", 100, "2026-10-01 00:00:00").await;
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(
        paths(&result),
        [
            ("superseded".to_string(), older),
            ("current".to_string(), plain)
        ]
    );
    assert!(f.exists(&manual));
}

#[tokio::test]
async fn a_paused_node_keeps_its_current_result_until_it_is_resumed() {
    let f = Fixture::new().await;
    std::fs::write(
        f.root().join("p.py"),
        "from barca import asset\n\n@asset()\ndef src() -> list[str]:\n    return ['x']\n\n@asset()\ndef a() -> int:\n    return 2\n",
    )
    .unwrap();
    let paused = f.result("p.py:src", "hs", 100, "2026-10-01 00:00:00").await;
    let older = f
        .result("p.py:src", "hs0", 100, "2026-09-01 00:00:00")
        .await;
    f.sql("UPDATE materializations SET id = 0 WHERE run_hash = 'hs0'")
        .await;
    let plain = f.result("p.py:a", "ha", 100, "2026-10-01 00:00:00").await;
    let src = vec!["p.py:src".to_string()];
    barca_db::db::pause_assets(&f.db, &src, &src, "p.py:src", 1)
        .await
        .unwrap();
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(
        paths(&result),
        [
            ("superseded".to_string(), older),
            ("current".to_string(), plain)
        ]
    );
    assert!(f.exists(&paused));
    // The pass stops short of its target rather than evict the paused result.
    assert!(result.after_bytes > result.target_bytes.unwrap());

    barca_db::db::resume_assets(&f.db, Some(&src))
        .await
        .unwrap();
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert!(!f.exists(&paused), "resumed: {:?}", paths(&result));
}

#[tokio::test]
async fn a_source_file_that_does_not_parse_protects_every_current_result() {
    let (f, files) = project().await;
    std::fs::write(f.root().join("p.py"), "from barca import asset\ndef (:\n").unwrap();
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(
        result
            .evicted
            .iter()
            .map(|e| e.tier.as_str())
            .collect::<Vec<_>>(),
        ["leftovers", "superseded"]
    );
    assert!(files[1..].iter().all(|rel| f.exists(rel)));
}

#[tokio::test]
async fn only_files_under_barca_are_ever_deleted() {
    let f = Fixture::new().await;
    let outside = f.root().parent().unwrap().join("elsewhere.json");
    std::fs::write(&outside, vec![b'x'; 100]).unwrap();
    f.row(
        "p.py:a",
        "h1",
        &outside.display().to_string(),
        100,
        "2026-10-01 00:00:00",
    )
    .await;
    f.row("p.py:a", "h2", "../escape.json", 100, "2026-10-02 00:00:00")
        .await;
    std::fs::write(f.root().parent().unwrap().join("escape.json"), b"x").unwrap();
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert!(result.evicted.is_empty(), "{result:?}");
    assert!(outside.exists());
    assert!(f.root().parent().unwrap().join("escape.json").exists());
    // The metadata DB and its lock are never candidates.
    assert!(Path::new(&f.db).exists());
}

#[tokio::test]
async fn staging_of_a_running_process_and_fresh_sql_copies_stay() {
    let f = Fixture::new().await;
    let staging = f.root().join(".barca/staging");
    let dead = staging.join("999999999");
    let live = staging.join(std::process::id().to_string());
    for dir in [&dead, &live] {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("upload-x"), b"data").unwrap();
    }
    let sql = f.root().join(".barca/sql-cache/s3/bucket");
    std::fs::create_dir_all(&sql).unwrap();
    std::fs::write(sql.join("fresh.parquet"), b"data").unwrap();
    std::fs::write(sql.join("fresh.parquet.version"), b"{}").unwrap();
    let old = sql.join("old.parquet");
    std::fs::write(&old, b"data").unwrap();
    std::fs::write(sql.join("old.parquet.version"), b"{}").unwrap();
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
    for file in [&old, &sql.join("old.parquet.version")] {
        std::fs::File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_modified(long_ago)
            .unwrap();
    }
    let result = f.gc(MaxSize::Off, false).await;
    let evicted: Vec<&str> = result.evicted.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        evicted,
        [
            ".barca/staging/999999999",
            ".barca/sql-cache/s3/bucket/old.parquet"
        ]
    );
    assert!(!dead.exists() && live.exists());
    assert!(!sql.join("old.parquet.version").exists());
    assert!(sql.join("fresh.parquet").exists());
}

/// #577: the ranges lazy inputs kept are counted and evicted as leftovers, a directory per store
/// object, least recently used first; one used in the last few minutes stays.
#[tokio::test]
async fn range_cache_directories_are_leftovers_and_fresh_ones_stay() {
    let f = Fixture::new().await;
    let cache = f.root().join(".barca/range-cache");
    let set_modified = |path: &std::path::Path, ago: u64| {
        std::fs::File::open(path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(ago))
            .unwrap();
    };
    for (name, ago) in [("h1-old", 7200), ("h2-older", 9000), ("h3-fresh", 0)] {
        let dir = cache.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let range = dir.join("0000000000000000-0000000000000004");
        std::fs::write(&range, b"data").unwrap();
        set_modified(&range, ago);
        set_modified(&dir, ago);
    }
    let dry = f.gc(MaxSize::Off, true).await;
    let leftovers: Vec<(&str, u64)> = dry
        .evicted
        .iter()
        .map(|e| (e.path.as_str(), e.bytes))
        .collect();
    assert_eq!(
        leftovers,
        [
            (".barca/range-cache/h2-older", 4),
            (".barca/range-cache/h1-old", 4)
        ]
    );
    f.gc(MaxSize::Off, false).await;
    assert!(!cache.join("h1-old").exists() && !cache.join("h2-older").exists());
    assert!(cache.join("h3-fresh").exists());
}

#[tokio::test]
async fn read_results_are_no_longer_evicted_and_move_their_last_read_time() {
    let f = Fixture::new().await;
    let rel = f.result("p.py:a", "h1", 10, "2026-10-01 00:00:00").await;
    mark_evicted(&f.db, &[rel.as_str()]).await;
    assert_eq!(
        barca_db::db::evicted_among(&f.db, &[rel.as_str()]).await,
        HashSet::from([rel.clone()])
    );
    barca_db::db::touch_read(&f.db, std::slice::from_ref(&rel)).await;
    assert!(
        barca_db::db::evicted_among(&f.db, &[rel.as_str()])
            .await
            .is_empty()
    );
    let (rows, _) = rows_of(&f.project, &envs(&f.project)[0], None)
        .await
        .unwrap();
    assert!(rows[0].last_read_at.is_some());
}

/// Under the limit, the check after a command does not walk the artifact directories or read
/// the rows: one aggregate query per environment (the 100,000-row bound is measured on the
/// release binary in `python/tests/test_cache_limit.py`).
#[tokio::test]
async fn under_the_limit_the_check_after_a_command_does_not_walk() {
    let (f, _) = project().await;
    let limit = MaxSize::Bytes(u64::MAX / 2);
    assert!(read_state(&f.project).is_none());
    // The first check walks: there is no correction yet.
    assert!(
        check_in(&f.project, MANUAL, limit, &Own::default(), None)
            .await
            .unwrap()
            .is_none()
    );
    let mut state = read_state(&f.project).unwrap();
    state.surveyed_at -= 60;
    write_state(&f.project, &state);
    assert!(
        check_in(&f.project, MANUAL, limit, &Own::default(), None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        read_state(&f.project).unwrap().surveyed_at,
        state.surveyed_at
    );
    // A day later it walks again.
    state.surveyed_at -= SURVEY_EVERY.as_secs();
    write_state(&f.project, &state);
    assert!(
        check_in(&f.project, MANUAL, limit, &Own::default(), None)
            .await
            .unwrap()
            .is_none()
    );
    assert!(read_state(&f.project).unwrap().surveyed_at > state.surveyed_at);
}

/// #655: a check that finds `.barca/` under its limit counts the rows a chunk at a time and
/// plans nothing. It records what a full survey records.
#[tokio::test]
async fn a_survey_under_the_limit_records_what_a_full_survey_records() {
    let (f, _) = project().await;
    let envs = envs(&f.project);
    // Something the pack counts see, and a file no row names.
    for i in 0..3 {
        let rel = format!(".barca/artifacts/p.py--k/ab/ab{i}.json");
        std::fs::create_dir_all(f.root().join(&rel).parent().unwrap()).unwrap();
        std::fs::write(f.root().join(&rel), vec![b'1'; 40]).unwrap();
        f.sql(&format!(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, \
             artifact_size_bytes, status) VALUES ('p.py:k[i={i}]', 'ab{i}', '{rel}', 'json', \
             40, 'success')"
        ))
        .await;
    }
    std::fs::write(
        f.root().join(".barca/artifacts/p.py--k/ab/unnamed.json"),
        vec![b'1'; 70],
    )
    .unwrap();
    let full = survey(&f.project, &envs).await.unwrap();
    let mut recorded_full = read_state(&f.project).unwrap();
    assert!(!recorded_full.pack.is_empty(), "{recorded_full:?}");
    std::fs::remove_file(f.project.barca.join(STATE_FILE)).unwrap();
    let measured = match survey_when(&f.project, &envs, |_| false).await.unwrap() {
        Surveyed::Measured(measured) => measured,
        Surveyed::Full(_) => panic!("the rows were not asked for"),
    };
    let mut recorded = read_state(&f.project).unwrap();
    assert_eq!(measured.total, full.total);
    assert_eq!(
        measured.backup_bytes,
        full.held.get(&Held::Backups).copied().unwrap_or(0)
    );
    assert_eq!(measured.empty_dirs, full.empty_dirs);
    recorded.surveyed_at = 0;
    recorded_full.surveyed_at = 0;
    assert_eq!(
        serde_json::to_value(&recorded).unwrap(),
        serde_json::to_value(&recorded_full).unwrap()
    );
    // The check takes that path under the limit, and the full one over it.
    std::fs::remove_file(f.project.barca.join(STATE_FILE)).unwrap();
    assert!(
        check_in(
            &f.project,
            MANUAL,
            MaxSize::Bytes(u64::MAX / 2),
            &Own::default(),
            None
        )
        .await
        .unwrap()
        .is_none()
    );
    let mut checked = read_state(&f.project).unwrap();
    assert_eq!(checked.checked_limit, u64::MAX / 2);
    assert!(checked.checked_size > 0);
    checked.surveyed_at = 0;
    checked.checked_size = 0;
    checked.checked_limit = 0;
    assert_eq!(
        serde_json::to_value(&checked).unwrap(),
        serde_json::to_value(&recorded_full).unwrap()
    );
}

#[tokio::test]
async fn a_protected_working_set_is_rechecked_without_waiting_for_growth() {
    let (f, files) = project().await;
    let own = Own {
        recorded: files.iter().cloned().collect(),
        ..Default::default()
    };
    let first = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &own, None)
        .await
        .unwrap();
    assert_eq!(first.unwrap().evicted_files, 1);
    let mut state = read_state(&f.project).unwrap();
    assert!(state.short_at > 0);
    state.surveyed_at -= 60;
    write_state(&f.project, &state);
    // Nothing more can go yet, but protection evidence must be recomputed each pass.
    let again = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &own, None)
        .await
        .unwrap();
    assert_eq!(again.unwrap().evicted_files, 0);
    assert!(read_state(&f.project).unwrap().surveyed_at > state.surveyed_at);
}

#[tokio::test]
async fn a_version_1_database_from_an_earlier_release_gains_the_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db").display().to_string();
    barca_db::db::init_db(&path).await.unwrap();
    {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&path).await.unwrap();
        conn.execute("DROP INDEX idx_mat_path", ()).await.unwrap();
        // The index on evicted rows came later still.
        conn.execute("DROP INDEX idx_mat_evicted", ())
            .await
            .unwrap();
        conn.execute("ALTER TABLE materializations DROP COLUMN evicted_at", ())
            .await
            .unwrap();
        conn.execute("ALTER TABLE materializations DROP COLUMN last_read_at", ())
            .await
            .unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, status) VALUES ('p.py:a', 'success')",
            (),
        )
        .await
        .unwrap();
        assert!(
            barca_db::db::schema::ddl::additions_missing(&conn)
                .await
                .unwrap()
        );
    }
    barca_db::db::init_db(&path).await.unwrap();
    let _g = barca_db::db::db_guard().await;
    let (_h, conn) = barca_db::db::open_conn(&path).await.unwrap();
    assert!(
        !barca_db::db::schema::ddl::additions_missing(&conn)
            .await
            .unwrap()
    );
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM materializations WHERE evicted_at IS NULL AND last_read_at IS NULL",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        1
    );
    assert_eq!(
        barca_db::db::schema::ddl::read_version(&conn)
            .await
            .unwrap(),
        1
    );
}

/// #560: a command that wrote nothing (a warm run) is not checked again when the last check,
/// under the same limit, found the cache under it. One that wrote something is.
#[tokio::test]
async fn a_command_that_wrote_nothing_skips_the_check_the_last_one_passed() {
    let (f, files) = project().await;
    let total = f.total().await;
    let limit = MaxSize::Bytes(total + 10_000);
    let wrote = Own {
        recorded: files.iter().cloned().collect(),
        ..Default::default()
    };
    let nothing = Own {
        wrote_nothing: true,
        ..wrote.clone()
    };
    // Surveys, finds the cache under the limit, and records that.
    assert!(
        check_in(&f.project, MANUAL, limit, &wrote, None)
            .await
            .unwrap()
            .is_none()
    );
    // Grown past the limit behind the check's back (another process, say).
    std::fs::write(f.root().join(".barca/grown"), vec![b'x'; 50_000]).unwrap();
    assert!(
        check_in(&f.project, MANUAL, limit, &nothing, None)
            .await
            .unwrap()
            .is_none(),
        "a command that wrote nothing is not checked again"
    );
    // Under another limit it is checked.
    let lower = MaxSize::Bytes(total + 20_000);
    assert!(
        check_in(&f.project, MANUAL, lower, &nothing, None)
            .await
            .unwrap()
            .is_some()
    );
    // A command that wrote something is checked, and finds the growth.
    assert!(
        check_in(&f.project, MANUAL, limit, &wrote, None)
            .await
            .unwrap()
            .is_some()
    );
}

/// A file in an artifact directory with no row, last written `ago` seconds ago.
fn unnamed(f: &Fixture, rel: &str, bytes: usize, ago: u64) -> String {
    let path = f.root().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, vec![b'x'; bytes]).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(ago))
        .unwrap();
    rel.to_string()
}

fn held(result: &GcResult, what: &str) -> u64 {
    result
        .held
        .iter()
        .find(|h| h.what == what)
        .map_or(0, |h| h.bytes)
}

#[tokio::test]
async fn files_no_row_names_are_leftovers_and_recent_ones_stay() {
    // What `barca state reset` leaves (#552): files the old database named, which the new one
    // does not. They are leftovers; one written in the last minute may be a step's whose row
    // is about to be written.
    let f = Fixture::new().await;
    let named = f.result("p.py:a", "h1", 1000, "2026-10-01 00:00:00").await;
    let old = unnamed(&f, ".barca/artifacts/p.py--a/h0.json", 3000, 3600);
    let fresh = unnamed(&f, ".barca/artifacts/p.py--a/h9.json", 200, 0);
    // Under a limit that keeps the named result: the old file goes, the fresh one stays.
    let limit = Fixture::limit_for(f.total().await - 3000);
    let predicted = f.gc(limit, true).await;
    // `held` is what is left after evicting.
    assert_eq!(held(&predicted, "unreferenced"), 200, "{predicted:?}");
    assert_eq!(held(&predicted, "results"), 1000, "{predicted:?}");
    let result = f.gc(limit, false).await;
    assert_eq!(paths(&predicted), paths(&result));
    assert_eq!(paths(&result), [("leftovers".to_string(), old.clone())]);
    assert!(!f.exists(&old));
    assert!(f.exists(&fresh), "a file written a moment ago stays");
    assert!(f.exists(&named));
    // Past every leftover, the named file goes as a current result, never as a leftover.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert_eq!(paths(&result), [("current".to_string(), named.clone())]);
    assert_eq!(held(&result, "unreferenced"), 200);
}

#[tokio::test]
async fn after_the_database_is_replaced_the_next_check_finds_the_old_files() {
    let f = Fixture::new().await;
    let a = f.result("p.py:a", "h1", 4000, "2026-10-01 00:00:00").await;
    let limit = MaxSize::Bytes(f.total().await + 1000);
    assert!(
        check_in(&f.project, MANUAL, limit, &Own::default(), None)
            .await
            .unwrap()
            .is_none()
    );
    // `barca state reset`: a new, empty database; the file stays, named by nothing.
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", f.db));
    }
    // Written a few seconds ago, but before the database: no run can be about to name it.
    // Dated before the database is made, not after: `init_db` took more than those few
    // seconds on a loaded machine, and the file was then newer than the database (#1360).
    unnamed(&f, &a, 4000, 5);
    barca_db::db::init_db(&f.db).await.unwrap();
    forget_survey_in(&f.project);
    // A smaller limit: without a fresh walk the estimate would count no results at all.
    let limit = MaxSize::Bytes(2000);
    let report = check_in(&f.project, MANUAL, limit, &Own::default(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.evicted_files, 1, "{report:?}");
    assert!(!f.exists(&a));
}

#[tokio::test]
async fn files_no_row_names_stay_while_a_run_is_in_flight() {
    let f = Fixture::new().await;
    let old = unnamed(&f, ".barca/artifacts/p.py--a/h0.json", 3000, 3600);
    // Another process: its rows are not written yet.
    f.sql(&format!(
        "INSERT INTO runs (run_id, command, files, status, pid, host) VALUES \
         ('elsewhere', 'get', '[]', 'running', {}, '{}')",
        std::process::id(),
        barca_model::process::local_host()
    ))
    .await;
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert!(result.evicted.is_empty(), "{result:?}");
    assert_eq!(held(&result, "unreferenced"), 3000);
    f.sql("UPDATE runs SET status = 'success' WHERE run_id = 'elsewhere'")
        .await;
    // A run in this process.
    let pin = pin_at("this-process", f.root());
    pin.nodes(["p.py:z".to_string()]);
    assert!(f.gc(MaxSize::Bytes(1), false).await.evicted.is_empty());
    drop(pin);
    assert_eq!(f.gc(MaxSize::Bytes(1), false).await.evicted_files, 1);
    assert!(!f.exists(&old));
}

#[tokio::test]
async fn a_file_another_environment_names_is_not_a_leftover() {
    let f = Fixture::new().await;
    let dev_db = f.root().join(".barca/envs/dev/metadata.db");
    std::fs::create_dir_all(dev_db.parent().unwrap()).unwrap();
    let dev_db = dev_db.display().to_string();
    barca_db::db::init_db(&dev_db).await.unwrap();
    let rel = unnamed(&f, ".barca/envs/dev/artifacts/p.py--a/h1.json", 1000, 3600);
    {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&dev_db).await.unwrap();
        conn.execute(
            "INSERT INTO materializations (node_id, run_hash, artifact_path, artifact_format, \
             artifact_size_bytes, status, created_at) VALUES ('p.py:a', 'h1', ?1, 'json', 1000, \
             'success', '2026-10-01 00:00:00')",
            [rel.as_str()],
        )
        .await
        .unwrap();
    }
    // `barca gc --env default` reads only the default environment's results, but every
    // environment's rows say which files are named.
    let opts = GcOptions {
        max_size: Some(MaxSize::Bytes(1)),
        dry_run: false,
        env: Some(barca_model::config::DEFAULT_ENV.to_string()),
        ..Default::default()
    };
    let result = gc_in(&f.project, MANUAL, MaxSize::Off, &opts)
        .await
        .unwrap();
    assert!(result.evicted.is_empty(), "{result:?}");
    assert!(f.exists(&rel));
}

#[tokio::test]
async fn gc_says_what_holds_the_space_it_cannot_free() {
    let f = Fixture::new().await;
    for (rel, bytes) in [
        (".barca/metadata.db.reset-2026-10-20T00-00-00.000Z", 500_000),
        (".barca/metadata.db.pre-restore", 3000),
        (".barca/backups/2026-10-20T00-00-00Z.db", 2000),
    ] {
        let path = f.root().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, vec![b'x'; bytes]).unwrap();
    }
    let result = f.gc(MaxSize::Bytes(1), true).await;
    assert!(result.evicted.is_empty());
    assert_eq!(held(&result, "db_copies"), 503_000, "{result:?}");
    assert_eq!(held(&result, "backups"), 2000);
    assert!(held(&result, "metadata") > 0);
    assert_eq!(result.held[0].what, "db_copies", "largest first");
    assert!(
        result
            .held
            .iter()
            .all(|h| h.what != "db_copies" || !h.evictable)
    );
}

/// The scratch of `barca evaluate` bounds itself and an evaluation under way reads and writes
/// it: gc does not count it against the limit, report it or delete anything in it.
#[tokio::test]
async fn the_evaluation_scratch_is_not_measured_and_never_evicted() {
    let f = Fixture::new().await;
    let kept = f
        .result("a.py:kept", "h1", 4000, "2026-01-01 00:00:00")
        .await;
    let before = f.gc(MaxSize::Off, true).await;
    let scratch = [
        ".barca/evaluate/g1700000000/artifacts/a.py--out/ab/abcd.json",
        ".barca/evaluate/g1700000000/given/ffff.json",
        ".barca/evaluate/g1700000000/metadata.db",
        ".barca/envs/prod/evaluate/g1700000000/artifacts/a.py--out/ab/abcd.json",
    ];
    for rel in scratch {
        let path = f.root().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, vec![b'x'; 100_000]).unwrap();
    }
    let dry = f.gc(MaxSize::Off, true).await;
    assert_eq!(dry.size_bytes, before.size_bytes, "{dry:?}");
    assert_eq!(dry.budget_before_bytes, before.budget_before_bytes);
    assert_eq!(held(&dry, "other"), held(&before, "other"));
    assert_eq!(held(&dry, "metadata"), held(&before, "metadata"));
    assert_eq!(
        disk_usage_in(&f.project, MaxSize::Off).budget_bytes,
        Some(before.budget_before_bytes)
    );
    // Over a limit the project's own result goes; the scratch stays.
    let result = f.gc(MaxSize::Bytes(1), false).await;
    assert!(!f.exists(&kept), "{result:?}");
    for rel in scratch {
        assert!(f.exists(rel), "{rel} was deleted: {result:?}");
    }
    assert!(
        paths(&result).iter().all(|(_, p)| !p.contains("evaluate")),
        "{result:?}"
    );
    // Only an environment's own `evaluate/`: the name anywhere else is a file like any other.
    assert!(is_evaluate_scratch(
        &f.project.barca,
        &f.project.barca.join("evaluate")
    ));
    assert!(is_evaluate_scratch(
        &f.project.barca,
        &f.project.barca.join("envs/prod/evaluate")
    ));
    for elsewhere in ["sql-cache/evaluate", "envs/evaluate", "artifacts/evaluate"] {
        assert!(!is_evaluate_scratch(
            &f.project.barca,
            &f.project.barca.join(elsewhere)
        ));
    }
}

/// The store check window (#593) lives in the same file as the survey: a survey keeps it, and
/// it is keyed by environment, store URI and storage options.
#[tokio::test]
async fn a_survey_keeps_the_store_checks_and_each_store_has_its_own() {
    let (f, _) = project().await;
    let mut cfg =
        barca_model::config::resolve_with(None, f.root(), barca_model::config::Vars::NONE).unwrap();
    cfg.artifact_root = "s3://bucket/p/default/artifacts".into();
    update_store_checks(&f.project, StoreCheck::of(&cfg, 100), true);
    let mut other = cfg.clone();
    other.storage_options_json = Some(r#"{"s3":{"anon":true}}"#.into());
    update_store_checks(&f.project, StoreCheck::of(&other, 200), true);
    assert_eq!(read_state(&f.project).unwrap().store_checks.len(), 2);
    // Remembering again replaces that store's entry only.
    update_store_checks(&f.project, StoreCheck::of(&cfg, 300), true);
    let checks = read_state(&f.project).unwrap().store_checks;
    assert_eq!(checks.iter().map(|c| c.at).collect::<Vec<_>>(), [200, 300]);

    check_in(
        &f.project,
        MANUAL,
        MaxSize::Bytes(u64::MAX / 2),
        &Own::default(),
        None,
    )
    .await
    .unwrap();
    let state = read_state(&f.project).unwrap();
    assert!(state.surveyed_at > 0);
    assert_eq!(state.store_checks, checks);

    update_store_checks(&f.project, StoreCheck::of(&other, 0), false);
    let left = read_state(&f.project).unwrap().store_checks;
    assert_eq!(left.len(), 1);
    assert!(left[0].same_store(&StoreCheck::of(&cfg, 0)));
}

#[tokio::test]
async fn routine_estimates_advance_only_over_new_rows_and_surveys_correct_reused_paths() {
    let f = Fixture::new().await;
    f.result("p.py:sensor", "same", 100, "2026-10-01").await;
    f.total().await;
    let environments = envs(&f.project);
    estimate(&f.project, &environments, &read_state(&f.project).unwrap())
        .await
        .unwrap();
    let first = read_state(&f.project).unwrap();
    let recorded = first.recorded.get(&f.db).unwrap();
    assert_eq!((recorded.through, recorded.bytes), (1, 100));
    f.result("p.py:sensor", "same", 150, "2026-10-02").await;
    estimate(&f.project, &environments, &read_state(&f.project).unwrap())
        .await
        .unwrap();
    let second = read_state(&f.project).unwrap();
    let recorded = second.recorded.get(&f.db).unwrap();
    assert_eq!((recorded.through, recorded.bytes), (2, 250));
    estimate(&f.project, &environments, &second).await.unwrap();
    assert_eq!(
        read_state(&f.project)
            .unwrap()
            .recorded
            .get(&f.db)
            .unwrap()
            .bytes,
        250
    );
    f.total().await;
    estimate(&f.project, &environments, &read_state(&f.project).unwrap())
        .await
        .unwrap();
    assert_eq!(
        read_state(&f.project)
            .unwrap()
            .recorded
            .get(&f.db)
            .unwrap()
            .bytes,
        150
    );
    // A replaced/truncated database invalidates the old high-water mark.
    f.sql("DELETE FROM materializations").await;
    estimate(&f.project, &environments, &read_state(&f.project).unwrap())
        .await
        .unwrap();
    let reset = read_state(&f.project).unwrap();
    let recorded = reset.recorded.get(&f.db).unwrap();
    assert_eq!((recorded.through, recorded.bytes), (0, 0));
}

/// A scan reads every row once, in id order, across chunks, whatever the ids.
#[tokio::test]
async fn a_scan_reads_every_row_once_across_chunks() {
    let f = Fixture::new().await;
    let n = SCAN_CHUNK * 2 + 7;
    f.sql(&format!(
        "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < {n}) \
         INSERT INTO materializations (node_id, run_hash, status) \
         SELECT 'p.py:a[k=' || i || ']', 'h', 'success' FROM r"
    ))
    .await;
    f.sql("UPDATE materializations SET id = 0 WHERE id = 1")
        .await;
    f.sql("UPDATE materializations SET id = -5 WHERE id = 2")
        .await;
    let ids = scan(&f.db, "node_id", "status = 'success'", |row| {
        Ok(row.get::<i64>(0).unwrap())
    })
    .await
    .unwrap();
    assert_eq!(ids.len(), n);
    assert!(
        ids.windows(2).all(|w| w[0] < w[1]),
        "in id order, once each"
    );
    assert_eq!(ids[..2], [-5, 0]);
}

/// A writer is not held for the whole of a long scan: the lock is let go between chunks. One
/// query over every row held it until the last row, and a server's runs waited that long.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_does_not_wait_for_a_whole_scan() {
    let f = Fixture::new().await;
    let n = SCAN_CHUNK * 3;
    f.sql(&format!(
        "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < {n}) \
         INSERT INTO materializations (node_id, run_hash, status) \
         SELECT 'p.py:a[k=' || i || ']', 'h', 'success' FROM r"
    ))
    .await;
    let db = f.db.clone();
    let (started, scanning_started) = tokio::sync::oneshot::channel();
    let scanning = tokio::spawn(async move {
        let mut started = Some(started);
        let rows = scan(&db, "node_id", "status = 'success'", |_| {
            if let Some(started) = started.take() {
                let _ = started.send(());
            }
            std::thread::sleep(std::time::Duration::from_micros(20));
            Ok(())
        })
        .await
        .unwrap();
        (rows.len(), Instant::now())
    });
    // Observe the first chunk holding the lock; a timer is not evidence that a loaded
    // runtime has started the scan. One writer completing before the scan ends proves
    // the lock was released between chunks. Requiring three writes also orders the final
    // writer against the scan's empty final chunk, which is not the contract under test.
    scanning_started.await.unwrap();
    barca_db::db::create_run(&f.db, "during-scan", "get", "[]", None, Some(1))
        .await
        .unwrap();
    let written = Instant::now();
    let (read, scanned) = scanning.await.unwrap();
    assert!(read >= n);
    assert!(
        written < scanned,
        "the write landed between chunks, before the scan ended"
    );
}

/// A row's file found by the walk is not looked at again: the walk's sizes give the same rows,
/// by path (a survey that plans an eviction) and by the path's digest (a check that only
/// measures, #655).
#[tokio::test]
async fn rows_from_the_walk_are_the_rows_from_the_disk() {
    let (f, _) = project().await;
    let env = &envs(&f.project)[0];
    let walked = walk(&f.project, true);
    let keyed = || {
        walked
            .files
            .iter()
            .map(|(path, bytes, _)| (f.project.key(path), *bytes))
    };
    let by_path = FileSizes::Paths(keyed().collect());
    let by_digest = FileSizes::digests(keyed());
    assert!(by_path.len() > 0);
    assert_eq!(by_digest.len(), by_path.len(), "one entry a file");
    // Every file's size is found by its path, and a path no file has is not.
    for (path, bytes) in keyed() {
        assert_eq!(by_digest.get(&path), Some(bytes));
        assert_eq!(by_path.get(&path), Some(bytes));
    }
    assert_eq!(by_digest.get(Path::new("/no/such/file")), None);
    assert!(matches!(by_digest, FileSizes::Digests(_)));
    let (from_disk, recorded) = rows_of(&f.project, env, None).await.unwrap();
    let view = |rows: &[plan::Row]| -> Vec<(i64, bool, u64)> {
        rows.iter().map(|r| (r.id, r.present, r.bytes)).collect()
    };
    for sizes in [&by_path, &by_digest] {
        let (from_walk, recorded_walk) = rows_of(&f.project, env, Some(sizes)).await.unwrap();
        assert_eq!(view(&from_walk), view(&from_disk));
        assert_eq!(recorded_walk, recorded);
    }
    // A file the walk did not see (written since) is looked at on disk.
    for empty in [
        FileSizes::Paths(HashMap::new()),
        FileSizes::digests(Vec::new()),
    ] {
        let (rows, _) = rows_of(&f.project, env, Some(&empty)).await.unwrap();
        assert_eq!(view(&rows), view(&from_disk));
    }
    // What the rows record is each path once, at its largest size, whatever it is keyed by.
    let mut largest: HashMap<String, u64> = HashMap::new();
    let recorded_rows: Vec<(String, u64)> = scan(
        &f.db,
        "artifact_path, COALESCE(artifact_size_bytes, 0)",
        "status = 'success' AND artifact_path IS NOT NULL AND evicted_at IS NULL",
        |row| {
            Ok((
                row.get::<String>(1).unwrap(),
                row.get::<i64>(2).unwrap_or(0).max(0) as u64,
            ))
        },
    )
    .await
    .unwrap();
    assert!(!recorded_rows.is_empty());
    for (path, bytes) in recorded_rows {
        let size = largest.entry(path).or_default();
        *size = (*size).max(bytes);
    }
    assert_eq!(
        recorded_bytes(&f.db).await.unwrap(),
        largest.values().sum::<u64>()
    );
}

/// Under `serve`'s runtime the check runs on a thread of its own: the event loop's other tasks
/// go on while it blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_blocking_check_leaves_the_event_loop_running() {
    let ticks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ticker = tokio::spawn({
        let ticks = ticks.clone();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    });
    tokio::spawn(off_the_event_loop(async {
        std::thread::sleep(std::time::Duration::from_millis(300));
    }))
    .await
    .unwrap();
    ticker.abort();
    assert!(
        ticks.load(std::sync::atomic::Ordering::Relaxed) >= 10,
        "the ticker ran while the check blocked"
    );
}

/// One survey of a `.barca/` at a time in a process; another one is free to start.
#[test]
fn a_second_survey_of_the_same_cache_waits_for_none() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a/.barca"), dir.path().join("b/.barca"));
    let first = Surveying::start(&a).expect("nothing surveys a yet");
    assert!(Surveying::start(&a).is_none(), "a is being surveyed");
    assert!(Surveying::start(&b).is_some(), "b is another cache");
    drop(first);
    assert!(Surveying::start(&a).is_some());
}

// ─── Metadata trim backoff ──────────────────────────────────────────────────

fn memory(streak: u32, retry_at: u64, base: u64, reason_nothing: bool) -> TrimMemory {
    TrimMemory {
        env: "default".into(),
        at: 0,
        allowance_bytes: 1000,
        streak,
        retry_at,
        base_bytes: base,
        outcome: barca_db::metadata_size::Trimmed {
            before_bytes: base,
            after_bytes: base,
            // `nothing_eligible`: the data is over the share; otherwise it fits and only the
            // file is long.
            used_after_bytes: if reason_nothing { base } else { 0 },
            finished: true,
            vacuum_deferred: !reason_nothing,
            ..Default::default()
        },
    }
}

#[test]
fn the_backoff_doubles_from_a_minute_to_half_an_hour() {
    let minutes: Vec<u64> = (1..=8).map(|n| trim_backoff(n).as_secs() / 60).collect();
    assert_eq!(minutes, [1, 2, 4, 8, 16, 30, 30, 30]);
}

#[test]
fn a_pass_is_skipped_until_the_backoff_ends_or_something_changes() {
    let m = memory(2, 1000, 10_000, true);
    assert!(skip_trim(&m, 10_000, 500, 0, true), "inside the backoff");
    assert!(!skip_trim(&m, 10_000, 1000, 0, true), "the backoff ended");
    assert!(
        skip_trim(&m, 11_000, 500, 0, true),
        "a tenth of growth is not material"
    );
    assert!(
        !skip_trim(&m, 11_001, 500, 0, true),
        "the file and its log grew by a tenth"
    );
    assert!(
        !skip_trim(&memory(0, 1000, 10_000, true), 10_000, 500, 0, true),
        "nothing freed: no streak"
    );
    // Runs that finished matter for `nothing_eligible`, not for a deferred VACUUM.
    assert!(!skip_trim(&m, 10_000, 500, RUNS_UNTIL_RETRY, true));
    let deferred = memory(2, 1000, 10_000, false);
    assert!(skip_trim(&deferred, 10_000, 500, RUNS_UNTIL_RETRY, true));
    // A CLI command is not held back by a server's wait for `barca gc`.
    assert!(!skip_trim(&deferred, 10_000, 500, 0, false));
}

/// A database of 8 MB over a 2 MB share, whose one big run report is kept: nothing in it is
/// eligible, and only a VACUUM could change its size.
async fn over_its_share() -> (Fixture, Vec<EnvDb>) {
    let f = Fixture::new().await;
    {
        let _g = barca_db::db::db_guard().await;
        let (_h, conn) = barca_db::db::open_conn(&f.db).await.unwrap();
        conn.execute(
            "INSERT INTO runs (run_id, command, files, status, outcome_json) \
             VALUES ('big', 'get', 'p.py', 'success', zeroblob(8000000))",
            (),
        )
        .await
        .unwrap();
    }
    let envs = envs(&f.project);
    (f, envs)
}

/// The default share of a 20 MB limit: 10% of it.
const ALLOWANCE: u64 = 2_000_000;
const BUDGET: Option<Duration> = Some(Duration::from_secs(5));

fn remembered(f: &Fixture) -> TrimMemory {
    let state = read_state(&f.project).unwrap();
    state
        .metadata_trim
        .values()
        .next()
        .cloned()
        .expect("a remembered pass")
}

#[tokio::test]
async fn a_budgeted_pass_never_runs_vacuum_and_backs_off_until_gc() {
    let (f, envs) = over_its_share().await;
    let size = || std::fs::metadata(&f.db).unwrap().len();
    let before = size();
    // `[cache] metadata_max_size` (#1082) is the trim's allowance: with a 50 MB share the 8 MB
    // database fits, and no pass runs. (Here, not in a test of its own: a pass takes the
    // process's metadata lock, which this test needs free.)
    let limits = |share: Option<MaxSize>| Limits {
        max_size: MaxSize::Bytes(20_000_000),
        metadata_max_size: share,
        pack_small: true,
    };
    let fifty = limits(Some(MaxSize::Bytes(50_000_000)));
    check_in(&f.project, MANUAL, fifty, &Own::default(), None)
        .await
        .unwrap();
    let passes = read_state(&f.project).map_or(0, |s| s.metadata_trim.len());
    assert_eq!(
        passes, 0,
        "a database within its configured share is not trimmed"
    );
    assert_eq!(
        limits(None).metadata_allowance(&f.project.barca, Some(20_000_000)),
        ALLOWANCE
    );
    assert_eq!(
        limits(Some(MaxSize::Off)).metadata_allowance(&f.project.barca, Some(20_000_000)),
        u64::MAX,
        "off: no share"
    );
    trim_metadata(
        &f.project,
        &envs,
        ALLOWANCE,
        BUDGET,
        true,
        &Default::default(),
    )
    .await;
    let first = remembered(&f);
    assert!(
        !first.outcome.vacuumed && first.outcome.vacuum_deferred,
        "{first:?}"
    );
    assert_eq!(
        first.report(first.allowance_bytes).reason.as_deref(),
        Some("nothing_eligible")
    );
    assert_eq!((first.streak, size() >= before), (1, true));
    // Skipped inside the backoff, with the lock held by someone else: the check takes none.
    let held = barca_db::db::db_guard().await;
    tokio::time::timeout(
        Duration::from_secs(2),
        trim_metadata(
            &f.project,
            &envs,
            ALLOWANCE,
            BUDGET,
            true,
            &Default::default(),
        ),
    )
    .await
    .expect("a skipped check must not wait for the database lock");
    drop(held);
    assert_eq!(
        remembered(&f),
        first,
        "the skipped check did not run a pass"
    );
    // The backoff and the outcome survive a survey, a dry run and a real `barca gc`.
    f.gc(MaxSize::Bytes(20_000_000), true).await;
    assert_eq!(remembered(&f), first, "a dry run surveys");
    f.gc(MaxSize::Bytes(20_000_000), false).await;
    let after_gc = remembered(&f);
    // `barca gc` is not skipped: it ran the VACUUM, found nothing to clear, and the streak grew.
    assert!(after_gc.outcome.vacuumed, "{after_gc:?}");
    assert_eq!(
        after_gc.report(after_gc.allowance_bytes).reason.as_deref(),
        Some("nothing_eligible")
    );
    assert_eq!(after_gc.streak, 2);
    assert!(after_gc.retry_at > now_secs());
    // Status reads the pass against the share in effect now.
    let default = disk_usage_in(&f.project, MaxSize::Bytes(20_000_000));
    assert_eq!(default.metadata_trim[0].allowance_bytes, ALLOWANCE);
    let raised = disk_usage_in(&f.project, fifty);
    assert_eq!(raised.metadata_trim[0].allowance_bytes, 50_000_000);
    assert_eq!(
        raised.metadata_trim[0].reason, None,
        "within the raised share"
    );
}

/// A deploy's older generations must not be forgotten when an active reader releases them.
#[tokio::test]
async fn checkpoint_revisits_old_generations_when_busy_run_protections_change() {
    let f = Fixture::new().await;
    std::fs::write(
        f.root().join("p.py"),
        "from barca import asset\n@asset()\ndef a(): return 1\n",
    )
    .unwrap();
    let old = f
        .result("p.py:a", "old-deploy", 4096, "2026-01-01 00:00:00")
        .await;
    let current = f
        .result("p.py:a", "new-deploy", 4096, "2026-02-01 00:00:00")
        .await;
    let reader = pin_at("old-reader", f.root());
    reader.nodes(["p.py:a".to_string()]);
    reader.run_hashes([&"old-deploy".to_string()]);
    let busy = pin_at("continuous-backlog", f.root());
    busy.nodes(["p.py:a".to_string()]);
    let first = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &Own::default(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.evicted_files, 0);
    assert!(f.exists(&old) && f.exists(&current));
    let stuck = read_state(&f.project).unwrap();
    drop(reader);
    let manual = f.gc(MaxSize::Bytes(1), true).await;
    assert!(manual.evicted.iter().any(|e| e.path == old));
    // Restore a checkpoint's stuck evidence: a CLI dry-run must not hide the repro by surveying.
    write_state(&f.project, &stuck);
    let periodic = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &Own::default(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        periodic.evicted_files, 1,
        "periodic must revisit the old backlog while another run stays busy"
    );
    assert!(!f.exists(&old) && f.exists(&current));
}

#[tokio::test]
async fn pressure_accounts_for_protections_and_unfinished_backlog() {
    let (f, _) = project().await;
    let envs = envs(&f.project);
    let surveyed = survey(&f.project, &envs).await.unwrap();
    let protect = Protections {
        manual_known: true,
        ..Default::default()
    };
    let plan = plan::plan(
        surveyed.total,
        &surveyed.rows,
        &surveyed.leftovers,
        &protect,
        Goal::DownTo { target: 0 },
    );
    let mut pressure = GcPressure::planned(&plan, surveyed.total, None);
    let expected = plan.bytes();
    let done = delete(plan, &envs, Some(Instant::now()), |_| false).await;
    pressure.finish(done.evicted.len(), 0, Some(1));
    assert_eq!(pressure.pending_bytes, expected);
    assert_eq!(pressure.evicted_files, 0);
    assert_eq!(
        pressure.protected_bytes + pressure.evictable_bytes,
        pressure.budget_bytes
    );
    assert_eq!(
        pressure.protected_by_reason.values().sum::<u64>(),
        pressure.protected_bytes
    );
    // A budget-exhausted pass never hides the older backlog from the next checkpoint.
    let periodic = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &Own::default(), None)
        .await
        .unwrap()
        .unwrap();
    assert!(periodic.evicted_files > 0);
    let result = f.gc(MaxSize::Bytes(1), true).await;
    assert_eq!(result.pressure.budget_bytes, result.budget_after_bytes);
    assert_eq!(
        result.pressure.overshoot_bytes,
        result.budget_after_bytes.saturating_sub(1)
    );
    assert_eq!(
        result.pressure.protected_bytes + result.pressure.evictable_bytes,
        result.budget_after_bytes
    );
}

#[tokio::test]
async fn checkpoint_sweeps_predeploy_backlog_and_unrelated_current_results_while_busy() {
    let f = Fixture::new().await;
    std::fs::write(
        f.root().join("p.py"),
        "from barca import asset\n@asset()\ndef a(): return 1\n@asset()\ndef b(): return 2\n",
    )
    .unwrap();
    let mut older = Vec::new();
    for generation in 0..16 {
        older.push(
            f.result(
                "p.py:a",
                &format!("deploy-{generation}"),
                4096,
                "2026-01-01 00:00:00",
            )
            .await,
        );
    }
    let current = f
        .result("p.py:a", "active-generation", 4096, "2026-02-01 00:00:00")
        .await;
    let unrelated = f
        .result("p.py:b", "unrelated", 4096, "2026-02-01 00:00:00")
        .await;
    let busy = pin_at("always-active", f.root());
    busy.nodes(["p.py:a".into()]);
    busy.run_hashes([&"active-generation".to_string()]);
    let predicted = f.gc(MaxSize::Bytes(1), true).await;
    assert_eq!(predicted.evicted_files, 17);
    assert_eq!(
        predicted.pressure.protected_by_reason["read_write_or_pin"],
        4096
    );
    let periodic = check_in(&f.project, MANUAL, MaxSize::Bytes(1), &Own::default(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(periodic.evicted_files, predicted.evicted_files);
    assert!(older.iter().all(|path| !f.exists(path)));
    assert!(!f.exists(&unrelated));
    assert!(f.exists(&current));
}

/// Barca used to give each partition a directory of its own and left it behind, empty, when its
/// results were evicted: 200k partitions left 200k directories nothing ever removed. `barca gc`
/// removes an artifact directory that has been empty for [`EMPTY_DIR_GRACE`]; it keeps one
/// emptied more recently (a writer may be about to fill it), one that holds anything, and the
/// artifact tree itself. A dry run removes nothing.
#[tokio::test]
async fn gc_removes_artifact_directories_left_empty() {
    let f = Fixture::new().await;
    let art = f.root().join(".barca/artifacts");
    let age = |path: &Path, ago: u64| {
        std::fs::File::open(path)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(ago))
            .unwrap();
    };
    let old_partition = art.join("p.py--leaf_k_a");
    let old_shard = art.join("p.py--leaf/ab");
    let fresh = art.join("p.py--leaf_k_b");
    for dir in [&old_partition, &old_shard, &fresh] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let kept = f
        .result("p.py:kept", "cd01", 10, "2026-01-01 00:00:00")
        .await;
    let grace = EMPTY_DIR_GRACE.as_secs();
    age(&old_partition, grace + 60);
    age(&old_shard, grace + 60);
    age(&art.join("p.py--leaf"), grace + 60);
    age(f.root().join(&kept).parent().unwrap(), grace + 60);
    age(&art, grace + 60);

    f.gc(MaxSize::Off, true).await;
    assert!(
        old_partition.exists() && old_shard.exists(),
        "a dry run removes nothing"
    );

    f.gc(MaxSize::Off, false).await;
    assert!(!old_partition.exists());
    assert!(!old_shard.exists());
    // Its shard's removal just changed it: it goes at a later pass.
    assert!(art.join("p.py--leaf").exists());
    assert!(
        fresh.exists(),
        "emptied within the grace: a writer may be about to use it"
    );
    assert!(f.exists(&kept));
    assert!(art.is_dir(), "the artifact tree itself stays");
}

// The pack pass (`gc/packs.rs`).
#[cfg(test)]
mod packs;

#[test]
fn pinned_run_hashes_are_held_as_digests_and_read_back_as_given() {
    // #655: a run pins the run hash of every step it decides, 400,000 of them for 200,000
    // keys of two nodes, to its end. A SHA-256 in lowercase hex is held as its 32 bytes.
    let sha =
        |i: u32| barca_model::hash::hex(&[i.to_le_bytes().as_slice(), &[0xabu8; 28]].concat());
    let mut hashes = RunHashes::default();
    for i in 0..1000 {
        hashes.insert(&sha(i));
        hashes.insert(&sha(i));
    }
    assert_eq!(hashes.digests.len(), 1000);
    assert!(hashes.other.is_empty(), "a run hash was kept as a string");
    // Anything else is kept as it is: not hex, not lowercase, not 64 digits.
    let odd = [
        "hc".to_string(),
        String::new(),
        sha(1).to_uppercase(),
        format!("{}g", &sha(1)[..63]),
        sha(1)[..62].to_string(),
        format!("{}00", sha(1)),
    ];
    for hash in &odd {
        hashes.insert(hash);
        hashes.insert(hash);
    }
    assert_eq!(hashes.digests.len(), 1000);
    assert_eq!(hashes.other.len(), odd.len());
    let mut back: Vec<String> = hashes.iter().collect();
    back.sort();
    let mut given: Vec<String> = (0..1000).map(sha).chain(odd).collect();
    given.sort();
    assert_eq!(back, given);

    // Another run in the process is held by them as before.
    let root = std::path::Path::new("/pinned-run-hashes-test");
    let pin = pin_at("r1", root);
    pin.run_hashes([&sha(5), &"plain".to_string()]);
    let held = pinned_except(root, None);
    assert!(held.run_hashes.contains(&sha(5)));
    assert!(held.run_hashes.contains("plain"));
    assert_eq!(held.run_hashes.len(), 2);
    // Not by itself.
    assert!(pinned_except(root, Some(pin.id)).run_hashes.is_empty());
}

/// The walk of a check that only measures holds no path: each artifact file's size by the
/// digest of its path, and the same totals as the walk an eviction is planned from (#655).
#[tokio::test]
async fn a_measuring_walk_keeps_a_size_for_each_file_and_no_path() {
    let (f, _) = project().await;
    let listed = walk(&f.project, true);
    let measured = walk_sizes(&f.project);
    assert!(!listed.files.is_empty());
    assert!(listed.sizes.is_none());
    assert!(measured.files.is_empty(), "a measuring walk kept paths");
    let sizes = measured.sizes.as_ref().expect("the sizes it measures by");
    assert_eq!(sizes.len(), listed.files.len());
    for (path, bytes, _) in &listed.files {
        let key = f.project.key(path);
        assert_eq!(
            sizes.get(&path_digest(key.as_os_str().as_encoded_bytes())),
            Some(bytes)
        );
    }
    assert_eq!(measured.artifacts, listed.artifacts);
    assert_eq!(measured.other, listed.other);
    assert_eq!(measured.outside, listed.outside);
    assert_eq!(measured.empty_dirs, listed.empty_dirs);
    assert_eq!(measured.moved_aside.len(), listed.moved_aside.len());
    // 16 bytes of digest and 8 of size a file, whatever the length of its path.
    assert_eq!(std::mem::size_of::<(PathDigest, u64)>(), 24);
}
