use super::*;
use barca_compile::dispatch::{self, OutputRef};
use std::collections::HashSet;
use std::time::Instant;

/// A run that executed `a`, `part[k=1]` and `part[k=2]`, found `cached` in the cache, and
/// saw `bad` fail.
struct Fixture {
    unrecorded: HashSet<String>,
    outputs: HashMap<String, OutputRef>,
    failures: Vec<dispatch::StepFailure>,
    cached: HashSet<String>,
    run_hashes: HashMap<String, String>,
    empty: HashMap<String, String>,
    attempts: HashMap<String, u32>,
    timings: HashMap<String, (Option<f64>, Option<u64>)>,
    rows: HashMap<String, u64>,
    sink_seconds: HashMap<String, f64>,
}

const EXECUTED: [&str; 3] = ["f.py:a", "f.py:part[k=1]", "f.py:part[k=2]"];

fn no_clocks() -> HashMap<String, (f64, f64)> {
    HashMap::new()
}

/// A `get` of everything in `f.py`, started at `started`.
fn at(started: std::time::SystemTime, clocks: &HashMap<String, (f64, f64)>) -> TelemetryRun<'_> {
    static NONE: std::sync::LazyLock<HashSet<String>> = std::sync::LazyLock::new(HashSet::new);
    static FILES: std::sync::LazyLock<Vec<String>> =
        std::sync::LazyLock::new(|| vec!["f.py".to_string()]);
    TelemetryRun {
        started,
        clocks,
        skipped: &NONE,
        files: &FILES,
        env: None,
    }
}

fn oref(node: &str) -> OutputRef {
    OutputRef {
        path: format!(".barca/artifacts/{node}/h.json"),
        format: "json".to_string(),
        size_bytes: 2,
        elapsed_seconds: Some(0.5),
        content_hash: None,
    }
}

impl Fixture {
    fn new() -> Self {
        let mut outputs = HashMap::new();
        let mut run_hashes = HashMap::new();
        for node in EXECUTED.iter().chain(&["f.py:cached", "f.py:bad"]) {
            run_hashes.insert(node.to_string(), format!("hash-{node}"));
            if *node != "f.py:bad" {
                outputs.insert(node.to_string(), oref(node));
            }
        }
        Self {
            // The terminal writer is handed every step: the recorder wrote none.
            unrecorded: outputs.keys().cloned().collect(),
            outputs,
            failures: vec![dispatch::StepFailure {
                node_id: "f.py:bad".to_string(),
                error: dispatch::StepError {
                    error_type: "WorkerError".to_string(),
                    message: "boom".to_string(),
                    traceback: String::new(),
                    phase: None,
                    attempts: 1,
                    started_unix_ns: None,
                    elapsed_seconds: None,
                },
            }],
            cached: HashSet::from(["f.py:cached".to_string()]),
            run_hashes,
            empty: HashMap::new(),
            attempts: HashMap::new(),
            timings: HashMap::new(),
            rows: HashMap::new(),
            sink_seconds: HashMap::new(),
        }
    }

    fn ledger<'a>(&'a self, run_id: &'a str) -> RunLedger<'a> {
        RunLedger {
            run_id,
            status: "failed",
            command: "get",
            files: db::encode_files(&["f.py".to_string()]),
            target: None,
            job: "f.py:a",
            steps_total: 5,
            steps_executed: 4,
            steps_cached: 1,
            elapsed: 1.5,
            all_outputs: &self.outputs,
            unwritten: &[],
            unrecorded: &self.unrecorded,
            batches: &self.empty,
            all_failures: &self.failures,
            all_sinks: &self.empty,
            sink_publications: &[],
            all_attempts: &self.attempts,
            all_timings: &self.timings,
            all_rows: &self.rows,
            all_sink_seconds: &self.sink_seconds,
            cached_node_ids: &self.cached,
            touched: &[],
            plan_reasons: None,
            resolution: None,
            task_skips: &[],
            worker_failures: &[],
            run_hashes: &self.run_hashes,
            components: &self.empty,
            output_hashes: &self.empty,
            store_paths: &self.empty,
            cost_snapshot: &[],
        }
    }

    /// The row the recorder would write for `node` when it finishes.
    fn row(&self, node: &str) -> NewMaterialization {
        let artifact = serde_json::json!({
            "path": self.outputs[node].path, "format": "json", "size_bytes": 2,
            "elapsed_seconds": 0.5,
        });
        NewMaterialization::from_artifact(node, &self.run_hashes[node], &artifact, 1)
    }
}

async fn fresh_db(dir: &tempfile::TempDir, name: &str) -> String {
    let db_path = dir.path().join(name).to_string_lossy().to_string();
    db::init_db(&db_path).await.unwrap();
    db_path
}

/// Every materialization row as `(run_id, node_id, status)`, sorted.
async fn rows(db_path: &str) -> Vec<(String, String, String)> {
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await.unwrap();
    let mut found = conn
        .query(
            "SELECT COALESCE(run_id, ''), node_id, status FROM materializations",
            (),
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    while let Some(row) = found.next().await.unwrap() {
        out.push((
            row.get::<String>(0).unwrap(),
            row.get::<String>(1).unwrap(),
            row.get::<String>(2).unwrap(),
        ));
    }
    out.sort();
    out
}

/// What one complete write of the fixture's run looks like: each executed step once, the
/// failure once, and nothing for the cache hit.
fn complete(run_id: &str) -> Vec<(String, String, String)> {
    let mut want: Vec<_> = EXECUTED
        .iter()
        .map(|n| (run_id.to_string(), n.to_string(), "success".to_string()))
        .collect();
    want.push((
        run_id.to_string(),
        "f.py:bad".to_string(),
        "failed".to_string(),
    ));
    want.sort();
    want
}

async fn run_record(db_path: &str, run_id: &str) -> db::RunRecord {
    db::get_recent_runs(db_path, 100)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.run_id == run_id)
        .expect("run row")
}

async fn owner_marker(db_path: &str, run_id: &str) -> Option<std::path::PathBuf> {
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await.unwrap();
    let mut rows = conn
        .query("SELECT owner FROM runs WHERE run_id = ?1", [run_id])
        .await
        .unwrap();
    let owner = rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<String>(0)
        .unwrap();
    barca_db::run_owner::token_of(&owner).map(|token| {
        std::path::Path::new(db_path)
            .parent()
            .unwrap()
            .join("run-owners")
            .join(format!("{token}.fifo"))
    })
}

#[tokio::test]
async fn published_sinks_update_a_recorded_row_after_its_output_reference_is_released() {
    let dir = tempfile::tempdir().unwrap();
    let path = fresh_db(&dir, "m.db").await;
    let mut fx = Fixture::new();
    let node = "f.py:a";
    let row = fx.row(node);
    fx.outputs.remove(node);
    fx.unrecorded.remove(node);
    let published = r#"[{"status":"ok","path":"out.json"}]"#;
    let sinks = HashMap::from([(node.to_owned(), published.to_owned())]);
    let mut ledger = fx.ledger("r1");
    ledger.unwritten = std::slice::from_ref(&row);
    ledger.all_sinks = &sinks;
    persist_run(&path, &ledger).await.unwrap();
    let _guard = db::db_guard().await;
    let (_db, conn) = db::open_conn(&path).await.unwrap();
    let mut rows = conn
        .query(
            "SELECT sinks_json FROM materializations WHERE run_id = 'r1' AND node_id = ?1",
            [node],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        published
    );
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn cancellation_status_write_errors_retain_the_owner_and_previous_status() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    db::create_run(&db_path, "earlier", "get", "[]", None, Some(1))
        .await
        .unwrap();
    db::finish_run(&db_path, "earlier", "cancelled", 0, 0, 0.1)
        .await
        .unwrap();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(1))
        .await
        .unwrap();
    let marker = owner_marker(&db_path, "r1").await;
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("CREATE UNIQUE INDEX status_fault ON runs(status)", ())
            .await
            .unwrap();
    }
    assert!(
        db::finish_run(&db_path, "r1", "cancelled", 0, 0, 0.1)
            .await
            .is_err()
    );
    assert_eq!(run_record(&db_path, "r1").await.status, "running");
    if let Some(marker) = &marker {
        assert!(marker.exists());
    }
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX status_fault", ()).await.unwrap();
    }
    db::finish_run(&db_path, "r1", "cancelled", 0, 0, 0.1)
        .await
        .unwrap();
    assert_eq!(run_record(&db_path, "r1").await.status, "cancelled");
    if let Some(marker) = &marker {
        assert!(!marker.exists());
    }
    assert!(
        db::finish_run(&db_path, "missing", "cancelled", 0, 0, 0.1)
            .await
            .is_err()
    );
}

/// A run requeued and resumed on new code keeps its run id (#794): a step the earlier
/// attempt finished under its old run hash is recorded again under the new one, at the
/// recorder and at the end of the run, and the run's artifact is the new attempt's.
#[tokio::test]
async fn a_resumed_attempt_records_steps_under_their_new_run_hash() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let old = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    // The attempt the restart stopped.
    assert_eq!(
        record_steps(
            &db_path,
            "r1",
            &[old.row("f.py:a"), old.row("f.py:part[k=1]")]
        )
        .await
        .unwrap(),
        2
    );
    // The resumed attempt, planned under new definitions.
    let mut new = Fixture::new();
    for (node, hash) in new.run_hashes.iter_mut() {
        *hash = format!("new-{node}");
    }
    for (node, out) in new.outputs.iter_mut() {
        out.path = format!(".barca/artifacts/{node}/new.json");
    }
    assert_eq!(
        record_steps(&db_path, "r1", &[new.row("f.py:a")])
            .await
            .unwrap(),
        1,
        "a step re-executed under a new run hash is recorded"
    );
    assert_eq!(
        record_steps(&db_path, "r1", &[new.row("f.py:a")])
            .await
            .unwrap(),
        0,
        "the same run hash is still recorded once"
    );
    persist_run(&db_path, &new.ledger("r1")).await.unwrap();

    let mut got = Vec::new();
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        let mut found = conn
            .query(
                "SELECT node_id, run_hash FROM materializations WHERE run_id = 'r1' \
                     AND status = 'success' ORDER BY node_id, id",
                (),
            )
            .await
            .unwrap();
        while let Some(row) = found.next().await.unwrap() {
            got.push((row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap()));
        }
    }
    let pair = |n: &str, h: &str| (n.to_string(), h.to_string());
    assert_eq!(
        got,
        [
            pair("f.py:a", "hash-f.py:a"),
            pair("f.py:a", "new-f.py:a"),
            pair("f.py:part[k=1]", "hash-f.py:part[k=1]"),
            pair("f.py:part[k=1]", "new-f.py:part[k=1]"),
            pair("f.py:part[k=2]", "new-f.py:part[k=2]"),
        ]
    );
    assert_eq!(
        db::run_artifact(&db_path, "r1", "f.py:part[k=1]")
            .await
            .unwrap()
            .map(|(path, _)| path),
        Some(".barca/artifacts/f.py:part[k=1]/new.json".to_string())
    );
}

#[tokio::test]
async fn a_failed_success_row_cannot_finalize_a_partial_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    db::create_run(&db_path, "earlier", "get", "[]", None, Some(1))
        .await
        .unwrap();
    record_steps(&db_path, "earlier", &[fx.row("f.py:a")])
        .await
        .unwrap();
    db::finish_run(&db_path, "earlier", "success", 1, 0, 0.1)
        .await
        .unwrap();
    let marker = owner_marker(&db_path, "r1").await;
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute(
            "CREATE UNIQUE INDEX unique_node_fault ON materializations(node_id)",
            (),
        )
        .await
        .unwrap();
    }
    assert!(persist_run(&db_path, &fx.ledger("r1")).await.is_err());
    if let Some(marker) = &marker {
        assert!(marker.exists());
    }
    assert_eq!(
        rows(&db_path).await,
        [(
            "earlier".to_string(),
            "f.py:a".to_string(),
            "success".to_string()
        )]
    );
    let mid = run_record(&db_path, "r1").await;
    assert_eq!(
        (mid.status.as_str(), mid.steps_executed, mid.finished_at),
        ("running", 0, None)
    );
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX unique_node_fault", ())
            .await
            .unwrap();
    }
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await.len(), complete("r1").len() + 1);
    assert_eq!(run_record(&db_path, "r1").await.status, "failed");
    if let Some(marker) = &marker {
        assert!(!marker.exists());
    }
}

#[tokio::test]
async fn a_failed_failure_row_rolls_back_new_success_rows_and_terminal_status() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    persist_run(&db_path, &fx.ledger("earlier")).await.unwrap();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    // Already acknowledged progress survives terminal rollback.
    record_steps(&db_path, "r1", &[fx.row("f.py:a")])
        .await
        .unwrap();
    let before = rows(&db_path).await;
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("CREATE UNIQUE INDEX unique_failure_fault ON materializations(status) WHERE status = 'failed'", ()).await.unwrap();
    }
    assert!(persist_run(&db_path, &fx.ledger("r1")).await.is_err());
    assert_eq!(rows(&db_path).await, before);
    let mid = run_record(&db_path, "r1").await;
    assert_eq!(
        (mid.status.as_str(), mid.steps_executed, mid.finished_at),
        ("running", 1, None)
    );
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX unique_failure_fault", ())
            .await
            .unwrap();
    }
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await.len(), 2 * complete("r1").len());
}

#[tokio::test]
async fn upload_receipts_preserve_worker_hashes_and_fill_ordinary_outputs() {
    let recorder = StepRecorder {
        notes: Notes::default(),
        receipts: ReceiptLog::default(),
        plan: tokio::sync::watch::channel(None).0,
        stop: CancellationToken::new(),
        abort: Some(CancellationToken::new()),
        // A task that never ran: its sender is gone.
        rows_done: Some(tokio::sync::oneshot::channel().1),
        early: Arc::default(),
        wake: None,
        task: Some(tokio::spawn(async {})),
        busy: Arc::new(AtomicU64::new(0)),
    };
    let fx = Fixture::new();
    let mut sensor = fx.row("f.py:a");
    sensor.output_hash = Some("worker-sensor-hash".to_string());
    recorder.after_upload(sensor, "s3://store/sensor".to_string())(Some(
        "later-local-file-hash".to_string(),
    ));
    let Note::Step(saved) = recorder.notes.held().remove(0) else {
        panic!("a step with nothing to upload is recorded as it is");
    };
    assert_eq!(saved.path, "s3://store/sensor");
    assert_eq!(saved.output_hash.as_deref(), Some("worker-sensor-hash"));

    recorder.after_upload(fx.row("f.py:a"), "s3://store/asset".to_string())(Some(
        "confirmed-asset-hash".to_string(),
    ));
    let Note::Step(saved) = recorder.notes.held().remove(0) else {
        panic!("a step with nothing to upload is recorded as it is");
    };
    assert_eq!(saved.path, "s3://store/asset");
    assert_eq!(saved.output_hash.as_deref(), Some("confirmed-asset-hash"));
    recorder.finish().await.1.unwrap();
}

/// #1006: a step is recorded when it is computed, at its store location and behind a
/// pending upload; the store's receipt clears the pending upload and fills a digest the
/// producer did not give. A run killed in between has the row and owes the upload.
#[tokio::test]
async fn a_computed_step_is_recorded_before_its_upload_is_confirmed() {
    let fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let store = "s3://store/a.json".to_string();
    let run_hash = fx.run_hashes["f.py:a"].clone();
    let owed = barca_db::pending_uploads::PendingUpload {
        store_path: store.clone(),
        node_id: "f.py:a".to_string(),
        run_hash: Some(run_hash.clone()),
        run_id: Some("r1".to_string()),
        local_path: "/local/a.json".to_string(),
        error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
    };
    let mut row = fx.row("f.py:a");
    row.path = store.clone();
    row.output_hash = None;
    let until = barca_model::process::Until::done;
    record_notes(
        &db_path,
        "r1",
        &[Note::Owed(row, owed)],
        None,
        until(),
        None,
    )
    .await
    .unwrap();
    // Computed: the row is there, and the upload is owed.
    assert_eq!(rows(&db_path).await.len(), 1);
    let pending = barca_db::pending_uploads::list(&db_path).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].store_path, store);
    // Confirmed: nothing is owed, and the receipt's digest is the row's.
    let receipt = Note::Confirmed(store.clone(), Some("received".to_string()));
    record_notes(&db_path, "r1", &[receipt], None, until(), None)
        .await
        .unwrap();
    assert!(
        barca_db::pending_uploads::list(&db_path)
            .await
            .unwrap()
            .is_empty()
    );
    let cache = db::CacheReader::open(&db_path).await.unwrap();
    assert_eq!(
        db::confirmed_object(&cache, "f.py:a", &run_hash).await,
        Some((store, "received".to_string()))
    );
}

/// A configuration whose store is a directory in `dir`, and the real `barca._state`
/// helper from this checkout. `outage` makes every backup upload fail while it exists, and
/// `slow` makes it wait.
fn backup_test_config(
    dir: &tempfile::TempDir,
) -> (barca_model::config::ResolvedConfig, std::path::PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../python")
        .canonicalize()
        .unwrap();
    let root = dir.path();
    let runner = root.join("state_runner.py");
    std::fs::write(
        &runner,
        format!(
            r#"
import signal, sys, time
from pathlib import Path
sys.path.insert(0, {source:?})
from barca import _state, _lifeline
root = Path({root:?})
original = _state.backup
def backup(*args):
    with (root / 'attempts').open('a') as f:
        f.write(str(time.monotonic()) + '\n')
    if (root / 'outage').exists():
        raise OSError('test store unavailable')
    while (root / 'slow').exists():
        time.sleep(0.01)
    return original(*args)
_state.backup = backup
sys.argv = sys.argv[2:]
signal.signal(signal.SIGTERM, _state._stop)
_lifeline.watch()
sys.exit(_state.main())
"#,
            source = source.to_string_lossy(),
            root = root.to_string_lossy(),
        ),
    )
    .unwrap();
    let python = root.join("python");
    std::fs::write(
        &python,
        format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", runner.display()),
    )
    .unwrap();
    std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
    // Run the new script once before a test uses it: macOS assesses a newly written
    // executable on its first exec, which made the first backup start about 150ms late.
    // Without arguments it prints its usage and exits. Another test's child, forked while the
    // script was open for writing, holds it open until it execs, and the kernel refuses to run
    // a file open for writing ("Text file busy", #1263): wait that moment out here, so no later
    // start of the script meets it.
    let mut tries = 0;
    loop {
        match barca_proc::helper_proc::output_std(&mut std::process::Command::new(&python)) {
            Ok(_) => break,
            Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && tries < 200 => {
                tries += 1;
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            Err(e) => panic!("{}: {e}", python.display()),
        }
    }
    let mut cfg =
        barca_model::config::resolve_with(None, root, barca_model::config::Vars::NONE).unwrap();
    cfg.db_path = root.join("meta/metadata.db").to_string_lossy().into_owned();
    cfg.backup_uri = Some(root.join("store").to_string_lossy().into_owned());
    cfg.backup_interval =
        barca_model::config::BackupInterval(Some(std::time::Duration::from_millis(250)));
    std::fs::create_dir_all(root.join("meta")).unwrap();
    std::fs::create_dir_all(root.join("store")).unwrap();
    (cfg, python)
}

fn backups_in(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| barca_store::backup::is_backup_name(n))
        .collect();
    names.sort();
    names
}

/// A checkpoint that admission skips (the interval since the last attempt has not passed)
/// leaves the progress it found dirty: once admission is due, a later checkpoint backs the
/// same rows up without a new one arriving.
///
/// No wall-clock race: the interval is an hour, so every checkpoint is refused until the
/// test makes admission due by back-dating the attempt stamp the cadence gate reads.
#[tokio::test]
async fn skipped_checkpoints_keep_progress_dirty_until_admission_is_due() {
    let dir = tempfile::tempdir().unwrap();
    let (mut cfg, python) = backup_test_config(&dir);
    cfg.backup_interval =
        barca_model::config::BackupInterval(Some(std::time::Duration::from_secs(3600)));
    db::init_db(&cfg.db_path).await.unwrap();
    db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(1))
        .await
        .unwrap();
    barca_store::backup::take(
        &python,
        &cfg,
        Some("r1"),
        barca_model::process::Until::done(),
    )
    .await
    .unwrap();
    let local = cfg.local_backup_dir();
    assert_eq!(backups_in(&local).len(), 1);
    // Every admission attempt opens (and creates) the lock file before it checks the
    // cadence, and a checkpoint attempts admission only with unbacked progress. Its
    // reappearance proves a checkpoint saw the new row and was refused.
    let lock = local.join(".admission.lock");
    std::fs::remove_file(&lock).unwrap();
    let recorder = StepRecorder::start_with_intervals(
        cfg.db_path.clone(),
        "r1".into(),
        Some(BackupCheckpoints {
            python,
            cfg: cfg.clone(),
            cancel: CancellationToken::new(),
        }),
        std::time::Duration::from_millis(10),
        std::time::Duration::from_millis(20),
    );
    recorder.record(Fixture::new().row("f.py:a"));
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !lock.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("no checkpoint attempted admission for the recorded row");
    assert_eq!(
        backups_in(&local).len(),
        1,
        "a refused checkpoint took a copy"
    );
    // Make admission due: the last attempt was an interval ago. Replaced atomically,
    // as admission writes it, so a checkpoint never reads half a stamp.
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .saturating_sub(std::time::Duration::from_secs(3600))
        .as_nanos();
    std::fs::write(local.join(".last-attempt.test"), stamp.to_string()).unwrap();
    std::fs::rename(
        local.join(".last-attempt.test"),
        local.join(".last-attempt"),
    )
    .unwrap();
    // No further rows arrive after the skipped checkpoints. The original row must
    // still cause a backup, rather than having been marked covered.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while backups_in(&local).len() < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("skipped checkpoint incorrectly cleared dirty progress");
    recorder.finish().await.1.unwrap();
}

/// The minute checkpoint backs the database up when the run recorded something since the
/// last one, and only then; a store outage is retried at the next tick (not in a busy
/// loop) and the copy reaches the store once it is back.
#[tokio::test]
async fn the_checkpoint_backs_up_new_progress_and_retries_an_outage() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, python) = backup_test_config(&dir);
    db::init_db(&cfg.db_path).await.unwrap();
    db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    std::fs::write(dir.path().join("outage"), b"").unwrap();
    let interval = std::time::Duration::from_millis(250);
    let started = std::time::Instant::now();
    let recorder = StepRecorder::start_with_intervals(
        cfg.db_path.clone(),
        "r1".into(),
        Some(BackupCheckpoints {
            python,
            cfg: cfg.clone(),
            cancel: CancellationToken::new(),
        }),
        std::time::Duration::from_millis(20),
        interval,
    );
    recorder.record(Fixture::new().row("f.py:a"));
    // Whole lines only: the helper may be writing one.
    let attempts = || {
        let text = std::fs::read_to_string(dir.path().join("attempts")).unwrap_or_default();
        text.split_inclusive('\n')
            .filter(|l| l.ends_with('\n'))
            .count()
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while attempts() < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a failed backup was not retried without a new row");
    // Retries come at most once a tick. Counted, not timed apart: a tick that finds the
    // previous take still running is skipped, so a retry can start soon after a slow
    // first take (the database copy), and the helper's start time varies under load.
    // A busy retry would run as fast as the helper starts, several times a tick.
    tokio::time::sleep(4 * interval).await;
    // The first tick is one interval in, and an attempt is written after it starts.
    let ticks = started.elapsed().as_secs_f64() / interval.as_secs_f64();
    let tried = attempts();
    assert!(
        tried as f64 <= ticks,
        "failure must not cause busy retries: {tried} attempts in {ticks:.1} ticks"
    );
    // The copy was taken here even though the store refused it.
    let local = cfg.local_backup_dir();
    assert_eq!(backups_in(&local).len(), 1);
    assert!(backups_in(&dir.path().join("store")).is_empty());
    std::fs::remove_file(dir.path().join("outage")).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while backups_in(&dir.path().join("store")).is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the copy never reached the store");
    // Nothing new recorded: later ticks take nothing.
    let settled = std::fs::read_to_string(dir.path().join("attempts")).unwrap();
    tokio::time::sleep(2 * interval).await;
    recorder.finish().await.1.unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("attempts")).unwrap(),
        settled
    );
    assert_eq!(backups_in(&local), backups_in(&dir.path().join("store")));
    assert_eq!(run_record(&cfg.db_path, "r1").await.steps_executed, 1);
}

/// #1192: the upload of a checkpoint's copy goes on beside the recorder's writes. The
/// recorder used to wait for it, 10 s at most, with every finished step unwritten
/// meanwhile and the upload of a large database stopped at each checkpoint. A checkpoint
/// that is stopped while it uploads (a cancelled run, a server's run: `InFlight::stop`)
/// leaves its copy for the next backup.
#[tokio::test]
async fn rows_are_written_while_a_checkpoint_uploads_and_the_end_stops_the_upload() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, python) = backup_test_config(&dir);
    db::init_db(&cfg.db_path).await.unwrap();
    db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    std::fs::write(dir.path().join("slow"), b"").unwrap();
    let recorder = StepRecorder::start_with_intervals(
        cfg.db_path.clone(),
        "r1".into(),
        Some(BackupCheckpoints {
            python,
            cfg: cfg.clone(),
            cancel: CancellationToken::new(),
        }),
        std::time::Duration::from_millis(20),
        std::time::Duration::from_millis(100),
    );
    recorder.record(Fixture::new().row("f.py:a"));
    let wait = |what: &'static str| {
        let dir = dir.path().to_path_buf();
        let db_path = cfg.db_path.clone();
        async move {
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                loop {
                    let done = match what {
                        "upload" => dir.join("attempts").exists(),
                        _ => run_record(&db_path, "r1").await.steps_executed == 2,
                    };
                    if done {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for the {what}"));
        }
    };
    wait("upload").await;
    // The upload is under way and stays so: the next step is written beside it.
    recorder.record(Fixture::new().row("f.py:part[k=1]"));
    wait("second row").await;
    assert!(dir.path().join("slow").exists());
    assert!(backups_in(&dir.path().join("store")).is_empty());
    let stopping = std::time::Instant::now();
    recorder.finish().await.1.unwrap();
    assert!(
        stopping.elapsed() < std::time::Duration::from_secs(10),
        "the end of the run waited {:?} for a checkpoint's upload",
        stopping.elapsed()
    );
    // Stopped, not finished: the copy is here, and the next backup sends it.
    let local = cfg.local_backup_dir();
    assert_eq!(backups_in(&local).len(), 1);
    assert!(backups_in(&dir.path().join("store")).is_empty());
    std::fs::remove_file(dir.path().join("slow")).unwrap();
    let taken = barca_store::backup::take(
        &dir.path().join("python"),
        &cfg,
        Some("r1"),
        barca_model::process::Until::done(),
    )
    .await
    .unwrap();
    assert!(matches!(taken.upload, Some(Ok(_))), "{taken:?}");
    assert!(!backups_in(&dir.path().join("store")).is_empty());
}

/// #1272: a checkpoint still uploading when the run has recorded everything is not stopped.
/// The recorder is done at once, so the run's last rows are written without waiting for the
/// store, and the checkpoint goes on until the store confirmed it: the backup at the end of
/// the run then sends the pages that changed since, not the copy again. Stopping it threw
/// away what it had uploaded, and with no earlier copy close enough the whole database went
/// up at the end.
#[tokio::test]
async fn a_checkpoint_under_way_at_the_end_of_a_run_is_waited_for_and_the_last_backup_is_its_delta()
{
    let dir = tempfile::tempdir().unwrap();
    let (cfg, python) = backup_test_config(&dir);
    db::init_db(&cfg.db_path).await.unwrap();
    // A megabyte of history, so one more row is a few pages of many.
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&cfg.db_path).await.unwrap();
        conn.execute("CREATE TABLE pad AS SELECT randomblob(1048576) AS b", ())
            .await
            .unwrap();
    }
    db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    std::fs::write(dir.path().join("slow"), b"").unwrap();
    let recorder = StepRecorder::start_with_intervals(
        cfg.db_path.clone(),
        "r1".into(),
        Some(BackupCheckpoints {
            python: python.clone(),
            cfg: cfg.clone(),
            cancel: CancellationToken::new(),
        }),
        std::time::Duration::from_millis(20),
        std::time::Duration::from_millis(100),
    );
    recorder.record(Fixture::new().row("f.py:a"));
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while !dir.path().join("attempts").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("no checkpoint began to upload");
    let store = dir.path().join("store");
    let stopping = std::time::Instant::now();
    let checkpoint = recorder.finish_keeping_checkpoint().await.1.unwrap();
    assert!(
        stopping.elapsed() < std::time::Duration::from_secs(10),
        "the recorder waited {:?} for the checkpoint's upload",
        stopping.elapsed()
    );
    assert!(checkpoint.under_way());
    assert!(backups_in(&store).is_empty());
    // The run's last rows, written beside the upload.
    db::create_run(&cfg.db_path, "r2", "get", "[]", None, Some(1))
        .await
        .unwrap();
    std::fs::remove_file(dir.path().join("slow")).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), checkpoint.wait())
        .await
        .expect("the checkpoint did not end");
    assert_eq!(
        backups_in(&store).len(),
        1,
        "the checkpoint is in the store"
    );
    let taken = barca_store::backup::take(
        &python,
        &cfg,
        Some("r1"),
        barca_model::process::Until::done(),
    )
    .await
    .unwrap();
    assert!(matches!(taken.upload, Some(Ok(_))), "{taken:?}");
    let sent = taken.sent.expect("an upload");
    assert_eq!(
        sent.base.as_deref(),
        backups_in(&store).first().map(String::as_str),
        "the last backup is the pages that changed since the checkpoint"
    );
    assert!(
        sent.bytes < taken.size_bytes / 4,
        "{sent:?} of {}",
        taken.size_bytes
    );
    // A checkpoint that is stopped instead of waited for sends nothing.
    let objects = || std::fs::read_dir(&store).unwrap().count();
    let held = objects();
    std::fs::write(dir.path().join("slow"), b"").unwrap();
    let attempts = std::fs::read_to_string(dir.path().join("attempts")).unwrap();
    let recorder = StepRecorder::start_with_intervals(
        cfg.db_path.clone(),
        "r1".into(),
        Some(BackupCheckpoints {
            python,
            cfg: cfg.clone(),
            cancel: CancellationToken::new(),
        }),
        std::time::Duration::from_millis(20),
        std::time::Duration::from_millis(100),
    );
    recorder.record(Fixture::new().row("f.py:part[k=1]"));
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while std::fs::read_to_string(dir.path().join("attempts")).unwrap() == attempts {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("no second checkpoint began to upload");
    let checkpoint = recorder.finish_keeping_checkpoint().await.1.unwrap();
    let stopping = std::time::Instant::now();
    checkpoint.stop().await;
    assert!(stopping.elapsed() < std::time::Duration::from_secs(10));
    assert_eq!(objects(), held, "a stopped checkpoint reached the store");
}

/// #1192: when a run's steps are done and it waits for its uploads, it asks for a
/// checkpoint at once, which does not wait for the minute's tick; with nothing recorded
/// since, asking again takes nothing.
#[tokio::test]
async fn a_checkpoint_asked_for_at_the_end_of_the_steps_does_not_wait_for_the_tick() {
    let dir = tempfile::tempdir().unwrap();
    let (cfg, python) = backup_test_config(&dir);
    db::init_db(&cfg.db_path).await.unwrap();
    db::create_run(&cfg.db_path, "r1", "get", "[]", None, Some(1))
        .await
        .unwrap();
    let recorder = StepRecorder::start_with_intervals(
        cfg.db_path.clone(),
        "r1".into(),
        Some(BackupCheckpoints {
            python,
            cfg: cfg.clone(),
            cancel: CancellationToken::new(),
        }),
        std::time::Duration::from_millis(20),
        std::time::Duration::from_secs(3600),
    );
    recorder.record(Fixture::new().row("f.py:a"));
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while run_record(&cfg.db_path, "r1").await.steps_executed != 1 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the row was not written");
    recorder.checkpoint_now();
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while backups_in(&dir.path().join("store")).is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the checkpoint asked for was not taken");
    let attempts = std::fs::read_to_string(dir.path().join("attempts")).unwrap();
    recorder.checkpoint_now();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    recorder.finish().await.1.unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("attempts")).unwrap(),
        attempts
    );
    assert_eq!(backups_in(&cfg.local_backup_dir()).len(), 1);
}

/// #1192: the end of a run settles only the receipts the recorder did not write. It
/// wrote every receipt of the run again, one commit each.
#[tokio::test]
async fn the_end_of_a_run_settles_only_the_receipts_the_recorder_did_not_write() {
    let fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let owed = |store: &str| barca_db::pending_uploads::PendingUpload {
        store_path: store.to_string(),
        node_id: "f.py:a".to_string(),
        run_hash: Some(fx.run_hashes["f.py:a"].clone()),
        run_id: Some("r1".to_string()),
        local_path: "/local/a.json".to_string(),
        error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
    };
    let recorder = StepRecorder::start_with_intervals(
        db_path.clone(),
        "r1".into(),
        None,
        std::time::Duration::from_millis(20),
        std::time::Duration::from_secs(3600),
    );
    let log = recorder.receipt_log();
    let first = recorder.computed(fx.row("f.py:a"), owed("s3://store/1.json"));
    let second = recorder.computed(fx.row("f.py:part[k=1]"), owed("s3://store/2.json"));
    first(Some("one".to_string()));
    // Written by the recorder: the pending upload is gone, and the end has nothing of it.
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let pending = barca_db::pending_uploads::list(&db_path).await.unwrap();
            if pending.len() == 1 && pending[0].store_path == "s3://store/2.json" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the recorder did not write the first receipt");
    // Give the recorder's count the moment after its commit.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(log.unwritten().is_empty());
    // Confirmed as the run ends: the recorder is stopped before it writes this one.
    recorder.stop.cancel();
    second(None);
    recorder.finish().await.1.unwrap();
    let left = log.unwritten();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].0, "s3://store/2.json");
    barca_db::pending_uploads::settle(&db_path, &left)
        .await
        .unwrap();
    assert!(
        barca_db::pending_uploads::list(&db_path)
            .await
            .unwrap()
            .is_empty()
    );
}

async fn count(db_path: &str, sql: &str) -> i64 {
    let _g = db::db_guard().await;
    let (_db, conn) = db::open_conn(db_path).await.unwrap();
    let mut rows = conn.query(sql, ()).await.unwrap();
    rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
}

/// Statements prepared by recording `keys` partitions of `part` through the recorder, the
/// terminal ledger (`keys` more outputs and `keys` failures, with a cost snapshot per key),
/// and the read stamps of every recorded path.
async fn prepares_to_record(keys: usize) -> (u64, u64, u64) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let mut fx = Fixture::new();
    let mut recorded = Vec::new();
    for k in 0..keys {
        for (step, node) in [
            ("p", format!("f.py:p[k={k}]")),
            ("q", format!("f.py:q[k={k}]")),
        ] {
            fx.run_hashes
                .insert(node.clone(), format!("hash-{step}{k}"));
            fx.outputs.insert(node.clone(), oref(&node));
        }
        // The recorder is handed `p`; `q` is the terminal ledger's to write.
        fx.unrecorded.insert(format!("f.py:q[k={k}]"));
        let failed = format!("f.py:r[k={k}]");
        fx.run_hashes.insert(failed.clone(), format!("hash-r{k}"));
        let mut failure = fx.failures[0].clone();
        failure.node_id = failed;
        fx.failures.push(failure);
        recorded.push(fx.row(&format!("f.py:p[k={k}]")));
    }
    let estimate = barca_model::node_estimate::NodeEstimate {
        estimate_seconds: 0.1,
        cpu_seconds: 0.1,
        max_rss_bytes: 1,
        samples: 1,
        ..Default::default()
    };
    let snapshot: Vec<_> = (0..keys)
        .map(|k| (format!("f.py:q[k={k}]"), estimate))
        .collect();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(3 * keys + 5))
        .await
        .unwrap();

    let before = db::prepares();
    assert_eq!(
        record_steps(&db_path, "r1", &recorded).await.unwrap(),
        keys as u64
    );
    let recorder = db::prepares() - before;

    let before = db::prepares();
    let mut ledger = fx.ledger("r1");
    ledger.cost_snapshot = &snapshot;
    persist_run(&db_path, &ledger).await.unwrap();
    let terminal = db::prepares() - before;

    let paths: Vec<String> = fx.outputs.values().map(|o| o.path.clone()).collect();
    let before = db::prepares();
    db::touch_read(&db_path, &paths).await;
    let touched = db::prepares() - before;

    // Every row landed: the cached node has none, `bad` and each `r` key a failed one.
    let success = count(
        &db_path,
        "SELECT COUNT(*) FROM materializations WHERE status = 'success'",
    )
    .await;
    assert_eq!(success, (EXECUTED.len() + 2 * keys) as i64);
    let failed = count(
        &db_path,
        "SELECT COUNT(*) FROM materializations WHERE status = 'failed'",
    )
    .await;
    assert_eq!(failed, (1 + keys) as i64);
    let estimates = count(&db_path, "SELECT COUNT(*) FROM cost_estimates").await;
    assert_eq!(estimates, keys as i64);
    let read = count(
        &db_path,
        "SELECT COUNT(*) FROM materializations WHERE last_read_at IS NOT NULL",
    )
    .await;
    assert_eq!(read, success);
    (recorder, terminal, touched)
}

/// Turso parses the SQL of every `execute` again; at 20k keys that was most of the run's
/// metadata time (#460). Each row-writing statement is prepared once per write, however
/// many rows it writes: a regression to per-row `execute` (or per-row prepare) changes
/// these counts without a wall-clock threshold.
#[tokio::test]
async fn recording_a_run_prepares_each_statement_once_whatever_the_key_count() {
    // Recorder: the success insert. Ledger: success insert, the lookup of a row this run
    // recorded, failure insert and the cost upsert. Read stamps: the update.
    assert_eq!(prepares_to_record(2).await, (1, 4, 1));
    assert_eq!(prepares_to_record(300).await, (1, 4, 1));
}

#[tokio::test]
async fn progress_batch_replay_keeps_one_row_and_one_count_per_node() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    let batch = [fx.row("f.py:a"), fx.row("f.py:a"), fx.row("f.py:part[k=1]")];
    record_steps(&db_path, "r1", &batch).await.unwrap();
    record_steps(&db_path, "r1", &batch).await.unwrap();
    assert_eq!(rows(&db_path).await.len(), 2);
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 2);
}

#[tokio::test]
async fn a_failed_insert_rolls_back_the_entire_progress_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute(
            "CREATE UNIQUE INDEX unique_progress_path ON materializations(artifact_path)",
            (),
        )
        .await
        .unwrap();
    }
    let first = fx.row("f.py:a");
    let mut second = fx.row("f.py:part[k=1]");
    second.path = first.path.clone();
    let batch = [first, second];
    assert!(record_steps(&db_path, "r1", &batch).await.is_err());
    assert!(rows(&db_path).await.is_empty());
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX unique_progress_path", ())
            .await
            .unwrap();
    }
    record_steps(&db_path, "r1", &batch).await.unwrap();
    assert_eq!(rows(&db_path).await.len(), 2);
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 2);
}

#[tokio::test]
async fn a_failed_counter_update_rolls_back_progress_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    for id in ["r1", "other"] {
        db::create_run(&db_path, id, "get", "[]", None, Some(2))
            .await
            .unwrap();
    }
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute(
            "UPDATE runs SET steps_executed = 1 WHERE run_id = 'other'",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "CREATE UNIQUE INDEX unique_progress_count ON runs(steps_executed)",
            (),
        )
        .await
        .unwrap();
    }
    let batch = [fx.row("f.py:a")];
    let error = record_steps(&db_path, "r1", &batch).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("failed to update progress count")
    );
    assert!(rows(&db_path).await.is_empty());
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX unique_progress_count", ())
            .await
            .unwrap();
    }
    assert_eq!(record_steps(&db_path, "r1", &batch).await.unwrap(), 1);
    assert_eq!(run_record(&db_path, "other").await.steps_executed, 1);
}

#[tokio::test]
async fn new_progress_requires_a_running_run() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    assert!(
        record_steps(&db_path, "absent", &[fx.row("f.py:a")])
            .await
            .is_err()
    );
    assert!(rows(&db_path).await.is_empty());
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    let before = rows(&db_path).await;
    let mut late = fx.row("f.py:a");
    late.node_id = "f.py:late".to_string();
    assert!(record_steps(&db_path, "r1", &[late]).await.is_err());
    assert_eq!(rows(&db_path).await, before);
    assert_eq!(run_record(&db_path, "r1").await.status, "failed");
}

#[tokio::test]
async fn failed_progress_is_retried_without_another_worker_result() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        // Any new row fails while this constraint is present.
        conn.execute(
            "CREATE UNIQUE INDEX blocked_progress ON materializations((1))",
            (),
        )
        .await
        .unwrap();
        StepInsert::prepare(&conn)
            .await
            .unwrap()
            .run(&fx.row("f.py:part[k=1]"), "blocker")
            .await
            .unwrap();
    }
    let recorder = StepRecorder::start(db_path.clone(), "r1".to_string());
    recorder.record(fx.row("f.py:a"));
    tokio::time::sleep(RECORD_INTERVAL * 3).await;
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX blocked_progress", ())
            .await
            .unwrap();
    }
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    while run_record(&db_path, "r1").await.steps_executed != 1 {
        assert!(
            Instant::now() < deadline,
            "failed batch was discarded instead of retried"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    recorder.finish().await.1.unwrap();
    assert_eq!(rows(&db_path).await.len(), 2); // unrelated blocker remains intact
}

#[tokio::test]
async fn terminal_retry_records_success_after_failure_and_remains_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let mut fx = Fixture::new();
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    fx.failures.clear();
    fx.outputs.insert("f.py:bad".to_string(), oref("f.py:bad"));
    fx.unrecorded.insert("f.py:bad".to_string());
    let mut ledger = fx.ledger("r1");
    ledger.status = "success";
    persist_run(&db_path, &ledger).await.unwrap();
    persist_run(&db_path, &ledger).await.unwrap();
    let recorded = rows(&db_path).await;
    let outcomes: Vec<_> = recorded
        .iter()
        .filter(|(_, node, _)| node == "f.py:bad")
        .map(|(_, _, status)| status.as_str())
        .collect();
    assert_eq!(outcomes, ["failed", "success"]);
    assert_eq!(recorded.len(), complete("r1").len() + 1);
    assert_eq!(run_record(&db_path, "r1").await.status, "success");
}

/// The recorder writes on a thread of its own (#1192). Here the run's thread (the one of a
/// `#[tokio::test]`, like the one of `get`) never yields while the row is due, as when it is
/// busy dispatching: the row is written all the same. On the run's thread the write waited
/// for it, and, the other way round, every write held the dispatch of steps.
#[tokio::test]
async fn the_recorder_writes_while_the_run_thread_is_busy() {
    let fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let recorder = StepRecorder::start_with_intervals(
        db_path.clone(),
        "r1".into(),
        None,
        std::time::Duration::from_millis(10),
        std::time::Duration::from_secs(3600),
    );
    recorder.record(fx.row("f.py:a"));
    let deadline = Instant::now() + std::time::Duration::from_secs(30);
    let written = loop {
        // Read from another thread: this one must not yield.
        let path = db_path.clone();
        let written = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(rows(&path))
                .len()
        })
        .join()
        .unwrap();
        if written == 1 || Instant::now() > deadline {
            break written;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    assert_eq!(written, 1, "the row waited for the run's thread");
    recorder.finish().await.1.unwrap();
}

/// A run that ends before the recorder's first write (a short `get`) does not wait for
/// it: the thread ends without building its runtime, and the rows are left to
/// `persist_run` as before.
#[tokio::test]
async fn a_recorder_finished_before_its_first_write_ends_at_once() {
    let fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let recorder = StepRecorder::start_with_intervals(
        db_path.clone(),
        "r1".into(),
        None,
        std::time::Duration::from_secs(3600),
        std::time::Duration::from_secs(3600),
    );
    recorder.record(fx.row("f.py:a"));
    let finishing = Instant::now();
    recorder.finish().await.1.unwrap();
    assert!(finishing.elapsed() < std::time::Duration::from_secs(10));
    assert!(rows(&db_path).await.is_empty());
}

#[tokio::test]
async fn an_aborted_recorder_leaves_the_terminal_ledger_whole() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let recorder = StepRecorder::start(db_path.clone(), "r1".into());
    recorder.task.as_ref().unwrap().abort();
    assert!(recorder.finish().await.1.is_err());
    // Mid-run failure must not remove the complete terminal writer's fallback.
    let fx = Fixture::new();
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
    assert_eq!(run_record(&db_path, "r1").await.status, "failed");
}

#[tokio::test]
async fn recorder_stop_cancels_batch_admission_and_leaves_terminal_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let held = db::db_guard().await;
    let recorder = StepRecorder::start(db_path.clone(), "r1".into());
    recorder.record(fx.row("f.py:a"));
    // Run the real batch timer with the mutex held, so admission is pending.
    tokio::time::sleep(RECORD_INTERVAL * 2).await;
    tokio::time::timeout(std::time::Duration::from_secs(1), recorder.finish())
        .await
        .expect("recorder stop waited for an unrelated DB owner")
        .1
        .unwrap();
    drop(held);
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
    assert_eq!(run_record(&db_path, "r1").await.status, "failed");
}

#[tokio::test]
async fn the_ledger_adds_only_what_the_recorder_has_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[\"f.py\"]", None, Some(5))
        .await
        .unwrap();

    // Mid-run: two steps recorded; the run is `running` and counts them.
    record_steps(
        &db_path,
        "r1",
        &[fx.row("f.py:a"), fx.row("f.py:part[k=1]")],
    )
    .await
    .unwrap();
    assert_eq!(rows(&db_path).await.len(), 2);
    let mid = run_record(&db_path, "r1").await;
    assert_eq!((mid.status.as_str(), mid.steps_executed), ("running", 2));
    assert_eq!(mid.finished_at, None);

    // End of run: the rest is added, nothing twice, and the counts are the final ones.
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
    let end = run_record(&db_path, "r1").await;
    assert_eq!(
        (end.status.as_str(), end.steps_executed, end.steps_cached),
        ("failed", 4, 1)
    );

    // Writing the ledger again (a replay onto a database that already has it) is a no-op.
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
}

#[tokio::test]
async fn the_recorder_and_the_ledger_write_the_same_row() {
    let dir = tempfile::tempdir().unwrap();
    let fx = Fixture::new();
    let columns = "node_id, run_hash, artifact_path, artifact_format, artifact_size_bytes, \
                       elapsed_seconds, status, attempts, run_id";
    let mut seen = Vec::new();
    for (name, by_recorder) in [("recorder.db", true), ("ledger.db", false)] {
        let db_path = fresh_db(&dir, name).await;
        if by_recorder {
            db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
                .await
                .unwrap();
            record_steps(&db_path, "r1", &[fx.row("f.py:a")])
                .await
                .unwrap();
        } else {
            persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
        }
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        let mut found = conn
            .query(
                &format!("SELECT {columns} FROM materializations WHERE node_id = 'f.py:a'"),
                (),
            )
            .await
            .unwrap();
        let row = found.next().await.unwrap().expect("a row for f.py:a");
        seen.push(format!(
            "{:?}",
            (0..9)
                .map(|i| row.get_value(i).unwrap())
                .collect::<Vec<_>>()
        ));
    }
    assert_eq!(seen[0], seen[1]);
}

#[tokio::test]
async fn the_recorder_writes_during_the_run_and_leaves_the_rest_to_the_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();

    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let recorder = StepRecorder::start(db_path.clone(), "r1".to_string());
    recorder.record(fx.row("f.py:a"));
    recorder.record(fx.row("f.py:part[k=1]"));
    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    while rows(&db_path).await.len() < 2 {
        assert!(Instant::now() < deadline, "the recorder never wrote");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // Queued just before the run ends: finish() does not wait a full interval to write it.
    recorder.record(fx.row("f.py:part[k=2]"));
    let stopping = Instant::now();
    recorder.finish().await.1.unwrap();
    assert!(stopping.elapsed() < RECORD_INTERVAL);

    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
}

#[test]
fn step_reports_name_their_upstream_and_the_digest_of_what_ran() {
    let mut fx = Fixture::new();
    fx.outputs.get_mut("f.py:a").unwrap().content_hash = Some("sha-a".to_string());
    fx.outputs.get_mut("f.py:cached").unwrap().content_hash = Some("sha-c".to_string());
    let source = "from barca import asset\n@asset()\ndef raw(): return 1\n@asset()\ndef rates(): return 2\n\
                      @asset(inputs={\"rates\": rates, \"raw\": raw})\ndef a(rates, raw): return raw\n\
                      @asset(inputs={\"raw\": raw})\ndef cached(raw): return raw\n\
                      @asset(inputs={\"a\": a})\ndef bad(a): return a\n";
    let dag =
        barca_python::link::build(&barca_python::parse::extract_nodes(source, "f.py").unwrap())
            .unwrap();
    let report = telemetry_report(
        &fx.ledger("r1"),
        &dag,
        at(std::time::UNIX_EPOCH, &no_clocks()),
    );
    let step = |id: &str| report.steps.iter().find(|s| s.node_id == id).unwrap();
    assert_eq!(step("f.py:a").upstream, ["f.py:rates", "f.py:raw"]);
    assert_eq!(step("f.py:a").digest.as_deref(), Some("sha-a"));
    // A cached step names its upstream but carries no digest: nothing was written.
    assert_eq!(step("f.py:cached").upstream, ["f.py:raw"]);
    assert_eq!(step("f.py:cached").digest, None);
    assert_eq!(step("f.py:bad").upstream, ["f.py:a"]);
    assert_eq!(step("f.py:bad").digest, None);
}

#[test]
fn step_reports_place_each_node_in_the_pipeline_and_mark_what_was_skipped() {
    let fx = Fixture::new();
    let source = "from barca import asset, partitions, Schedule\n\
                      @asset(freshness=Schedule(\"0 6 * * *\"))\ndef a(): return 1\n\
                      @asset(partitions={\"k\": partitions([\"1\", \"2\"])})\ndef part(k): return 1\n\
                      @asset()\ndef cached(): return 1\n\
                      @asset(inputs={\"a\": a})\ndef bad(a): return a\n\
                      @asset(inputs={\"bad\": bad})\ndef after(bad): return bad\n";
    let dag =
        barca_python::link::build(&barca_python::parse::extract_nodes(source, "f.py").unwrap())
            .unwrap();
    let skipped = HashSet::from(["f.py:after".to_string(), "f.py:part".to_string()]);
    let clocks = no_clocks();
    let files = vec!["f.py".to_string()];
    let mut ledger = fx.ledger("r1");
    ledger.job = "f.py:after,f.py:a";
    let report = telemetry_report(
        &ledger,
        &dag,
        TelemetryRun {
            started: std::time::UNIX_EPOCH,
            clocks: &clocks,
            skipped: &skipped,
            files: &files,
            env: None,
        },
    );
    assert_eq!(report.targets, ["a", "after"]);
    assert_eq!(report.files, ["f.py"]);
    let step = |id: &str| report.steps.iter().find(|s| s.node_id == id).unwrap();
    assert_eq!(step("f.py:a").node.name, "a");
    assert_eq!(step("f.py:a").node.freshness, "schedule");
    assert_eq!(step("f.py:a").node.schedule.as_deref(), Some("0 6 * * *"));
    assert_eq!(step("f.py:a").partition, None);
    assert_eq!(step("f.py:part[k=1]").node.base_id, "f.py:part");
    assert_eq!(step("f.py:part[k=1]").partition.as_deref(), Some("k=1"));
    // `after` never ran: it is a skipped step. `part` ran some keys: those report it.
    let after = step("f.py:after");
    assert_eq!(after.outcome, crate::telemetry::StepOutcome::Skipped);
    assert_eq!(after.duration_ns, 0);
    assert_eq!(after.upstream, ["f.py:bad"]);
    assert!(!report.steps.iter().any(|s| s.node_id == "f.py:part"));
}

#[test]
fn a_failed_step_span_lasts_its_recorded_elapsed_time() {
    let mut fx = Fixture::new();
    let started = 1_700_000_000_000_000_000u64;
    fx.failures[0].error.started_unix_ns = Some(started);
    fx.failures[0].error.elapsed_seconds = Some(270.25);
    fx.failures[0].error.attempts = 3;
    let dag = barca_python::link::build(&[]).unwrap();
    let run_started = std::time::UNIX_EPOCH + std::time::Duration::from_nanos(started);
    let report = telemetry_report(&fx.ledger("r1"), &dag, at(run_started, &no_clocks()));
    let bad = report
        .steps
        .iter()
        .find(|s| s.node_id == "f.py:bad")
        .unwrap();
    assert_eq!(bad.outcome, crate::telemetry::StepOutcome::Failed);
    assert_eq!(bad.start_unix_ns, started);
    assert_eq!(bad.duration_ns, 270_250_000_000);
    assert_eq!(bad.attempts, Some(3));

    // A failure with no time of its own (an upload) is still a mark at the end of the run.
    fx.failures[0].error.started_unix_ns = None;
    fx.failures[0].error.elapsed_seconds = None;
    let report = telemetry_report(&fx.ledger("r1"), &dag, at(run_started, &no_clocks()));
    let bad = report
        .steps
        .iter()
        .find(|s| s.node_id == "f.py:bad")
        .unwrap();
    assert_eq!(bad.start_unix_ns, started + 1_500_000_000);
    assert_eq!(bad.duration_ns, 0);

    // ... unless its worker reported a clock: the function ran, and its upload failed.
    let finished = started as f64 / 1e9 + 1.0;
    let clocks = HashMap::from([("f.py:bad".to_string(), (finished, 0.25))]);
    let report = telemetry_report(&fx.ledger("r1"), &dag, at(run_started, &clocks));
    let bad = report
        .steps
        .iter()
        .find(|s| s.node_id == "f.py:bad")
        .unwrap();
    assert_eq!(bad.duration_ns, 250_000_000);
    assert!(
        bad.start_unix_ns.abs_diff(started + 750_000_000) < 1_000,
        "{}",
        bad.start_unix_ns
    );
}

/// A recorder with nothing written when it is stopped: the rows it was handed and the row
/// columns of `f.py:a` after the end of the run wrote them.
async fn stopped_before_writing(
    db_path: &str,
    tell: impl FnOnce(&StepRecorder),
) -> (Unwritten, Result<(), BarcaError>) {
    db::create_run(db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    let recorder = StepRecorder::start_with_intervals(
        db_path.to_string(),
        "r1".into(),
        None,
        std::time::Duration::from_secs(3600),
        std::time::Duration::from_secs(3600),
    );
    tell(&recorder);
    recorder.finish().await
}

/// #655: a finished step's row is held in one place, the recorder's, until it is in the
/// database. What the recorder had not written when it stopped is returned, and the end of
/// the run writes those rows as they are: with the attempts, the times and the call the
/// worker reported, which the run itself no longer keeps for a step it handed over.
#[tokio::test]
async fn rows_the_recorder_did_not_write_are_written_by_the_end_of_the_run() {
    let mut fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let a = NewMaterialization::from_artifact(
        "f.py:a",
        &fx.run_hashes["f.py:a"],
        &serde_json::json!({
            "path": fx.outputs["f.py:a"].path, "format": "json", "size_bytes": 2,
            "elapsed_seconds": 0.5, "cpu_seconds": 0.25, "rows": 7, "batch": "call-9",
        }),
        3,
    );
    let handed = [
        a.clone(),
        fx.row("f.py:part[k=1]"),
        fx.row("f.py:part[k=2]"),
    ];
    let (unwritten, stopped) = stopped_before_writing(&db_path, |recorder| {
        for row in &handed {
            recorder.record(row.clone());
        }
    })
    .await;
    stopped.unwrap();
    assert!(rows(&db_path).await.is_empty());
    assert!(unwritten.owed.is_empty());
    let ids = |rows: &[NewMaterialization]| -> Vec<String> {
        rows.iter().map(|row| row.node_id.clone()).collect()
    };
    assert_eq!(ids(&unwritten.rows), ids(&handed));

    // The run kept nothing of these steps but their outputs: no row is made from its maps.
    fx.unrecorded.clear();
    let mut ledger = fx.ledger("r1");
    ledger.unwritten = &unwritten.rows;
    persist_run(&db_path, &ledger).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        let mut found = conn
            .query(
                "SELECT attempts, cpu_seconds, rows, batch_id FROM materializations \
                 WHERE node_id = 'f.py:a'",
                (),
            )
            .await
            .unwrap();
        let row = found.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 3);
        assert_eq!(row.get::<f64>(1).unwrap(), 0.25);
        assert_eq!(row.get::<i64>(2).unwrap(), 7);
        assert_eq!(row.get::<String>(3).unwrap(), "call-9");
    }

    // Written again (a requeued run's second end): still one row for each step.
    persist_run(&db_path, &ledger).await.unwrap();
    assert_eq!(rows(&db_path).await, complete("r1"));
}

/// A step the recorder was handed and wrote is not written again by the end of the run,
/// and a step it was never handed (`RunLedger::unrecorded`) is written from what the run
/// kept of it. A step in neither gets no row: its row is the recorder's.
#[tokio::test]
async fn the_end_of_the_run_writes_only_the_rows_the_recorder_was_not_handed() {
    let mut fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    record_steps(&db_path, "r1", &[fx.row("f.py:a")])
        .await
        .unwrap();
    fx.unrecorded = HashSet::from(["f.py:part[k=1]".to_string()]);
    persist_run(&db_path, &fx.ledger("r1")).await.unwrap();
    let want: Vec<_> = complete("r1")
        .into_iter()
        .filter(|(_, node, _)| node != "f.py:part[k=2]")
        .collect();
    assert_eq!(rows(&db_path).await, want);
}

/// A row at a store location that the recorder did not write: behind its pending upload
/// while the upload is unconfirmed, and with the receipt's digest and nothing owed once the
/// store confirmed it, as the recorder would have left it (#1006).
#[tokio::test]
async fn an_unwritten_row_at_a_store_location_keeps_its_upload_state() {
    let fx = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let owed = |node: &str, store: &str| barca_db::pending_uploads::PendingUpload {
        store_path: store.to_string(),
        node_id: node.to_string(),
        run_hash: Some(fx.run_hashes[node].clone()),
        run_id: Some("r1".to_string()),
        local_path: format!("/local/{node}"),
        error: Some(barca_db::pending_uploads::IN_FLIGHT.to_string()),
    };
    let (unwritten, stopped) = stopped_before_writing(&db_path, |recorder| {
        let confirmed = recorder.computed(fx.row("f.py:a"), owed("f.py:a", "s3://store/a"));
        confirmed(Some("received".to_string()));
        // Never confirmed: the run ended first.
        let _waiting = recorder.computed(
            fx.row("f.py:part[k=1]"),
            owed("f.py:part[k=1]", "s3://store/k1"),
        );
    })
    .await;
    stopped.unwrap();
    let state: Vec<(&str, &str, Option<&str>)> = unwritten
        .rows
        .iter()
        .map(|row| {
            (
                row.node_id.as_str(),
                row.path.as_str(),
                row.output_hash.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        state,
        [
            ("f.py:a", "s3://store/a", Some("received")),
            ("f.py:part[k=1]", "s3://store/k1", None),
        ]
    );
    let owed: Vec<&str> = unwritten
        .owed
        .iter()
        .map(|p| p.store_path.as_str())
        .collect();
    assert_eq!(owed, ["s3://store/k1"]);
}

#[tokio::test]
async fn finished_estimates_share_progress_and_the_unwritten_tail_reaches_the_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    let estimate = barca_model::node_estimate::NodeEstimate {
        estimate_seconds: 0.25,
        samples: 2,
        memory_bytes: 900,
        memory_samples: 2,
        ..Default::default()
    };
    let notes = [
        Note::Step(fx.row("f.py:a")),
        Note::Estimates(vec![("f.py:p[k=a]".into(), estimate)]),
    ];
    assert!(
        record_notes(
            &db_path,
            "missing",
            &notes,
            None,
            barca_model::process::Until::done(),
            None,
        )
        .await
        .is_err()
    );
    assert_eq!(
        count(&db_path, "SELECT COUNT(*) FROM cost_estimates").await,
        0
    );
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    record_notes(
        &db_path,
        "r1",
        &notes,
        None,
        barca_model::process::Until::done(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        count(
            &db_path,
            "SELECT memory_bytes FROM cost_estimates WHERE node_id='f.py:p[k=a]'"
        )
        .await,
        900
    );
    let recorder = StepRecorder::start(db_path.clone(), "r1".into());
    recorder.estimates(vec![("f.py:p[k=b]".into(), estimate)]);
    let (tail, stopped) = recorder.finish().await;
    stopped.unwrap();
    assert_eq!(tail.estimates.len(), 1);
    assert_eq!(tail.estimates[0].0, "f.py:p[k=b]");
    let mut ledger = fx.ledger("r1");
    ledger.cost_snapshot = &tail.estimates;
    persist_run(&db_path, &ledger).await.unwrap();
    assert_eq!(
        count(
            &db_path,
            "SELECT COUNT(*) FROM cost_estimates WHERE memory_bytes=900"
        )
        .await,
        2
    );
}

#[tokio::test]
async fn a_best_effort_estimate_failure_does_not_rollback_progress() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(5))
        .await
        .unwrap();
    {
        let _guard = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("CREATE TRIGGER reject_estimate BEFORE INSERT ON cost_estimates BEGIN SELECT RAISE(ABORT, 'test estimate failure'); END", ()).await.unwrap();
    }
    let notes = [
        Note::Step(fx.row("f.py:a")),
        Note::Estimates(vec![("f.py:p[k=a]".into(), Default::default())]),
    ];
    assert_eq!(
        record_notes(
            &db_path,
            "r1",
            &notes,
            None,
            barca_model::process::Until::done(),
            None,
        )
        .await
        .unwrap()
        .0,
        1
    );
    assert_eq!(
        count(
            &db_path,
            "SELECT COUNT(*) FROM materializations WHERE run_id='r1'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db_path,
            "SELECT steps_executed FROM runs WHERE run_id='r1'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&db_path, "SELECT COUNT(*) FROM cost_estimates").await,
        0
    );
}

/// A host that shares steps and keeps the rows it was told are written, with how many times
/// it was told to release the run's unrecorded steps.
#[derive(Debug, Default)]
struct Told(
    std::sync::Mutex<Vec<barca_engine::run_host::StepKey>>,
    std::sync::atomic::AtomicUsize,
);

impl barca_engine::run_host::RunHost for Told {
    fn server_owned(&self) -> bool {
        true
    }
    fn shared_capacity(&self) -> Option<barca_engine::run_host::SharedBudget> {
        None
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
    fn weight_of(&self, weight: u32) -> u32 {
        weight
    }
    fn capacity_in_use(&self) -> u32 {
        0
    }
    fn try_acquire(
        &self,
        _run_id: &str,
        _release: barca_engine::run_host::Load,
        _node: &str,
        _want: barca_engine::run_host::Load,
    ) -> barca_engine::run_host::Admit {
        barca_engine::run_host::Admit::Admitted
    }
    fn withdraw(&self, _run_id: &str) {}
    fn release_capacity(&self, _run_id: &str, _load: barca_engine::run_host::Load) {}
    fn force_capacity(&self, _run_id: &str, _load: barca_engine::run_host::Load) {}
    fn leave_capacity(&self, _run_id: &str) {}
    fn shares_steps(&self) -> bool {
        true
    }
    fn claim_step(
        &self,
        _run_id: &str,
        _key: &barca_engine::run_host::StepKey,
    ) -> barca_engine::run_host::StepClaim {
        barca_engine::run_host::StepClaim::Mine
    }
    fn finish_step(
        &self,
        _run_id: &str,
        _key: &barca_engine::run_host::StepKey,
        _artifact: serde_json::Value,
    ) {
    }
    fn step_recorded(&self, run_id: &str, key: &barca_engine::run_host::StepKey) {
        assert_eq!(run_id, "r1");
        self.0.lock().unwrap().push(key.clone());
    }
    fn release_unrecorded(&self, run_id: &str) -> usize {
        assert_eq!(run_id, "r1");
        self.1.fetch_add(1, Ordering::Relaxed);
        1
    }
    fn release_step(&self, _run_id: &str, _key: &barca_engine::run_host::StepKey) {}
    fn leave_steps(&self, _run_id: &str) {}
}

/// #654: a recorder whose writes keep failing tells the host to release the run's unrecorded
/// steps once they have failed for the handoff's patience, not before, and again with every
/// failed write after that; a write that then succeeds is reported as any other.
#[tokio::test]
async fn a_recorder_that_cannot_write_releases_the_runs_steps_after_its_patience() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute(
            "CREATE UNIQUE INDEX blocked_progress ON materializations((1))",
            (),
        )
        .await
        .unwrap();
        StepInsert::prepare(&conn)
            .await
            .unwrap()
            .run(&fx.row("f.py:part[k=1]"), "blocker")
            .await
            .unwrap();
    }
    let told = Arc::new(Told::default());
    let host: Arc<dyn barca_engine::run_host::RunHost> = told.clone();
    // The first write is tried one interval after the start and fails; the try that ends
    // three intervals or more after it began is the first to release.
    let patience = RECORD_INTERVAL * 3;
    let started = Instant::now();
    let recorder = StepRecorder::start_with_backups(
        db_path.clone(),
        "r1".to_string(),
        None,
        Some(Handoff {
            host: host.clone(),
            patience,
        }),
    );
    recorder.record(fx.row("f.py:a"));
    let released = || told.1.load(Ordering::Relaxed);
    let deadline = Instant::now() + std::time::Duration::from_secs(20);
    while released() == 0 {
        assert!(Instant::now() < deadline, "the steps were never released");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        started.elapsed() >= RECORD_INTERVAL + patience,
        "released {:?} after the start, before the writes had failed for {patience:?}",
        started.elapsed()
    );
    // Every failed write from here releases again: a step reported since has a waiter too.
    while released() < 3 {
        assert!(Instant::now() < deadline, "released only once");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(told.0.lock().unwrap().is_empty(), "nothing is written");
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX blocked_progress", ())
            .await
            .unwrap();
    }
    let written = vec![("f.py:a".to_string(), "hash-f.py:a".to_string())];
    while *told.0.lock().unwrap() != written {
        assert!(Instant::now() < deadline, "not told of the written row");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // Written: the count starts again with the next write that fails.
    let after = released();
    tokio::time::sleep(RECORD_INTERVAL * 2).await;
    assert_eq!(released(), after, "released with nothing unwritten");
    recorder.finish().await.1.unwrap();
}

/// #654, the durable handoff: the host is told a step is recorded when its row is in the
/// database, not when the recorder is handed it, and not for a write that failed.
#[tokio::test]
async fn the_host_is_told_of_a_step_only_once_its_row_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = fresh_db(&dir, "m.db").await;
    let fx = Fixture::new();
    db::create_run(&db_path, "r1", "get", "[]", None, Some(2))
        .await
        .unwrap();
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        // Any new row fails while this constraint is present.
        conn.execute(
            "CREATE UNIQUE INDEX blocked_progress ON materializations((1))",
            (),
        )
        .await
        .unwrap();
        StepInsert::prepare(&conn)
            .await
            .unwrap()
            .run(&fx.row("f.py:part[k=1]"), "blocker")
            .await
            .unwrap();
    }
    let told = Arc::new(Told::default());
    let host: Arc<dyn barca_engine::run_host::RunHost> = told.clone();
    let recorder = StepRecorder::start_with_backups(
        db_path.clone(),
        "r1".to_string(),
        None,
        Handoff::of(&host),
    );
    recorder.record(fx.row("f.py:a"));
    tokio::time::sleep(RECORD_INTERVAL * 3).await;
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 0);
    assert!(
        told.0.lock().unwrap().is_empty(),
        "told of a row that is not written"
    );
    {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(&db_path).await.unwrap();
        conn.execute("DROP INDEX blocked_progress", ())
            .await
            .unwrap();
    }
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    let written = vec![("f.py:a".to_string(), "hash-f.py:a".to_string())];
    while *told.0.lock().unwrap() != written {
        assert!(Instant::now() < deadline, "not told of the written row");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(run_record(&db_path, "r1").await.steps_executed, 1);
    recorder.finish().await.1.unwrap();
    // The recorder's thread is gone and holds the host no longer: a run's host ends with it.
    drop(host);
    assert_eq!(Arc::strong_count(&told), 1);
    // A host that shares nothing is not asked.
    assert!(Handoff::of(&barca_engine::run_host::LocalHost::shared()).is_none());
}
