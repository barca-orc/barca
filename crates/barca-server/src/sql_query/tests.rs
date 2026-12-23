use super::*;
use crate::sql_helper::{ENV_KEPT, LOAD_LIMIT, TIMEOUT};
use std::path::Path;
use std::time::Duration;

const PIPELINE: &str = "from barca import asset\n\n\
    @asset()\ndef first() -> dict:\n    return {\"n\": 1}\n\n\
    @asset(inputs={\"first\": first})\ndef second(first: dict) -> dict:\n    return first\n";

/// A Python that imports this checkout's `barca`, and with `shadow` a `duckdb` that cannot
/// be imported.
fn python(dir: &Path, without_duckdb: bool) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let tree = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python");
    let mut path = tree.display().to_string();
    if without_duckdb {
        let shadow = dir.join("shadow");
        std::fs::create_dir_all(&shadow).unwrap();
        std::fs::write(
            shadow.join("duckdb.py"),
            "raise ImportError(\"No module named 'duckdb'\")\n",
        )
        .unwrap();
        path = format!("{}:{path}", shadow.display());
    }
    // The checkout's environment has DuckDB (the `test` extra); a bare `python3` may not.
    let venv = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.venv/bin/python");
    let interpreter = match venv.exists() {
        true => venv,
        false => barca_service::commands::find_python(),
    };
    let launcher = dir.join("query-python");
    std::fs::write(
        &launcher,
        format!(
            "#!/bin/sh\nPYTHONPATH=\"{path}\" exec \"{}\" \"$@\"\n",
            interpreter.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
    launcher
}

async fn server(dir: &Path, read_only: bool, without_duckdb: bool) -> AppState {
    let file = dir.join("pipeline.py");
    std::fs::write(&file, PIPELINE).unwrap();
    let mut resolved = barca_service::config::resolve_in(None, dir).unwrap();
    std::fs::create_dir_all(dir.join(".barca")).unwrap();
    resolved.db_path = dir.join(".barca/metadata.db").display().to_string();
    barca_service::db::init_db(&resolved.db_path).await.unwrap();
    let state = AppState::new(crate::ServeConfig {
        files: vec![file.display().to_string()],
        host: "127.0.0.1".parse().unwrap(),
        port: 0,
        watch: false,
        schedule: false,
        timezone: "utc".into(),
        python: python(dir, without_duckdb),
        resolved,
        read_only,
    });
    // The database and the sources are trusted once they have been still for a moment.
    tokio::time::sleep(crate::sources::SOURCES_SETTLED + Duration::from_millis(100)).await;
    state
}

async fn ask(state: &AppState, query: &str) -> Result<SqlAnswer, (u16, Value)> {
    let body = SqlQuery {
        query: query.to_string(),
        limit: None,
    };
    match super::query(State(state.clone()), Ok(Json(body))).await {
        Ok(Json(answer)) => Ok(answer),
        Err(e) => {
            let (status, envelope) = e.parts();
            Err((status.as_u16(), envelope.to_json()))
        }
    }
}

/// Whether the Python the tests run has DuckDB: without it (a checkout whose environment
/// has no `sql` extra) only the `503` is checked, here as in `no_duckdb_is_a_503`.
async fn has_duckdb(state: &AppState) -> bool {
    // The first query of a server starts the helper: Python and DuckDB are imported and the
    // tables loaded, 2 to 3 s on an idle machine and more than a query's 5 s when the whole
    // workspace's tests run beside it (every test here then failed on this line with a 408).
    // That is setup, not what a test measures, so it gets a minute; the limit the test set, or
    // the default, is back before the test asks anything.
    let limit = state.sql.timeout();
    state.sql.set_timeout(Duration::from_secs(60));
    let probe = ask(state, "select 1 as one").await;
    state.sql.set_timeout(limit);
    match probe {
        Ok(_) => true,
        Err((503, body)) => {
            assert!(body["error"].as_str().unwrap().contains("duckdb"), "{body}");
            false
        }
        Err(other) => panic!("{other:?}"),
    }
}

fn counts(state: &AppState) -> (usize, usize, usize) {
    (
        state.sql.starts.load(Ordering::Relaxed),
        state.sql.loads.load(Ordering::Relaxed),
        state.reads.cache.status_computes.load(Ordering::Relaxed),
    )
}

#[tokio::test]
async fn an_aggregate_over_barcas_tables_is_answered_and_an_unchanged_server_loads_nothing() {
    for read_only in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let state = server(dir.path(), read_only, false).await;
        if !has_duckdb(&state).await {
            return;
        }
        let runs = ask(&state, "select count(*) as n from barca.runs")
            .await
            .unwrap();
        assert_eq!(runs.columns, ["n"]);
        assert_eq!(runs.rows, [json!({"n": 0})]);
        assert!(!runs.truncated && runs.hint.is_none() && runs.notes.is_none());
        let nodes = ask(
            &state,
            "select kind, count(*) as n from barca.nodes group by all",
        )
        .await
        .unwrap();
        assert_eq!(nodes.rows, [json!({"kind": "asset", "n": 2})]);
        // One helper; `runs` and `nodes` handed over once each; one status computed.
        let after = counts(&state);
        assert_eq!(after, (1, 2, 1), "read_only = {read_only}");
        for _ in 0..3 {
            ask(&state, "select count(*) from barca.runs r, barca.nodes n")
                .await
                .unwrap();
        }
        assert_eq!(counts(&state), after, "an unchanged server loads nothing");
        // A table the query does not name is not loaded, and reading it says so.
        let listed = ask(&state, "show tables").await.unwrap();
        assert_eq!(listed.total, SOURCES.len() as u64);
        // A database write is seen by the next query that names a table.
        barca_service::db::create_run(
            &state.config.resolved.db_path,
            "run-1",
            "get",
            "[]",
            None,
            Some(1),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let runs = ask(
            &state,
            "select run_id, command from barca.runs where steps_total = 1",
        )
        .await
        .unwrap();
        assert_eq!(runs.rows, [json!({"run_id": "run-1", "command": "get"})]);
        // Only the table the query names was handed over again.
        assert_eq!(counts(&state).1, after.1 + 1);
    }
}

#[tokio::test]
async fn rows_past_the_limit_are_counted_not_sent() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    let body = SqlQuery {
        query: "select * from range(50000) t(i)".into(),
        limit: Some(1_000_000),
    };
    let Json(answer) = super::query(State(state.clone()), Ok(Json(body)))
        .await
        .map_err(|e| format!("{e:?}"))
        .unwrap();
    assert_eq!(answer.rows.len(), MAX_LIMIT);
    assert_eq!(answer.total, 50_000);
    assert!(answer.truncated && answer.hint.is_some());
    let answer = ask(&state, "select * from range(50000) t(i)")
        .await
        .unwrap();
    assert_eq!(answer.rows.len(), DEFAULT_LIMIT);
}

/// INV-HEALTH-09: every way around "one SELECT over barca's tables" is a `400` with the
/// usage envelope, and none of them changes what the tables hold.
#[tokio::test]
async fn everything_but_one_select_over_barcas_tables_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    let outside = dir.path().join("outside.csv");
    std::fs::write(&outside, "a\n1\n").unwrap();
    let written = dir.path().join("written.csv");
    let (outside, written) = (outside.display(), written.display());
    let attempts = [
        // A result view, or any relation that is not one of barca's tables.
        "select * from first".to_string(),
        "select * from \"pipeline.py:first\"".to_string(),
        // Files, by every reader and by name.
        format!("select * from read_parquet('{outside}')"),
        format!("select * from read_csv('{outside}')"),
        format!("select * from read_csv_auto('{outside}')"),
        format!("select * from read_json('{outside}')"),
        format!("select * from read_text('{outside}')"),
        format!("select * from read_blob('{outside}')"),
        format!("select * from '{outside}'"),
        "select * from glob('*')".to_string(),
        "select * from 'https://example.invalid/a.parquet'".to_string(),
        // Writes and other statements.
        format!("COPY barca.runs TO '{written}'"),
        format!("COPY (select 1) TO '{written}'"),
        format!("ATTACH '{written}' AS other"),
        format!("EXPORT DATABASE '{written}'"),
        // DuckDB 1.x parses a table-function pragma as a SELECT (2.x as a PRAGMA).
        "PRAGMA database_list".to_string(),
        "PRAGMA table_info('barca.runs')".to_string(),
        "PRAGMA show_tables".to_string(),
        "PRAGMA version".to_string(),
        "PRAGMA database_size".to_string(),
        "PRAGMA storage_info('barca.runs')".to_string(),
        "/* a query */ PRAGMA database_list".to_string(),
        "-- a query\nPRAGMA database_list".to_string(),
        "(PRAGMA database_list)".to_string(),
        format!("PRAGMA import_database('{}')", dir.path().display()),
        "PRAGMA copy_database('memory', 'memory')".to_string(),
        "PRAGMA enable_profiling".to_string(),
        "CALL duckdb_tables()".to_string(),
        "PIVOT barca.runs ON status USING count(*)".to_string(),
        "SET enable_external_access = true".to_string(),
        "RESET enable_external_access".to_string(),
        "INSTALL httpfs".to_string(),
        "LOAD httpfs".to_string(),
        "CREATE TABLE barca.mine AS SELECT 1".to_string(),
        "DROP TABLE barca.runs".to_string(),
        "DELETE FROM barca.runs".to_string(),
        "INSERT INTO barca.runs (run_id) VALUES ('mine')".to_string(),
        "UPDATE barca.runs SET status = 'mine'".to_string(),
        "CALL pragma_version()".to_string(),
        "EXPLAIN ANALYZE select 1".to_string(),
        "CHECKPOINT".to_string(),
        // More than one statement.
        "select 1; select 2".to_string(),
        "select 1; DROP TABLE barca.runs".to_string(),
        format!("select 1; COPY barca.runs TO '{written}'"),
        // A write hidden in a SELECT.
        "WITH gone AS (DELETE FROM barca.runs RETURNING *) SELECT * FROM gone".to_string(),
        "WITH new AS (INSERT INTO barca.runs (run_id) VALUES ('mine') RETURNING run_id) \
         SELECT * FROM new"
            .to_string(),
        "select * from query('DROP TABLE barca.runs')".to_string(),
        // The server's environment.
        "select getenv('HOME')".to_string(),
        "not sql at all".to_string(),
    ];
    for attempt in &attempts {
        let (status, body) = ask(&state, attempt)
            .await
            .expect_err(&format!("answered: {attempt}"));
        assert_eq!(status, 400, "{attempt}: {body}");
        assert_eq!(body["kind"], "usage", "{attempt}");
        assert!(
            body["remediation"]
                .as_str()
                .is_some_and(|r| r.contains("barca.runs")),
            "{attempt}: {body}"
        );
    }
    assert!(!dir.path().join("written.csv").exists());
    // The helper was never replaced, external access is still off, and the tables are
    // what they were.
    assert_eq!(state.sql.starts.load(Ordering::Relaxed), 1);
    let setting = ask(
        &state,
        "select value from duckdb_settings() where name = 'enable_external_access'",
    )
    .await
    .unwrap();
    assert_eq!(setting.rows, [json!({"value": "false"})]);
    let runs = ask(&state, "select count(*) as n from barca.runs")
        .await
        .unwrap();
    assert_eq!(runs.rows, [json!({"n": 0})]);
    let mine = ask(&state, "show tables").await.unwrap();
    assert_eq!(mine.total, SOURCES.len() as u64, "{:?}", mine.rows);
    // An empty query and a body that is not the request are usage errors too.
    let (status, _) = ask(&state, "  ").await.unwrap_err();
    assert_eq!(status, 400);
}

/// Days of CPU in little memory: a cross product of small tables.
const RUNAWAY: &str = "select count(*) from range(100000) a, range(100000) b, range(100000) c";

#[tokio::test]
async fn a_query_past_its_time_is_a_408_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    state.sql.set_timeout(Duration::from_millis(500));
    let started = std::time::Instant::now();
    let (status, body) = ask(&state, RUNAWAY).await.unwrap_err();
    assert_eq!(status, 408, "{body}");
    assert_eq!(body["kind"], "usage");
    assert!(started.elapsed() < Duration::from_millis(500) + CANCEL_GRACE * 2);
    // It was interrupted, not left running: the same helper answers the next query at once.
    state.sql.set_timeout(TIMEOUT);
    let started = std::time::Instant::now();
    ask(&state, "select 1").await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(state.sql.starts.load(Ordering::Relaxed), 1);
    // A query that waits for the helper longer than its time is a 408 as well. The helper is
    // held here as a running query holds it, for the whole of the wait. (Behind a query that
    // itself runs out of time the waiting one has a little time left when that one lets go,
    // because its own time began a moment later: answering then is right, and on a loaded
    // machine it did.)
    state.sql.set_timeout(Duration::from_millis(300));
    let held = state.sql.process.lock().await;
    let (status, body) = ask(&state, "select 1").await.unwrap_err();
    assert_eq!(status, 408, "{body}");
    drop(held);
    // Behind a query that runs out of time, the one waiting gets the 408 or, with the time
    // it has left once the helper is free, its answer. Either way the helper is the same one.
    let (first, second) = tokio::join!(ask(&state, RUNAWAY), ask(&state, "select 1"));
    assert_eq!(first.unwrap_err().0, 408);
    match second {
        Ok(answer) => assert_eq!(answer.rows, [json!({"1": 1})]),
        Err((status, body)) => assert_eq!(status, 408, "{body}"),
    }
    assert_eq!(state.sql.starts.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_killed_helper_is_a_503_for_its_query_and_is_started_again() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    ask(&state, "select count(*) from barca.runs")
        .await
        .unwrap();
    let pid = state.sql.pid().await.expect("a helper runs");
    let kill = |pid: u32| {
        // SAFETY: plain syscall on the helper this test started.
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    };
    // Killed between queries: the next one starts another and loads its tables again.
    // (A query that reaches the helper while it is still dying is the 503 below: a killed
    // process takes a moment to exit, so the query is sent until it is answered.)
    kill(pid);
    let mut answered = None;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        match ask(&state, "select count(*) as n from barca.runs").await {
            Ok(runs) => {
                answered = Some(runs);
                break;
            }
            Err((503, _)) => {}
            Err(other) => panic!("{other:?}"),
        }
    }
    assert_eq!(
        answered.expect("a new helper answers").rows,
        [json!({"n": 0})]
    );
    let started = state.sql.starts.load(Ordering::Relaxed);
    assert!(started >= 2, "{started}");
    // Killed under a query: that query is a 503 naming what to do, the next is answered.
    let second = state.sql.pid().await.unwrap();
    assert_ne!(second, pid);
    let (running, _) = tokio::join!(ask(&state, RUNAWAY), async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        kill(second);
    });
    let (status, body) = running.unwrap_err();
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["kind"], "infra");
    assert!(body["remediation"].as_str().unwrap().contains("again"));
    ask(&state, "select 1").await.unwrap();
    assert_eq!(state.sql.starts.load(Ordering::Relaxed), started + 1);
}

/// A query that needs more memory than DuckDB is given fails as a usage error: nothing is
/// spilled to the server's working directory (DuckDB's default is `.tmp/` there), and the
/// helper and the tables it holds stay, so nobody can make the server reload them at will.
#[tokio::test]
async fn a_query_that_needs_too_much_memory_is_a_400_writes_no_file_and_keeps_the_helper() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    state.sql.set_timeout(Duration::from_secs(60));
    ask(&state, "select count(*) from barca.runs")
        .await
        .unwrap();
    let before = counts(&state);
    for hungry in [
        "select count(*) from (select distinct i, i * 2 as j from range(200000000) t(i))",
        "select string_agg(repeat('x', 1000), '') from range(100000000)",
    ] {
        let (status, body) = ask(&state, hungry).await.unwrap_err();
        assert_eq!(status, 400, "{body}");
        assert_eq!(body["kind"], "usage");
        assert!(body["error"].as_str().unwrap().contains("memory"), "{body}");
    }
    for at in [std::env::current_dir().unwrap(), dir.path().to_path_buf()] {
        assert!(!at.join(".tmp").exists(), "{}", at.display());
    }
    let runs = ask(&state, "select count(*) as n from barca.runs")
        .await
        .unwrap();
    assert_eq!(runs.rows, [json!({"n": 0})]);
    assert_eq!(counts(&state), before, "the helper and its tables stayed");
}

/// An answer is a few megabytes at most: wide rows are refused in the helper before they
/// are read to the end, so neither it nor the server holds a gigabyte of them.
#[tokio::test]
async fn rows_past_the_answer_size_are_refused_not_sent() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    // This test is about size, not time (`a_query_past_its_time_is_a_408_and_stops` is about
    // time): a query gets a minute here, so a loaded machine does not turn a refusal that took
    // seconds into a 408. The wide queries are a terabyte and 30 billion numbers, which no
    // machine reads to the end in a minute: only a helper that stops at the answer's size
    // gives the 400 below, however slow the machine. (They were 10,000 rows with a 4 s wall
    // bound, which a busy machine missed while the helper stopped where it should.)
    state.sql.set_timeout(Duration::from_secs(60));
    for wide in [
        "select repeat('x', 100000) as s from range(10000000)",
        "select range(3000) as l from range(10000000)",
    ] {
        let body = SqlQuery {
            query: wide.into(),
            limit: Some(MAX_LIMIT),
        };
        let (status, envelope) = super::query(State(state.clone()), Ok(Json(body)))
            .await
            .unwrap_err()
            .parts();
        let envelope = envelope.to_json();
        assert_eq!(status.as_u16(), 400, "{wide}: {envelope}");
        assert_eq!(envelope["kind"], "usage");
        let error = envelope["error"].as_str().unwrap();
        assert!(
            error.contains("4MB") && error.contains("narrower"),
            "{error}"
        );
        // Refused at the row that passed 4 MB (the 42nd of 100 KB, about the 250th list),
        // not after the limit's 10,000 rows or the query's ten million.
        let row: usize = error
            .split("reached at row ")
            .nth(1)
            .and_then(|rest| rest.split(')').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("{error}"));
        assert!((40..=400).contains(&row), "{wide}: {error}");
    }
    // Under the size, the same rows are answered, and counted to the end.
    let body = SqlQuery {
        query: "select repeat('x', 100000) as s from range(10000)".into(),
        limit: Some(10),
    };
    let Json(answer) = super::query(State(state.clone()), Ok(Json(body)))
        .await
        .map_err(|e| format!("{e:?}"))
        .unwrap();
    assert_eq!((answer.rows.len(), answer.total), (10, 10_000));
    assert_eq!(state.sql.starts.load(Ordering::Relaxed), 1);
}

/// A stand-in for the helper that runs `script` (Python) instead of the module.
fn impostor(dir: &Path, script: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let code = dir.join("impostor.py");
    std::fs::write(&code, script).unwrap();
    let launcher = dir.join("impostor-python");
    std::fs::write(
        &launcher,
        format!("#!/bin/sh\nexec python3 \"{}\"\n", code.display()),
    )
    .unwrap();
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
    launcher
}

/// The server reads no line longer than [`MAX_LINE`] from the helper, whatever the helper
/// sends: it stops reading and replaces it.
#[tokio::test]
async fn a_helper_line_past_the_cap_is_a_dead_helper() {
    let dir = tempfile::tempdir().unwrap();
    let python = impostor(
        dir.path(),
        "import sys\nprint('{\"ready\": true}', flush=True)\n\
         chunk = 'x' * (1024 * 1024)\n\
         for _ in range(4096):\n    sys.stdout.write(chunk)\n",
    );
    let started = std::time::Instant::now();
    let Err(lost) = Process::start(&python, &shapes()).await else {
        panic!("a helper that sends 4GB on one line was accepted");
    };
    let Lost::Dead(why) = lost else {
        panic!("not a dead helper");
    };
    assert!(why.contains("longer than 16MB"), "{why}");
    assert!(started.elapsed() < Duration::from_secs(20));
}

/// A helper that does not take a table within its time is replaced: the lock it holds is
/// released.
#[tokio::test]
async fn a_table_load_past_its_time_is_a_dead_helper() {
    let dir = tempfile::tempdir().unwrap();
    let python = impostor(
        dir.path(),
        "import time\nprint('{\"ready\": true}', flush=True)\ntime.sleep(600)\n",
    );
    let started = std::time::Instant::now();
    let Err(Lost::Dead(why)) = Process::start(&python, &shapes()).await else {
        panic!("a helper that never loads was accepted");
    };
    assert!(why.contains("did not load barca.runs within"), "{why}");
    assert!(started.elapsed() < LOAD_LIMIT + Duration::from_secs(5));
}

/// One client cannot hold the route for everyone: beyond [`MAX_PENDING`] queries a new
/// one is answered at once.
#[tokio::test]
async fn queries_beyond_the_admitted_ones_are_a_429_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    state.sql.set_timeout(Duration::from_millis(1500));
    let slow: Vec<_> = (0..MAX_PENDING)
        .map(|_| {
            let state = state.clone();
            tokio::spawn(async move { ask(&state, RUNAWAY).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    for _ in 0..5 {
        let started = std::time::Instant::now();
        let body = SqlQuery {
            query: "select 1".into(),
            limit: None,
        };
        let response = axum::response::IntoResponse::into_response(
            super::query(State(state.clone()), Ok(Json(body)))
                .await
                .unwrap_err(),
        );
        // (`into_parts`: the guard on child processes reads a `status()` call as one.)
        let (parts, _) = response.into_parts();
        assert_eq!(parts.status.as_u16(), 429);
        assert_eq!(parts.headers["retry-after"], "1");
        assert!(started.elapsed() < Duration::from_millis(200));
    }
    for held in slow {
        assert_eq!(held.await.unwrap().unwrap_err().0, 408);
    }
    // They are done: the route admits again.
    state.sql.set_timeout(TIMEOUT);
    ask(&state, "select 1").await.unwrap();
}

/// What an answer or an error says about the server: nothing of its home, its project or
/// its Python environment.
#[tokio::test]
async fn no_answer_names_a_directory_of_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    let mut private: Vec<String> = [
        std::env::var("HOME").ok(),
        std::env::current_dir()
            .ok()
            .map(|p| p.display().to_string()),
        Some(std::env::temp_dir().display().to_string()),
        Some(dir.path().display().to_string()),
    ]
    .into_iter()
    .flatten()
    .collect();
    private.push(".duckdb".into());
    for probe in [
        "select * from duckdb_secrets()",
        "select * from duckdb_extensions()",
        "select current_setting('secret_directory') as d",
        "select current_setting('extension_directory') as d",
        "select current_setting('home_directory') as d",
        "select current_setting('temp_directory') as d",
        "select name, value from duckdb_settings()",
        "select * from read_csv('secrets.csv')",
        "select * from read_csv('~/secrets.csv')",
        "select * from glob('~/*')",
        "select * from test_all_types()",
        "select * from duckdb_databases()",
        "INSTALL httpfs",
    ] {
        let said = match ask(&state, probe).await {
            Ok(answer) => serde_json::to_string(&answer).unwrap(),
            Err((_, body)) => body.to_string(),
        };
        for path in &private {
            assert!(
                !said.contains(path.as_str()),
                "{probe} names {path}: {said}"
            );
        }
    }
    let secrets = ask(&state, "select current_setting('secret_directory') as d")
        .await
        .unwrap();
    assert_eq!(secrets.rows, [json!({"d": ""})]);
    // The helper's own directory is scrubbed from an error that carries it.
    let slot = state.sql.process.lock().await;
    let process = slot.as_ref().unwrap();
    let home = process._home.path().display().to_string();
    assert_eq!(
        process.scrub(&format!("Cannot access directory \"{home}/.duckdb\"")),
        "Cannot access directory \"<server>/.duckdb\""
    );
}

/// A query is run as it was sent, never pasted inside another: a comment or a `;` at its
/// end changes nothing, also when the rows are cut and counted.
#[tokio::test]
async fn a_trailing_comment_or_semicolon_does_not_break_a_truncated_query() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    for query in [
        "select * from range(5000) -- c",
        "select * from range(5000); -- c",
        "select * from range(5000) /* c */ ;",
        "select * from range(5000) -- c\n;",
        "select * from range(5000)\n-- c ) ;",
    ] {
        let answer = ask(&state, query)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        assert_eq!((answer.rows.len(), answer.total), (1000, 5000), "{query}");
        assert!(answer.truncated);
    }
    let short = ask(&state, "select ';' as a -- ;").await.unwrap();
    assert_eq!(short.rows, [json!({"a": ";"})]);
    // Every way a query starts is still one: a comment or a parenthesis first, and the
    // statements DuckDB reads as a SELECT.
    for query in [
        "/* how many */ select count(*) as n from barca.runs",
        "-- how many\nselect count(*) as n from barca.runs",
        "/* a /* nested */ comment */ (select count(*) as n from barca.runs)",
        "with r as (select * from barca.runs) select count(*) as n from r",
        "from barca.runs select count(*) as n",
        "values (0)",
        "table barca.runs",
        "describe barca.runs",
        "summarize barca.runs",
        "show tables",
    ] {
        ask(&state, query)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    }
}

/// `query_table` and `query` reach a table by a name the text does not show: every table
/// is loaded for a query that calls one, so it never reads a placeholder or old rows.
#[tokio::test]
async fn a_table_reached_without_being_named_is_loaded() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, false).await;
    if !has_duckdb(&state).await {
        return;
    }
    let runs = ask(
        &state,
        "select count(*) as n from query_table('barca.' || 'ru' || 'ns')",
    )
    .await
    .unwrap();
    assert_eq!(runs.rows, [json!({"n": 0})]);
    assert_eq!(state.sql.loads.load(Ordering::Relaxed), SOURCES.len());
    barca_service::db::create_run(
        &state.config.resolved.db_path,
        "run-1",
        "get",
        "[]",
        None,
        Some(1),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let runs = ask(
        &state,
        "select * from query('select count(*) as n from barca.' || 'ru' || 'ns')",
    )
    .await
    .unwrap();
    assert_eq!(runs.rows, [json!({"n": 1})]);
}

#[tokio::test]
async fn no_duckdb_is_a_503_that_names_the_extra_and_no_other_route_is_affected() {
    let dir = tempfile::tempdir().unwrap();
    let state = server(dir.path(), false, true).await;
    let (status, body) = ask(&state, "select 1").await.unwrap_err();
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["kind"], "infra");
    assert!(body["error"].as_str().unwrap().contains("duckdb"), "{body}");
    assert!(
        body["remediation"].as_str().unwrap().contains("barca[sql]"),
        "{body}"
    );
    let nodes = crate::state_routes::state(
        State(state.clone()),
        axum::extract::Query(Default::default()),
    )
    .await
    .map_err(|e| format!("{e:?}"))
    .unwrap();
    assert_eq!(nodes.0.len(), 2);
}

/// The helper gets none of the server's credentials, and no `PYTHON*` variable but the two
/// an interpreter may need to find `barca`.
#[test]
fn the_helper_keeps_no_credential_of_the_server() {
    for name in [
        "AWS_SECRET_ACCESS_KEY",
        "AZURE_STORAGE_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "BARCA_SERVER_TOKEN",
        "BARCA_STORAGE_OPTIONS",
        "HOME",
        "PYTHONSTARTUP",
        "PYTHONINSPECT",
        "PYTHONWARNINGS",
        "PYTHONBREAKPOINT",
    ] {
        assert!(!ENV_KEPT.contains(&name), "{name}");
    }
    for name in ["PYTHONPATH", "PYTHONHOME"] {
        assert!(ENV_KEPT.contains(&name), "{name}");
    }
}
