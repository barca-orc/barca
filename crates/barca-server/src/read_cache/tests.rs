use super::*;
use crate::state::AppState;

const PIPELINE: &str = "from barca import asset\nfrom helpers import compute\n\n\
    @asset()\ndef first() -> dict:\n    return {\"n\": compute()}\n\n\
    @asset(inputs={\"first\": first})\ndef second(first: dict) -> dict:\n    return first\n";

fn state_in(dir: &Path) -> AppState {
    state_with(dir, false)
}

fn state_with(dir: &Path, read_only: bool) -> AppState {
    let file = dir.join("pipeline.py");
    std::fs::write(&file, PIPELINE).unwrap();
    std::fs::write(dir.join("helpers.py"), "def compute():\n    return 1\n").unwrap();
    let mut resolved = barca_service::config::resolve_in(None, dir).unwrap();
    // Match the production layout: WAL sidecar churn belongs below .barca,
    // outside the import directory stamps whose changes invalidate the graph.
    std::fs::create_dir_all(dir.join(".barca")).unwrap();
    resolved.db_path = dir.join(".barca/metadata.db").display().to_string();
    // The graph's sources include the working directory (imports resolve from the project
    // root), which every test of this binary shares (`test_support::leave_source_tree`).
    // Tests that open the metadata create `.barca` in it, whatever `db_path` says, and a
    // build directory's first run has none yet: created while a test here polls, it is an
    // edit of a source directory, and the graph is rightly not kept. Create it before any
    // test here waits for its sources to be still.
    crate::test_support::leave_source_tree();
    barca_service::db::ensure_env_dirs(&resolved.env).unwrap();
    AppState::new(crate::ServeConfig {
        files: vec![file.display().to_string()],
        host: "127.0.0.1".parse().unwrap(),
        port: 0,
        watch: false,
        schedule: false,
        timezone: "utc".into(),
        python: "/nonexistent-barca-python".into(),
        resolved,
        read_only,
    })
}

async fn poll(state: &AppState) -> Vec<crate::views::NodeState> {
    crate::state_routes::state(
        axum::extract::State(state.clone()),
        axum::extract::Query(Default::default()),
    )
    .await
    .map_err(|e| format!("{e:?}"))
    .unwrap()
    .0
}

fn loads(state: &AppState) -> (usize, usize) {
    (
        state.reads.cache.dag_loads.load(Ordering::Relaxed),
        state.reads.cache.status_computes.load(Ordering::Relaxed),
    )
}

/// Requests that must load (a run, `GET /state` after a change) and arrive while a load is in
/// progress wait for it. They used to load one after the other, each for itself. The first of
/// them loads, and that load began after the others were made, so it answers them too.
#[tokio::test]
async fn requests_that_waited_for_a_load_together_are_answered_by_one_load() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_in(dir.path());
    let sources = &state.reads.sources;
    let loads = || *sources.loads.borrow();
    sources.current_dag().await.unwrap();
    assert_eq!(loads(), 1);
    // Polled in order: the first holds the lock and loads; the others are made meanwhile.
    let (a, b, c, d) = tokio::join!(
        sources.current_dag(),
        sources.current_dag(),
        sources.current_dag(),
        sources.current_dag(),
    );
    assert_eq!(
        loads(),
        3,
        "one for the first, one for the three that waited"
    );
    let (b, c, d) = (b.unwrap(), c.unwrap(), d.unwrap());
    assert!(Arc::ptr_eq(&b, &c) && Arc::ptr_eq(&c, &d));
    assert!(!Arc::ptr_eq(&a.unwrap(), &b));
    // A request made after that load began is not answered by it.
    sources.current_dag().await.unwrap();
    assert_eq!(loads(), 4);
}

/// The regression guard: a poll that finds nothing changed neither parses the sources nor
/// decides a cache state again. An edit to a helper module the steps read, or a database
/// write, is seen by the next poll.
#[tokio::test]
async fn an_unchanged_poll_reuses_the_graph_and_the_status() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_in(dir.path());
    barca_service::db::init_db(&state.config.resolved.db_path)
        .await
        .unwrap();
    std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));

    let first = poll(&state).await;
    assert_eq!(loads(&state), (1, 1));
    for _ in 0..3 {
        poll(&state).await;
    }
    assert_eq!(
        loads(&state),
        (1, 1),
        "nothing changed: nothing is parsed or decided again"
    );
    let walks = |state: &AppState| state.reads.cache.paths_walks.load(Ordering::Relaxed);
    assert_eq!(walks(&state), 1, "the tick walk runs once per loaded graph");

    // The rollup sums the status result the poll computed: none is computed for it.
    let rollup = crate::state_routes::rollup(
        axum::extract::State(state.clone()),
        axum::extract::Query(Default::default()),
    )
    .await
    .map_err(|e| format!("{e:?}"))
    .unwrap()
    .0;
    assert_eq!(rollup.root().nodes, first.len());
    assert_eq!(loads(&state), (1, 1), "the rollup reuses the kept status");

    // A helper module edit changes `first`'s run hash.
    std::fs::write(
        dir.path().join("helpers.py"),
        "def compute():\n    return 2\n",
    )
    .unwrap();
    poll(&state).await;
    assert_eq!(loads(&state), (2, 2), "the helper edit is seen at once");
    assert_eq!(walks(&state), 2, "a new graph is walked again");

    // A database write (another process's run) is seen at once.
    std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));
    poll(&state).await;
    let before = loads(&state);
    barca_service::db::upsert_schedule_state(&state.config.resolved.db_path, "p.py:first", 1)
        .await
        .unwrap();
    poll(&state).await;
    assert_eq!(loads(&state), (before.0, before.1 + 1), "{first:?}");
}

/// The tick record is read once per state of the graph and the database, however many
/// polls ask (#964): a poll that finds nothing changed reads nothing.
#[tokio::test]
async fn the_tick_record_is_read_once_until_something_changes() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_in(dir.path());
    let db = state.config.resolved.db_path.clone();
    barca_service::db::init_db(&db).await.unwrap();
    let dag = state.reads.inspect_dag().await.unwrap();
    let id = dag
        .topo_order()
        .into_iter()
        .find(|id| id.ends_with(":first"))
        .unwrap()
        .to_string();
    let tick = |slot: i64, run: &'static str| {
        let (db, id) = (db.clone(), id.clone());
        async move {
            use barca_service::db::{NewTick, TickDecision, TickTargetOutcome};
            let new = NewTick {
                schedule_id: &id,
                scheduled_at: slot,
                action: TickDecision::Fired,
                skipped_for: None,
                run_id: Some(run),
            };
            barca_service::db::record_tick(&db, new).await.unwrap();
            let targets = [(id.clone(), TickTargetOutcome::UpToDate)];
            barca_service::db::record_tick_finished(
                &db,
                &id,
                slot,
                run,
                slot as f64 + 2.0,
                "success",
                &targets,
            )
            .await
            .unwrap();
        }
    };
    let reads = |state: &AppState| state.reads.cache.checks_reads.load(Ordering::Relaxed);
    let now = chrono::Utc::now().timestamp();
    tick(now - 120, "run-1").await;
    std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));

    let rows = poll(&state).await;
    let first = rows.iter().find(|n| n.status.id == id).unwrap();
    let check = first.status.last_check.as_ref().expect("its last check");
    assert_eq!(check.schedule, id);
    assert_eq!(
        check.outcome,
        barca_service::db::TickTargetOutcome::UpToDate,
        "{rows:?}"
    );
    let after_first = reads(&state);
    assert!(after_first >= 1);
    for _ in 0..3 {
        poll(&state).await;
    }
    assert_eq!(
        reads(&state),
        after_first,
        "nothing changed: nothing is read"
    );

    // A newer tick is a database write: the next poll reads the record again.
    tick(now - 60, "run-2").await;
    std::thread::sleep(SOURCES_SETTLED + Duration::from_millis(100));
    let rows = poll(&state).await;
    assert!(reads(&state) > after_first);
    let first = rows.iter().find(|n| n.status.id == id).unwrap();
    let at = chrono::DateTime::from_timestamp(now - 58, 0).unwrap();
    assert_eq!(
        first.status.last_check.as_ref().unwrap().at,
        at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    );
}

#[test]
fn a_stamp_sees_an_edit_a_new_file_and_a_removed_one() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.py");
    let b = dir.path().join("b.py");
    std::fs::write(&a, "x = 1\n").unwrap();
    let stamp = Stamp::of([a.clone(), b.clone()]);
    assert_eq!(stamp.again(), stamp);
    std::fs::write(&a, "x = 22\n").unwrap();
    assert_ne!(stamp.again(), stamp, "an edit");
    let stamp = stamp.again();
    std::fs::write(&b, "").unwrap();
    assert_ne!(
        stamp.again(),
        stamp,
        "a file created where an import looked"
    );
    let stamp = stamp.again();
    std::fs::remove_file(&a).unwrap();
    assert_ne!(stamp.again(), stamp, "a removed file");
}

#[test]
fn a_stamp_is_trusted_only_once_its_files_have_been_still() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.py");
    std::fs::write(&a, "x = 1\n").unwrap();
    let stamp = Stamp::of([a.clone()]);
    let now = SystemTime::now();
    assert!(!stamp.settled(now, Duration::from_secs(2)));
    assert!(stamp.settled(now + Duration::from_secs(3), Duration::from_secs(2)));
}

/// A database change (a run writing it) is answered at once with the last result while
/// the new one is computed, when that takes longer than [`STATUS_WAIT`]; a quick one is
/// waited for; a failed one is reported on the next request instead of hidden.
#[tokio::test]
async fn a_slow_status_after_a_change_is_answered_with_the_last_one_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_in(dir.path());
    let db_path = state.config.resolved.db_path.clone();
    barca_service::db::init_db(&db_path).await.unwrap();
    let dag = state.reads.inspect_dag().await.unwrap();
    let snapshot = state.reads.read_snapshot().await.unwrap();
    let base = (*state
        .reads
        .whole_status(&dag, &state.reads.db_state(), &snapshot)
        .await
        .unwrap())
    .clone();
    let tagged = |tag: &str| {
        let mut result = base.clone();
        result.target = Some(tag.to_string());
        result
    };
    let query: StatusQuery = (vec!["test".into()], 0, false);
    let ask = |compute: Box<dyn FnOnce() -> Result<StatusResult, BarcaError> + Send>,
               delay: Duration| {
        let (state, dag, query) = (state.clone(), dag.clone(), query.clone());
        async move {
            let db = state.reads.db_state();
            state
                .reads
                .cached_status(&dag, &db, query, move || async move {
                    tokio::time::sleep(delay).await;
                    compute()
                })
                .await
                .map(|r| r.target.clone().unwrap())
        }
    };
    let write = |run: &'static str| {
        let db_path = db_path.clone();
        async move {
            barca_service::db::create_run(&db_path, run, "get", "[]", None, Some(1))
                .await
                .unwrap();
        }
    };

    let one = tagged("one");
    assert_eq!(
        ask(Box::new(move || Ok(one)), Duration::ZERO)
            .await
            .unwrap(),
        "one"
    );

    // Slow: answered with the last result within the wait, then caught up.
    write("a").await;
    let two = tagged("two");
    let asked = Instant::now();
    let answer = ask(Box::new(move || Ok(two)), Duration::from_secs(3)).await;
    assert_eq!(answer.unwrap(), "one");
    assert!(asked.elapsed() < STATUS_WAIT + Duration::from_millis(500));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let answer = ask(Box::new(|| panic!("computed already")), Duration::ZERO).await;
    assert_eq!(answer.unwrap(), "two");

    // Quick: waited for, so a small project sees every change at once.
    write("b").await;
    let three = tagged("three");
    let answer = ask(Box::new(move || Ok(three)), Duration::from_millis(50)).await;
    assert_eq!(answer.unwrap(), "three");

    // Failed: this request gets the last result; the next computes, and fails, itself.
    write("c").await;
    let failing = || Err(BarcaError::Db("database unusable".into()));
    let answer = ask(Box::new(failing), Duration::ZERO).await;
    assert_eq!(answer.unwrap(), "three");
    for _ in 0..2 {
        let answer = ask(Box::new(failing), Duration::ZERO).await;
        assert!(
            answer.is_err(),
            "a failure is not hidden behind an old result"
        );
    }
    let four = tagged("four");
    assert_eq!(
        ask(Box::new(move || Ok(four)), Duration::ZERO)
            .await
            .unwrap(),
        "four"
    );
}

/// Both server modes read a current WAL database in place without migrating it.
#[tokio::test]
async fn read_only_server_reads_current_schema_in_place() {
    for read_only in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let state = state_with(dir.path(), read_only);
        barca_service::db::init_db(&state.config.resolved.db_path)
            .await
            .unwrap();
        let snapshot = state.reads.read_snapshot().await.unwrap();
        assert!(
            barca_service::db::is_read_view(&snapshot.path),
            "read_only = {read_only}"
        );
    }
}

#[tokio::test]
async fn read_only_warms_at_start_even_when_the_writer_never_settles() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(dir.path(), true);
    barca_service::db::init_db(&state.config.resolved.db_path)
        .await
        .unwrap();
    // A future mtime makes the database persistently unsettled without a racing writer.
    std::fs::File::open(&state.config.resolved.db_path)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new().set_modified(SystemTime::now() + Duration::from_secs(3600)),
        )
        .unwrap();
    assert!(
        !state
            .reads
            .db_state()
            .still_for(crate::health_view::WARM_AFTER_STILL)
    );
    let warming = tokio::spawn(crate::health_view::keep_warm(state.clone()));
    let warmed = tokio::time::timeout(Duration::from_secs(5), async {
        while loads(&state).1 == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if warmed.is_err() {
        state.lifecycle.shutdown.cancel();
        warming.await.unwrap();
        panic!("the first status was not computed without a client or a settled DB");
    }
    // A client keeps warming active; the writer's next settled change is picked up.
    poll(&state).await;
    let before = loads(&state).1;
    std::fs::File::open(&state.config.resolved.db_path)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(5)),
        )
        .unwrap();
    let refreshed = tokio::time::timeout(Duration::from_secs(5), async {
        while loads(&state).1 <= before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    state.lifecycle.shutdown.cancel();
    warming.await.unwrap();
    refreshed.expect("a settled change is warmed again while a client polls");
}

#[tokio::test]
async fn health_and_graph_routes_answer_while_large_status_computes() {
    use axum::extract::State;
    let dir = tempfile::tempdir().unwrap();
    let state = state_with(dir.path(), true);
    let mut source = String::from("from barca import asset\n");
    for i in 0..1000 {
        source.push_str(&format!("@asset()\ndef node_{i}():\n    return {i}\n"));
    }
    std::fs::write(&state.config.files[0], source).unwrap();
    barca_service::db::init_db(&state.config.resolved.db_path)
        .await
        .unwrap();
    let computing = tokio::spawn({
        let state = state.clone();
        async move { crate::health_view::state_rows(&state).await.unwrap() }
    });
    tokio::task::yield_now().await;
    // What is asserted is that both routes answer beside the computation, and it beside
    // them: a route stuck behind it fails the limit. The limit is not a measure of how
    // long a route may take. It was one second, which the two routes' own work (0.1 s
    // here on an idle machine, the status itself 0.2 s) passed on a busy one.
    for _ in 0..3 {
        let started = Instant::now();
        let _ = crate::state_routes::health(State(state.clone())).await;
        let _ = crate::assets::assets(State(state.reads.clone()))
            .await
            .unwrap();
        assert!(started.elapsed() < crate::test_support::LIMIT);
        tokio::task::yield_now().await;
    }
    assert_eq!(computing.await.unwrap().len(), 1000);
}
