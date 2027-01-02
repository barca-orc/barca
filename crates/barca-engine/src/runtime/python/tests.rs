//! The Python pool on its own: the frame a worker is sent, its socket, its start and its end.
//! What the loop does with a runtime is tested in `io_loop`, against one with no process.

use super::frame::build_step_json;
use super::*;
use crate::coordinator::{Coordinator, Item, ItemSpec, NodeSpec};
use crate::runtime::Events;
use barca_proc::protocol::read_frame;
use std::collections::HashMap;

/// The frame a worker is sent for `item`: the loop's work for it, written by this runtime.
fn frame_of(item: &Item, coord: &Coordinator) -> serde_json::Value {
    build_step_json(&crate::io_loop::work_of(item, coord, None))
}

fn test_spec(name: &str) -> ItemSpec {
    ItemSpec::of(std::sync::Arc::new(NodeSpec {
        invoke: std::sync::Arc::new(barca_model::python_content::branch(&format!("p.py:{name}"))),
        timeout_seconds: 300,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        serializer: None,
        sinks: Vec::new(),
        kind: "asset".to_string(),
        partition_source: false,
        keyed_sources: Vec::new(),
    }))
}

fn test_config(run_id: &str) -> PythonConfig {
    PythonConfig {
        python: PathBuf::from("python3"),
        run_id: format!("{run_id}-{}", std::process::id()),
        artifact_root: ".".to_string(),
        storage_options_json: None,
        agent_mode: false,
        upload_snapshot_prefix: None,
        sink_staging: None,
        process_memory_budget: None,
        sink_staging_budget: None,
        sinks: None,
    }
}

/// A pool that sends its events nowhere a test reads.
fn test_pool(run_id: &str) -> PythonPool {
    let (events, rx) = Events::test(64);
    // Kept open: a closed queue ends a worker's I/O task at its first event.
    std::mem::forget(rx);
    PythonPool::start(test_config(run_id), events).unwrap()
}

#[test]
fn a_failed_attempt_reads_as_python_prints_it() {
    assert_eq!(
        traceback_lines(
            "ValueError",
            "bad input",
            "  File \"p.py\", line 3, in a\n    raise ValueError(\"bad input\")"
        ),
        [
            "Traceback (most recent call last):",
            "  File \"p.py\", line 3, in a",
            "    raise ValueError(\"bad input\")",
            "ValueError: bad input",
        ]
    );
    assert_eq!(traceback_lines("KeyError", "", ""), ["KeyError"]);
}

#[tokio::test]
async fn a_live_process_is_not_reaped_and_a_dead_one_is() {
    let mut sleeper = barca_proc::helper_proc::spawn_std(Command::new("sleep").arg("5")).unwrap();
    assert!(reap_briefly(&mut sleeper, &Guard::none()).await.is_none());
    sleeper.kill().unwrap();
    let status = reap_briefly(&mut sleeper, &Guard::none())
        .await
        .expect("killed process reaped");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}

#[tokio::test]
async fn completed_receipts_do_not_overtake_their_stdout_frames() {
    crate::leave_source_tree();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    let (commands, rx) = mpsc::unbounded_channel();
    let (events, mut event_rx) = Events::test(16);
    let task = tokio::spawn(worker_io_task(0, stream, rx, events, Default::default()));
    commands
        .send(crate::wire::encode_steps(&[
            serde_json::json!({"node_id":"a"}),
            serde_json::json!({"node_id":"b"}),
        ]))
        .unwrap();
    let assigned: serde_json::Value = read_frame(&mut peer).await.unwrap().unwrap();
    let mut peer = peer.into_std().unwrap();
    peer.set_nonblocking(false).unwrap();
    let a = serde_json::json!({"path":"/a.json","format":"json","size_bytes":1});
    let b = serde_json::json!({"path":"/b.json","format":"json","size_bytes":1});
    // Queue a valid producer sequence before this single-threaded runtime polls
    // the receiver. The journal is ahead of socket consumption, not socket writes.
    barca_proc::protocol::write_message(
        &mut peer,
        &serde_json::json!({"type":"log","node_id":"a","line":"a output"}),
    )
    .unwrap();
    std::fs::write(
        assigned["result_journal"].as_str().unwrap(),
        format!("{}\n", serde_json::json!(["a", "step_completed", 0.1, a])),
    )
    .unwrap();
    barca_proc::protocol::write_message(
        &mut peer,
        &serde_json::json!({"type":"result_checkpoint","completed":1}),
    )
    .unwrap();
    barca_proc::protocol::write_message(
        &mut peer,
        &serde_json::json!({"type":"log","node_id":"b","line":"b output"}),
    )
    .unwrap();
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(assigned["result_journal"].as_str().unwrap())
            .unwrap();
        writeln!(
            file,
            "{}",
            serde_json::json!(["b", "step_completed", 0.2, b])
        )
        .unwrap();
    }
    barca_proc::protocol::write_message(&mut peer, &serde_json::json!({"type":"results","node_ids":["a","b"],"statuses":["step_completed","step_completed"],"elapsed_seconds":[0.1,0.2],"details":crate::wire::encode_table(&[a,b],true)})).unwrap();
    let mut seen = Vec::new();
    for _ in 0..5 {
        let event = tokio::time::timeout(Duration::from_secs(2), event_rx.recv())
            .await
            .unwrap()
            .unwrap();
        seen.push(match event.1 {
            Event::Log { step, .. } => format!("log:{step}"),
            Event::Completed { step, .. } => format!("done:{step}"),
            Event::BatchDone { .. } => "finished".to_string(),
            other => panic!("unexpected {other:?}"),
        });
    }
    drop(commands);
    drop(peer);
    task.await.unwrap();
    assert_eq!(seen, ["log:a", "done:a", "log:b", "done:b", "finished"]);
}

#[test]
fn build_step_json_includes_sinks() {
    let mut coord = Coordinator::new();
    let spec = ItemSpec {
        run_hash: Some("abc123".to_string()),
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(barca_model::python_content::branch("f.py:a")),
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            serializer: Some("parquet".to_string()),
            sinks: vec![
                barca_model::model::SinkDecl {
                    path: "abfss://cont@acct.dfs.core.windows.net/exports/a.parquet".to_string(),
                    serializer: Some(barca_model::model::SerializerKind::Parquet),
                    ..Default::default()
                },
                barca_model::model::SinkDecl {
                    path: "exports/a.pkl".to_string(),
                    serializer: None,
                    ..Default::default()
                },
            ],
            kind: "asset".to_string(),
            partition_source: false,
            keyed_sources: Vec::new(),
        }))
    };
    let id = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:a"),
        spec,
        Vec::new(),
    );
    let step = frame_of(coord.item(id), &coord);

    assert_eq!(
        step["sinks"],
        serde_json::json!([
            {"path": "abfss://cont@acct.dfs.core.windows.net/exports/a.parquet", "serializer": "parquet"},
            {"path": "exports/a.pkl", "serializer": null},
        ])
    );
    assert_eq!(step["serializer"], serde_json::json!("parquet"));
}

#[test]
fn build_step_json_includes_param_types_from_spec() {
    use barca_model::model::ValueType;

    let mut coord = Coordinator::new();
    let spec = ItemSpec {
        upstream_inputs: HashMap::from([("orders".to_string(), "f.py:upstream".to_string())]),
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(
                barca_model::python_content::PythonFunction {
                    source_file: "f.py".to_string(),
                    function_name: "downstream".to_string(),
                    param_types: HashMap::from([("orders".to_string(), ValueType::Polars)]),
                    return_type: Some(ValueType::Polars),
                }
                .into_invocation(),
            ),
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            serializer: None,
            sinks: Vec::new(),
            kind: "asset".to_string(),
            partition_source: false,
            keyed_sources: Vec::new(),
        }))
    };
    let id = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:downstream"),
        spec,
        Vec::new(),
    );
    let step = frame_of(coord.item(id), &coord);

    assert_eq!(step["param_types"]["orders"], "polars");
    assert_eq!(step["return_type"], "polars");
}

#[test]
fn build_step_json_empty_sinks_serializes_as_empty_array() {
    let mut coord = Coordinator::new();
    let spec = ItemSpec {
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(barca_model::python_content::branch("f.py:a")),
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            serializer: None,
            sinks: Vec::new(),
            kind: "asset".to_string(),
            partition_source: false,
            keyed_sources: Vec::new(),
        }))
    };
    let id = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:a"),
        spec,
        Vec::new(),
    );
    let step = frame_of(coord.item(id), &coord);
    assert_eq!(step["sinks"], serde_json::json!([]));
    assert_eq!(step["run_hash"], serde_json::Value::Null);
}

/// Regression test for #93: a `collect()` param must be sent to the
/// worker as the `{"_collected": true, "artifacts": [...]}` marker with
/// every partition artifact, not collapsed to a single path.
#[test]
fn build_step_json_sends_collected_param_as_artifact_list() {
    let mut coord = Coordinator::new();
    let mut spec = ItemSpec {
        upstream_inputs: HashMap::from([("data".to_string(), "f.py:source".to_string())]),
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(barca_model::python_content::branch("f.py:sink")),
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            serializer: None,
            sinks: Vec::new(),
            kind: "asset".to_string(),
            partition_source: false,
            keyed_sources: Vec::new(),
        }))
    };
    spec.collected_inputs.insert(
        "data".to_string(),
        vec![
            barca_compile::dispatch::OutputRef {
                path: "f--source_key_a.json".to_string(),
                format: "json".to_string(),
                size_bytes: 10,
                elapsed_seconds: None,
                content_hash: None,
            },
            barca_compile::dispatch::OutputRef {
                path: "f--source_key_b.json".to_string(),
                format: "json".to_string(),
                size_bytes: 12,
                elapsed_seconds: None,
                content_hash: None,
            },
        ]
        .into(),
    );
    let id = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:sink"),
        spec,
        Vec::new(),
    );
    let step = frame_of(coord.item(id), &coord);

    assert_eq!(
        step["inputs"]["data"],
        serde_json::json!({
            "_collected": true,
            "artifacts": [
                {"path": "f--source_key_a.json", "format": "json"},
                {"path": "f--source_key_b.json", "format": "json"},
            ],
        })
    );
}

#[test]
fn inline_branch_results_are_refused() {
    let inline = serde_json::json!({"path":"", "format":"json", "size_bytes":3, "json":"123"});
    assert!(matches!(
        branch_result(Ok(Some(&inline)), true),
        ParallelResult::Error { .. }
    ));
}

/// #285: a finished branch is answered with its artifact, whatever its format, and the
/// coordinator does not read a file it could not pass on as it is.
#[test]
fn a_finished_branch_is_answered_with_where_its_artifact_is() {
    for (format, frame_type) in [
        ("json", None),
        ("pickle", None),
        ("parquet", Some("polars")),
    ] {
        let mut artifact = serde_json::json!({
            "path": "/nowhere/branch.out", "format": format, "size_bytes": 3
        });
        if let Some(t) = frame_type {
            artifact["frame_type"] = serde_json::json!(t);
        }
        let ParallelResult::Ok { artifact } = branch_result(Ok(Some(&artifact)), true) else {
            panic!("a finished {format} branch must be ok");
        };
        assert_eq!(
            artifact,
            barca_proc::protocol::BranchArtifact {
                path: "/nowhere/branch.out".to_string(),
                format: format.to_string(),
                frame_type: frame_type.map(str::to_string),
            }
        );
    }
}

#[test]
fn legacy_inline_requests_are_refused() {
    let artifact = serde_json::json!({"path":"/a.json", "format":"json", "size_bytes":3});
    assert!(matches!(
        branch_result(Ok(Some(&artifact)), false),
        ParallelResult::Error { .. }
    ));
}

#[test]
fn a_failed_branch_is_answered_with_its_error_and_a_missing_artifact_is_an_error() {
    for artifact_results in [true, false] {
        let ParallelResult::Error { error } =
            branch_result(Err("ValueError: boom"), artifact_results)
        else {
            panic!("a failed branch is an error");
        };
        assert_eq!(error, "ValueError: boom");
        assert!(matches!(
            branch_result(Ok(None), artifact_results),
            ParallelResult::Error { .. }
        ));
    }
}

/// The worker is told which steps are branches: it reports a result it cannot write as
/// an error for the caller, and records the frame type of one it can.
#[test]
fn build_step_json_marks_parallel_branches() {
    let mut coord = Coordinator::new();
    let spec = ItemSpec {
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(barca_model::python_content::branch("f.py:a")),
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            serializer: None,
            sinks: Vec::new(),
            kind: "task".to_string(),
            partition_source: false,
            keyed_sources: Vec::new(),
        }))
    };
    let parent = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:a"),
        spec.clone(),
        Vec::new(),
    );
    assert_eq!(frame_of(coord.item(parent), &coord)["branch"], false);
    let (_, children) = coord.on_parallel_requested(parent, vec![("f.py:a".into(), spec)]);
    assert_eq!(frame_of(coord.item(children[0]), &coord)["branch"], true);
}

/// #332: a branch is told where to write its result, in its group's own directory and
/// under its own number.
#[test]
fn build_step_json_gives_a_branch_its_own_result_path() {
    let mut coord = Coordinator::new();
    let spec = ItemSpec {
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(barca_model::python_content::branch("f.py:a")),
            timeout_seconds: 300,
            retries: 1,
            weight: 1,
            retry_backoff_seconds: 0.0,
            serializer: None,
            sinks: Vec::new(),
            kind: "task".to_string(),
            partition_source: false,
            keyed_sources: Vec::new(),
        }))
    };
    let parent = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:a"),
        spec.clone(),
        Vec::new(),
    );
    // The same call twice in one group: two branches, two paths.
    let (group, children) = coord.on_parallel_requested(
        parent,
        vec![("f.py:a".into(), spec.clone()), ("f.py:a".into(), spec)],
    );
    assert_eq!(
        frame_of(coord.item(children[0]), &coord)["branch_path"],
        serde_json::Value::Null,
        "no directory, no path: the worker names the file as it used to"
    );
    coord.set_group_result_dir(group, PathBuf::from("/p/.barca/branches/r1-77/3"));
    let paths: Vec<String> = children
        .iter()
        .map(|&c| {
            frame_of(coord.item(c), &coord)["branch_path"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(
        paths,
        [
            format!("/p/.barca/branches/r1-77/3/{}", children[0].0),
            format!("/p/.barca/branches/r1-77/3/{}", children[1].0),
        ]
    );
    assert_ne!(paths[0], paths[1]);
    assert_eq!(
        frame_of(coord.item(parent), &coord)["branch_path"],
        serde_json::Value::Null
    );
}

fn sh(script: &str) -> Command {
    use std::os::unix::process::CommandExt;
    let mut cmd = Command::new("sh");
    cmd.args(["-c", script]).process_group(0);
    cmd
}

/// #292: a worker that ends without connecting (a Ctrl-C used to end one that was still
/// starting) is reported when it ends, not after the ten seconds allowed for connecting.
#[cfg(unix)]
#[tokio::test]
async fn a_worker_that_exits_before_connecting_fails_the_start_at_once() {
    let mut pool = test_pool("exits-early");
    pool.launch(sh("exit 3"), 0).unwrap();
    let started = std::time::Instant::now();
    let why = loop {
        let failed = pool.fail_dead_starts();
        if let Some(why) = failed.into_iter().next() {
            break why;
        }
        assert!(
            started.elapsed() < WORKER_CONNECT_LIMIT / 2,
            "still waiting"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert!(
        why.contains("exited before it connected") && why.contains("exit status: 3"),
        "{why}"
    );
    assert!(pool.pending.is_empty());
    Box::new(pool).shutdown().await;
}

/// #292: a worker that is still starting when the run ends (cancelled, say) is not left
/// running: `shutdown` stops and reaps it, though it never joined the pool.
#[cfg(unix)]
#[tokio::test]
async fn shutdown_stops_a_worker_that_never_connected() {
    let mut pool = test_pool("never-connects");
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    // Never connects: a worker held in its start-up.
    pool.launch(
        sh(&format!("echo $$ > {}; exec sleep 60", pid_file.display())),
        0,
    )
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !std::fs::read_to_string(&pid_file).is_ok_and(|s| s.ends_with('\n')) {
        assert!(std::time::Instant::now() < deadline, "the worker never ran");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let at = std::time::Instant::now();
    Box::new(pool).shutdown().await;
    assert!(
        at.elapsed() < WORKER_CONNECT_LIMIT / 2,
        "{:?}",
        at.elapsed()
    );
    let pid: i64 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        !barca_model::process::pid_alive(pid),
        "the worker is still running"
    );
}

/// A guard that writes the lines it is told to `log`, and `end` when its pipe ends.
#[cfg(unix)]
fn recording_guard(dir: &Path) -> (Arc<Guard>, PathBuf) {
    let log = dir.join("guard-log");
    let script = format!(
        "while read line; do echo \"$line\" >> {log}; done; echo end >> {log}",
        log = log.display()
    );
    let guard = Guard::started_as(
        "/bin/sh".into(),
        vec!["-c".into(), script.into()],
        Duration::ZERO,
    );
    (Arc::new(guard), log)
}

#[cfg(unix)]
async fn guard_log_is(log: &Path, want: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let got = std::fs::read_to_string(log).unwrap_or_default();
        if got == want {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the guard was told {got:?}, not {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A stand-in for the interpreter that writes its pid to `<dir>/pid-<worker id>` and then
/// runs `then`.
#[cfg(unix)]
fn stand_in_python(dir: &Path, then: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("python");
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\necho $$ > {dir}/pid-$BARCA_WORKER_ID.tmp\nmv {dir}/pid-$BARCA_WORKER_ID.tmp {dir}/pid-$BARCA_WORKER_ID\n{then}\n",
            dir = dir.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[cfg(unix)]
async fn pid_of(dir: &Path, worker_id: usize) -> u32 {
    let file = dir.join(format!("pid-{worker_id}"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(pid) = std::fs::read_to_string(&file) {
            return pid.trim().parse().unwrap();
        }
        assert!(std::time::Instant::now() < deadline, "the worker never ran");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// #1352: the pool tells the process's guard the process group of every worker it starts,
/// after it has started them, and tells it to forget each one when it stops it. Shutting the
/// pool down does not end the guard: it is the process's, for its next pool too.
#[cfg(unix)]
#[tokio::test]
async fn the_guard_is_told_each_worker_and_forgets_it_when_the_pool_stops_it() {
    let dir = tempfile::tempdir().unwrap();
    let (guard, log) = recording_guard(dir.path());
    let mut config = test_config("guard-told");
    config.python = stand_in_python(dir.path(), "exec sleep 60");
    let (events, rx) = Events::test(64);
    std::mem::forget(rx);
    let mut pool = PythonPool::start(config, events).unwrap();
    pool.guard = guard.clone();
    assert_eq!(guard.pid(), None, "a pool without a worker started a guard");
    assert_eq!(pool.start_workers(2), 2);
    let guard_pid = guard.pid().expect("starting workers starts the guard");
    let (first, second) = (pid_of(dir.path(), 0).await, pid_of(dir.path(), 1).await);
    let (low, high) = (first.min(second), first.max(second));
    guard_log_is(&log, &format!("+{low}\n+{high}\n")).await;
    // A worker started later (in place of one frozen for `parallel()`, or of one that died).
    assert_eq!(pool.start_workers(1), 1);
    let third = pid_of(dir.path(), 2).await;
    guard_log_is(&log, &format!("+{low}\n+{high}\n+{third}\n")).await;
    assert_eq!(guard.pid(), Some(guard_pid), "one guard for every worker");

    Box::new(pool).shutdown().await;
    // Shutdown sends the messages. The separate recording process may still be
    // writing them, in any order, when the pool returns.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let told = loop {
        let log = std::fs::read_to_string(&log).unwrap();
        if log.matches('\n').count() >= 6 || std::time::Instant::now() >= deadline {
            break log;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let mut forgotten: Vec<&str> = told.lines().skip(3).collect();
    forgotten.sort_unstable();
    let mut want = [
        format!("-{first}"),
        format!("-{second}"),
        format!("-{third}"),
    ];
    want.sort_unstable();
    assert_eq!(forgotten, want, "{told:?}");
    assert_eq!(
        guard.pid(),
        Some(guard_pid),
        "a pool's shutdown ended the guard"
    );
    guard.finish();
    guard_log_is(&log, &format!("{told}end\n")).await;
}

/// A worker that exits by itself is forgotten by the guard when the pool finds it gone:
/// from then on its pid can be another process's.
#[cfg(unix)]
#[tokio::test]
async fn the_guard_forgets_a_worker_that_exited_by_itself() {
    let dir = tempfile::tempdir().unwrap();
    let (guard, log) = recording_guard(dir.path());
    let mut config = test_config("guard-forgets");
    config.python = stand_in_python(dir.path(), "exit 3");
    let (events, rx) = Events::test(64);
    std::mem::forget(rx);
    let mut pool = PythonPool::start(config, events).unwrap();
    pool.guard = guard.clone();
    assert_eq!(pool.start_workers(1), 1);
    let pid = pid_of(dir.path(), 0).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while pool.starting() > 0 {
        assert!(std::time::Instant::now() < deadline);
        pool.poll();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    guard_log_is(&log, &format!("+{pid}\n-{pid}\n")).await;
    Box::new(pool).shutdown().await;
    guard.finish();
    guard_log_is(&log, &format!("+{pid}\n-{pid}\nend\n")).await;
}

/// A worker's stdin is `/dev/null`: a step that reads it gets end-of-file at once, and the
/// worker holds no pipe of the coordinator's.
#[cfg(unix)]
#[tokio::test]
async fn a_worker_reads_nothing_from_stdin() {
    let dir = tempfile::tempdir().unwrap();
    let read = dir.path().join("read");
    let mut config = test_config("worker-stdin");
    config.python = stand_in_python(
        dir.path(),
        &format!(
            "wc -c > {read}.tmp; mv {read}.tmp {read}; exec sleep 60",
            read = read.display()
        ),
    );
    let mut pool = test_pool("worker-stdin");
    let cmd = worker_command(&config, &pool.socket_path, 0);
    pool.launch(cmd, 0).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !read.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the worker's stdin never ended"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(std::fs::read_to_string(&read).unwrap().trim(), "0");
    Box::new(pool).shutdown().await;
}

/// Connect to the pool's socket as a worker would, with `worker_id` in the hello.
async fn connect_as(path: &Path, worker_id: Option<usize>) -> UnixStream {
    let mut stream = UnixStream::connect(path).await.unwrap();
    let mut hello = serde_json::json!({
        "type": "hello", "role": "worker",
        "protocol_version": barca_proc::protocol::PROTOCOL_VERSION,
    });
    if let Some(id) = worker_id {
        hello["worker_id"] = id.into();
    }
    write_frame(&mut stream, &hello).await.unwrap();
    stream
}

/// #560: workers start together and connect in any order. Each connection joins the pool
/// as the worker its hello names, so the process a worker handle stops is the one that
/// connection talks to. A connection naming no worker that is starting is closed.
#[cfg(unix)]
#[tokio::test]
async fn workers_that_connect_out_of_order_are_paired_by_their_hello() {
    let mut pool = test_pool("pairing");
    for wid in 0..3 {
        pool.launch(sh("exec sleep 30"), wid).unwrap();
    }
    let pids: HashMap<usize, u32> = pool
        .pending
        .iter()
        .map(|(&wid, p)| (wid, p.child.id()))
        .collect();
    let socket = pool.socket_path.clone();
    let mut clients = Vec::new();
    for wid in [Some(2), Some(0), Some(7), Some(1)] {
        clients.push(connect_as(&socket, wid).await);
        let connection = pool.connections.recv().await.expect("a connection");
        assert_eq!(connection.worker_id, wid);
        assert_eq!(pool.on_connected(connection).is_some(), wid != Some(7));
    }
    assert!(pool.pending.is_empty());
    assert_eq!(pool.workers.len(), 3);
    for (wid, pid) in pids {
        assert_eq!(pool.workers[&wid].child.id(), pid, "worker {wid}");
    }
    // The stranger's connection was acknowledged, then closed.
    let stranger = &mut clients[2];
    let ack: Option<serde_json::Value> = read_frame(stranger).await.unwrap();
    assert_eq!(ack.unwrap()["type"], "hello");
    let closed: Result<Option<serde_json::Value>, _> = read_frame(stranger).await;
    assert!(matches!(closed, Ok(None) | Err(_)));
    Box::new(pool).shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_waits_for_workers_already_removed_from_the_pool() {
    let mut pool = test_pool("reaping-at-shutdown");
    let mut child = barca_proc::helper_proc::spawn_std(&mut sh("exec sleep 60")).unwrap();
    let pid = child.id();
    let (release, wait) = std::sync::mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (reaped, gone) = tokio::sync::oneshot::channel();
    // A rejected worker has left `pending`, but its blocking kill/wait job
    // may not finish before the rest of shutdown. Hold that exact boundary.
    pool.reaping.push(tokio::task::spawn_blocking(move || {
        started.send(()).ok();
        wait.recv().ok();
        child.kill().ok();
        child.wait().ok();
        reaped.send(()).ok();
    }));
    ready.await.unwrap();
    let mut shutdown = tokio::spawn(Box::new(pool).shutdown());
    let returned_early = tokio::time::timeout(Duration::from_millis(50), &mut shutdown)
        .await
        .is_ok();
    release.send(()).unwrap();
    gone.await.unwrap();
    if !returned_early {
        shutdown.await.unwrap();
    }
    assert!(
        !returned_early,
        "shutdown returned while a rejected worker was still alive"
    );
    assert_eq!(unsafe { libc::kill(pid as i32, 0) }, -1);
}

/// #654: `stop` answers when the worker is gone, not when it was told to stop. The worker
/// ignores SIGTERM, so it ends only at the KILL that follows the grace: when the answer
/// ends there is no such process, and a worker the pool does not have is answered at once.
#[cfg(unix)]
#[tokio::test]
async fn stop_answers_once_the_worker_is_gone() {
    use std::os::unix::process::CommandExt;
    let dir = tempfile::tempdir().unwrap();
    let ready = dir.path().join("ready");
    let mut pool = test_pool("stop-answers");
    let mut cmd = sh("trap '' TERM; : > \"$0\"; while :; do sleep 1; done");
    cmd.arg(&ready).process_group(0);
    let child = barca_proc::helper_proc::spawn_std(&mut cmd).unwrap();
    let pid = child.id() as i32;
    while !ready.exists() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
    pool.workers.insert(
        7,
        WorkerHandle {
            child,
            cmd_tx,
            _task: tokio::spawn(async {}),
            artifact_results: Default::default(),
        },
    );
    let gone = pool.stop(WorkerId(7));
    assert!(!pool.workers.contains_key(&7));
    gone.await;
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        -1,
        "the worker outlived the answer"
    );
    // Not the pool's any more: nothing to wait for.
    pool.stop(WorkerId(7)).await;
    Box::new(pool).shutdown().await;
}

/// Regression test for the pool_size*200ms shutdown bug: `shutdown()`
/// used to call `graceful_kill()` (SIGTERM, then an unconditional 200ms
/// sleep before the first liveness check) once per worker in a plain
/// loop, so N workers took ~N*200ms to tear down. Each dummy worker here
/// traps SIGTERM (`trap '' TERM`), so it can only die via the SIGKILL
/// fallback — forcing every worker through the full grace-period path
/// and making the old O(pool_size) vs. new O(1) timing deterministic
/// rather than racing against how fast a real process happens to react
/// to SIGTERM.
#[cfg(unix)]
#[test]
fn shutdown_terminates_all_workers_in_one_shared_grace_window() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let n = 16;
        let resources = tempfile::tempdir().unwrap();
        let socket_path = resources.path().join("worker.sock");
        let _ = std::fs::remove_file(&socket_path);
        let listener = UnixListener::bind(&socket_path).unwrap();
        let (events, _event_rx) = Events::test(8);
        let (connected, connections) = mpsc::unbounded_channel();

        let mut workers = HashMap::new();
        let mut pids = Vec::new();
        let mut readiness = Vec::new();
        for i in 0..n {
            // `exec`: the process that ignores SIGTERM is the child itself. Without it
            // the shell forks `sleep`, and killing the shell leaves the `sleep` running
            // for its 30 seconds with every descriptor it inherited.
            let mut cmd = Command::new("sh");
            let ready = resources.path().join(format!("worker-{i}.ready"));
            cmd.args([
                "-c",
                "trap '' TERM; : > \"$1\"; exec sleep 30",
                "barca-shutdown",
            ])
            .arg(&ready);
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
            readiness.push(ready);
            let child = barca_proc::helper_proc::spawn_std(&mut cmd).unwrap();
            pids.push(child.id());
            let (cmd_tx, _cmd_rx) = mpsc::unbounded_channel();
            workers.insert(
                i,
                WorkerHandle {
                    child,
                    cmd_tx,
                    _task: tokio::spawn(async {}),
                    artifact_results: Default::default(),
                },
            );
        }

        // The shell acknowledges readiness only after installing its ignore
        // disposition. exec keeps its PID/disposition; startup is not timed.
        let ready_deadline = std::time::Instant::now() + Duration::from_secs(10);
        let ready = loop {
            if std::time::Instant::now() >= ready_deadline
                || workers
                    .values_mut()
                    .any(|worker| !matches!(worker.child.try_wait(), Ok(None)))
            {
                break false;
            }
            if readiness.iter().all(|marker| marker.exists()) {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        if !ready {
            for worker in workers.values_mut() {
                worker.child.kill().ok();
                worker.child.wait().ok();
            }
        }
        assert!(
            ready,
            "workers did not acknowledge SIGTERM-ignore readiness"
        );

        let pool = PythonPool {
            config: test_config("test-shutdown"),
            socket_path: socket_path.clone(),
            acceptor: Acceptor(tokio::spawn(accept_connections(
                listener,
                connected,
                events.clone(),
            ))),
            events,
            connections,
            workers,
            pending: HashMap::new(),
            reaping: Vec::new(),
            next_worker_id: n,
            trace_on: false,
            guard: Arc::new(Guard::none()),
        };

        let start = std::time::Instant::now();
        Box::new(pool).shutdown().await;
        let elapsed = start.elapsed();

        // Sixteen ready workers make a sequential grace loop take 3.2s.
        // One quarter of that allows loaded two-CPU scheduling while still
        // rejecting per-worker waits. The lower bound proves ignore/fallback.
        let sequential = Duration::from_millis(n as u64 * 200);
        assert!(
            elapsed >= Duration::from_millis(150) && elapsed < sequential / 4,
            "shutdown of {n} ready SIGTERM-ignoring workers took {elapsed:?} — expected one \
                 shared ~200ms grace window, not ~0 (race) or {sequential:?} (one per worker)"
        );
        assert!(!socket_path.exists(), "owned worker socket remains");

        for pid in pids {
            // kill(pid, 0) sends no signal, just checks liveness/permission;
            // a nonzero return (ESRCH) confirms the process was reaped.
            let still_alive = unsafe { libc::kill(pid as i32, 0) } == 0;
            assert!(
                !still_alive,
                "worker pid {pid} should have been terminated by shutdown()"
            );
        }

        let _ = std::fs::remove_file(&socket_path);
    });
}

/// The worker socket loop races its read against commands to send, like the transfer loop
/// (#1001): a command that arrives while a worker's frame is half received must not lose the
/// bytes read so far. Each frame is written in two pieces, split inside the header, at its end
/// and inside the payload, with a command sent (and received by the worker) in between.
#[tokio::test]
async fn commands_sent_while_a_worker_frame_is_half_read_lose_no_frame() {
    use tokio::io::AsyncWriteExt;
    let (stream, mut peer) = UnixStream::pair().unwrap();
    let (commands, rx) = mpsc::unbounded_channel();
    let (events, mut event_rx) = Events::test(64);
    let task = tokio::spawn(worker_io_task(0, stream, rx, events, Default::default()));
    let n = 30;
    for i in 0..n {
        let line = format!("line {i} {}", "y".repeat(i * 7));
        let frame = {
            let payload = serde_json::to_vec(
                &serde_json::json!({"type": "log", "node_id": "a", "line": line}),
            )
            .unwrap();
            [&(payload.len() as u32).to_be_bytes()[..], &payload].concat()
        };
        let split = match i % 5 {
            k @ 0..=3 => k + 1,
            _ => frame.len() / 2,
        };
        peer.write_all(&frame[..split]).await.unwrap();
        // Let the loop read the piece and wait on both branches again.
        tokio::time::sleep(Duration::from_millis(5)).await;
        commands
            .send(serde_json::json!({"type": "noop", "n": i}))
            .unwrap();
        let cmd: serde_json::Value =
            tokio::time::timeout(Duration::from_secs(2), read_frame(&mut peer))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        assert_eq!(cmd["n"], i);
        peer.write_all(&frame[split..]).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(2), event_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("frame {i} never arrived: the loop lost its framing"))
            .unwrap();
        match event.1 {
            Event::Log { line: got, .. } => assert_eq!(got, line),
            Event::Gone { .. } => {
                panic!("frame {i}: the loop lost its framing and disconnected")
            }
            other => panic!("frame {i}: unexpected {other:?}"),
        }
    }
    drop(commands);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

/// The step of a batched node says so, with or without a call: a worker handed one with no
/// call makes a call of it, whose function takes a list of keys.
#[test]
fn a_batched_nodes_step_says_it_takes_keys_with_or_without_a_call() {
    let key = |k: &str| {
        barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey::from_iter([("k".to_string(), k.to_string())]),
        )
    };
    let mut coord = Coordinator::new();
    coord.assign_calls(vec![("b1".to_string(), vec!["p.py:b[k=0]".to_string()])]);
    let planned = coord.add_item(key("0"), test_spec("b"), vec![]);
    // Loaded with no call, in a coordinator told the node is batched: it makes one.
    coord.require_calls(["p.py:b".to_string()].into(), 0);
    let unplanned = coord.add_item(key("1"), test_spec("b"), vec![]);
    let plain = coord.add_item(
        barca_model::StepId::unpartitioned("p.py:a"),
        test_spec("a"),
        vec![],
    );
    for id in [planned, unplanned] {
        assert_eq!(frame_of(coord.item(id), &coord)["batched"], true);
        assert!(coord.call_id(id).is_some());
    }
    assert!(frame_of(coord.item(plain), &coord).get("batched").is_none());
}

/// SIGCONT must let a stopped leader handle TERM rather than only dying at KILL.
#[cfg(unix)]
#[test]
fn shutdown_resumes_a_stopped_worker_before_term() {
    use std::io::BufRead;
    use std::os::unix::process::CommandExt;
    let mut cmd = Command::new("python3");
    cmd.args([
        "-c",
        "import signal,time; signal.signal(signal.SIGTERM, lambda *_: exit(0)); print('ready', flush=True); time.sleep(60)",
    ])
    .process_group(0)
    .stdout(Stdio::piped());
    let mut child = barca_proc::helper_proc::spawn_std(&mut cmd).unwrap();
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line.trim(), "ready");
    unsafe {
        assert_eq!(libc::kill(child.id() as i32, libc::SIGSTOP), 0);
        let mut status = 0;
        assert_eq!(
            libc::waitpid(child.id() as i32, &mut status, libc::WUNTRACED),
            child.id() as i32
        );
        assert!(libc::WIFSTOPPED(status));
    }
    graceful_kill(&mut child, &Guard::none());
    assert_eq!(child.wait().unwrap().code(), Some(0));
}

/// The frame a Python worker receives is what it was before the step's function became
/// content (#1205, stage 2): every key, with the function, its file and its frame types at
/// the top level. The worker protocol did not change.
#[test]
fn a_python_steps_frame_names_its_function_at_the_top_level_as_before() {
    use barca_model::model::ValueType;

    let mut coord = Coordinator::new();
    let spec = ItemSpec {
        run_hash: Some("abc123".to_string()),
        ..ItemSpec::of(std::sync::Arc::new(NodeSpec {
            invoke: std::sync::Arc::new(
                barca_model::python_content::PythonFunction {
                    source_file: "sub/f.py".to_string(),
                    function_name: "scored".to_string(),
                    param_types: HashMap::from([("orders".to_string(), ValueType::DuckDB)]),
                    return_type: Some(ValueType::PyArrow),
                }
                .into_invocation(),
            ),
            timeout_seconds: 120,
            retries: 3,
            weight: 2,
            retry_backoff_seconds: 1.5,
            serializer: Some("parquet".to_string()),
            sinks: Vec::new(),
            kind: "asset".to_string(),
            partition_source: true,
            keyed_sources: Vec::new(),
        }))
    };
    let id = coord.add_item(
        barca_model::StepId::unpartitioned("sub/f.py:scored"),
        spec,
        Vec::new(),
    );
    assert_eq!(
        frame_of(coord.item(id), &coord),
        serde_json::json!({
            "node_id": "sub/f.py:scored",
            "function_name": "scored",
            "source_file": "sub/f.py",
            "kind": "asset",
            "inputs": {},
            "timeout_seconds": 120,
            "direct_args": [],
            "direct_kwargs": {},
            "serializer": "parquet",
            "sinks": [],
            "run_hash": "abc123",
            "param_types": {"orders": "duckdb"},
            "return_type": "pyarrow",
            "branch": false,
            "partition_source": true,
            "previous_sensor": null,
            "branch_path": null,
        })
    );
}

/// A step of a runtime that is not Python is an item like any other to the scheduler, built
/// from the plan's step without reading its content, and none of that content is written into
/// a Python worker's frame, whatever its keys are called. (The loop hands such a step to the
/// runtime it names and never to this one: `io_loop`'s routing tests.)
#[test]
fn a_step_of_another_runtime_is_an_item_and_its_content_is_not_read() {
    use barca_compile::planner::StreamStep;

    let content = serde_json::json!({
        "sql": "select 1", "function_name": "not a function", "node_id": "not an id",
    });
    let step = StreamStep {
        step_id: barca_model::StepId::unpartitioned("daily_revenue"),
        kind: barca_model::model::NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::ir::Invocation::new("fake", content.clone())),
        inputs: HashMap::new(),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: Vec::new(),
        run_hashes: HashMap::new(),
        timeout_seconds: 30,
        retries: 2,
        weight: 4,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys: Vec::new(),
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    };
    let node = NodeSpec::from_step(&step);
    assert_eq!(
        (node.weight, node.retries, node.timeout_seconds),
        (4, 2, 30)
    );
    assert_eq!(node.invoke.content, content);

    let mut coord = Coordinator::new();
    let id = coord.add_item(
        step.step_id.clone(),
        ItemSpec::of(std::sync::Arc::new(node)),
        Vec::new(),
    );
    let frame = frame_of(coord.item(id), &coord);
    assert_eq!(frame["node_id"], "daily_revenue");
    for key in [
        "sql",
        "function_name",
        "source_file",
        "param_types",
        "return_type",
    ] {
        assert!(
            frame.get(key).is_none(),
            "{key} is content and was not read"
        );
    }
}

#[test]
fn a_step_frame_names_its_sort_columns_and_a_branch_frame_does_not() {
    // `sort_by=` on a step without `batch=` (#1294): the worker sorts the table it returns.
    let mut coord = Coordinator::new();
    let plain = coord.add_item(
        barca_model::StepId::unpartitioned("p.py:plain"),
        test_spec("plain"),
        Vec::new(),
    );
    let sorted = coord.add_item(
        barca_model::StepId::unpartitioned("p.py:sorted"),
        test_spec("sorted"),
        Vec::new(),
    );
    let key = coord.add_item(
        barca_model::StepId::new(
            "p.py:keyed",
            barca_model::model::PartitionKey::from_iter([("day".to_string(), "d1".to_string())]),
        ),
        test_spec("keyed"),
        Vec::new(),
    );
    coord.sort_by(HashMap::from([
        (
            "p.py:sorted".to_string(),
            vec!["m".to_string(), "n".to_string()],
        ),
        ("p.py:keyed".to_string(), vec!["n".to_string()]),
    ]));
    assert!(frame_of(coord.item(plain), &coord).get("sort_by").is_none());
    assert_eq!(
        frame_of(coord.item(sorted), &coord)["sort_by"],
        serde_json::json!(["m", "n"])
    );
    assert_eq!(
        frame_of(coord.item(key), &coord)["sort_by"],
        serde_json::json!(["n"]),
        "each key of a partitioned step is one unit with one table"
    );
    // A parallel() branch has its caller's node id; its value goes back as returned.
    let (_, children) =
        coord.on_parallel_requested(sorted, vec![("p.py:sorted".into(), test_spec("sorted"))]);
    assert!(
        frame_of(coord.item(children[0]), &coord)
            .get("sort_by")
            .is_none()
    );
    // The field survives the compact table a worker is sent several steps in.
    let frames = [
        frame_of(coord.item(plain), &coord),
        frame_of(coord.item(sorted), &coord),
    ];
    let decoded = crate::wire::decode_table(&crate::wire::encode_steps(&frames)["items"]).unwrap();
    assert!(decoded[0].get("sort_by").is_none());
    assert_eq!(decoded[1]["sort_by"], serde_json::json!(["m", "n"]));
}
