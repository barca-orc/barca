use super::*;
use crate::coordinator::{ItemSpec, NodeSpec};
use barca_proc::protocol::read_frame;
use std::collections::HashMap;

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

#[test]
fn a_dead_workers_exit_status_names_the_signal_or_code() {
    use std::os::unix::process::ExitStatusExt;
    let killed = std::process::ExitStatus::from_raw(libc::SIGKILL);
    assert_eq!(
        disconnect_message("p.py:big", Some(killed), false),
        "worker for p.py:big exited with SIGKILL (possibly the OOM killer)"
    );
    let segv = std::process::ExitStatus::from_raw(libc::SIGSEGV);
    assert_eq!(
        disconnect_message("p.py:big", Some(segv), true),
        "worker for p.py:big exited with SIGSEGV while it waited for its parallel() branches"
    );
    let code = std::process::ExitStatus::from_raw(3 << 8);
    assert_eq!(
        disconnect_message("p.py:big", Some(code), false),
        "worker for p.py:big exited with code 3"
    );
    assert_eq!(
        disconnect_message("p.py:big", None, false),
        "worker disconnected"
    );
    assert_eq!(signal_name(64), "signal 64");
}

#[tokio::test]
async fn a_live_process_is_not_reaped_and_a_dead_one_is() {
    let mut sleeper = barca_proc::helper_proc::spawn_std(Command::new("sleep").arg("5")).unwrap();
    assert!(reap_briefly(&mut sleeper).await.is_none());
    sleeper.kill().unwrap();
    let status = reap_briefly(&mut sleeper)
        .await
        .expect("killed process reaped");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}

#[tokio::test]
async fn completed_receipts_do_not_overtake_their_stdout_frames() {
    crate::leave_source_tree();
    let (stream, mut peer) = UnixStream::pair().unwrap();
    let (commands, rx) = mpsc::channel(2);
    let (events, mut event_rx) = mpsc::channel(16);
    let task = tokio::spawn(worker_io_task(0, stream, rx, events));
    commands
        .send(crate::wire::encode_steps(&[
            serde_json::json!({"node_id":"a"}),
            serde_json::json!({"node_id":"b"}),
        ]))
        .await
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
        seen.push(match event {
            IoEvent::Message { msg, .. } => match *msg {
                WorkerMessage::Log { node_id, .. } => format!("log:{node_id}"),
                WorkerMessage::StepCompleted { node_id, .. } => format!("done:{node_id}"),
                other => panic!("unexpected {other:?}"),
            },
            IoEvent::BatchFinished { .. } => "finished".to_string(),
            _ => panic!("unexpected event"),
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
    let step = build_step_json(coord.item(id), &coord);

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
    let step = build_step_json(coord.item(id), &coord);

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
    let step = build_step_json(coord.item(id), &coord);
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
        ],
    );
    let id = coord.add_item(
        barca_model::StepId::unpartitioned("f.py:sink"),
        spec,
        Vec::new(),
    );
    let step = build_step_json(coord.item(id), &coord);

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
    assert_eq!(build_step_json(coord.item(parent), &coord)["branch"], false);
    let (_, children) = coord.on_parallel_requested(parent, vec![("f.py:a".into(), spec)]);
    assert_eq!(
        build_step_json(coord.item(children[0]), &coord)["branch"],
        true
    );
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
        build_step_json(coord.item(children[0]), &coord)["branch_path"],
        serde_json::Value::Null,
        "no directory, no path: the worker names the file as it used to"
    );
    coord.set_group_result_dir(group, PathBuf::from("/p/.barca/branches/r1-77/3"));
    let paths: Vec<String> = children
        .iter()
        .map(|&c| {
            build_step_json(coord.item(c), &coord)["branch_path"]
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
        build_step_json(coord.item(parent), &coord)["branch_path"],
        serde_json::Value::Null
    );
}

/// Two runs never share a directory, and a run's directory names the process that owns it.
#[test]
fn a_runs_branch_results_are_under_its_own_id_and_pid() {
    let a = branch_results_root("run-a");
    let b = branch_results_root("run-b");
    assert_ne!(a, b);
    assert!(a.ends_with(format!(".barca/branches/run-a-{}", std::process::id())));
}

/// The sweep removes what a killed run left and nothing else: not a live run's results
/// (this process is alive), not a name it did not make.
#[cfg(unix)]
#[test]
fn the_sweep_removes_the_branch_results_of_dead_runs_only() {
    // A pid that existed and is certainly gone: a child that has been reaped.
    let mut child = barca_proc::helper_proc::spawn_std(&mut Command::new("true")).unwrap();
    let dead = child.id();
    child.wait().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let of_dead = dir.path().join(format!("r1-{dead}"));
    let of_live = dir.path().join(format!("r2-{}", std::process::id()));
    let foreign = dir.path().join("notes");
    for d in [&of_dead, &of_live, &foreign] {
        std::fs::create_dir_all(d.join("0")).unwrap();
        std::fs::write(d.join("0").join("5.json"), "1").unwrap();
    }
    sweep_branch_results(dir.path());
    assert!(!of_dead.exists());
    assert!(of_live.join("0").join("5.json").exists());
    assert!(foreign.join("0").join("5.json").exists());
    // A project that never used parallel() has no such directory: nothing to do.
    sweep_branch_results(&dir.path().join("absent"));
}

fn sh(script: &str) -> Command {
    use std::os::unix::process::CommandExt;
    let mut cmd = Command::new("sh");
    cmd.args(["-c", script]).process_group(0);
    cmd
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

fn test_config(run_id: &str, pool_size: usize) -> IoConfig {
    IoConfig {
        upload_snapshot_prefix: None,
        sink_staging: None,
        sink_staging_budget: None,
        python: PathBuf::from("python3"),
        pool_size,
        sensor_pool: pool_size,
        capacity: pool_size,
        memory_budget: None,
        host: crate::run_host::LocalHost::shared(),
        run_id: format!("{run_id}-{}", std::process::id()),
        datadog: None,
        artifact_root: ".".to_string(),
        storage_options_json: None,
        agent_mode: false,
    }
}

/// #292: a worker that ends without connecting (a Ctrl-C used to end one that was still
/// starting) is reported when it ends, not after the ten seconds allowed for connecting.
#[cfg(unix)]
#[tokio::test]
async fn a_worker_that_exits_before_connecting_fails_the_start_at_once() {
    let mut pool = WorkerPool::start(test_config("exits-early", 1)).unwrap();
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
    pool.shutdown().await;
}

/// #292: a worker that is still starting when the run ends (cancelled, say) is not left
/// running: `shutdown` stops and reaps it, though it never joined the pool.
#[cfg(unix)]
#[tokio::test]
async fn shutdown_stops_a_worker_that_never_connected() {
    let mut pool = WorkerPool::start(test_config("never-connects", 1)).unwrap();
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
    pool.shutdown().await;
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
    let mut pool = WorkerPool::start(test_config("pairing", 3)).unwrap();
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
        let Some(IoEvent::Connected {
            worker_id,
            pid,
            stream,
        }) = pool.event_rx.recv().await
        else {
            panic!("expected a connection");
        };
        assert_eq!(worker_id, wid);
        assert_eq!(pool.on_connected(worker_id, pid, stream), wid != Some(7));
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
    pool.shutdown().await;
}

/// #560: ready work with no idle worker starts every worker it can use at once, without
/// waiting on any (one per batch, up to `pool_size`); a one-step run starts one.
#[cfg(unix)]
#[tokio::test]
async fn the_workers_a_wave_needs_start_together_and_no_more() {
    for (ready, pool_size, started) in [(1, 4, 1), (3, 4, 3), (6, 4, 4)] {
        let mut config = test_config("together", pool_size);
        // A stand-in for the interpreter that never connects. Found on PATH: macOS has
        // no /bin/true, only /usr/bin/true.
        config.python = PathBuf::from("true");
        let mut pool = WorkerPool::start(config).unwrap();
        let mut coord = Coordinator::new();
        for i in 0..ready {
            let name = format!("n{i}");
            coord.add_item(
                barca_model::StepId {
                    base: std::sync::Arc::from(format!("p.py:{name}")),
                    partition: barca_model::model::PartitionKey(Default::default()),
                },
                test_spec(&name),
                vec![],
            );
        }
        // Heavy enough that each step is a batch of its own.
        let mut cost = CostModel::new();
        for i in 0..ready {
            cost.observe(&format!("p.py:n{i}"), 5.0, 5.0, None);
        }
        let cancel = CancellationToken::new();
        pool.assign_ready(&mut coord, &cost, &cancel).await;
        assert_eq!(
            pool.pending.len(),
            started,
            "{ready} ready, pool {pool_size}"
        );
        assert!(pool.workers.is_empty());
        // Nothing is leased before a worker connects.
        assert_eq!(coord.ready_count(), ready);
        // Again, with the same workers still starting: nobody more is started.
        pool.assign_ready(&mut coord, &cost, &cancel).await;
        assert_eq!(pool.pending.len(), started);
        pool.shutdown().await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_waits_for_workers_already_removed_from_the_pool() {
    let mut pool = WorkerPool::start(test_config("reaping-at-shutdown", 1)).unwrap();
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
    let mut shutdown = tokio::spawn(pool.shutdown());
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
        let branch_root = resources.path().join("branches");
        std::fs::create_dir(&branch_root).unwrap();
        std::fs::write(branch_root.join("owned-result"), "result").unwrap();
        let _ = std::fs::remove_file(&socket_path);
        let listener = UnixListener::bind(&socket_path).unwrap();
        let (event_tx, event_rx) = mpsc::channel(8);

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
            let (cmd_tx, _cmd_rx) = mpsc::channel(1);
            workers.insert(
                i,
                WorkerHandle {
                    child,
                    cmd_tx,
                    _task: tokio::spawn(async {}),
                    leases: VecDeque::new(),
                    call: false,
                    batch_open: false,
                    front_since: std::time::Instant::now(),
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

        let pool = WorkerPool {
            config: IoConfig {
                upload_snapshot_prefix: None,
                sink_staging: None,
                sink_staging_budget: None,
                python: PathBuf::from("python3"),
                pool_size: n,
                sensor_pool: n,
                capacity: n,
                memory_budget: None,
                host: crate::run_host::LocalHost::shared(),
                run_id: "test-shutdown".to_string(),
                datadog: None,
                artifact_root: ".".to_string(),
                storage_options_json: None,
                agent_mode: false,
            },
            socket_path: socket_path.clone(),
            acceptor: Acceptor(tokio::spawn(accept_connections(listener, event_tx.clone()))),
            event_tx,
            event_rx,
            workers,
            pending: HashMap::new(),
            frozen: Vec::new(),
            reaping: Vec::new(),
            next_worker_id: n,
            trace_start: std::time::Instant::now(),
            trace_on: false,
            progress_interval: Duration::ZERO,
            running_hook: None,
            ticker: None,
            repeated_warnings: Vec::new(),
            branch_root: branch_root.clone(),
            next_branch_group: 0,
            branch_dirs: HashMap::new(),
            failures_survived: 0,
            steps_dispatched: 0,
            share: None,
            steps: None,
            reserved: HashMap::new(),
            memory_waits: Default::default(),
        };

        let start = std::time::Instant::now();
        pool.shutdown().await;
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
        assert!(!branch_root.exists(), "owned branch results remain");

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
    let (commands, rx) = mpsc::channel(4);
    let (events, mut event_rx) = mpsc::channel(64);
    let task = tokio::spawn(worker_io_task(0, stream, rx, events));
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
            .await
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
        match event {
            IoEvent::Message { msg, .. } => match *msg {
                WorkerMessage::Log { line: got, .. } => assert_eq!(got, line),
                other => panic!("frame {i}: unexpected {other:?}"),
            },
            IoEvent::Disconnected { .. } => {
                panic!("frame {i}: the loop lost its framing and disconnected")
            }
            _ => panic!("frame {i}: unexpected event"),
        }
    }
    drop(commands);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

/// A host with a shared capacity that admits everything and records what the pool asks of it.
#[derive(Debug)]
struct RecordingHost {
    calls: std::sync::Mutex<Vec<String>>,
    changed: tokio::sync::watch::Sender<u64>,
    /// Set as a draining server's deadline passes: no step starts (#951).
    closed: std::sync::atomic::AtomicBool,
}

impl crate::run_host::RunHost for RecordingHost {
    fn server_owned(&self) -> bool {
        true
    }
    fn starts_steps(&self) -> bool {
        !self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn shared_capacity(&self) -> Option<crate::run_host::SharedBudget> {
        Some(crate::run_host::SharedBudget {
            total: 1,
            source: "test",
            memory: None,
        })
    }
    fn capacity_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.changed.subscribe())
    }
    fn weight_of(&self, weight: u32) -> u32 {
        weight.clamp(1, 1)
    }
    fn capacity_in_use(&self) -> u32 {
        0
    }
    fn try_acquire(
        &self,
        _run_id: &str,
        release: crate::run_host::Load,
        node: &str,
        want: crate::run_host::Load,
    ) -> crate::run_host::Admit {
        let mut calls = self.calls.lock().unwrap();
        calls.push(format!(
            "ask {node} {}, give back {}",
            want.weight, release.weight
        ));
        crate::run_host::Admit::Admitted
    }
    fn withdraw(&self, _run_id: &str) {
        self.calls.lock().unwrap().push("withdraw".into());
    }
    fn release_capacity(&self, _run_id: &str, load: crate::run_host::Load) {
        self.calls
            .lock()
            .unwrap()
            .push(format!("release {}", load.weight));
    }
    fn force_capacity(&self, _run_id: &str, load: crate::run_host::Load) {
        self.calls
            .lock()
            .unwrap()
            .push(format!("force {}", load.weight));
    }
    fn leave_capacity(&self, _run_id: &str) {}
    fn shares_steps(&self) -> bool {
        false
    }
    fn claim_step(
        &self,
        _run_id: &str,
        _key: &crate::run_host::StepKey,
    ) -> crate::run_host::StepClaim {
        crate::run_host::StepClaim::Mine
    }
    fn finish_step(
        &self,
        _run_id: &str,
        _key: &crate::run_host::StepKey,
        _artifact: serde_json::Value,
    ) {
    }
    fn release_step(&self, _run_id: &str, _key: &crate::run_host::StepKey) {}
    fn leave_steps(&self, _run_id: &str) {}
}

/// #1003: when a step ends and the run has another ready, the weight the step held goes back
/// in the same call that asks for the next one, never on its own first: another run woken by
/// a bare release could take the weight before this run asked.
#[cfg(unix)]
#[tokio::test]
async fn a_step_that_ends_gives_its_weight_back_with_the_next_ask() {
    let host = std::sync::Arc::new(RecordingHost {
        calls: Default::default(),
        changed: tokio::sync::watch::channel(0).0,
        closed: Default::default(),
    });
    let mut config = test_config("release-with-ask", 1);
    config.capacity = 1;
    config.host = host.clone();
    let mut pool = WorkerPool::start(config).unwrap();
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for name in ["a", "b"] {
        coord.add_item(
            barca_model::StepId {
                base: std::sync::Arc::from(format!("p.py:{name}")),
                partition: barca_model::model::PartitionKey(Default::default()),
            },
            test_spec(name),
            vec![],
        );
        // Heavy enough that each step is a batch of its own.
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, None);
    }
    pool.launch(sh("exec sleep 30"), 0).unwrap();
    let _client = connect_as(&pool.socket_path.clone(), Some(0)).await;
    let Some(IoEvent::Connected {
        worker_id,
        pid,
        stream,
    }) = pool.event_rx.recv().await
    else {
        panic!("expected a connection");
    };
    assert!(pool.on_connected(worker_id, pid, stream));
    let cancel = CancellationToken::new();

    pool.assign_ready(&mut coord, &cost, &cancel).await;
    let first = pool.workers[&0].leases[0];
    assert_eq!(
        *host.calls.lock().unwrap(),
        ["ask p.py:a 1, give back 0"],
        "a is leased, b waits for the run's own capacity"
    );

    // a ends: b is ready, and its ask carries a's weight.
    pool.take_lease(0, "p.py:a", &coord).unwrap();
    coord.record_output(first, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(first);
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(
        host.calls.lock().unwrap()[1..],
        ["ask p.py:b 1, give back 1"]
    );

    // b ends with nothing more ready: its weight goes back on its own.
    let second = pool.workers[&0].leases[0];
    pool.take_lease(0, "p.py:b", &coord).unwrap();
    coord.record_output(second, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(second);
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(host.calls.lock().unwrap()[2..], ["release 1"]);
    pool.shutdown().await;
}

/// #951: once a draining server's deadline passes, the step running goes on but nothing else
/// starts: the run's next ready step is not leased, and does not ask for the shared capacity.
#[cfg(unix)]
#[tokio::test]
async fn past_the_drain_deadline_the_step_running_ends_and_nothing_starts() {
    let host = std::sync::Arc::new(RecordingHost {
        calls: Default::default(),
        changed: tokio::sync::watch::channel(0).0,
        closed: Default::default(),
    });
    let mut config = test_config("drain-gate", 1);
    config.capacity = 1;
    config.host = host.clone();
    let mut pool = WorkerPool::start(config).unwrap();
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for name in ["a", "b"] {
        coord.add_item(
            barca_model::StepId::unpartitioned(format!("p.py:{name}")),
            test_spec(name),
            vec![],
        );
        // Heavy enough that each step is a batch of its own.
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, None);
    }
    pool.launch(sh("exec sleep 30"), 0).unwrap();
    let _client = connect_as(&pool.socket_path.clone(), Some(0)).await;
    let Some(IoEvent::Connected {
        worker_id,
        pid,
        stream,
    }) = pool.event_rx.recv().await
    else {
        panic!("expected a connection");
    };
    assert!(pool.on_connected(worker_id, pid, stream));
    let cancel = CancellationToken::new();

    pool.assign_ready(&mut coord, &cost, &cancel).await;
    let first = pool.workers[&0].leases[0];
    assert_eq!(*host.calls.lock().unwrap(), ["ask p.py:a 1, give back 0"]);

    // The deadline passes while a runs; a ends, and b, ready, starts nothing.
    host.closed.store(true, std::sync::atomic::Ordering::SeqCst);
    pool.take_lease(0, "p.py:a", &coord).unwrap();
    coord.record_output(first, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(first);
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert!(pool.workers[&0].leases.is_empty(), "b is not leased");
    assert_eq!(coord.ready_count(), 1, "b stays ready");
    assert!(
        !host
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("ask") && c.contains("p.py:b")),
        "b does not ask for the shared capacity: {:?}",
        host.calls.lock().unwrap()
    );
    pool.shutdown().await;
}

/// A batched node's function takes a list of keys, so a key of a call must go to a worker
/// with its call: a plain item at the head of a lease never takes keys of a call into its
/// own lease, which is sent without one (the function would get a single key).
#[cfg(unix)]
#[tokio::test]
async fn a_plain_lease_does_not_take_keys_of_a_call() {
    let mut pool = WorkerPool::start(test_config("plain-lease-call", 1)).unwrap();
    let mut coord = Coordinator::new();
    // Cheap steps: the head's lease is sized to take several of the ready items.
    let mut cost = CostModel::new();
    for name in ["a", "b[k=0]", "c"] {
        cost.observe(&format!("p.py:{name}"), 0.0001, 0.0001, None);
    }
    coord.assign_calls(vec![(
        "b1".to_string(),
        (0..3).map(|i| format!("p.py:b[k={i}]")).collect(),
    )]);
    let plain = |name: &str| barca_model::StepId::unpartitioned(format!("p.py:{name}"));
    coord.add_item(plain("a"), test_spec("a"), vec![]);
    for i in 0..3 {
        let step_id = barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey(
                [("k".to_string(), i.to_string())].into_iter().collect(),
            ),
        );
        coord.add_item(step_id, test_spec("b"), vec![]);
    }
    coord.add_item(plain("c"), test_spec("c"), vec![]);
    pool.launch(sh("exec sleep 30"), 0).unwrap();
    let _client = connect_as(&pool.socket_path.clone(), Some(0)).await;
    let Some(IoEvent::Connected {
        worker_id,
        pid,
        stream,
    }) = pool.event_rx.recv().await
    else {
        panic!("expected a connection");
    };
    assert!(pool.on_connected(worker_id, pid, stream));
    let cancel = CancellationToken::new();

    pool.assign_ready(&mut coord, &cost, &cancel).await;
    while pool.workers[&0].leases.front().is_some() {
        let lease = &pool.workers[&0].leases;
        let in_call = lease
            .iter()
            .filter(|&&i| coord.call_id(i).is_some())
            .count();
        assert!(
            in_call == 0 || in_call == lease.len(),
            "a lease mixes keys of a call with other steps: {:?}",
            lease
                .iter()
                .map(|&i| coord.item(i).step_id.display())
                .collect::<Vec<_>>()
        );
        let ids: Vec<ItemId> = lease.iter().copied().collect();
        for id in ids {
            let name = coord.item(id).step_id.display();
            pool.take_lease(0, &name, &coord).unwrap();
            coord.record_output(id, crate::coordinator::tests_artifact(""));
            coord.on_item_completed(id);
        }
        pool.assign_ready(&mut coord, &cost, &cancel).await;
    }
    pool.shutdown().await;
}

/// The step of a batched node says so, with or without a call: a worker handed one with no
/// call makes a call of it, whose function takes a list of keys.
#[test]
fn a_batched_nodes_step_says_it_takes_keys_with_or_without_a_call() {
    let key = |k: &str| {
        barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey([("k".to_string(), k.to_string())].into()),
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
        assert_eq!(build_step_json(coord.item(id), &coord)["batched"], true);
        assert!(coord.call_id(id).is_some());
    }
    assert!(
        build_step_json(coord.item(plain), &coord)
            .get("batched")
            .is_none()
    );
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
    graceful_kill(&mut child);
    assert_eq!(child.wait().unwrap().code(), Some(0));
}

// A run's own memory budget (`[execution] memory_budget`, #1152).

/// A pool of `n` connected workers that never answer, under a memory budget of `budget`.
async fn pool_with_memory(name: &str, n: usize, budget: u64) -> WorkerPool {
    let mut config = test_config(name, n);
    config.memory_budget = Some(budget);
    let mut pool = WorkerPool::start(config).unwrap();
    let mut clients = Vec::new();
    for wid in 0..n {
        pool.launch(sh("exec sleep 30"), wid).unwrap();
        clients.push(connect_as(&pool.socket_path.clone(), Some(wid)).await);
        let Some(IoEvent::Connected {
            worker_id,
            pid,
            stream,
        }) = pool.event_rx.recv().await
        else {
            panic!("expected a connection");
        };
        assert!(pool.on_connected(worker_id, pid, stream));
    }
    // The clients' ends stay open while the pool runs.
    std::mem::forget(clients);
    pool
}

/// A cost model where each of `steps` takes 5 s and has a recorded peak of the bytes given.
fn memory_costs(steps: &[(&str, Option<u64>)]) -> CostModel {
    let mut cost = CostModel::new();
    for (name, bytes) in steps {
        cost.observe(&format!("p.py:{name}"), 5.0, 5.0, *bytes);
    }
    cost
}

fn add_plain(coord: &mut Coordinator, name: &str) -> ItemId {
    coord.add_item(
        barca_model::StepId::unpartitioned(format!("p.py:{name}")),
        test_spec(name),
        vec![],
    )
}

/// The node ids leased to each worker, sorted.
fn leased(pool: &WorkerPool, coord: &Coordinator) -> Vec<String> {
    let mut out: Vec<String> = pool
        .workers
        .values()
        .flat_map(|w| w.leases.iter())
        .map(|&id| coord.item(id).step_id.display())
        .collect();
    out.sort();
    out
}

fn finish(pool: &mut WorkerPool, coord: &mut Coordinator, node: &str) {
    let wid = *pool
        .workers
        .iter()
        .find(|(_, w)| {
            w.leases
                .iter()
                .any(|&id| coord.item(id).step_id.display() == node)
        })
        .expect("leased")
        .0;
    let id = pool.take_lease(wid, node, coord).unwrap();
    coord.record_output(id, crate::coordinator::tests_artifact(""));
    coord.on_item_completed(id);
}

/// Budget 10, two workers, capacity 2: two steps of 6 run one after the other, and the step
/// with no estimate behind them waits its turn (first come, first served) then runs beside one.
#[cfg(unix)]
#[tokio::test]
async fn steps_whose_estimates_do_not_fit_the_budget_together_run_one_after_the_other() {
    let mut pool = pool_with_memory("memory-serial", 2, 10).await;
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("a", Some(6)), ("b", Some(6)), ("c", None)]);
    for name in ["a", "b", "c"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(leased(&pool, &coord), ["p.py:a"], "b waits for memory");
    assert_eq!(pool.memory_against(10), (6, 0));

    finish(&mut pool, &mut coord, "p.py:a");
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(
        leased(&pool, &coord),
        ["p.py:b", "p.py:c"],
        "b takes a's memory; c has no estimate and runs beside it"
    );
    pool.shutdown().await;
}

/// The same steps under a budget of 12: they overlap.
#[cfg(unix)]
#[tokio::test]
async fn steps_whose_estimates_fit_the_budget_together_overlap() {
    let mut pool = pool_with_memory("memory-overlap", 2, 12).await;
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("a", Some(6)), ("b", Some(6))]);
    for name in ["a", "b"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(leased(&pool, &coord), ["p.py:a", "p.py:b"]);
    pool.shutdown().await;
}

/// A step estimated above the whole budget runs once nothing with an estimate runs, and
/// alone among such steps, rather than never.
#[cfg(unix)]
#[tokio::test]
async fn a_step_larger_than_the_budget_runs_alone() {
    let mut pool = pool_with_memory("memory-alone", 2, 10).await;
    let mut coord = Coordinator::new();
    let cost = memory_costs(&[("a", Some(2)), ("huge", Some(25)), ("c", Some(2))]);
    for name in ["a", "huge", "c"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(leased(&pool, &coord), ["p.py:a"]);
    finish(&mut pool, &mut coord, "p.py:a");
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(leased(&pool, &coord), ["p.py:huge"], "c waits behind it");
    assert_eq!(pool.memory_against(10), (10, 0));
    finish(&mut pool, &mut coord, "p.py:huge");
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(leased(&pool, &coord), ["p.py:c"]);
    pool.shutdown().await;
}

/// The last ready steps of a large phase go one to a worker (#1253). Sized on what is left
/// alone, 19 steps of 50 ms were a trivial workload packed into two pulls: one worker ran ten
/// of them in turn, half a second, while the rest of the pool had nothing to do.
#[cfg(unix)]
#[tokio::test]
async fn the_last_steps_of_a_large_phase_are_not_packed_onto_one_worker() {
    let workers = 4;
    let mut pool = pool_with_memory("lease-tail", workers, u64::MAX).await;
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    let names: Vec<String> = (0..100).map(|i| format!("s{i:03}")).collect();
    for name in &names {
        cost.observe(&format!("p.py:{name}"), 0.05, 0.05, None);
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    let mut largest_at_the_end = 0;
    let mut largest = 0;
    while coord.ready_count() > 0 {
        let ready = coord.ready_count();
        let held: HashMap<usize, usize> = pool
            .workers
            .iter()
            .map(|(&w, h)| (w, h.leases.len()))
            .collect();
        pool.assign_ready(&mut coord, &cost, &cancel).await;
        for (wid, handle) in &pool.workers {
            if held[wid] == 0 {
                largest = largest.max(handle.leases.len());
                // Too few are ready to keep four workers fed three pulls each with more
                // than one step (`CHUNKS_PER_WORKER`), and under a second of work is left.
                if ready < 24 {
                    largest_at_the_end = largest_at_the_end.max(handle.leases.len());
                }
            }
        }
        // Every worker finishes the step it is running.
        for node in pool
            .workers
            .values()
            .filter_map(|w| w.leases.front())
            .map(|&id| coord.item(id).step_id.display())
            .collect::<Vec<_>>()
        {
            finish(&mut pool, &mut coord, &node);
        }
        // A worker that has run the last step of its lease says so, and is idle again.
        for handle in pool.workers.values_mut() {
            handle.batch_open &= !handle.leases.is_empty();
        }
    }
    assert!(
        largest > 1,
        "50 ms steps are leased several at a time while many are ready"
    );
    assert_eq!(
        largest_at_the_end, 1,
        "the last steps of 100 are not a trivial workload"
    );
    pool.shutdown().await;
}

/// A batched call is one call with one peak: its keys count once, the largest of them, not
/// once per key. Budget 10 with a step of 3 running: a call of three keys estimated at 6
/// each fits (3 + 6), where counting each key would not.
#[cfg(unix)]
#[tokio::test]
async fn a_batched_call_counts_its_peak_once() {
    let mut pool = pool_with_memory("memory-call", 2, 10).await;
    let mut coord = Coordinator::new();
    let mut cost = memory_costs(&[("a", Some(3))]);
    for i in 0..3 {
        cost.observe(&format!("p.py:b[k={i}]"), 5.0, 5.0, Some(6));
    }
    add_plain(&mut coord, "a");
    coord.assign_calls(vec![(
        "b1".to_string(),
        (0..3).map(|i| format!("p.py:b[k={i}]")).collect(),
    )]);
    for i in 0..3 {
        let step_id = barca_model::StepId::new(
            "p.py:b",
            barca_model::model::PartitionKey(
                [("k".to_string(), i.to_string())].into_iter().collect(),
            ),
        );
        coord.add_item(step_id, test_spec("b"), vec![]);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(
        leased(&pool, &coord),
        ["p.py:a", "p.py:b[k=0]", "p.py:b[k=1]", "p.py:b[k=2]"]
    );
    assert_eq!(pool.memory_against(10), (9, 0));
    pool.shutdown().await;
}

/// A light step with a larger estimate is not leased behind a head whose estimate was the one
/// admitted: the worker would hold more than was counted.
#[cfg(unix)]
#[tokio::test]
async fn a_lease_takes_nothing_estimated_above_its_head() {
    let mut pool = pool_with_memory("memory-lease", 1, 100).await;
    let mut coord = Coordinator::new();
    let mut cost = CostModel::new();
    for (name, bytes) in [("a", 2), ("b", 1), ("c", 50)] {
        cost.observe(&format!("p.py:{name}"), 0.0001, 0.0001, Some(bytes));
    }
    for name in ["a", "b", "c"] {
        add_plain(&mut coord, name);
    }
    let cancel = CancellationToken::new();
    pool.assign_ready(&mut coord, &cost, &cancel).await;
    assert_eq!(leased(&pool, &coord), ["p.py:a", "p.py:b"]);
    pool.shutdown().await;
}

#[test]
fn memory_fits_counts_parked_memory_and_never_waits_on_it_alone() {
    use crate::coordinator::memory_fits;
    // No estimate: always.
    assert!(memory_fits(10, 0, 0, 10));
    // Fits what is left, or does not.
    assert!(memory_fits(4, 0, 6, 10));
    assert!(!memory_fits(5, 0, 6, 10));
    // Larger than the budget: only with nothing running.
    assert!(!memory_fits(1, 0, 25, 10));
    assert!(memory_fits(0, 0, 25, 10));
    // Parked memory counts while something runs...
    assert!(!memory_fits(2, 6, 4, 10));
    // ...and holds nothing back alone.
    assert!(memory_fits(0, 6, 8, 10));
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
        build_step_json(coord.item(id), &coord),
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
/// a Python worker's frame, whatever its keys are called. (Nothing runs such a step yet: the
/// runtime under the loop is stage 3.)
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
        partition_keys: Vec::new(),
        ranged_inputs: Default::default(),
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
    let frame = build_step_json(coord.item(id), &coord);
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
