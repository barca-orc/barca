use super::*;
use barca_model::PartitionKey;
use barca_model::StepId;

fn step(id: &str, inputs: &[(&str, &str)], keys: &[&str]) -> StreamStep {
    let partition_keys: Vec<PartitionKey> = keys
        .iter()
        .map(|k| PartitionKey::from_iter([("k".to_string(), k.to_string())]))
        .collect();
    let run_hashes = if keys.is_empty() {
        HashMap::from([(id.to_string(), format!("h-{id}"))])
    } else {
        partition_keys
            .iter()
            .map(|pk| (pk.display_id(id), format!("h-{}", pk.display_id(id))))
            .collect()
    };
    StreamStep {
        step_id: StepId::unpartitioned(id),
        kind: NodeKind::Asset,
        invoke: std::sync::Arc::new(barca_model::python_content::function(
            "p.py",
            id.rsplit(':').next().unwrap(),
        )),
        inputs: inputs
            .iter()
            .map(|(p, up)| (p.to_string(), up.to_string()))
            .collect(),
        pending_partitions: HashMap::new(),
        serializer: None,
        sinks: vec![],
        run_hashes,
        timeout_seconds: 0,
        retries: 1,
        weight: 1,
        retry_backoff_seconds: 0.0,
        partition_range: None,
        partition_keys,
        ranged_inputs: Default::default(),
        collected_inputs: Default::default(),
        keyed: Default::default(),
    }
}

fn oref(path: &str) -> OutputRef {
    OutputRef {
        path: path.to_string(),
        format: "json".to_string(),
        size_bytes: 1,
        elapsed_seconds: None,
        content_hash: None,
    }
}

fn ids(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn cached_line(id: &str, dry: bool) -> StepReport {
    let mut r = StepReport {
        id: id.to_string(),
        kind: "asset".to_string(),
        artifact: Some("/a/x.json".to_string()),
        ..Default::default()
    };
    if dry {
        r.action = Some("cached".to_string());
    } else {
        r.status = Some("cached".to_string());
    }
    r
}

#[test]
fn a_file_is_looked_up_and_a_uri_is_judged_by_who_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let here = dir.path().join("h.json");
    std::fs::write(&here, "1").unwrap();
    let gone = dir.path().join("gone.json");
    for separate_store in [false, true] {
        assert!(on_disk(here.to_str().unwrap(), separate_store));
        assert!(on_disk(
            &format!("file://{}", here.display()),
            separate_store
        ));
        assert!(!on_disk(gone.to_str().unwrap(), separate_store));
    }
    // No separate store: the worker reads the URI itself. With one, it cannot.
    assert!(on_disk("s3://b/p/n/h.json", false));
    assert!(!on_disk("s3://other/p/n/h.json", true));
}

/// An artifact is one file (#249). Through 0.18.0 a directory at the path counted as present,
/// and the step that read it then failed with `IsADirectoryError`.
#[test]
fn only_a_file_is_an_artifact_a_directory_or_a_dangling_link_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("h.json");
    std::fs::write(&file, "1").unwrap();
    let sub = dir.path().join("d.json");
    std::fs::create_dir(&sub).unwrap();
    let to_file = dir.path().join("to-file.json");
    let to_dir = dir.path().join("to-dir.json");
    let dangling = dir.path().join("dangling.json");
    std::os::unix::fs::symlink(&file, &to_file).unwrap();
    std::os::unix::fs::symlink(&sub, &to_dir).unwrap();
    std::os::unix::fs::symlink(dir.path().join("nowhere"), &dangling).unwrap();
    for separate_store in [false, true] {
        assert!(on_disk(file.to_str().unwrap(), separate_store));
        assert!(on_disk(to_file.to_str().unwrap(), separate_store));
        assert!(!on_disk(sub.to_str().unwrap(), separate_store));
        assert!(!on_disk(to_dir.to_str().unwrap(), separate_store));
        assert!(!on_disk(dangling.to_str().unwrap(), separate_store));
    }
}

fn plan(steps: Vec<StreamStep>) -> ExecutionPlan {
    ExecutionPlan {
        total_steps: steps.len(),
        phases: vec![Phase {
            reason: PhaseReason::Initial,
            streams: vec![WorkerStream {
                stream_id: "s".to_string(),
                steps,
            }],
        }],
    }
}

#[test]
fn with_targets_the_targets_are_requested() {
    assert_eq!(
        requested(&plan(vec![]), &["p.py:a", "p.py:b"]),
        HashSet::from(["p.py:a".to_string(), "p.py:b".to_string()])
    );
}

#[test]
fn without_a_target_only_the_returned_asset_is_requested() {
    let mut task = step("p.py:publish", &[("m", "p.py:mid")], &[]);
    task.kind = NodeKind::Task;
    let plan = plan(vec![
        step("p.py:src", &[], &[]),
        step("p.py:mid", &[("src", "p.py:src")], &[]),
        step("p.py:side", &[("src", "p.py:src")], &["a", "b"]),
        step("p.py:report", &[("mid", "p.py:mid")], &[]),
        task,
    ]);
    // `report` is the last planned asset: its value is the run's `final_output`. `side` is
    // also read by nothing, but it is not returned, so it is treated like an intermediate.
    assert_eq!(
        returned_step(&plan).unwrap().step_id.base_id(),
        "p.py:report"
    );
    assert_eq!(
        requested(&plan, &[]),
        HashSet::from(["p.py:report".to_string()])
    );
}

#[test]
fn a_plan_without_assets_returns_its_last_step_and_requests_nothing() {
    let mut task = step("p.py:publish", &[], &[]);
    task.kind = NodeKind::Task;
    let plan = plan(vec![task]);
    assert_eq!(
        returned_step(&plan).unwrap().step_id.base_id(),
        "p.py:publish"
    );
    assert!(requested(&plan, &[]).is_empty());
    assert!(returned_step(&self::plan(vec![])).is_none());
}

#[test]
fn drop_blocked_removes_the_steps_behind_a_failure_and_reports_each() {
    let mut phase = Phase {
        reason: PhaseReason::Initial,
        streams: vec![
            WorkerStream {
                stream_id: "a".to_string(),
                steps: vec![step("p.py:ok", &[], &[]), step("p.py:blocked", &[], &[])],
            },
            WorkerStream {
                stream_id: "b".to_string(),
                steps: vec![step("p.py:also_blocked", &[], &["1", "2"])],
            },
        ],
    };
    let mut dropped: Vec<(String, &str)> = Vec::new();
    drop_blocked(
        &mut phase,
        |base| base.contains("blocked").then_some("p.py:failed"),
        |st, up| dropped.push((st.step_id.base_id().to_string(), up)),
    );
    assert_eq!(
        dropped,
        [
            ("p.py:blocked".to_string(), "p.py:failed"),
            ("p.py:also_blocked".to_string(), "p.py:failed")
        ]
    );
    // The stream left empty is gone; the other keeps its unblocked step.
    assert_eq!(phase.streams.len(), 1);
    assert_eq!(phase.streams[0].steps[0].step_id.base_id(), "p.py:ok");
}

#[test]
fn output_ids_are_one_per_key() {
    assert_eq!(output_ids(&step("p.py:a", &[], &[])), ["p.py:a"]);
    assert_eq!(
        output_ids(&step("p.py:a", &[], &["1", "2"])),
        ["p.py:a[k=1]", "p.py:a[k=2]"]
    );
}

#[tokio::test]
async fn without_a_store_what_is_lost_is_cached_not_on_disk_and_known() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
    std::fs::write(at("here.json"), "1").unwrap();
    let outputs = HashMap::from([
        ("p.py:here".to_string(), oref(&at("here.json"))),
        ("p.py:gone".to_string(), oref(&at("gone.json"))),
        ("p.py:ran".to_string(), oref(&at("ran.json"))),
        ("p.py:unknown".to_string(), oref(&at("unknown.json"))),
    ]);
    let cached_ids: HashSet<String> = ids(&["p.py:here", "p.py:gone", "p.py:unknown"])
        .into_iter()
        .collect();
    let mut cached = CachedSteps::default();
    cached.remember(step("p.py:here", &[], &[]));
    cached.remember(step("p.py:gone", &[], &[]));
    let check: Vec<String> = outputs.values().map(|o| o.path.clone()).collect();
    let lost = lost(
        &mut None,
        &check,
        &check,
        None,
        &outputs,
        &cached_ids,
        &mut cached,
    )
    .await;
    // Not `here` (on disk), not `ran` (computed in this run, so not a cache hit), and not
    // `unknown` (no step to run again).
    assert_eq!(lost, Ok(ids(&["p.py:gone"])));
}

#[test]
fn a_recompute_is_announced_once_per_node() {
    let lost = vec![
        ("p.py:part[k=a]".to_string(), "/a/part/1.json".to_string()),
        ("p.py:model".to_string(), "/a/model/2.json".to_string()),
        ("p.py:part[k=b]".to_string(), "/a/part/3.json".to_string()),
    ];
    assert_eq!(
        recompute_warnings(&lost, &HashSet::new()),
        [
            "[barca] warning: p.py:part: the artifact of its cached result is missing: \
                 /a/part/1.json (and 1 more of its partitions). Computing it again.",
            "[barca] warning: p.py:model: the artifact of its cached result is missing: \
                 /a/model/2.json. Computing it again.",
        ]
    );
}

#[test]
fn a_dry_run_looks_at_a_directory_store_only_when_the_store_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let local = dir.path().join("local");
    let store = dir.path().join("store");
    std::fs::create_dir_all(local.join("n")).unwrap();
    std::fs::create_dir_all(store.join("n")).unwrap();
    let layout = ArtifactLayout::new(&local, store.to_str().unwrap());
    let stored = oref(store.join("n/h.json").to_str().unwrap());

    // Neither copy, and the store directory is there: the object is missing.
    assert!(predicted_gone(&stored, Some(&layout)));
    // A copy in the store is fetched; a local mirror is read as it is.
    std::fs::write(store.join("n/h.json"), "1").unwrap();
    assert!(!predicted_gone(&stored, Some(&layout)));
    std::fs::remove_file(store.join("n/h.json")).unwrap();
    std::fs::write(local.join("n/h.json"), "1").unwrap();
    assert!(!predicted_gone(&stored, Some(&layout)));
    // The store itself is gone (unmounted): nothing is known to be missing, and a run
    // would fail rather than recompute.
    std::fs::remove_file(local.join("n/h.json")).unwrap();
    std::fs::remove_dir_all(&store).unwrap();
    assert!(!predicted_gone(&stored, Some(&layout)));

    // A result in a remote store is never looked up by a dry run.
    let remote = ArtifactLayout::new(&local, "s3://b/p");
    assert!(!predicted_gone(&oref("s3://b/p/n/h.json"), Some(&remote)));
    // A row outside the store is a file on this disk, or nothing.
    assert!(predicted_gone(&oref("/elsewhere/n/h.json"), Some(&remote)));
    assert!(predicted_gone(&oref("/elsewhere/n/h.json"), None));
}

#[test]
fn steps_remembered_after_a_lookup_are_found_too() {
    let mut cached = CachedSteps::default();
    cached.remember(step("p.py:a", &[], &["1"]));
    assert!(cached.knows("p.py:a[k=1]") && !cached.knows("p.py:b"));
    cached.remember(step("p.py:b", &[], &[]));
    cached.remember(step("p.py:a", &[], &["2"]));
    assert!(cached.knows("p.py:b") && cached.knows("p.py:a[k=2]"));
    assert!(!cached.knows("p.py:a[k=3]") && !cached.knows("p.py:a"));
}

/// Lookups are by index, not by scanning every key of the node (#252 review): with the
/// scan, recovering every key of a 20,000-key node formatted 400 million ids and took
/// minutes; indexed it is a few thousandths of that. The bound is loose on purpose.
#[test]
fn recovering_every_key_of_a_large_node_is_linear() {
    const KEYS: usize = 20_000;
    let keys: Vec<String> = (0..KEYS).map(|i| format!("{i:05}")).collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut cached = CachedSteps::default();
    // Planned as several steps, as the planner splits a partitioned node across streams.
    for chunk in key_refs.chunks(KEYS / 8) {
        cached.remember(step("p.py:part", &[], chunk));
    }
    let all: Vec<String> = keys.iter().map(|k| format!("p.py:part[k={k}]")).collect();
    let mut outputs: HashMap<String, OutputRef> = all
        .iter()
        .map(|id| (id.clone(), oref(&format!("/a/{id}.json"))))
        .collect();
    let mut reports = vec![StepReport {
        id: "p.py:part".to_string(),
        kind: "asset".to_string(),
        action: Some("cached".to_string()),
        partitions: Some(PartitionSummary {
            total: KEYS,
            cached: KEYS,
            will_run: 0,
            will_run_keys: vec![],
            changed: None,
        }),
        ..Default::default()
    }];

    let started = std::time::Instant::now();
    assert!(all.iter().all(|id| cached.knows(id)));
    assert_eq!(cached.first_layer(&all).len(), KEYS);
    let phase = cached.phase_for(&all).unwrap();
    assert_eq!(phase.streams[0].steps[0].partition_keys.len(), KEYS);
    assert_eq!(phase.streams[0].steps[0].run_hashes.len(), KEYS);
    let needed: Vec<String> = outputs.values().map(|o| o.path.clone()).collect();
    let lost = predict_lost(&mut cached, &mut outputs, &needed, |_| true);
    assert_eq!(lost.len(), KEYS);
    for id in &lost {
        assert!(mark_recomputed(&mut reports, id, true, false));
    }
    assert_eq!(recompute_warnings(&[], &HashSet::new()).len(), 0);
    let took = started.elapsed();
    assert!(
        took < std::time::Duration::from_secs(5),
        "recovering {KEYS} keys took {took:?}"
    );
}

#[test]
fn flags_keep_the_order_of_their_items_few_or_many() {
    for n in [0usize, 3, 511, 512, 5_000] {
        let items: Vec<usize> = (0..n).collect();
        let expected: Vec<bool> = items.iter().map(|i| i % 3 == 0).collect();
        assert_eq!(flags(&items, |i| i % 3 == 0), expected, "{n} items");
    }
}

#[test]
fn outputs_at_names_only_cached_outputs_at_those_paths() {
    let outputs = HashMap::from([
        ("p.py:a".to_string(), oref("/a/a.json")),
        ("p.py:b".to_string(), oref("/a/b.json")),
        ("p.py:c[k=1]".to_string(), oref("/a/c1.json")),
    ]);
    let paths = HashSet::from(["/a/a.json", "/a/b.json", "/a/c1.json", "/a/other.json"]);
    assert_eq!(
        outputs_at(&paths, &outputs, |id| id != "p.py:b"),
        ids(&["p.py:a", "p.py:c[k=1]"])
    );
    assert!(outputs_at(&HashSet::new(), &outputs, |_| true).is_empty());
}

#[test]
fn the_first_layer_leaves_out_steps_that_read_another_lost_output() {
    let mut cached = CachedSteps::default();
    cached.remember(step("p.py:a", &[], &["1", "2"]));
    cached.remember(step("p.py:b", &[("a", "p.py:a")], &[]));
    cached.remember(step("p.py:c", &[], &[]));
    assert_eq!(
        cached.first_layer(&ids(&["p.py:a[k=1]", "p.py:b", "p.py:c"])),
        ids(&["p.py:a[k=1]", "p.py:c"])
    );
    // Keys of one node do not hold each other back.
    assert_eq!(
        cached.first_layer(&ids(&["p.py:a[k=1]", "p.py:a[k=2]"])),
        ids(&["p.py:a[k=1]", "p.py:a[k=2]"])
    );
}

#[test]
fn the_phase_runs_only_the_named_steps_and_keys() {
    let mut cached = CachedSteps::default();
    // A partitioned node is planned as several steps, each with some of its keys.
    cached.remember(step("p.py:part", &[], &["1", "2"]));
    cached.remember(step("p.py:part", &[], &["3"]));
    cached.remember(step("p.py:model", &[], &[]));
    let phase = cached
        .phase_for(&ids(&[
            "p.py:part[k=3]",
            "p.py:model",
            "p.py:part[k=1]",
            "p.py:x",
        ]))
        .expect("two known nodes");
    assert_eq!(phase.streams.len(), 2, "one stream per node");
    let part = &phase.streams[0].steps[0];
    assert_eq!(part.step_id.base_id(), "p.py:part");
    let keys: Vec<String> = part.partition_keys.iter().map(|k| k.suffix()).collect();
    assert_eq!(keys, ["k=3", "k=1"]);
    // Each key keeps the run hash it was decided with, so its artifact lands where the
    // missing one was.
    assert_eq!(
        part.run_hashes,
        HashMap::from([
            ("p.py:part[k=3]".to_string(), "h-p.py:part[k=3]".to_string()),
            ("p.py:part[k=1]".to_string(), "h-p.py:part[k=1]".to_string()),
        ])
    );
    let model = &phase.streams[1].steps[0];
    assert_eq!(model.step_id.display(), "p.py:model");
    assert_eq!(model.run_hashes["p.py:model"], "h-p.py:model");
    assert!(cached.phase_for(&ids(&["p.py:unknown"])).is_none());
}

#[test]
fn a_dry_run_follows_a_lost_output_into_the_inputs_of_its_step() {
    // src -> mid -> report, all cached; `report` is needed.
    let mut cached = CachedSteps::default();
    cached.remember(step("p.py:src", &[], &[]));
    cached.remember(step("p.py:mid", &[("src", "p.py:src")], &[]));
    cached.remember(step("p.py:report", &[("mid", "p.py:mid")], &[]));
    let all = || {
        HashMap::from([
            ("p.py:src".to_string(), oref("/a/src.json")),
            ("p.py:mid".to_string(), oref("/a/mid.json")),
            ("p.py:report".to_string(), oref("/a/report.json")),
        ])
    };
    let needed = ids(&["/a/report.json"]);

    // Only `report` is gone: `mid` is read to compute it again, and is there.
    let mut outputs = all();
    let lost = predict_lost(&mut cached, &mut outputs, &needed, |o| {
        o.path == "/a/report.json"
    });
    assert_eq!(lost, ids(&["p.py:report"]));
    assert!(outputs.contains_key("p.py:mid") && !outputs.contains_key("p.py:report"));

    // Everything is gone: each step's input is needed in turn.
    let mut outputs = all();
    let lost = predict_lost(&mut cached, &mut outputs, &needed, |_| true);
    assert_eq!(lost, ids(&["p.py:report", "p.py:mid", "p.py:src"]));
    assert!(outputs.is_empty());

    // `mid` is gone but nothing that runs reads it: nothing is lost.
    let mut outputs = all();
    let lost = predict_lost(&mut cached, &mut outputs, &needed, |o| {
        o.path == "/a/mid.json"
    });
    assert!(lost.is_empty());
    assert_eq!(outputs.len(), 3);
}

#[test]
fn a_cached_line_becomes_a_run_with_the_reason() {
    for dry in [true, false] {
        let mut reports = vec![
            cached_line("p.py:other", dry),
            cached_line("p.py:model", dry),
        ];
        reports[1].warning = Some("stale".to_string());
        assert!(mark_recomputed(&mut reports, "p.py:model", dry, false));
        let r = &reports[1];
        let said = if dry { &r.action } else { &r.status };
        assert_eq!(said.as_deref(), Some(if dry { "run" } else { "ran" }));
        assert_eq!(r.reason.as_deref(), Some("artifact_missing"));
        assert!(r.detail.as_deref().unwrap().contains("missing"));
        assert!(r.artifact.is_none() && r.warning.is_none());
        // The other line is untouched, and a line is changed once.
        assert_eq!(reports[0].artifact.as_deref(), Some("/a/x.json"));
        assert!(!mark_recomputed(&mut reports, "p.py:model", dry, false));
    }
}

#[test]
fn a_partitioned_line_moves_one_key_from_cached_to_run() {
    let mut reports = vec![StepReport {
        id: "p.py:part".to_string(),
        kind: "asset".to_string(),
        action: Some("cached".to_string()),
        partitions: Some(PartitionSummary {
            total: 2,
            cached: 2,
            will_run: 0,
            will_run_keys: vec![],
            changed: None,
        }),
        ..Default::default()
    }];
    assert!(mark_recomputed(&mut reports, "p.py:part[k=a]", true, false));
    let p = reports[0].partitions.as_ref().unwrap();
    assert_eq!((p.cached, p.will_run), (1, 1));
    assert_eq!(p.will_run_keys, ["k=a"]);
    assert_eq!(reports[0].action.as_deref(), Some("partial"));
    assert_eq!(reports[0].reason.as_deref(), Some("artifact_missing"));

    assert!(mark_recomputed(&mut reports, "p.py:part[k=b]", true, false));
    assert_eq!(reports[0].action.as_deref(), Some("run"));
    assert!(!mark_recomputed(
        &mut reports,
        "p.py:part[k=c]",
        true,
        false
    ));
}

#[test]
fn a_key_that_was_never_cached_keeps_its_own_reason() {
    let mut reports = vec![StepReport {
        id: "p.py:part".to_string(),
        kind: "asset".to_string(),
        status: Some("partial".to_string()),
        reason: Some("not_materialized".to_string()),
        detail: Some("no cached result".to_string()),
        partitions: Some(PartitionSummary {
            total: 2,
            cached: 1,
            will_run: 1,
            will_run_keys: vec!["k=new".to_string()],
            changed: None,
        }),
        ..Default::default()
    }];
    assert!(mark_recomputed(
        &mut reports,
        "p.py:part[k=a]",
        false,
        false
    ));
    assert_eq!(reports[0].reason.as_deref(), Some("not_materialized"));
    assert_eq!(reports[0].status.as_deref(), Some("ran"));
}
