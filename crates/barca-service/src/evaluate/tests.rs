use super::*;

const PIPELINE: &str = r#"
from barca import Manual, asset, collect, partitions, sensor, sink, task

@asset()
def raw(): return 1

@asset()
def other(): return 1

@asset()
def reference(): return 1

@asset(inputs={"raw": raw})
def cleaned(raw): return raw

@asset(inputs={"cleaned": cleaned, "reference": reference})
def scored(cleaned, reference): return cleaned

@asset(inputs={"scored": scored, "other": other})
def report(scored, other): return scored

@asset(inputs={"reference": reference})
def aside(reference): return reference

@task(inputs={"raw": raw})
def publish(raw): return raw

@sensor()
def feed(): return 1

@asset(inputs={"raw": raw}, partitions={"k": partitions(["a", "b"])})
def per_key(raw, k): return k

@asset(inputs={"parts": collect(per_key)})
def gathered(parts): return 1

@asset(partitions={"k": partitions(["a", "b"])})
def keyed(k): return k

@asset(inputs={"raw": raw, "parts": collect(keyed)})
def fan_in(raw, parts): return 1

@asset(inputs={"raw": raw})
@sink("out.json")
def exported(raw): return raw

@asset(inputs={"raw": raw}, deterministic=False)
def snapshot(raw): return raw

@asset(inputs={"raw": raw}, freshness=Manual)
def by_hand(raw): return raw

@asset(inputs={"by_hand": by_hand})
def after_manual(by_hand): return by_hand

@asset(serializer="pickle")
def pickled(): return 1

@asset(inputs={"pickled": pickled})
def reads_pickle(pickled): return pickled

@asset(serializer="parquet")
def table(): return 1

@asset(inputs={"table": table})
def reads_table(table): return 1
"#;

fn dag() -> Dag {
    barca_python::link::build(&barca_python::parse::extract_nodes(PIPELINE, "p.py").unwrap())
        .unwrap()
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

fn check(targets: &[&str], given: &[&str]) -> Result<Slice, String> {
    slice(&dag(), &names(targets), &names(given)).map_err(|e| e.to_string())
}

fn refused(targets: &[&str], given: &[&str]) -> String {
    check(targets, given).expect_err("refused")
}

#[test]
fn the_slice_is_what_reads_a_given_node_on_the_way_to_a_target() {
    let slice = check(&["report"], &["raw"]).unwrap();
    assert_eq!(
        slice.targets,
        vec![("report".to_string(), "p.py:report".to_string())]
    );
    assert_eq!(slice.given, names(&["p.py:raw"]));
    assert_eq!(
        slice.nodes,
        names(&["p.py:cleaned", "p.py:scored", "p.py:report"])
    );
    assert_eq!(
        slice.boundary,
        vec![
            ("p.py:reference".to_string(), "p.py:scored".to_string()),
            ("p.py:other".to_string(), "p.py:report".to_string()),
        ]
    );
    // Several targets share what they both read; a node given in the middle cuts off what
    // is above it.
    let slice = check(&["scored", "report"], &["cleaned"]).unwrap();
    assert_eq!(slice.nodes, names(&["p.py:scored", "p.py:report"]));
    assert_eq!(slice.given, names(&["p.py:cleaned"]));
    // Every input given: nothing is read as recorded.
    let slice = check(&["scored"], &["cleaned", "reference"]).unwrap();
    assert!(slice.boundary.is_empty());
    assert_eq!(slice.nodes, names(&["p.py:scored"]));
}

#[test]
fn a_request_names_targets_and_given_nodes_that_exist_once() {
    assert!(refused(&[], &["raw"]).contains("at least one asset"));
    assert!(refused(&["report"], &[]).contains("at least one value"));
    assert!(refused(&["report"], &["raw", "p.py:raw"]).contains("'raw' is given twice"));
    assert!(refused(&["report"], &["nope"]).contains("'nope' not found"));
    assert!(refused(&["nope"], &["raw"]).contains("'nope' not found"));
    assert!(refused(&["publish"], &["raw"]).contains("publish"));
}

#[test]
fn a_given_value_must_be_read_and_a_target_must_read_one() {
    assert!(refused(&["raw"], &["raw"]).contains("'raw' is given"));
    assert!(refused(&["scored"], &["other"]).contains("'other' is given, but 'scored' does not"));
    // Every target is upstream of it.
    assert!(refused(&["cleaned"], &["report"]).contains("'report' is given, but 'cleaned'"));
    // Only read through another given node: its value changes nothing.
    assert!(refused(&["report"], &["raw", "cleaned"]).contains("'raw' is given, but 'report'"));
    let message = refused(&["report", "aside"], &["raw"]);
    assert!(message.contains("'aside' reads no given node"), "{message}");
    assert!(message.contains("barca get aside"), "{message}");
}

#[test]
fn only_an_unpartitioned_asset_with_a_data_format_can_be_given() {
    for node in ["feed", "publish", "per_key"] {
        let message = refused(&["report"], &[node]);
        assert!(
            message.contains(&format!(
                "'{node}' cannot be given: only an unpartitioned asset"
            )),
            "{message}"
        );
    }
    let message = refused(&["reads_pickle"], &["pickled"]);
    assert!(
        message.contains("'pickled' cannot be given: it writes pickle"),
        "{message}"
    );
    assert!(check(&["reads_table"], &["table"]).is_ok());
}

#[test]
fn every_node_computed_is_a_plain_asset() {
    for (target, node, why) in [
        ("per_key", "per_key", "it is partitioned"),
        ("gathered", "per_key", "it is partitioned"),
        ("fan_in", "fan_in", "it reads a collect()"),
        ("exported", "exported", "it has a sink"),
        ("snapshot", "snapshot", "it is declared deterministic=False"),
        ("after_manual", "by_hand", "it is Manual"),
    ] {
        let message = refused(&[target], &["raw"]);
        assert!(
            message.contains(&format!("'{node}' cannot be evaluated: {why}")),
            "{target}: {message}"
        );
    }
}

#[test]
fn a_given_run_hash_is_of_its_format_and_bytes() {
    let a = given_run_hash("json", b"1");
    assert_eq!(a, given_run_hash("json", b"1"));
    assert_ne!(a, given_run_hash("json", b"2"));
    assert_ne!(a, given_run_hash("csv", b"1"));
    assert_ne!(a, crate::pins::upload_run_hash(b"1"));
    assert_eq!(a.len(), 64);
}

#[test]
fn a_supplied_file_is_json_or_a_table() {
    assert_eq!(
        Supplied::from_file("a/form.JSON", b"{\"a\": 1}".to_vec()).unwrap(),
        Supplied::Json(serde_json::json!({"a": 1}))
    );
    assert!(matches!(
        Supplied::from_file("rows.parquet", vec![1]).unwrap(),
        Supplied::Table {
            format: TableFormat::Parquet,
            ..
        }
    ));
    assert!(matches!(
        Supplied::from_file("rows.csv", vec![1]).unwrap(),
        Supplied::Table {
            format: TableFormat::Csv,
            ..
        }
    ));
    for refused in ["value.pkl", "value.pickle", "value", "value.txt"] {
        assert!(Supplied::from_file(refused, vec![1]).is_err(), "{refused}");
    }
    assert!(Supplied::from_file("bad.json", b"{".to_vec()).is_err());
}

fn scratch_cfg(dir: &Path) -> crate::config::ResolvedConfig {
    let mut cfg = crate::config::resolve_in(None, dir).unwrap();
    cfg.db_path = dir.join("state").join("metadata.db").display().to_string();
    cfg.backup_uri = Some("s3://bucket/backups".into());
    cfg
}

#[test]
fn the_scratch_is_a_generation_beside_the_database_with_no_store() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = scratch_cfg(dir.path());
    let root = dir.path().join("state").join("evaluate");
    let scratch = Scratch::open(&cfg).unwrap();
    let generation = generations(&root);
    assert_eq!(generation.len(), 1);
    let generation = &generation[0].1;
    assert_eq!(
        Path::new(&scratch.cfg.db_path),
        generation.join("metadata.db")
    );
    assert_eq!(
        Path::new(&scratch.cfg.artifact_root),
        generation.join("artifacts")
    );
    assert_eq!(scratch.given, generation.join("given"));
    assert_eq!(scratch.cfg.local_artifact_dir, scratch.cfg.artifact_root);
    assert!(!scratch.cfg.remote_artifacts());
    assert!(scratch.cfg.backup_uri.is_none() && scratch.cfg.ledger.is_none());
    assert_eq!(
        scratch.cfg.cache_max_size,
        barca_model::cache_size::MaxSize::Off
    );
    // The next evaluation uses the same generation: a repeated value is found there.
    std::fs::write(scratch.given.join("kept.json"), b"1").unwrap();
    let second = Scratch::open(&cfg).unwrap();
    assert_eq!(second.given, scratch.given);
}

/// The bound: a generation that is old or full takes no new evaluation, and is deleted once
/// no evaluation holds it, also while newer evaluations overlap without a pause.
#[test]
fn an_old_or_full_generation_is_replaced_and_deleted_once_nothing_holds_it() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = scratch_cfg(dir.path());
    let root = dir.path().join("state").join("evaluate");
    let hour = SCRATCH_MAX_AGE;
    let open = |max_age, max_bytes| Scratch::open_at(&cfg, &root, max_age, max_bytes).unwrap();
    // An hour-old generation, still held by an evaluation that began in it.
    let old = root.join("g1000");
    std::fs::create_dir_all(&old).unwrap();
    let first = {
        let lock = std::fs::File::create(old.join("lock")).unwrap();
        lock.lock_shared().unwrap();
        lock
    };
    std::fs::write(old.join("kept.json"), b"1").unwrap();
    let second = open(hour, u64::MAX);
    assert!(!second.given.starts_with(&old), "a new generation");
    assert!(old.join("kept.json").exists(), "held: not deleted");
    // A steady stream: the newer evaluations overlap each other, the old one ends.
    let third = open(hour, u64::MAX);
    assert_eq!(third.given, second.given);
    drop(second);
    drop(first);
    let fourth = open(hour, u64::MAX);
    assert_eq!(fourth.given, third.given);
    assert!(
        !old.exists(),
        "deleted by the next evaluation, others under way"
    );
    // Full: the next evaluation starts another generation and says so once.
    std::fs::write(fourth.given.join("big.json"), vec![b'1'; 4096]).unwrap();
    let full = fourth.given.parent().unwrap().to_path_buf();
    let fifth = open(hour, 1024);
    assert!(!fifth.given.starts_with(&full));
    assert!(full.join("full").exists() && full.join("given/big.json").exists());
    drop(third);
    drop(fourth);
    let sixth = open(hour, 1024);
    assert_eq!(sixth.given, fifth.given);
    assert!(!full.exists());
    assert_eq!(generations(&root).len(), 1);
}

/// Deleting a generation closes this process's kept connection to its database, and to no
/// other database.
#[tokio::test]
async fn a_deleted_generation_takes_its_kept_connection_and_no_other() {
    crate::db::isolate_thread();
    let dir = tempfile::tempdir().unwrap();
    let cfg = scratch_cfg(dir.path());
    let root = dir.path().join("state").join("evaluate");
    let other = dir.path().join("other").join("metadata.db");
    std::fs::create_dir_all(other.parent().unwrap()).unwrap();
    let other = other.display().to_string();
    crate::db::init_db(&other).await.unwrap();
    let first = Scratch::open_at(&cfg, &root, SCRATCH_MAX_AGE, u64::MAX).unwrap();
    crate::db::init_db(&first.cfg.db_path).await.unwrap();
    let gone = first.cfg.db_path.clone();
    drop(first);
    // Zero age: every generation is old at once.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let second = Scratch::open_at(&cfg, &root, std::time::Duration::ZERO, u64::MAX).unwrap();
    assert_ne!(second.cfg.db_path, gone);
    assert!(!Path::new(&gone).exists());
    // Both still usable: the other database through whatever connection it has, a new
    // scratch database where the old one was not.
    crate::db::init_db(&second.cfg.db_path).await.unwrap();
    assert_eq!(crate::db::count_runs(&other).await.unwrap(), 0);
}

#[test]
fn a_recorded_path_is_used_where_this_machine_has_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::config::resolve_in(None, dir.path()).unwrap();
    let local = dir.path().join("artifacts");
    std::fs::create_dir_all(local.join("node")).unwrap();
    let file = local.join("node").join("abc.json");
    std::fs::write(&file, b"1").unwrap();
    cfg.local_artifact_dir = local.display().to_string();
    cfg.artifact_root = "s3://bucket/prefix/".into();
    let path = file.display().to_string();
    assert_eq!(local_copy(&cfg, &path), Some(path.clone()));
    assert_eq!(local_copy(&cfg, &format!("{path}.gone")), None);
    // An object of the project's store is read from its local copy, when there is one.
    assert_eq!(
        local_copy(&cfg, "s3://bucket/prefix/node/abc.json"),
        Some(path)
    );
    assert_eq!(
        local_copy(&cfg, "s3://bucket/prefix/node/evicted.json"),
        None
    );
    assert_eq!(local_copy(&cfg, "s3://bucket/prefix/../abc.json"), None);
    assert_eq!(local_copy(&cfg, "s3://elsewhere/node/abc.json"), None);
}

#[test]
fn the_given_setting_is_checked_against_the_graph_entry_by_entry() {
    let dag = dag();
    let listed = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    assert!(given_setting_errors(&dag, &listed(&["raw", "p.py:other", "table"])).is_empty());
    let errors = given_setting_errors(
        &dag,
        &listed(&["raw", "nope", "publish", "feed", "per_key", "pickled"]),
    );
    let said: Vec<&str> = errors.iter().map(|e| e.error.as_str()).collect();
    assert_eq!(errors.len(), 5, "{said:?}");
    for (error, (name, why)) in errors.iter().zip([
        ("nope", "not found"),
        ("publish", "only an unpartitioned asset"),
        ("feed", "only an unpartitioned asset"),
        ("per_key", "only an unpartitioned asset"),
        ("pickled", "it writes pickle"),
    ]) {
        assert_eq!(error.file, "barca.toml");
        assert!(
            error
                .error
                .starts_with(&format!("[server] given: '{name}' cannot be given: "))
                && error.error.contains(why),
            "{}",
            error.error
        );
    }
    assert!(errors[0].affected_nodes.is_empty());
    assert_eq!(errors[4].affected_nodes, ["p.py:pickled"]);
}

#[test]
fn a_node_may_be_given_when_the_setting_lists_it_however_either_spells_it() {
    let dag = dag();
    let setting = vec!["raw".to_string(), "p.py:other".to_string()];
    for allowed in ["raw", "p.py:raw", "other", "p.py:other"] {
        assert!(given_allowed(&dag, &setting, allowed), "{allowed}");
    }
    for refused in ["reference", "nope", "p.py:cleaned"] {
        assert!(!given_allowed(&dag, &setting, refused), "{refused}");
    }
    assert!(!given_allowed(&dag, &[], "raw"));
}

#[test]
fn a_request_body_takes_its_six_fields_and_no_other() {
    let request: EvaluateRequest =
        serde_json::from_str(r#"{"targets": ["report"], "given": {"raw": {"a": 1}}}"#).unwrap();
    assert!(request.wait && request.queue.is_next() && request.files.is_empty());
    assert_eq!(
        request.timeout().unwrap().as_secs_f64(),
        DEFAULT_TIMEOUT_SECS
    );
    assert_eq!(
        request.given(),
        [Given {
            node: "raw".into(),
            value: Supplied::Json(serde_json::json!({"a": 1})),
        }]
    );
    // Sent again as it was read: what is the default is left out.
    assert_eq!(
        serde_json::to_value(&request).unwrap(),
        serde_json::json!({"targets": ["report"], "given": {"raw": {"a": 1}}})
    );
    let full: EvaluateRequest = serde_json::from_str(
        r#"{"targets": ["report"], "given": {"raw": 1}, "files": ["p.py"], "queue": "first",
            "timeout_seconds": 2.5, "wait": false, "reason": "a form"}"#,
    )
    .unwrap();
    assert!(!full.wait && full.queue == crate::outcome::QueuePlace::First);
    assert_eq!(full.timeout().unwrap().as_millis(), 2500);
    for bad in [
        r#"{"given": {"raw": 1}}"#,
        r#"{"targets": ["report"]}"#,
        r#"{"targets": ["report"], "given": {"raw": 1}, "refresh": true}"#,
        r#"{"targets": ["report"], "given": [1]}"#,
    ] {
        assert!(
            serde_json::from_str::<EvaluateRequest>(bad).is_err(),
            "{bad}"
        );
    }
    for bad in [0.0, -1.0, f64::NAN, f64::INFINITY, MAX_TIMEOUT_SECS + 1.0] {
        assert!(timeout_of(Some(bad), "--timeout").is_err(), "{bad}");
    }
}

#[test]
fn what_is_recorded_of_an_evaluation_has_no_values_and_the_answer_no_envelope() {
    let ctx = crate::envelope::Context {
        command: "evaluate",
        files: Vec::new(),
    };
    let mut ran = Evaluation {
        run_id: "r1".into(),
        status: "failed",
        elapsed_seconds: 0.5,
        steps_executed: 2,
        values: vec![("ok".into(), serde_json::json!({"secret": 1}))],
        targets: vec![
            (
                "ok".into(),
                TargetStatus {
                    status: "success".into(),
                    failed_node: None,
                    error: None,
                },
            ),
            (
                "bad".into(),
                TargetStatus {
                    status: "failed".into(),
                    failed_node: Some("p.py:bad".into()),
                    error: Some("boom".into()),
                },
            ),
        ],
        warnings: Vec::new(),
        failure: Some(BarcaError::Other("boom".into())),
    };
    let outcome = ran.outcome(&ctx);
    assert_eq!(outcome.status(), crate::outcome::OutcomeStatus::Failed);
    assert!(outcome.envelope().is_some());
    assert!(outcome.text().contains("secret"));
    let recorded = recorded_outcome(&outcome);
    assert!(!recorded.text().contains("secret") && !recorded.text().contains("\"values\""));
    assert_eq!(recorded.status(), outcome.status());
    assert!(recorded.envelope().is_some());
    let answer = answer_of(&outcome).unwrap();
    // Keys, and the targets inside `values` and `targets`, in the order written.
    assert!(
        answer.starts_with(
            r#"{"run_id":"r1","status":"failed","elapsed_seconds":0.5,"steps_executed":2,"values":{"ok":{"secret":1}},"targets":{"ok":{"status":"success"},"bad":{"#
        ),
        "{answer}"
    );
    assert!(answer.ends_with(r#""warnings":[]}"#), "{answer}");
    assert!(!answer.contains("envelope"));
    assert!(
        recorded
            .text()
            .contains(r#""targets":{"ok":{"status":"success"},"bad":{"#)
    );
    // An outcome that is only an error has no answer of its own.
    let refused = crate::outcome::Outcome::of_error(BarcaError::Usage("no".into()), &ctx);
    assert!(answer_of(&refused).is_none());
    assert_eq!(recorded_outcome(&refused).text(), refused.text());
}

#[test]
fn compact_json_is_laid_out_as_serde_lays_it_out_with_its_keys_in_order() {
    let value = serde_json::json!({
        "a": {"b": [1, 2.5, "x, y: \"z\" {[", null, true], "c": {}, "d": []},
        "e": "\\",
        "f": -1e-7,
    });
    let compact = serde_json::to_string(&value).unwrap();
    assert_eq!(
        pretty_json(&compact),
        serde_json::to_string_pretty(&value).unwrap()
    );
    assert_eq!(
        pretty_json(r#"{"b":1,"a":2}"#),
        "{\n  \"b\": 1,\n  \"a\": 2\n}"
    );
}
