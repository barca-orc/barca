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

#[test]
fn the_scratch_is_beside_the_database_and_is_emptied_when_old_or_large() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::config::resolve_in(None, dir.path()).unwrap();
    cfg.db_path = dir
        .path()
        .join("state")
        .join("metadata.db")
        .display()
        .to_string();
    cfg.backup_uri = Some("s3://bucket/backups".into());
    let root = dir.path().join("state").join("evaluate");
    {
        let scratch = Scratch::open(&cfg).unwrap();
        assert_eq!(Path::new(&scratch.cfg.db_path), root.join("metadata.db"));
        assert_eq!(
            Path::new(&scratch.cfg.artifact_root),
            root.join("artifacts")
        );
        assert_eq!(scratch.cfg.local_artifact_dir, scratch.cfg.artifact_root);
        assert!(!scratch.cfg.remote_artifacts());
        assert!(scratch.cfg.backup_uri.is_none() && scratch.cfg.ledger.is_none());
        assert_eq!(
            scratch.cfg.cache_max_size,
            barca_model::cache_size::MaxSize::Off
        );
        std::fs::write(scratch.given.join("kept.json"), b"1").unwrap();
        // Another evaluation under way: nothing is emptied, however old the scratch is.
        let old = std::time::SystemTime::now() - 2 * SCRATCH_MAX_AGE;
        std::fs::File::options()
            .write(true)
            .open(root.join("since"))
            .unwrap()
            .set_modified(old)
            .unwrap();
        let second = Scratch::open(&cfg).unwrap();
        assert!(second.given.join("kept.json").exists());
    }
    // Young again, nobody else: kept.
    std::fs::write(root.join("since"), b"").unwrap();
    drop(Scratch::open(&cfg).unwrap());
    assert!(root.join("given").join("kept.json").exists());
    // Old, nobody else: emptied, and the age starts again.
    let old = std::time::SystemTime::now() - 2 * SCRATCH_MAX_AGE;
    std::fs::File::options()
        .write(true)
        .open(root.join("since"))
        .unwrap()
        .set_modified(old)
        .unwrap();
    std::fs::write(root.join("metadata.db"), b"x").unwrap();
    drop(Scratch::open(&cfg).unwrap());
    assert!(!root.join("given").join("kept.json").exists());
    assert!(!root.join("metadata.db").exists());
    let age = std::fs::metadata(root.join("since"))
        .unwrap()
        .modified()
        .unwrap();
    assert!(age.elapsed().unwrap() < SCRATCH_MAX_AGE);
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
