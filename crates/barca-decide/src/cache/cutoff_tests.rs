use super::*;
use barca_compile::planner::ResourceConfig;

const PIPELINE: &str = r#"
from barca import asset, collect, partitions

@asset(cutoff=True)
def dims() -> dict:
    return {"a": 1}

@asset(inputs={"dims": dims}, partitions={"c": partitions(["x", "y"])})
def per_key(c: str, dims: dict) -> dict:
    return {"c": c}

@asset(partitions={"c": partitions(["x", "y"])}, cutoff=True)
def keyed(c: str) -> str:
    return c

@asset(inputs={"k": keyed}, partitions={"c": partitions(["x", "y"])})
def aligned(c: str, k: str) -> str:
    return k

@asset(inputs={"ks": collect(keyed)})
def fan_in(ks: dict) -> int:
    return len(ks)

@asset(cutoff=False)
def plain() -> int:
    return 1

@asset(inputs={"p": plain})
def below_plain(p: int) -> int:
    return p
"#;

fn dag() -> Dag {
    let nodes = barca_python::parse::extract_nodes(PIPELINE, "t.py").unwrap();
    barca_python::link::build(&nodes).unwrap()
}

fn step(phases: &[Phase], base: &str) -> barca_compile::planner::StreamStep {
    phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .find(|s| s.step_id.base_id() == base)
        .unwrap()
        .clone()
}

fn phase_of(phases: &[Phase], base: &str) -> usize {
    phases
        .iter()
        .position(|p| {
            p.streams
                .iter()
                .flat_map(|s| &s.steps)
                .any(|s| s.step_id.base_id() == base)
        })
        .unwrap()
}

fn planned() -> (Dag, Vec<Phase>) {
    let dag = dag();
    let plan = barca_compile::planner::plan_from_dag(
        &dag,
        &ResourceConfig {
            pool_size: 1,
            concurrency_groups: HashMap::new(),
        },
    );
    (dag, plan.phases)
}

/// The run hash of `base` (unpartitioned) or of its key `c=x`, given `dims` and each key of
/// `keyed` hashed under `upstream` run hashes and with `outputs` recorded for them.
fn hash_of(
    base: &str,
    upstream: &HashMap<String, String>,
    outputs: &HashMap<String, String>,
) -> String {
    let (dag, phases) = planned();
    let mut state = DecideState::default();
    for phase in &phases {
        state.register_phase(phase);
    }
    state.run_hashes = upstream.clone();
    state.complete_upstreams = upstream
        .keys()
        .map(|k| k.split('[').next().unwrap().to_string())
        .collect();
    state.sensor_outputs = outputs.clone();
    let hashed = hash_step(&dag, &mut state, &step(&phases, base)).unwrap();
    let id = if hashed.partition_keys.is_empty() {
        base.to_string()
    } else {
        format!("{base}[c=x]")
    };
    hashed
        .run_hashes
        .get(&id)
        .unwrap_or_else(|| panic!("{id} not in {:?}", hashed.run_hashes.keys()))
        .clone()
}

fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn upstreams(dims: &str, kx: &str, ky: &str) -> HashMap<String, String> {
    map(&[
        ("t.py:dims", dims),
        ("t.py:keyed[c=x]", kx),
        ("t.py:keyed[c=y]", ky),
    ])
}

#[test]
fn the_cutoff_argument_is_read_and_only_true_or_false_is_accepted() {
    let dag = dag();
    assert!(is_cutoff(&dag, "t.py:dims"));
    assert!(is_cutoff(&dag, "t.py:keyed"));
    assert!(!is_cutoff(&dag, "t.py:plain"));
    assert!(folds_output(&dag, "t.py:dims"));
    assert!(!folds_output(&dag, "t.py:plain"));
    // A cutoff asset is still checked for new bytes under the same run hash.
    assert!(checks_bytes(dag.get_node("t.py:dims").unwrap()));
    for bad in ["1", "\"yes\"", "None", "FLAG"] {
        let source = format!(
            "from barca import asset\n@asset(cutoff={bad})\ndef a() -> int:\n    return 1\n"
        );
        let err = barca_python::parse::extract_nodes(&source, "t.py").unwrap_err();
        assert!(
            err.to_string().contains("cutoff= must be True or False"),
            "{bad}: {err}"
        );
    }
    // Not an argument of @sensor or @task.
    let source = "from barca import task\n@task(cutoff=True)\ndef t() -> None:\n    pass\n";
    assert!(barca_python::parse::extract_nodes(source, "t.py").is_err());
}

#[test]
fn cutoff_does_not_change_the_assets_own_definition_hash() {
    let with = dag()
        .get_node("t.py:dims")
        .unwrap()
        .fingerprint
        .definition_hash
        .clone();
    let source = PIPELINE.replacen(
        "@asset(cutoff=True)\ndef dims",
        "@asset(cutoff=False)\ndef dims",
        1,
    );
    let nodes = barca_python::parse::extract_nodes(&source, "t.py").unwrap();
    let without = barca_python::link::build(&nodes).unwrap();
    let without = without.get_node("t.py:dims").unwrap();
    assert!(!without.decl.cutoff);
    assert_eq!(with, without.fingerprint.definition_hash);
}

#[test]
fn a_consumer_folds_in_the_cutoff_output_instead_of_its_run_hash() {
    let out = map(&[("t.py:dims", "bytes1")]);
    // A rerun of `dims` under a new run hash that writes the same bytes: the same hash.
    let before = hash_of("t.py:per_key", &upstreams("h1", "kx", "ky"), &out);
    let rerun = hash_of("t.py:per_key", &upstreams("h2", "kx", "ky"), &out);
    assert_eq!(before, rerun);
    // New bytes: a new hash.
    let changed = hash_of(
        "t.py:per_key",
        &upstreams("h1", "kx", "ky"),
        &map(&[("t.py:dims", "bytes2")]),
    );
    assert_ne!(before, changed);
    // Without a recorded output (a result from before barca hashed outputs), the run hash
    // counts, as without cutoff: a new run hash is a new input.
    let none = HashMap::new();
    assert_ne!(
        hash_of("t.py:per_key", &upstreams("h1", "kx", "ky"), &none),
        hash_of("t.py:per_key", &upstreams("h2", "kx", "ky"), &none)
    );
    assert_ne!(
        hash_of("t.py:per_key", &upstreams("h1", "kx", "ky"), &none),
        before
    );
}

#[test]
fn an_upstream_without_cutoff_still_counts_by_its_run_hash() {
    let hashes = map(&[("t.py:plain", "h1")]);
    let other = map(&[("t.py:plain", "h2")]);
    assert_ne!(
        hash_of("t.py:below_plain", &hashes, &HashMap::new()),
        hash_of("t.py:below_plain", &other, &HashMap::new())
    );
}

#[test]
fn a_partitioned_cutoff_asset_cuts_off_per_key() {
    let out = |x: &str, y: &str| map(&[("t.py:keyed[c=x]", x), ("t.py:keyed[c=y]", y)]);
    // `aligned[c=x]` reads `keyed[c=x]` only: its run hash and `c=y`'s bytes do not count.
    let base = hash_of(
        "t.py:aligned",
        &upstreams("d", "kx1", "ky1"),
        &out("bx", "by"),
    );
    assert_eq!(
        base,
        hash_of(
            "t.py:aligned",
            &upstreams("d", "kx2", "ky2"),
            &out("bx", "by2")
        )
    );
    assert_ne!(
        base,
        hash_of(
            "t.py:aligned",
            &upstreams("d", "kx1", "ky1"),
            &out("bx2", "by")
        )
    );
}

#[test]
fn a_fan_in_of_a_cutoff_asset_sees_which_key_wrote_which_bytes() {
    let out = |x: &str, y: &str| map(&[("t.py:keyed[c=x]", x), ("t.py:keyed[c=y]", y)]);
    let base = hash_of("t.py:fan_in", &upstreams("d", "kx", "ky"), &out("b1", "b2"));
    // Every key reran with the same bytes: cached.
    assert_eq!(
        base,
        hash_of(
            "t.py:fan_in",
            &upstreams("d", "kx2", "ky2"),
            &out("b1", "b2")
        )
    );
    // The keys swapped their bytes: `collect` hands a different dict.
    assert_ne!(
        base,
        hash_of("t.py:fan_in", &upstreams("d", "kx", "ky"), &out("b2", "b1"))
    );
    // One key changed.
    assert_ne!(
        base,
        hash_of("t.py:fan_in", &upstreams("d", "kx", "ky"), &out("b1", "b3"))
    );
}

#[test]
fn the_cutoff_token_cannot_be_mistaken_for_a_run_hash_or_another_key() {
    assert_eq!(cutoff_token("", "abc"), "cutoff:abc");
    assert_eq!(cutoff_token("[c=x]", "abc"), "cutoff[c=x]:abc");
    assert_ne!(cutoff_token("[c=x]", "abc"), cutoff_token("[c=y]", "abc"));
    let tokens = upstream_tokens(
        "t.py:dims",
        None,
        &map(&[("t.py:dims", "h")]),
        &map(&[("t.py:dims", "abc")]),
        true,
    );
    assert_eq!(tokens, vec!["cutoff:abc".to_string()]);
    // The same output folded by a sensor or a `Manual` asset keeps its run hash.
    let tokens = upstream_tokens(
        "t.py:dims",
        None,
        &map(&[("t.py:dims", "h")]),
        &map(&[("t.py:dims", "abc")]),
        false,
    );
    assert_eq!(tokens, vec!["h+output:abc".to_string()]);
}

#[test]
fn consumers_of_a_cutoff_asset_are_planned_after_it() {
    let (dag, phases) = planned();
    assert!(phase_of(&phases, "t.py:per_key") > phase_of(&phases, "t.py:dims"));
    assert!(phase_of(&phases, "t.py:aligned") > phase_of(&phases, "t.py:keyed"));
    assert!(phase_of(&phases, "t.py:fan_in") > phase_of(&phases, "t.py:keyed"));
    // And the ledger is asked for them in their own phase, not before anything runs.
    let keys = cone_keys(&dag, &phases);
    assert!(keys.iter().any(|(id, _)| id == "t.py:plain"));
    assert!(
        !keys
            .iter()
            .any(|(id, _)| id.starts_with("t.py:per_key") || id.starts_with("t.py:dims"))
    );
}

#[tokio::test]
async fn a_refresh_cascade_stops_at_a_cutoff_asset() {
    let (dag, phases) = planned();
    let mut state = DecideState::default();
    for phase in &phases {
        state.register_phase(phase);
    }
    let policy = CachePolicy::RefreshSelective {
        since: barca_model::time::now_secs_f64(),
        names: vec!["dims".to_string()],
        cascade: true,
    };
    let (_, d) = decide_step(&dag, &policy, None, &mut state, &step(&phases, "t.py:dims"))
        .await
        .unwrap();
    assert!(matches!(d, Decision::Run(RunReason::Refresh)));
    state
        .sensor_outputs
        .insert("t.py:dims".into(), "bytes".into());
    let (_, d) = decide_step(
        &dag,
        &policy,
        None,
        &mut state,
        &step(&phases, "t.py:per_key"),
    )
    .await
    .unwrap();
    // Decided by the bytes `dims` wrote: no cache here, so it runs as not materialized,
    // not as part of the cascade.
    assert!(
        matches!(&d, Decision::Partitioned { cached, missing, .. } if cached.is_empty() && missing.len() == 2)
    );
    assert!(!state.refreshed_ids.contains("t.py:per_key"));
}
