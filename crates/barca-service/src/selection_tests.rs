//! Unit tests of `barca_compile::selection` (#905 step 4: moved up from barca-compile, because
//! they narrow the plan to a target's cone with `crate::predict::filter_plan_to_subgraph`, which
//! is core's).

use crate::BarcaError;
use crate::dag::Dag;
use crate::model::PartitionKey;
use crate::planner::ExecutionPlan;
use crate::selection::*;
use std::collections::BTreeMap;

fn key(pairs: &[(&str, &str)]) -> PartitionKey {
    PartitionKey::from_iter(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())))
}

use crate::planner::{ResourceConfig, plan_from_dag_narrowed};

const SRC: &str = r#"
from barca import asset, collect, partitions, partitions_from, task

@asset()
def rate():
    return 2

@asset(inputs={"rate": rate}, partitions={"retailer": partitions(["r1", "r2", "r3", "r4"])})
def orders(retailer, rate):
    return 1

@asset(partitions={"retailer": partitions_from(orders)})
def revenue(retailer, orders):
    return 1

@asset(partitions={"retailer": partitions(["r1", "r2", "r9"])})
def returns(retailer):
    return 1

@asset(partitions={"day": partitions(["d1", "d2"])})
def calendar(day):
    return 1

@asset(inputs={"calendar": calendar}, partitions={"retailer": partitions_from(revenue)})
def daily(retailer, revenue, calendar):
    return 1

@asset(inputs={"all": collect(revenue)})
def total(all):
    return 1

@asset(inputs={"total": total})
def report(total):
    return 1

@asset()
def names():
    return ["r1", "r2"]

@asset(partitions={"retailer": partitions_from(names)})
def late(retailer):
    return 1

@task(partitions={"retailer": partitions_from(orders)})
def notify(retailer, orders):
    return None
"#;

fn dag() -> Dag {
    barca_python::link::build(&crate::parse::extract_nodes(SRC, "p.py").unwrap()).unwrap()
}

fn plan_of(dag: &Dag, sel: Option<&PartitionSelection>) -> ExecutionPlan {
    let config = ResourceConfig {
        pool_size: 2,
        concurrency_groups: Default::default(),
    };
    plan_from_dag_narrowed(dag, &config, sel)
}

/// Every planned step's display id, one per key, sorted.
fn planned(plan: &ExecutionPlan) -> Vec<String> {
    let mut ids: Vec<String> = plan
        .phases
        .iter()
        .flat_map(|p| &p.streams)
        .flat_map(|s| &s.steps)
        .flat_map(|st| {
            if st.partition_keys.is_empty() {
                vec![st.step_id.display()]
            } else {
                st.partition_keys
                    .iter()
                    .map(|k| k.display_id(st.step_id.base_id()))
                    .collect()
            }
        })
        .collect();
    ids.sort();
    ids
}

fn apply(raw: &str, targets: &[&str]) -> Result<(ExecutionPlan, Narrowing), BarcaError> {
    let dag = dag();
    let sel = PartitionSelection::parse(raw).unwrap();
    let mut plan = plan_of(&dag, Some(&sel));
    if !targets.is_empty() {
        plan = crate::predict::filter_plan_to_subgraph(plan, &dag.subgraph_many(targets));
    }
    let n = sel.apply(&dag, &mut plan, targets)?;
    Ok((plan, n))
}

#[test]
fn a_selection_narrows_every_node_with_its_dimension() {
    let (plan, n) = apply("retailer=r1,r2", &[]).unwrap();
    let ids = planned(&plan);
    for id in [
        "p.py:orders[retailer=r1]",
        "p.py:orders[retailer=r2]",
        "p.py:revenue[retailer=r2]",
        "p.py:returns[retailer=r1]",
        "p.py:daily[retailer=r1]",
        "p.py:late",
        "p.py:notify[retailer=r2]",
    ] {
        assert!(ids.iter().any(|i| i == id), "{id} in {ids:?}");
    }
    assert!(
        !ids.iter().any(|i| i.contains("r3") || i.contains("r9")),
        "{ids:?}"
    );
    // The upstream on another dimension keeps every key; an unpartitioned input runs.
    assert!(ids.contains(&"p.py:calendar[day=d1]".to_string()));
    assert!(ids.contains(&"p.py:calendar[day=d2]".to_string()));
    assert!(ids.contains(&"p.py:rate".to_string()));
    assert_eq!(
        n.nodes.get("p.py:orders").copied().flatten(),
        Some(KeyCounts {
            selected: 2,
            skipped: 2
        })
    );
    assert_eq!(
        n.nodes.get("p.py:returns").copied().flatten(),
        Some(KeyCounts {
            selected: 2,
            skipped: 1
        })
    );
    // Keys of a list known only after it ran: counted later.
    assert_eq!(n.nodes.get("p.py:late"), Some(&None));
    assert!(!n.nodes.contains_key("p.py:calendar"));
    assert_eq!(plan.total_steps, ids.len());
}

#[test]
fn a_fan_in_over_selected_keys_and_what_is_below_it_are_skipped() {
    let (plan, n) = apply("retailer=r1", &[]).unwrap();
    let ids = planned(&plan);
    assert!(!ids.iter().any(|i| i == "p.py:total" || i == "p.py:report"));
    let skipped: Vec<(&str, bool)> = n
        .skipped
        .iter()
        .map(|s| (s.id.as_str(), s.fan_in))
        .collect();
    assert_eq!(skipped, [("p.py:total", true), ("p.py:report", false)]);
    assert!(n.skipped[0].detail.contains("reads every key of 'revenue'"));
    assert!(n.skipped[1].detail.contains("depends on 'total'"));
    let note = n.note().unwrap();
    assert_eq!(
        note,
        "[barca] note: --partition skips a fan-in that reads every key: total, and 1 node \
         below it. Run without --partition to update them."
    );
    let reports = n.skipped_reports(&dag(), false);
    assert_eq!(reports[0].reason.as_deref(), Some("partition_selection"));
    assert_eq!(reports[0].status.as_deref(), Some("skipped"));
}

#[test]
fn a_node_reading_selected_keys_across_dimensions_is_a_fan_in() {
    // `daily` (retailer) reads `calendar` (day): selecting days makes it read some days only.
    let (plan, n) = apply("day=d1", &[]).unwrap();
    let ids = planned(&plan);
    assert!(ids.contains(&"p.py:calendar[day=d1]".to_string()));
    assert!(n.skipped.iter().any(|s| s.id == "p.py:daily" && s.fan_in));
    // Nothing on the other dimension is narrowed.
    assert_eq!(
        ids.iter().filter(|i| i.starts_with("p.py:orders[")).count(),
        4
    );
}

#[test]
fn a_target_the_selection_skips_is_a_usage_error() {
    let err = apply("retailer=r1", &["p.py:total"])
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("'total' reads every key of 'revenue'"),
        "{err}"
    );
    let err = apply("retailer=r1", &["p.py:report"])
        .unwrap_err()
        .to_string();
    assert!(err.contains("depends on 'total'"), "{err}");
}

#[test]
fn unknown_values_and_dimensions_are_usage_errors() {
    // `late`'s keys are not known yet, so the value may be one of them: filtered later.
    assert!(apply("retailer=r7", &[]).is_ok());
    let err = apply("region=emea", &[]).unwrap_err().to_string();
    assert!(
        err.contains("dimension 'region'") && err.contains("day, retailer"),
        "{err}"
    );
    // Within the cone of `revenue` the keys are all known.
    let err = apply("retailer=r7", &["p.py:revenue"])
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("retailer=r7") && err.contains("r1, r2, r3, r4"),
        "{err}"
    );
    // A value of another node with the dimension is a key of this run.
    assert!(apply("retailer=r9", &["p.py:revenue"]).is_err());
    let (plan, _) = apply("retailer=r9", &[]).unwrap();
    assert_eq!(
        planned(&plan)
            .iter()
            .filter(|i| i.contains("retailer="))
            .collect::<Vec<_>>(),
        ["p.py:returns[retailer=r9]"]
    );
}

#[test]
fn the_planner_builds_only_the_selected_keys() {
    let dag = dag();
    let sel = PartitionSelection::parse("retailer=r2").unwrap();
    let plan = plan_of(&dag, Some(&sel));
    let orders: Vec<String> = planned(&plan)
        .into_iter()
        .filter(|i| i.starts_with("p.py:orders["))
        .collect();
    assert_eq!(orders, ["p.py:orders[retailer=r2]"]);
    // A node with none of the selected values is built whole, and `apply` removes it.
    let sel = PartitionSelection::parse("retailer=r9").unwrap();
    let mut plan = plan_of(&dag, Some(&sel));
    assert_eq!(
        planned(&plan)
            .iter()
            .filter(|i| i.starts_with("p.py:orders["))
            .count(),
        4
    );
    let n = sel.apply(&dag, &mut plan, &[]).unwrap();
    assert!(!planned(&plan).iter().any(|i| i.starts_with("p.py:orders[")));
    assert_eq!(
        n.nodes.get("p.py:orders").copied().flatten(),
        Some(KeyCounts {
            selected: 0,
            skipped: 4
        })
    );
}

#[test]
fn keys_known_late_are_narrowed_once_expanded() {
    let mut n = Narrowing {
        selection: PartitionSelection::parse("retailer=r2").unwrap(),
        nodes: BTreeMap::from([("p.py:late".to_string(), None)]),
        skipped: Vec::new(),
        upstream: Vec::new(),
    };
    let dag = dag();
    let plan = plan_of(&dag, None);
    let mut phase = plan
        .phases
        .iter()
        .find(|p| {
            p.streams
                .iter()
                .flat_map(|s| &s.steps)
                .any(|s| s.step_id.base_id() == "p.py:late")
        })
        .unwrap()
        .clone();
    for st in phase.streams.iter_mut().flat_map(|s| &mut s.steps) {
        if st.step_id.base_id() == "p.py:late" {
            st.pending_partitions.clear();
            st.partition_keys = vec![key(&[("retailer", "r1")]), key(&[("retailer", "r2")])];
        }
    }
    n.narrow_expanded(&mut phase);
    let late: Vec<&PartitionKey> = phase
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .filter(|s| s.step_id.base_id() == "p.py:late")
        .flat_map(|s| &s.partition_keys)
        .collect();
    assert_eq!(late, [&key(&[("retailer", "r2")])]);
    assert_eq!(
        n.nodes["p.py:late"],
        Some(KeyCounts {
            selected: 1,
            skipped: 1
        })
    );
}

#[test]
fn refresh_of_a_skipped_node_is_a_usage_error() {
    let (_, n) = apply("retailer=r1", &[]).unwrap();
    assert!(n.check_refresh(&["orders".to_string()]).is_ok());
    let err = n.check_refresh(&["total".to_string()]).unwrap_err();
    assert!(
        err.to_string().contains("--partition skips 'total'"),
        "{err}"
    );
}

#[test]
fn parses_one_dimension_with_several_values() {
    let s = PartitionSelection::parse("region=emea,amer").unwrap();
    assert!(s.matches(&key(&[("region", "emea")])));
    assert!(s.matches(&key(&[("region", "amer")])));
    assert!(!s.matches(&key(&[("region", "apac")])));
}

#[test]
fn a_json_object_selects_compound_keys() {
    let s = PartitionSelection::parse(r#"{"region": "emea", "day": ["d1", "d2"]}"#).unwrap();
    assert!(s.matches(&key(&[("region", "emea"), ("day", "d2")])));
    assert!(!s.matches(&key(&[("region", "emea"), ("day", "d3")])));
    assert!(!s.matches(&key(&[("region", "amer"), ("day", "d1")])));
    // A dimension the key does not have is not checked: the node's own dimensions are.
    assert!(s.matches(&key(&[("region", "emea")])));
    assert!(!s.matches(&key(&[("region", "amer")])));
    let n = PartitionSelection::parse(r#"{"n": 3}"#).unwrap();
    assert!(n.matches(&key(&[("n", "3")])));
}

#[test]
fn exact_keys_preserve_pairs_and_project_onto_upstream_dimensions() {
    let s =
        PartitionSelection::parse(r#"[{"day":"d1","region":"east"},{"day":"d2","region":"west"}]"#)
            .unwrap();
    assert!(s.matches(&key(&[("day", "d1"), ("region", "east")])));
    assert!(!s.matches(&key(&[("day", "d1"), ("region", "west")])));
    assert!(s.matches(&key(&[("day", "d2")])));
    assert!(s.matches(&key(&[("unrelated", "x")])));
    assert_eq!(
        PartitionSelection::parse(&s.to_json().to_string()).unwrap(),
        s
    );
    for bad in [
        "[]",
        "[{}]",
        r#"[{"day":["d1"]}]"#,
        r#"[{"day":"d1"},{"region":"east"}]"#,
    ] {
        assert!(PartitionSelection::parse(bad).is_err(), "{bad}");
    }
}

#[test]
fn malformed_selections_name_the_accepted_forms() {
    for bad in [
        "region",
        "=emea",
        "region=",
        "{\"region\": null}",
        "[1]",
        "{}",
    ] {
        let err = PartitionSelection::parse(bad).unwrap_err();
        assert!(err.contains("--partition"), "{bad}: {err}");
        assert!(err.contains("region=emea,amer"), "{bad}: {err}");
    }
}

// ─── what the selected keys of a target read whole (#1390) ──────────────────

const UPSTREAM_SRC: &str = r#"
from barca import asset, collect, partitions

@asset(partitions={"k": partitions(["a", "b", "c"])})
def raw(k):
    return 1

@asset(inputs={"raw": raw}, partitions={"k": partitions(["a", "b", "c"])})
def base(k, raw):
    return 1

@asset(partitions={"k": partitions(["a", "b", "c"])})
def side(k):
    return 1

@asset(partitions={"day": partitions(["d1", "d2"])})
def rate(day):
    return 1

@asset(inputs={"values": collect(base)})
def total(values):
    return 1

@asset(inputs={"total": total})
def summary(total):
    return 1

@asset(inputs={"b": base, "s": side, "t": total}, partitions={"k": partitions(["a", "b", "c"])})
def share(k, b, s, t):
    return 1

@asset(inputs={"s": share}, partitions={"k": partitions(["a", "b", "c"])})
def report(k, s):
    return 1

@asset(
    inputs={"b": base, "rates": collect(rate)},
    partitions={"k": partitions(["a", "b", "c"]), "day": partitions(["d1", "d2"])},
)
def detail(k, day, b, rates):
    return 1
"#;

/// The plan of `targets` under `raw`, scoped to them as a run scopes it before planning.
fn scoped(raw: &str, targets: &[&str]) -> Result<(ExecutionPlan, Narrowing), BarcaError> {
    let dag =
        barca_python::link::build(&crate::parse::extract_nodes(UPSTREAM_SRC, "p.py").unwrap())
            .unwrap();
    let sel = PartitionSelection::parse(raw)
        .unwrap()
        .scoped_to(&dag, targets);
    let mut plan = plan_of(&dag, Some(&sel));
    if !targets.is_empty() {
        plan = crate::predict::filter_plan_to_subgraph(plan, &dag.subgraph_many(targets));
    }
    let n = sel.apply(&dag, &mut plan, targets)?;
    Ok((plan, n))
}

/// The reported case: the target is partitioned like a node above a fan-in. The fan-in runs
/// on every key of what it collects, and of what is above that; the nodes the target reads
/// key for key compute the selected key only, and no other key of the target is planned.
#[test]
fn a_target_below_a_fan_in_gets_the_fan_in_whole_and_its_own_selected_keys() {
    let (plan, n) = scoped("k=a", &["p.py:report"]).unwrap();
    assert_eq!(
        planned(&plan),
        [
            "p.py:base[k=a]",
            "p.py:base[k=b]",
            "p.py:base[k=c]",
            "p.py:raw[k=a]",
            "p.py:raw[k=b]",
            "p.py:raw[k=c]",
            "p.py:report[k=a]",
            "p.py:share[k=a]",
            "p.py:side[k=a]",
            "p.py:total",
        ]
    );
    assert_eq!(n.upstream, ["p.py:raw", "p.py:base", "p.py:total"]);
    assert!(n.skipped.is_empty());
    assert_eq!(
        n.nodes.keys().collect::<Vec<_>>(),
        ["p.py:report", "p.py:share", "p.py:side"]
    );
    assert_eq!(
        n.nodes["p.py:report"],
        Some(KeyCounts {
            selected: 1,
            skipped: 2
        })
    );
    let report = n.report();
    assert_eq!(report.upstream_nodes.as_deref(), Some(&n.upstream[..]));
    assert!(report.skipped_nodes.is_empty());
    assert_eq!(
        n.upstream_note().unwrap(),
        "[barca] note: --partition: the selected keys read raw, base, total whole: they are \
         brought up to date over every key, from cache where fresh."
    );
    // What the run plans beyond the selection: the other keys of a node kept whole, and the
    // fan-in. The selected key of a node kept whole is the selection's own.
    for (step, outside) in [
        ("p.py:base[k=b]", true),
        ("p.py:raw[k=c]", true),
        ("p.py:total", true),
        ("p.py:base[k=a]", false),
        ("p.py:share[k=a]", false),
        ("p.py:report[k=a]", false),
        ("p.py:side[k=a]", false),
    ] {
        assert_eq!(n.outside_selection(step), outside, "{step}");
    }
}

/// A target that reads a node with other dimensions reads it whole, as a full run passes it.
/// A dimension the selection does not name keeps its keys in any case and is not upstream.
#[test]
fn a_target_partitioned_differently_from_its_input_reads_it_whole() {
    let (plan, n) = scoped("k=a", &["p.py:detail"]).unwrap();
    let ids = planned(&plan);
    for id in [
        "p.py:base[k=b]",
        "p.py:raw[k=c]",
        "p.py:rate[day=d1]",
        "p.py:rate[day=d2]",
        "p.py:detail[day=d1,k=a]",
        "p.py:detail[day=d2,k=a]",
    ] {
        assert!(ids.contains(&id.to_string()), "{id} in {ids:?}");
    }
    assert!(
        !ids.iter()
            .any(|id| id.starts_with("p.py:detail[day=d1,k=b"))
    );
    assert_eq!(n.upstream, ["p.py:raw", "p.py:base"]);
    assert_eq!(n.nodes.keys().collect::<Vec<_>>(), ["p.py:detail"]);

    // Naming the other dimension too: the node collected over it keeps every key of it.
    let (plan, n) = scoped(r#"{"k": "a", "day": "d1"}"#, &["p.py:detail"]).unwrap();
    let ids = planned(&plan);
    assert!(ids.contains(&"p.py:rate[day=d2]".to_string()), "{ids:?}");
    assert!(ids.contains(&"p.py:detail[day=d1,k=a]".to_string()));
    assert!(!ids.contains(&"p.py:detail[day=d2,k=a]".to_string()));
    let mut upstream = n.upstream.clone();
    upstream.sort_unstable();
    assert_eq!(upstream, ["p.py:base", "p.py:rate", "p.py:raw"]);
}

/// Scoping changes nothing where no target has selected keys: no target at all, a fan-in
/// named as the target, and a target with no selected dimension below one.
#[test]
fn a_selection_without_a_narrowed_target_skips_as_before() {
    let (plan, n) = scoped("k=a", &[]).unwrap();
    assert!(n.upstream.is_empty());
    assert!(n.report().upstream_nodes.is_none());
    assert!(n.upstream_note().is_none());
    let mut skipped: Vec<&str> = n.skipped.iter().map(|s| s.id.as_str()).collect();
    skipped.sort_unstable();
    assert_eq!(
        skipped,
        [
            "p.py:detail",
            "p.py:report",
            "p.py:share",
            "p.py:summary",
            "p.py:total"
        ]
    );
    let ids = planned(&plan);
    assert!(ids.contains(&"p.py:base[k=a]".to_string()));
    assert!(!ids.contains(&"p.py:base[k=b]".to_string()));

    let err = scoped("k=a", &["p.py:total"]).unwrap_err().to_string();
    assert!(err.contains("'total' reads every key of 'base'"), "{err}");
    let err = scoped("k=a", &["p.py:summary"]).unwrap_err().to_string();
    assert!(
        err.contains("'summary' depends on 'total', which --partition skips"),
        "{err}"
    );
}

/// A target with no selected keys beside one that has them: the node it is below runs, for
/// the other target, so the error does not say the selection skips it.
#[test]
fn a_target_without_selected_keys_below_a_node_kept_for_another_target_says_so() {
    let err = scoped("k=a", &["p.py:share", "p.py:summary"])
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(
            "'summary' has no selected keys and depends on 'total', which this run computes \
             only for the selected keys of another target, so it cannot be computed for a \
             selection of keys."
        ),
        "{err}"
    );
    assert!(err.contains("Get 'summary' without --partition."), "{err}");
    assert!(!err.contains("skips"), "{err}");
}

/// A target that reads nothing across keys has nothing upstream: the plan is the one an
/// unscoped selection makes.
#[test]
fn a_target_that_reads_key_for_key_has_no_upstream() {
    let (plan, n) = scoped("k=a,b", &["p.py:base"]).unwrap();
    assert_eq!(
        planned(&plan),
        [
            "p.py:base[k=a]",
            "p.py:base[k=b]",
            "p.py:raw[k=a]",
            "p.py:raw[k=b]"
        ]
    );
    assert!(n.upstream.is_empty() && n.skipped.is_empty());
}
