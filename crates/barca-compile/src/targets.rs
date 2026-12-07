//! Target resolution, cone selection, and per-target outcomes.
use crate::output_reader::OutputReader;
use crate::planner::{self, ExecutionPlan, ResourceConfig};
use barca_model::dag::Dag;
use barca_model::step_result;
use barca_model::{BarcaError, reports::TargetOutcome, step_result::OutputRef};
use std::collections::HashMap;

pub use barca_model::names::{refresh_name_matches, short_name, target_name_matches};

/// Why a name cannot be the target of a command. The one place that decides it: `barca get`,
/// `barca run` and the server's `POST /get/{target}` and `POST /run/{target}` all go through
/// [`resolve_target_among`], so they refuse the same names with the same words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetError {
    /// No node has this name. `available` is every node id, in topological order.
    NotFound {
        name: String,
        available: Vec<String>,
    },
    /// Several nodes have it (the same function name in two files).
    Ambiguous { name: String, matches: Vec<String> },
    /// One node has it, of a kind the command does not take: `get` is for assets and
    /// sensors, `run` for tasks and sensors.
    WrongKind {
        name: String,
        kind: barca_model::NodeKind,
    },
}

impl std::fmt::Display for TargetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TargetError::NotFound { name, available } => {
                write!(
                    f,
                    "Asset '{name}' not found. Available: {}",
                    barca_model::bounded_ids(&available.join(", "))
                )
            }
            TargetError::Ambiguous { name, matches } => write!(
                f,
                "'{name}' matches more than one node: {}. Name one by its full id, e.g. `{}`",
                barca_model::bounded_ids(&matches.join(", ")),
                matches[0]
            ),
            TargetError::WrongKind { name, kind } => match kind {
                barca_model::NodeKind::Task => {
                    write!(f, "'{name}' is a task — use `barca run` instead")
                }
                _ => write!(f, "'{name}' is an asset — use `barca get` instead"),
            },
        }
    }
}

impl From<TargetError> for BarcaError {
    fn from(e: TargetError) -> Self {
        match e {
            TargetError::NotFound { name, available } => {
                BarcaError::AssetNotFound(name, available.join(", "))
            }
            ambiguous @ TargetError::Ambiguous { .. } => {
                BarcaError::AmbiguousTarget(ambiguous.to_string())
            }
            wrong @ TargetError::WrongKind { .. } => BarcaError::Usage(wrong.to_string()),
        }
    }
}

/// The single node `name` identifies among `nodes` (id and kind, in topological order), as a
/// target of `command_label` (`get`, `run`; anything else takes every kind).
pub fn resolve_target_among<'a>(
    nodes: impl IntoIterator<Item = (&'a str, barca_model::NodeKind)>,
    name: &str,
    command_label: &str,
) -> Result<String, TargetError> {
    let nodes: Vec<(&str, barca_model::NodeKind)> = nodes.into_iter().collect();
    let matches: Vec<&(&str, barca_model::NodeKind)> = nodes
        .iter()
        .filter(|(id, _)| target_name_matches(id, name))
        .collect();
    let ids =
        |of: &[&(&str, barca_model::NodeKind)]| of.iter().map(|(id, _)| id.to_string()).collect();
    match matches.as_slice() {
        [] => Err(TargetError::NotFound {
            name: name.to_string(),
            available: nodes.iter().map(|(id, _)| id.to_string()).collect(),
        }),
        [(id, kind)] => {
            // `barca get` is for assets, `barca run` is for tasks.
            let wrong = (command_label == "get" && *kind == barca_model::NodeKind::Task)
                || (command_label == "run" && *kind == barca_model::NodeKind::Asset);
            if wrong {
                return Err(TargetError::WrongKind {
                    name: name.to_string(),
                    kind: *kind,
                });
            }
            Ok(id.to_string())
        }
        many => Err(TargetError::Ambiguous {
            name: name.to_string(),
            matches: ids(many),
        }),
    }
}

/// The DAG's nodes as [`resolve_target_among`] takes them.
fn dag_nodes(dag: &Dag) -> impl Iterator<Item = (&str, barca_model::NodeKind)> {
    dag.topo_order()
        .into_iter()
        .filter_map(|id| dag.get_node(id).map(|node| (id, node.kind())))
}

fn candidates<'a>(dag: &'a Dag, name: &str) -> Vec<(&'a str, barca_model::NodeKind)> {
    let nodes = dag.named(name);
    if nodes.is_empty() {
        dag_nodes(dag).collect()
    } else {
        nodes
            .into_iter()
            .map(|n| (n.id.as_str(), n.kind()))
            .collect()
    }
}

/// The single node a target name identifies, whatever its kind. No match is `AssetNotFound`;
/// several matches (the same function name in two files) is a usage error that lists the full
/// ids to choose from.
pub fn find_target_id(dag: &Dag, name: &str) -> Result<String, BarcaError> {
    Ok(resolve_target_among(candidates(dag, name), name, "")?)
}

/// The node a command's target names, checked for its kind: `barca get`
/// targets assets and `barca run` targets tasks.
pub fn resolve_target(
    dag: &Dag,
    target_name: Option<&str>,
    command_label: &str,
) -> Result<Option<String>, BarcaError> {
    match target_name {
        Some(name) => Ok(Some(resolve_target_among(
            candidates(dag, name),
            name,
            command_label,
        )?)),
        None => Ok(None),
    }
}

/// Resolve several target names (`barca run a,b`) to node ids, each checked like a single
/// target, before anything runs. Returns `(name as given, node id)` pairs; a name resolving to an
/// id already listed is dropped, so `a,a` is one target.
pub fn resolve_targets(
    dag: &Dag,
    names: &[String],
    command_label: &str,
) -> Result<Vec<(String, String)>, BarcaError> {
    let mut out: Vec<(String, String)> = Vec::new();
    for name in names {
        if let Some(id) = resolve_target(dag, Some(name), command_label)?
            && !out.iter().any(|(_, seen)| *seen == id)
        {
            out.push((name.clone(), id));
        }
    }
    Ok(out)
}

/// The plan for these targets: the union of their cones, planned once, so an upstream step
/// shared by several targets appears (and runs) once. No targets means everything the command
/// covers: for `get`, every asset and sensor (tasks are skipped: get is for assets, run is for
/// tasks); for anything else (`status`), the whole DAG.
pub fn plan_for_targets(
    dag: &Dag,
    target_ids: &[&str],
    config: &ResourceConfig,
    command_label: &str,
    selection: Option<&crate::selection::PartitionSelection>,
) -> ExecutionPlan {
    plan_targets(dag, target_ids, config, command_label, selection, false)
}

/// The same scope and layout, with ordinal static chunks instead of expanded keys.
pub fn plan_for_targets_ranges(
    dag: &Dag,
    target_ids: &[&str],
    config: &ResourceConfig,
    command_label: &str,
    selection: Option<&crate::selection::PartitionSelection>,
) -> ExecutionPlan {
    plan_targets(dag, target_ids, config, command_label, selection, true)
}

fn plan_targets(
    dag: &Dag,
    target_ids: &[&str],
    config: &ResourceConfig,
    command_label: &str,
    selection: Option<&crate::selection::PartitionSelection>,
    ranges: bool,
) -> ExecutionPlan {
    if !target_ids.is_empty() {
        if ranges {
            planner::plan_for_nodes_ranges(dag, &dag.subgraph_many(target_ids), config, selection)
        } else {
            planner::plan_for_nodes(dag, &dag.subgraph_many(target_ids), config, selection)
        }
    } else if command_label == "get" {
        // A task is never upstream of an asset or sensor, so this is closed under upstream.
        let gettable: Vec<&str> = dag
            .topo_order()
            .into_iter()
            .filter(|id| !is_task(dag, id))
            .collect();
        if ranges {
            planner::plan_for_nodes_ranges(dag, &gettable, config, selection)
        } else {
            planner::plan_for_nodes(dag, &gettable, config, selection)
        }
    } else {
        if ranges {
            planner::plan_from_dag_ranges_narrowed(dag, config, selection)
        } else {
            planner::plan_from_dag_narrowed(dag, config, selection)
        }
    }
}

pub fn is_task(dag: &Dag, id: &str) -> bool {
    dag.get_node(id)
        .is_some_and(|n| n.kind() == barca_model::NodeKind::Task)
}

/// The stderr note for `barca get <files>` with no target when the files define tasks: which
/// tasks were skipped and how to run one. `None` when there is no task to mention.
pub fn skipped_tasks_note(dag: &Dag, file_args: &[String]) -> Option<String> {
    let order = dag.topo_order();
    let kinds: Vec<(&str, barca_model::NodeKind)> = order
        .iter()
        .filter_map(|id| dag.get_node(id).map(|n| (*id, n.kind())))
        .collect();
    skipped_tasks_note_among(&kinds, file_args)
}

/// [`skipped_tasks_note`] from the nodes in topological order with their kinds, as
/// `barca list --json` gives them (a `--server` dry run prints it from the server's list).
pub fn skipped_tasks_note_among(
    order: &[(&str, barca_model::NodeKind)],
    file_args: &[String],
) -> Option<String> {
    let tasks: Vec<&str> = order
        .iter()
        .filter(|(_, kind)| *kind == barca_model::NodeKind::Task)
        .map(|(id, _)| short_name(id))
        .collect();
    let first = tasks.first()?;
    // One file is worth naming; with several (often every discovered file), `barca run <task>`
    // reads the project the same way and stays one short line.
    let run_hint = match file_args {
        [one] => format!("barca run {first} {one}"),
        _ => format!("barca run {first}"),
    };
    // A large project can skip dozens of tasks: name a few, count the rest.
    const NAMED: usize = 5;
    let listed = if tasks.len() > NAMED {
        format!(
            "{} and {} more; barca list shows them",
            tasks[..NAMED].join(", "),
            tasks.len() - NAMED
        )
    } else {
        tasks.join(", ")
    };
    Some(if tasks.len() == order.len() {
        format!(
            "[barca] nothing to get: no assets or sensors, only tasks ({listed}). \
             `barca get` without a target never runs tasks; run one with: {run_hint}"
        )
    } else {
        format!(
            "[barca] skipped {} task{} ({listed}): `barca get` without a target materializes \
             assets only. Run a task with: {run_hint}",
            tasks.len(),
            if tasks.len() == 1 { "" } else { "s" },
        )
    })
}

/// The failed node upstream of `base_id`, if any: it blocks `base_id` from running. Used when
/// several targets run together, so a failure stops only the targets that need it.
pub fn blocking_failure<'a>(
    dag: &'a Dag,
    base_id: &str,
    failed: &std::collections::HashSet<String>,
) -> Option<&'a str> {
    if failed.is_empty() {
        return None;
    }
    dag.subgraph(base_id)
        .into_iter()
        .find(|up| *up != base_id && failed.contains(*up))
}

/// The output of `target_id` in this run (the first partition, by key, for a partitioned one).
pub fn output_for(target_id: &str, all_outputs: &HashMap<String, OutputRef>) -> Option<OutputRef> {
    match output_for_reader(target_id, all_outputs) {
        Ok(output) => output,
        Err(never) => match never {},
    }
}

fn output_for_reader<R: OutputReader>(
    target_id: &str,
    outputs: &R,
) -> Result<Option<OutputRef>, R::Error> {
    if let Some(output) = outputs.single(target_id)? {
        return Ok(Some(output));
    }
    let mut first: Option<(String, OutputRef)> = None;
    outputs.visit_partitions(target_id, |id, output| {
        if first.as_ref().is_none_or(|(least, _)| id < least.as_str()) {
            first = Some((id.to_owned(), output.clone()));
        }
    })?;
    Ok(first.map(|(_, output)| output))
}

/// How each target of a multi-target run ended: `success` with its output, or `failed` with
/// the step that failed (the target itself or something upstream of it) and its error.
pub fn target_outcomes(
    dag: &Dag,
    targets: &[(String, String)],
    all_outputs: &HashMap<String, OutputRef>,
    failures: &[step_result::StepFailure],
    selection: Option<&crate::selection::PartitionSelection>,
    cached: &std::collections::HashSet<String>,
) -> Vec<(String, TargetOutcome)> {
    match target_outcomes_from(dag, targets, all_outputs, failures, selection, cached) {
        Ok(outcomes) => outcomes,
        Err(never) => match never {},
    }
}

/// Read each target outcome from the completed outputs available to this run.
pub fn target_outcomes_from<R: OutputReader>(
    dag: &Dag,
    targets: &[(String, String)],
    all_outputs: &R,
    failures: &[step_result::StepFailure],
    selection: Option<&crate::selection::PartitionSelection>,
    cached: &std::collections::HashSet<String>,
) -> Result<Vec<(String, TargetOutcome)>, R::Error> {
    let base =
        |f: &step_result::StepFailure| barca_model::StepId::parse(&f.node_id).base_id().to_string();
    targets
        .iter()
        .map(|(name, tid)| {
            // Prefer the target's own failure, then the first failed step upstream of it.
            let failure = failures.iter().find(|f| base(f) == *tid).or_else(|| {
                if failures.is_empty() {
                    return None;
                }
                dag.subgraph(tid)
                    .into_iter()
                    .find_map(|id| failures.iter().find(|f| base(f) == id))
            });
            // Many keys: `final_output` lists the computed ones and counts the rest (#623),
            // and `partitions` holds the listed ones only.
            let returned =
                crate::selection::returned_keys_from(dag, tid, all_outputs, selection, cached)?;
            let (output, partitions, key_summary) = match returned {
                Some(keys) => (keys.first, Some(keys.keys), keys.summary),
                None => (output_for_reader(tid, all_outputs)?, None, None),
            };
            let outcome = match (failure, output) {
                (Some(f), _) => TargetOutcome {
                    status: "failed".to_string(),
                    final_output: None,
                    error: Some(f.error.message.clone()),
                    failed_node: Some(f.node_id.clone()),
                    failed_phase: f.error.phase,
                    partitions,
                    key_summary,
                },
                (None, Some(out)) => TargetOutcome {
                    status: "success".to_string(),
                    final_output: Some(out),
                    error: None,
                    failed_node: None,
                    failed_phase: None,
                    partitions,
                    key_summary,
                },
                (None, None) => TargetOutcome {
                    status: "failed".to_string(),
                    final_output: None,
                    error: Some("did not run".to_string()),
                    failed_node: None,
                    failed_phase: None,
                    partitions,
                    key_summary,
                },
            };
            Ok((name.clone(), outcome))
        })
        .collect()
}

/// "Did you mean ...?" for an unknown target `name` among node ids `available`: compared with
/// the function names, or with the full ids when `name` is one (`pipeline.py:amount`).
pub fn target_suggestion(name: &str, available: &[&str]) -> Option<String> {
    if name.contains(':') {
        barca_model::suggest::suggestion(name, available.iter().copied())
    } else {
        barca_model::suggest::suggestion(name, available.iter().map(|id| short_name(id)))
    }
}

/// Fail before running anything when `--refresh` names something that is not an upstream
/// asset of the target: a typo must not be a silent no-op. `get` targets are assets, so with
/// `include_targets` a target may name itself; `run` targets are tasks and never can. `planned`
/// is the cone the run plans when it is not the targets' whole cone (it does not walk past a
/// `Manual` node read as it is, so nothing behind one can be refreshed).
pub fn validate_refresh_names(
    dag: &Dag,
    target_ids: &[&str],
    names: &[String],
    include_targets: bool,
    planned: Option<&[&str]>,
) -> Result<(), BarcaError> {
    let cone: Vec<&str> = match planned {
        Some(cone) => cone.to_vec(),
        None if target_ids.is_empty() => dag.topo_order(),
        None => dag.subgraph_many(target_ids),
    };
    let assets: Vec<&str> = cone
        .into_iter()
        .filter(|id| include_targets || !target_ids.contains(id))
        .filter(|id| {
            dag.get_node(id)
                .is_some_and(|n| n.kind() == barca_model::NodeKind::Asset)
        })
        .collect();
    for name in names {
        if name.contains('[') {
            let (_, key) = barca_model::model::PartitionKey::parse_from_id(name);
            if !name.ends_with(']')
                || key.len() != 1
                || key
                    .iter()
                    .any(|(d, v)| d.is_empty() || v.is_empty() || v.contains(['[', ']']))
            {
                return Err(BarcaError::Usage(format!(
                    "--refresh: invalid keyed selector '{name}'; use 'asset[dimension=value]'. Select a set with --refresh 'asset[dimension=A],asset[dimension=B]'."
                )));
            }
        }
        if !assets.iter().any(|id| refresh_name_matches(id, name)) {
            let valid: Vec<&str> = assets.iter().map(|id| short_name(id)).collect();
            let meant = target_suggestion(name, &assets)
                .map(|m| format!("{m}\n"))
                .unwrap_or_default();
            return Err(BarcaError::Usage(format!(
                "--refresh: no upstream asset named '{name}'{}.\n\
                 {meant}Upstream assets you can refresh: {}\n\
                 Pass several as a comma-separated list: --refresh {}",
                match target_ids {
                    [] => String::new(),
                    [t] => format!(" in the cone of '{}'", short_name(t)),
                    many => format!(
                        " in the cones of {}",
                        many.iter()
                            .map(|t| format!("'{}'", short_name(t)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                },
                if valid.is_empty() {
                    "(none)".to_string()
                } else {
                    valid.join(", ")
                },
                valid.iter().take(2).copied().collect::<Vec<_>>().join(","),
            )));
        }
    }
    Ok(())
}

/// The output a run returns as `final_output`: the target's when there is exactly one (for a
/// partitioned target, the first partition by key), none when there are several (each target
/// reports its own), and with no target the last planned asset's (a sensor's only when the plan
/// has no asset).
pub fn final_output_of(
    exec_plan: &ExecutionPlan,
    target_ids: &[&str],
    several_targets: bool,
    all_outputs: &HashMap<String, OutputRef>,
) -> Option<OutputRef> {
    if let [tid] = target_ids {
        return output_for(tid, all_outputs);
    }
    if several_targets {
        return None;
    }
    let last_planned_id = planner::returned_step(exec_plan)
        .map(|s| s.step_id.display())
        .unwrap_or_default();
    all_outputs.get(&last_planned_id).cloned().or_else(|| {
        all_outputs
            .iter()
            .filter(|(k, _)| k.starts_with(&last_planned_id))
            .min_by(|a, b| a.0.cmp(b.0))
            .map(|(_, output)| output.clone())
    })
}

#[cfg(test)]
mod refresh_name_tests {
    use super::refresh_name_matches;

    #[test]
    fn matches_the_full_id_or_the_function_name() {
        assert!(refresh_name_matches("pipeline.py:src", "src"));
        assert!(refresh_name_matches("pipeline.py:src", "pipeline.py:src"));
        assert!(!refresh_name_matches("pipeline.py:src", "rc"));
        assert!(!refresh_name_matches("pipeline.py:source", "src"));
        assert!(!refresh_name_matches("pipeline.py:src", "nope"));
    }
}

#[cfg(test)]
mod multi_target_tests;

#[cfg(test)]
mod target_name_tests {
    use super::target_name_matches;

    #[test]
    fn exact_names_and_ids_match() {
        assert!(target_name_matches("p.py:deploy", "deploy"));
        assert!(target_name_matches("p.py:deploy", "p.py:deploy"));
        assert!(target_name_matches("sub/p.py:deploy", "p.py:deploy"));
        assert!(target_name_matches("sub/p.py:deploy", "sub/p.py:deploy"));
    }

    #[test]
    fn a_suffix_of_another_name_does_not_match() {
        assert!(!target_name_matches("p.py:prod_deploy", "deploy"));
        assert!(!target_name_matches("p.py:dyn_margin_all", "margin_all"));
        assert!(!target_name_matches("subp.py:deploy", "p.py:deploy"));
        assert!(!target_name_matches("sub/p.py:deploy", "/p.py:deploy_x"));
    }
}

#[cfg(test)]
mod resolve_target_tests {
    use super::{TargetError, resolve_target_among};
    use barca_model::{BarcaError, NodeKind};

    const NODES: [(&str, NodeKind); 5] = [
        ("a.py:orders", NodeKind::Asset),
        ("a.py:poll", NodeKind::Sensor),
        ("a.py:publish", NodeKind::Task),
        ("b.py:orders", NodeKind::Asset),
        ("b.py:total", NodeKind::Asset),
    ];

    fn resolve(name: &str, command: &str) -> Result<String, TargetError> {
        resolve_target_among(NODES, name, command)
    }

    #[test]
    fn a_name_that_identifies_one_node_of_a_kind_the_command_takes() {
        assert_eq!(resolve("total", "get").unwrap(), "b.py:total");
        assert_eq!(resolve("b.py:orders", "get").unwrap(), "b.py:orders");
        assert_eq!(resolve("poll", "get").unwrap(), "a.py:poll");
        assert_eq!(resolve("publish", "run").unwrap(), "a.py:publish");
        assert_eq!(resolve("poll", "run").unwrap(), "a.py:poll");
        // A command that is neither (stats, status) takes every kind.
        assert_eq!(resolve("publish", "").unwrap(), "a.py:publish");
    }

    #[test]
    fn an_unknown_name_bounds_the_examples_in_both_error_displays() {
        let err = TargetError::NotFound {
            name: "missing".into(),
            available: (0..400).map(|n| format!("pipeline.py:n{n}")).collect(),
        };
        for text in [err.to_string(), BarcaError::from(err).to_string()] {
            assert!(text.ends_with("pipeline.py:n7, …"));
            assert!(!text.contains("pipeline.py:n8"));
        }
    }

    #[test]
    fn an_unknown_name_lists_what_exists() {
        let err = resolve("nope", "get").unwrap_err();
        assert!(matches!(err, TargetError::NotFound { .. }));
        let text = "Asset 'nope' not found. Available: a.py:orders, a.py:poll, a.py:publish, \
                    b.py:orders, b.py:total";
        assert_eq!(err.to_string(), text);
        // The command line's error is the same text.
        let cli = BarcaError::from(err);
        assert!(matches!(cli, BarcaError::AssetNotFound(..)));
        assert_eq!(cli.to_string(), text);
        // A name matches whole, never as the tail of a longer one.
        assert!(matches!(
            resolve("rders", "get"),
            Err(TargetError::NotFound { .. })
        ));
    }

    #[test]
    fn a_name_several_nodes_have_lists_them() {
        let err = resolve("orders", "get").unwrap_err();
        assert!(matches!(err, TargetError::Ambiguous { .. }));
        let text = "'orders' matches more than one node: a.py:orders, b.py:orders. \
                    Name one by its full id, e.g. `a.py:orders`";
        assert_eq!(err.to_string(), text);
        let cli = BarcaError::from(err);
        assert!(matches!(cli, BarcaError::AmbiguousTarget(_)));
        assert_eq!(cli.to_string(), text);
    }

    #[test]
    fn the_wrong_command_for_the_kind_names_the_right_one() {
        let err = resolve("publish", "get").unwrap_err();
        assert!(matches!(
            err,
            TargetError::WrongKind {
                kind: NodeKind::Task,
                ..
            }
        ));
        assert_eq!(
            err.to_string(),
            "'publish' is a task — use `barca run` instead"
        );
        let err = resolve("total", "run").unwrap_err();
        assert_eq!(
            err.to_string(),
            "'total' is an asset — use `barca get` instead"
        );
        assert!(matches!(BarcaError::from(err), BarcaError::Usage(_)));
    }
}
