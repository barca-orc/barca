//! Dry-run prediction: what `barca get --dry-run` / `barca plan` say each step would do,
//! phase by phase, without running anything. `barca status` and the partition grid read the
//! same prediction under the status rules.
//!
//! It decides with what a run decides with: the plan a request prepares
//! ([`crate::freshness::pin_manual`]), [`crate::cache::decide_step`], the recompute rule of
//! [`crate::recover`], [`crate::sizing`] and the report line of a decision
//! ([`crate::cache::report_for`]). Nothing here names the run orchestrator.

use crate::cache::{
    CachePolicy, DecideState, Decision, RunReason, decide_step, has_sensor_output,
    in_dependency_order, merge_partition_reports, report_for, sensor_inputs,
};
use crate::freshness::{Planned, pin_manual};
use crate::recover;
use crate::sizing::{planned_weights, sizing_for, warn_over_capacity};
use barca_compile::dispatch;
use barca_compile::planner::{Phase, ResourceConfig};
use barca_compile::targets::{
    plan_for_targets, resolve_targets, short_name, validate_refresh_names,
};
use barca_db::db;
use barca_model::BarcaError;
use barca_model::dag::Dag;
use barca_model::model::kind_str;
use barca_model::step_result::OutputRef;
use barca_store::results::{ExplainResult, ExplainSummary, StepReport, TargetPrediction};
use barca_store::transfer::ArtifactLayout;
use std::collections::HashMap;

/// [`barca_model::queries::explain`] on an already-built DAG (`barca status` reuses its DAG for the node listing).
pub async fn explain_dag(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    file_args: &[String],
) -> Result<ExplainResult, BarcaError> {
    // A dry run predicts `barca get` / `barca run`, which read a stale `Manual` upstream as it is.
    let rules = crate::freshness::RunRules::request();
    Ok(explain_dag_with_membership(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        &rules,
        file_args,
    )
    .await?
    .0)
}

/// Full actual prediction membership, moved without changing public reports.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn explain_dag_with_membership(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
) -> Result<(ExplainResult, crate::cache::ExpandedMembership), BarcaError> {
    let (explained, members, _, _) = explain_dag_with_keys(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        rules,
        file_args,
    )
    .await?;
    Ok((explained, members))
}

/// The nodes a status prediction decided on their own that a run reads as they are, by id
/// ([`crate::cache::read_as_held`]). Empty under any other rules.
pub type HeldNodes = HashMap<String, crate::cache::ReadAsIs>;

/// What one sensor step returned when a dry run evaluated it ([`PollSensors`]).
pub struct PolledSensor {
    /// Its freshness revision, as a run would record it: what its readers' run hashes fold in.
    pub revision: String,
    /// What it wrote, in the dry run's own scratch directory (or, when it returned "no
    /// change", its last recorded output).
    pub output: OutputRef,
    /// The seconds its function took.
    pub seconds: f64,
}

/// The sensor steps a dry run evaluated, by display id: what each returned, or its error.
pub type Polled = HashMap<String, Result<PolledSensor, String>>;

/// Evaluates sensors for a dry run (`--dry-run --poll-sensors`, #1160): runs their functions
/// as a run does first, and records nothing. The prediction holds what they returned in
/// memory. Implemented by the run orchestrator, which drives the engine; this crate does not
/// name it.
pub trait PollSensors: Send + Sync {
    /// Run `steps` (sensor steps a run would run, keys expanded). `previous` is each one's
    /// last recorded observation by display id: its revision and output.
    fn poll<'a>(
        &'a self,
        steps: &'a [barca_compile::planner::StreamStep],
        previous: &'a HashMap<String, (String, OutputRef)>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Polled, BarcaError>> + Send + 'a>>;
}

/// What a dry run found out about one sensor (base id) it evaluated.
#[derive(Default)]
struct Evaluated {
    changed: bool,
    seconds: f64,
    error: Option<String>,
}

/// [`explain_dag_with_membership`], the keys of each partitioned node the dry run predicts
/// would run (every one, where the report previews a few), and the [`HeldNodes`].
#[allow(clippy::too_many_arguments)]
pub async fn explain_dag_with_keys(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
) -> Result<
    (
        ExplainResult,
        crate::cache::ExpandedMembership,
        crate::cache::ExpandedMembership,
        HeldNodes,
    ),
    BarcaError,
> {
    explain_dag_with_hashes(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        rules,
        file_args,
        None,
        None,
    )
    .await
}

/// [`explain_dag_with_keys`] of a dry run that evaluates the plan's sensors first
/// (`--poll-sensors`): `poll` runs them and the prediction decides with what they returned.
#[allow(clippy::too_many_arguments)]
pub async fn explain_dag_polled(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    poll: Option<&dyn PollSensors>,
) -> Result<ExplainResult, BarcaError> {
    Ok(explain_dag_inner(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        rules,
        file_args,
        None,
        None,
        poll,
    )
    .await?
    .0)
}

/// The same prediction, optionally retaining each selected step's expected hash and the
/// planned phase count for an ordinary cache-hit result.
/// A latest-success reader compares its row with this evidence: an older matching result
/// can make ordinary get fresh even while the latest success is stale after a code revert.
#[allow(clippy::too_many_arguments)]
pub async fn explain_dag_with_hashes(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    hashes: Option<&mut HashMap<String, String>>,
    phases: Option<&mut usize>,
) -> Result<
    (
        ExplainResult,
        crate::cache::ExpandedMembership,
        crate::cache::ExpandedMembership,
        HeldNodes,
    ),
    BarcaError,
> {
    explain_dag_inner(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        rules,
        file_args,
        hashes,
        phases,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn explain_dag_inner(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    hashes: Option<&mut HashMap<String, String>>,
    phases: Option<&mut usize>,
    poll: Option<&dyn PollSensors>,
) -> Result<
    (
        ExplainResult,
        crate::cache::ExpandedMembership,
        crate::cache::ExpandedMembership,
        HeldNodes,
    ),
    BarcaError,
> {
    let t0 = std::time::Instant::now();
    let mut targets = resolve_targets(dag, target_names, command_label)?;
    // The `Manual` nodes a real run would read as they are, and the cone it would plan.
    let Planned { cone, pinned, .. } =
        pin_manual(dag, &mut targets, cfg, &policy, rules, file_args).await?;
    let target_ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    let pool_size = sizing_for(cfg, None).pool_size;
    let config = ResourceConfig {
        pool_size,
        concurrency_groups: HashMap::new(),
    };
    let mut exec_plan = match &cone {
        Some(cone) => filter_plan_to_subgraph(
            barca_compile::planner::plan_from_dag_narrowed(dag, &config, partition),
            cone,
        ),
        None => plan_for_targets(dag, &target_ids, &config, command_label, partition),
    };
    let mut narrowing = match partition {
        Some(selection) => Some(selection.apply(dag, &mut exec_plan, &target_ids)?),
        None => None,
    };
    if let Some(phases) = phases {
        *phases = exec_plan.phases.len();
    }
    if let CachePolicy::RefreshSelective { names, .. } = &policy {
        validate_refresh_names(
            dag,
            &target_ids,
            names,
            command_label == "get",
            cone.as_deref(),
        )?;
        if let Some(n) = &narrowing {
            n.check_refresh(names)?;
        }
    }

    dag.check_imports(exec_plan.step_ids())?;
    let warnings = barca_compile::warnings::for_plan(dag, &exec_plan);
    barca_store::text::trace_since("dry run: plan", t0);

    // With a server, the dry run is decided against its ledger: check the server (a dry run
    // posts nothing) and ask once for every run hash known before anything runs. The ledger's
    // answers are read through a cache reader, so the database is created if there is none.
    if let Some(ledger) = barca_store::ledger::attached(cfg) {
        ledger.prepare(cfg, false).await?;
        ledger
            .prefetch(crate::cache::cone_keys(dag, &exec_plan.phases))
            .await?;
        barca_model::layout::ensure_env_dirs(&cfg.env)?;
        db::init_db(&cfg.db_path).await?;
    }
    // No metadata DB yet means nothing is cached. Do not create one just to look.
    let cache = if std::path::Path::new(&cfg.db_path).exists() {
        Some(crate::cache::CacheReader::for_config(cfg).await?)
    } else {
        None
    };

    let mut state = DecideState::default();
    state.pinned = pinned;
    // A dry run executes nothing, so it cannot know what a sensor will return. It predicts with
    // each sensor's last recorded output (#183); a consumer of a sensor with none is unknown.
    // A `Manual` asset it would refresh is predicted the same way (#548).
    if let Some(cache) = &cache {
        let sensors: Vec<&str> = exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|st| st.step_id.base_id())
            // A cutoff asset is not predicted: what reads it is decided by the bytes it wrote
            // when it is cached, and is unknown when it would run (`cutoff_pending`, #628).
            .filter(|id| crate::cache::folds_output(dag, id) && !crate::cache::is_cutoff(dag, id))
            .collect();
        state.sensor_outputs = db::last_output_hashes(cache, &sensors).await?;
    }
    let mut all_outputs: HashMap<String, OutputRef> = HashMap::new();
    // A sensor a `partitions_from(...)` reads for keys is predicted the same way: its consumers
    // are expanded from its last recorded output, so a dict source tells which keys changed.
    if let Some(cache) = &cache {
        let sources = exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .filter(|st| st.keyed.is_source && st.kind == barca_model::NodeKind::Sensor);
        for st in sources {
            let id = st.step_id.base_id();
            if let Some(last) = db::latest_success(cache, id).await
                && barca_model::packs::is_file(&last.output.path)
            {
                all_outputs.insert(id.to_string(), last.output);
            }
        }
    }
    // What a run would compute again because an artifact it needs is missing (#252): the same
    // rule as `execute`, predicted from what is on this disk.
    let layout = cfg
        .remote_artifacts()
        .then(|| ArtifactLayout::new(&cfg.local_artifact_dir, &cfg.artifact_root));
    let mut cached_steps = recover::CachedSteps::default();
    let requested = recover::requested(&exec_plan, &target_ids);
    // Steps reported as unknown, by base id, with the reason code their dependents inherit.
    let mut unknown_ids: HashMap<String, &'static str> = HashMap::new();
    // Steps whose run hash cannot be predicted because a sensor upstream of them has no
    // recorded output (a forced step, e.g. under --refresh, is still reported as `run`).
    let mut hash_unknown: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Steps whose run hash depends on the bytes a cutoff asset that would run writes (#628),
    // by base id, with that asset's short name.
    let mut cutoff_unknown: HashMap<String, String> = HashMap::new();
    let mut steps: Vec<StepReport> = Vec::new();
    let mut summary = ExplainSummary::default();
    let mut held = HeldNodes::new();
    // Under `--poll-sensors`: the sensors evaluated so far, and the steps that cannot be
    // decided because a sensor above them failed.
    let mut evaluated: HashMap<String, Evaluated> = HashMap::new();
    let mut failed_below: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut poll_seconds = 0.0;

    let user_pins: Vec<db::AssetPin> = match &cache {
        Some(cache) => db::pins_on(cache.conn()).await?.into_values().collect(),
        None => Vec::new(),
    };
    let mut prediction = Prediction {
        targets: &target_ids,
        user_pins: &user_pins,
        dag,
        policy: &policy,
        cache: cache.as_ref(),
        layout: layout.as_ref(),
        pool_size,
        state: &mut state,
        all_outputs: &mut all_outputs,
        cached_steps: &mut cached_steps,
        unknown_ids: &mut unknown_ids,
        hash_unknown: &mut hash_unknown,
        cutoff_unknown: &mut cutoff_unknown,
        steps: &mut steps,
        summary: &mut summary,
        narrowing: narrowing.as_mut(),
        held: rules.status.then_some(&mut held),
        poll,
        evaluated: &mut evaluated,
        failed_below: &mut failed_below,
        poll_seconds: &mut poll_seconds,
    };
    barca_store::text::trace_since("dry run: sensor outputs and evictions", t0);
    for (i, phase) in exec_plan.phases.iter().enumerate() {
        let tp = std::time::Instant::now();
        predict_phase(&mut prediction, phase).await?;
        barca_store::text::trace_since(&format!("dry run: phase {}", i + 1), tp);
    }
    barca_store::text::trace_since("dry run: decided", t0);

    // The outputs the command was asked for are read by whoever ran it.
    let returned = all_outputs
        .iter()
        .filter(|(id, _)| requested.contains(recover::base_of(id)))
        .map(|(_, o)| o.path.clone())
        .collect();
    recover::predict_recomputes(
        returned,
        &mut cached_steps,
        &mut all_outputs,
        layout.as_ref(),
        cache.as_ref(),
        &mut steps,
        &mut summary,
        &state.pinned,
    )
    .await?;
    // The memory estimates a run would admit its steps by (#1152), per node: the persisted
    // prior of each planned node, over its partition keys for a partitioned one.
    let memory: HashMap<String, barca_model::node_estimate::MemoryEstimate> = match &cache {
        Some(cache) => {
            let bases: Vec<String> = exec_plan
                .step_ids()
                .map(|id| recover::base_of(id).to_string())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            db::cost_estimates_for(cache.conn(), &bases)
                .await?
                .into_iter()
                .filter_map(|(id, e)| {
                    e.memory(barca_model::node_estimate::MemorySource::Node)
                        .map(|m| (id, m))
                })
                .collect()
        }
        None => HashMap::new(),
    };
    let mut steps = merge_partition_reports(steps);
    let sensors = sensors_report(
        &steps,
        &state,
        cache.as_ref(),
        poll.map(|_| poll_seconds),
        &evaluated,
    )
    .await?;
    drop(cache);

    if let Some(n) = &narrowing {
        steps.extend(n.skipped_reports(dag, true));
    }
    // The weights a real run would schedule by, and the capacity they share (#436).
    let weights = planned_weights(&exec_plan);
    for r in &mut steps {
        r.weight = weights.get(recover::base_of(&r.id)).copied();
        r.memory = memory.get(recover::base_of(&r.id)).copied();
    }
    let capacity = sizing_for(cfg, None).capacity;
    warn_over_capacity(&weights, capacity, sizing_for(cfg, None).capacity_source);
    // Results of an earlier run still waiting for the store: the real run uploads them first.
    let uploads = if cfg.remote_artifacts() {
        barca_db::pending_uploads::report(
            &barca_db::pending_uploads::list(&cfg.db_path).await?,
            None,
        )
    } else {
        None
    };
    // Per-target predictions: the same step lines, counted over each target's cone.
    let per_target = if targets.len() > 1 {
        targets
            .iter()
            .map(|(name, id)| {
                let cone: std::collections::HashSet<&str> = dag.subgraph(id).into_iter().collect();
                let mut s = ExplainSummary::default();
                for r in steps.iter().filter(|r| cone.contains(r.id.as_str())) {
                    s.add(r);
                }
                let up_to_date = barca_store::results::up_to_date(
                    steps.iter().filter(|r| cone.contains(r.id.as_str())),
                );
                (
                    name.clone(),
                    TargetPrediction {
                        summary: s,
                        up_to_date: Some(up_to_date),
                    },
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    if let Some(hashes) = hashes {
        *hashes = state.run_hashes().clone();
    }
    let (members, will_run) = state.into_key_sets();
    Ok((
        ExplainResult {
            dry_run: true,
            command: command_label.to_string(),
            target: match target_ids.as_slice() {
                [one] => Some(short_name(one).to_string()),
                _ => None,
            },
            targets: per_target,
            steps,
            summary,
            warnings,
            uploads,
            capacity,
            memory_budget: cfg.memory_budget.map(|(bytes, _)| bytes),
            partition_selection: narrowing.as_ref().map(|n| n.report()),
            sensors,
        },
        members,
        will_run,
        held,
    ))
}

struct Prediction<'a> {
    targets: &'a [&'a str],
    user_pins: &'a [db::AssetPin],
    dag: &'a Dag,
    policy: &'a CachePolicy,
    cache: Option<&'a crate::cache::CacheReader>,
    layout: Option<&'a ArtifactLayout>,
    pool_size: usize,
    state: &'a mut DecideState,
    all_outputs: &'a mut HashMap<String, OutputRef>,
    cached_steps: &'a mut recover::CachedSteps,
    unknown_ids: &'a mut HashMap<String, &'static str>,
    hash_unknown: &'a mut std::collections::HashSet<String>,
    cutoff_unknown: &'a mut HashMap<String, String>,
    steps: &'a mut Vec<StepReport>,
    summary: &'a mut ExplainSummary,
    narrowing: Option<&'a mut barca_compile::selection::Narrowing>,
    /// The status prediction: the nodes read as they are, filled as each is decided.
    held: Option<&'a mut HeldNodes>,
    /// `--poll-sensors`: what evaluates the sensors of each phase.
    poll: Option<&'a dyn PollSensors>,
    /// The sensors evaluated so far, by base id.
    evaluated: &'a mut HashMap<String, Evaluated>,
    /// Steps (base ids) not decided because a sensor above them failed when evaluated.
    failed_below: &'a mut std::collections::HashSet<String>,
    /// The wall-clock seconds spent evaluating sensors, worker start included.
    poll_seconds: &'a mut f64,
}

fn unknown_report(dag: &Dag, base_id: &str, reason: &str, detail: String) -> StepReport {
    StepReport {
        id: base_id.to_string(),
        kind: kind_str(dag.get_node(base_id).map(|n| n.kind())),
        action: Some("unknown".to_string()),
        reason: Some(reason.to_string()),
        detail: Some(detail),
        ..Default::default()
    }
}

async fn expand_prediction(ctx: &mut Prediction<'_>, phase: &Phase) -> Result<Phase, BarcaError> {
    // A `partitions_from` source is read to expand its consumers: if its artifact is
    // missing it runs again first, and its keys are not known until it has.
    let sources = dispatch::partition_sources(phase, ctx.all_outputs)
        .into_iter()
        .map(|o| o.path.clone())
        .collect();
    recover::predict_recomputes(
        sources,
        ctx.cached_steps,
        ctx.all_outputs,
        ctx.layout,
        ctx.cache,
        ctx.steps,
        ctx.summary,
        &ctx.state.pinned,
    )
    .await?;

    // Dynamic partitions need their source's output to know their keys. If the source is
    // not available (it would have to run first) the step cannot be expanded.
    let mut ready = phase.clone();
    for stream in &mut ready.streams {
        stream.steps.retain(|st| {
            let missing_source = st.pending_partitions.values().find(|src| {
                !ctx.all_outputs
                    .keys()
                    .any(|k| k.ends_with(&format!(":{src}")) || k.as_str() == src.as_str())
            });
            match missing_source {
                Some(src) => {
                    let base = st.step_id.base_id();
                    ctx.steps.push(unknown_report(
                        ctx.dag,
                        base,
                        "partitions_unknown",
                        format!(
                            "partition keys come from the output of '{src}', which is not \
                                 available until it runs"
                        ),
                    ));
                    ctx.unknown_ids
                        .insert(base.to_string(), "partitions_unknown");
                    ctx.summary.unknown += 1;
                    false
                }
                None => true,
            }
        });
    }

    Ok(ready)
}

async fn predict_steps(
    ctx: &mut Prediction<'_>,
    phase_ref: &Phase,
) -> Result<Vec<barca_compile::planner::StreamStep>, BarcaError> {
    let mut pruned;
    // Status inspects every node in its scope, including inputs a run would stop reading
    // at a pin. An unscoped prediction likewise has no target cone to prune against.
    let phase_ref = if ctx.user_pins.is_empty() || ctx.held.is_some() || ctx.targets.is_empty() {
        phase_ref
    } else {
        pruned = phase_ref.clone();
        barca_store::pins::prune_expanded_inputs(ctx.dag, &mut pruned, ctx.targets, ctx.user_pins);
        &pruned
    };
    ctx.state.register_phase(phase_ref);
    if let Some(ledger) = ctx.cache.and_then(|c| c.ledger()) {
        ledger
            .prefetch(crate::cache::phase_keys(ctx.dag, phase_ref, ctx.state))
            .await?;
    }
    let mut to_run = Vec::new();
    for (_, step) in in_dependency_order(ctx.dag, phase_ref) {
        let base = step.step_id.base_id();
        let up_base = |up: &str| up.split('[').next().unwrap_or(up).to_string();
        let unknown_dep = step
            .inputs
            .values()
            .find(|up| ctx.unknown_ids.get(&up_base(up)) == Some(&"partitions_unknown"));
        if let Some(up) = unknown_dep {
            ctx.steps.push(unknown_report(
                ctx.dag,
                base,
                "partitions_unknown",
                format!(
                    "depends on '{}', whose partitions are not known until it runs",
                    short_name(up)
                ),
            ));
            ctx.unknown_ids
                .insert(base.to_string(), "partitions_unknown");
            ctx.summary.unknown += 1;
            continue;
        }

        // Sensors this step reads, and whether the dry run knows their output.
        let read_sensors = sensor_inputs(ctx.dag, step);
        // A node read as it is (a `Manual` or pinned one) is not hashed from its sensors: one
        // with no recorded output leaves nothing unknown. A run does not even plan the
        // sensors above a pinned asset.
        let missing_sensor = read_sensors
            .iter()
            .filter(|_| !ctx.state.pinned.contains_key(base))
            .find(|s| !has_sensor_output(ctx.state, s))
            .map(|s| s.to_string());
        let hash_unknown_dep = step
            .inputs
            .values()
            .find(|up| ctx.hash_unknown.contains(&up_base(up)))
            .cloned();
        // The first input that is (or depends on) a cutoff asset that would run, and that
        // asset (short names).
        let cutoff_dep = step.inputs.values().find_map(|up| {
            let up = up_base(up);
            ctx.cutoff_unknown
                .get(&up)
                .map(|root| (short_name(&up).to_string(), root.clone()))
        });

        let (step, decision) = decide_step(ctx.dag, ctx.policy, ctx.cache, ctx.state, step).await?;
        // The status prediction: a `Manual` or pinned node is decided on its own, and what
        // reads it is decided against the result a run reads (#985). So nothing this node's
        // own prediction cannot tell (a sensor with no output, a cutoff asset that would run)
        // passes to its readers.
        let read_as_is = match ctx.held.as_deref_mut() {
            Some(held) => {
                let found = crate::cache::read_as_held(
                    ctx.dag,
                    ctx.cache,
                    ctx.state,
                    &step,
                    &decision,
                    ctx.user_pins,
                )
                .await;
                if let Some(found) = found {
                    held.insert(base.to_string(), found);
                }
                found.is_some()
            }
            None => false,
        };
        // Forced to run whatever the cache holds (task, sensor, refresh).
        let forced = matches!(
            &decision,
            Decision::Run(reason) if *reason != RunReason::NotMaterialized
        ) || matches!(
            &decision,
            Decision::Partitioned {
                refresh: Some(_),
                ..
            }
        );
        if missing_sensor.is_some() || hash_unknown_dep.is_some() {
            // Under `--poll-sensors`: the sensor was evaluated and failed, here or above.
            let failed = match (&missing_sensor, &hash_unknown_dep) {
                (Some(s), _) => ctx.evaluated.get(s).is_some_and(|e| e.error.is_some()),
                (None, Some(up)) => ctx.failed_below.contains(&up_base(up)),
                (None, None) => false,
            };
            if !read_as_is {
                ctx.hash_unknown.insert(base.to_string());
                if failed {
                    ctx.failed_below.insert(base.to_string());
                }
            }
            // Refresh bypasses the cache, not a failed prerequisite. A failed evaluated
            // sensor prevents this computation even when it was explicitly requested.
            if !forced || failed {
                let detail = match (&missing_sensor, &hash_unknown_dep) {
                    (Some(s), _) if failed => format!(
                        "reads sensor '{}', which failed when it was evaluated: a run would \
                         stop there",
                        short_name(s)
                    ),
                    (None, Some(up)) if failed => format!(
                        "depends on '{}', whose inputs include a sensor that failed when it \
                         was evaluated",
                        short_name(up)
                    ),
                    (Some(s), _) => format!(
                        "reads sensor '{}', which has no recorded output: its value is \
                                 not known until it runs",
                        short_name(s)
                    ),
                    (None, Some(up)) => format!(
                        "depends on '{}', whose inputs include a sensor with no \
                                 recorded output",
                        short_name(up)
                    ),
                    (None, None) => unreachable!(),
                };
                // A partitioned step split across streams is one line.
                let reason = if failed {
                    "sensor_failed"
                } else {
                    "sensor_output_unknown"
                };
                if !ctx.steps.iter().any(|r| r.id == base) {
                    ctx.steps
                        .push(unknown_report(ctx.dag, base, reason, detail));
                }
                ctx.unknown_ids.insert(base.to_string(), reason);
                ctx.summary.unknown += step.partition_keys.len().max(1);
                continue;
            }
        }
        // It reads a cutoff asset that would run, or depends on one (#628): whether it runs
        // depends on the bytes that asset writes, which only running it tells.
        if let Some((up, root)) = cutoff_dep {
            if !read_as_is {
                ctx.cutoff_unknown.insert(base.to_string(), root.clone());
            }
            if !forced {
                let detail = if up == root {
                    format!(
                        "reads '{root}' (cutoff=True), which would run first: this step runs \
                         only if it writes different bytes"
                    )
                } else {
                    format!(
                        "depends on '{up}', which runs only if '{root}' (cutoff=True) writes \
                         different bytes"
                    )
                };
                if !ctx.steps.iter().any(|r| r.id == base) {
                    ctx.steps
                        .push(unknown_report(ctx.dag, base, "cutoff_pending", detail));
                }
                ctx.unknown_ids.insert(base.to_string(), "cutoff_pending");
                ctx.summary.unknown += step.partition_keys.len().max(1);
                continue;
            }
        }
        // A cutoff asset that would run: what reads it is unknown until it has (#628).
        let runs_any = match &decision {
            Decision::Run(_) => true,
            Decision::Partitioned { missing, .. } => !missing.is_empty(),
            Decision::Cached { .. } => false,
        };
        if runs_any && !read_as_is && crate::cache::is_cutoff(ctx.dag, base) {
            ctx.cutoff_unknown
                .insert(base.to_string(), short_name(base).to_string());
        }

        let mut report = report_for(ctx.dag, &step, &decision, true);
        // What changed since the last success (#558): the step, or its first key that runs.
        let missed = match &decision {
            Decision::Run(RunReason::NotMaterialized) if step.partition_keys.is_empty() => {
                Some(step.step_id.display())
            }
            Decision::Partitioned { missing, .. } => {
                missing.first().map(|k| k.display_id(&step.step_id.base))
            }
            _ => None,
        };
        if let Some(id) = missed
            && let Some(changed) =
                crate::changes::since_last_success(ctx.cache, ctx.dag, ctx.state, &id).await
        {
            report.detail = Some(format!("changed: {}", crate::changes::summary(&changed)));
            report.changed = Some(changed);
        }
        // And per key, for the keys the report previews: a changed value of a dict
        // `partitions_from` source, a new key (none), an edited upstream key.
        if let (Decision::Partitioned { missing, .. }, Some(summary)) =
            (&decision, report.partitions.as_mut())
        {
            let mut per_key = std::collections::BTreeMap::new();
            for pk in missing
                .iter()
                .filter(|k| summary.will_run_keys.contains(&k.suffix()))
            {
                let id = pk.display_id(&step.step_id.base);
                if let Some(changed) =
                    crate::changes::since_last_success(ctx.cache, ctx.dag, ctx.state, &id).await
                {
                    per_key.insert(pk.suffix(), changed);
                }
            }
            // The step's own `changed`: its first key that ran before, when the first key
            // that runs is new.
            if report.changed.is_none()
                && let Some(changed) = per_key.values().next()
            {
                report.changed = Some(changed.clone());
                if !forced {
                    report.detail = Some(format!("changed: {}", crate::changes::summary(changed)));
                }
            }
            if !per_key.is_empty() {
                summary.changed = Some(per_key);
            }
        }
        // (Not for an asset pinned with `barca pin`: its sensors decide nothing about it.)
        let user_pinned = ctx
            .state
            .pinned
            .get(base)
            .is_some_and(|pin| pin.user.is_some());
        if !forced && !read_sensors.is_empty() && !user_pinned {
            let note = read_sensors
                .iter()
                .map(|s| match ctx.evaluated.get(*s) {
                    Some(e) if e.changed => format!(
                        "sensor '{}' was evaluated: its value changed since its last run",
                        short_name(s)
                    ),
                    Some(_) => format!(
                        "sensor '{}' was evaluated: the same value as its last run",
                        short_name(s)
                    ),
                    None => format!(
                        "assumes sensor '{}' returns the same value as its last run",
                        short_name(s)
                    ),
                })
                .collect::<Vec<_>>()
                .join("; ");
            report.detail = Some(match report.detail.take() {
                Some(d) => format!("{d}; {note}"),
                None => note,
            });
        }
        ctx.steps.push(report);
        match decision {
            Decision::Run(_) => {
                ctx.summary.will_run += step.partition_keys.len().max(1);
                if !step.partition_keys.is_empty() {
                    ctx.state
                        .will_run
                        .entry(step.step_id.base.to_string())
                        .or_default()
                        .extend(
                            step.partition_keys
                                .iter()
                                .map(|k| k.display_id(&step.step_id.base)),
                        );
                }
                to_run.push(step);
            }
            Decision::Cached { oref, held, .. } => {
                ctx.summary.cached += 1;
                ctx.all_outputs.insert(step.step_id.display(), oref);
                if !matches!(
                    held,
                    Some(
                        crate::cache::Held::Manual { .. }
                            | crate::cache::Held::Pinned
                            | crate::cache::Held::Paused
                    )
                ) {
                    ctx.cached_steps.remember(step);
                }
            }
            Decision::Partitioned {
                cached, missing, ..
            } => {
                ctx.summary.cached += cached.len();
                ctx.summary.will_run += missing.len();
                let any_cached = !cached.is_empty();
                for (pdisplay, oref) in cached {
                    ctx.all_outputs.insert(pdisplay, oref);
                }
                if !missing.is_empty() {
                    ctx.state
                        .will_run
                        .entry(step.step_id.base.to_string())
                        .or_default()
                        .extend(missing.iter().map(|k| k.display_id(&step.step_id.base)));
                    // Its run hashes, for the keys that run only; not a copy of every key.
                    let mut partial = step.with_keys(missing);
                    partial.run_hashes = partial
                        .partition_keys
                        .iter()
                        .filter_map(|k| {
                            let id = k.display_id(&step.step_id.base);
                            step.run_hashes.get(&id).map(|h| (id, h.clone()))
                        })
                        .collect();
                    to_run.push(partial);
                }
                if any_cached {
                    ctx.cached_steps.remember(step);
                }
            }
        }
    }

    Ok(to_run)
}

async fn predict_phase(ctx: &mut Prediction<'_>, phase: &Phase) -> Result<(), BarcaError> {
    let ready = expand_prediction(ctx, phase).await?;
    let expansion = dispatch::expand_pending_partitions_filtered(
        ctx.dag,
        &ready,
        ctx.all_outputs,
        ctx.pool_size,
        |_, dim, source| {
            dispatch::selected_source(
                ctx.all_outputs,
                ctx.narrowing.as_ref().map(|n| &n.selection),
                dim,
                source,
            )
        },
        |_, dims| {
            if let Some(narrowing) = ctx.narrowing.as_ref() {
                narrowing.selection.prefilter(dims);
            }
        },
    );
    for (base, message) in expansion.failures {
        ctx.steps.push(unknown_report(
            ctx.dag,
            &base,
            "partitions_unknown",
            message,
        ));
        ctx.unknown_ids.insert(base, "partitions_unknown");
        ctx.summary.unknown += 1;
    }
    let mut expanded = expansion.phase;
    if let (Some(narrowing), Some(phase)) = (ctx.narrowing.as_deref_mut(), expanded.as_mut()) {
        narrowing.narrow_projected(phase, &expansion.key_counts);
    }
    let phase_ref = expanded.as_ref().unwrap_or(&ready);
    // The steps of this phase that would execute: what they read has to be there.

    let to_run = predict_steps(ctx, phase_ref).await?;
    if let Some(poll) = ctx.poll {
        evaluate_sensors(ctx, poll, &to_run).await?;
    }
    let running = Phase {
        reason: phase_ref.reason.clone(),
        streams: vec![barca_compile::planner::WorkerStream {
            stream_id: "dry-run".to_string(),
            steps: to_run,
        }],
    };
    let inputs = recover::input_paths(&dispatch::build_provided_inputs(&running, ctx.all_outputs));
    recover::predict_recomputes(
        inputs,
        ctx.cached_steps,
        ctx.all_outputs,
        ctx.layout,
        ctx.cache,
        ctx.steps,
        ctx.summary,
        &ctx.state.pinned,
    )
    .await?;
    Ok(())
}

/// `--poll-sensors`: run the sensors among `to_run` (the steps of a phase a run would run) and
/// decide what is below them with what they returned. A sensor's readers are in a later
/// phase, so this is before any of them is decided. Nothing is recorded: the values live in
/// `ctx.state` for this prediction only.
async fn evaluate_sensors(
    ctx: &mut Prediction<'_>,
    poll: &dyn PollSensors,
    to_run: &[barca_compile::planner::StreamStep],
) -> Result<(), BarcaError> {
    let sensors: Vec<barca_compile::planner::StreamStep> = to_run
        .iter()
        .filter(|st| st.kind == barca_model::NodeKind::Sensor)
        .cloned()
        .collect();
    if sensors.is_empty() {
        return Ok(());
    }
    let ids = |st: &barca_compile::planner::StreamStep| -> Vec<String> {
        if st.partition_keys.is_empty() {
            vec![st.step_id.display()]
        } else {
            st.partition_keys
                .iter()
                .map(|k| k.display_id(&st.step_id.base))
                .collect()
        }
    };
    let mut previous: HashMap<String, (String, OutputRef)> = HashMap::new();
    if let Some(cache) = ctx.cache {
        for id in sensors.iter().flat_map(&ids) {
            if let Some(found) = cache.previous_observation(&id).await? {
                previous.insert(id, found);
            }
        }
    }
    let started = std::time::Instant::now();
    let mut polled = poll.poll(&sensors, &previous).await?;
    *ctx.poll_seconds += started.elapsed().as_secs_f64();
    for st in &sensors {
        let base = st.step_id.base_id();
        let entry = ctx.evaluated.entry(base.to_string()).or_default();
        for id in ids(st) {
            match polled.remove(&id) {
                Some(Ok(found)) => {
                    entry.seconds += found.seconds;
                    entry.changed |= previous.get(&id).map(|(rev, _)| rev) != Some(&found.revision);
                    ctx.state.sensor_outputs.insert(id.clone(), found.revision);
                    // A `partitions_from` source: its consumers are expanded from what it
                    // returned now.
                    if st.keyed.is_source && barca_model::packs::is_file(&found.output.path) {
                        ctx.all_outputs.insert(id, found.output);
                    }
                }
                Some(Err(error)) => {
                    entry.error.get_or_insert(error);
                }
                None => {
                    entry
                        .error
                        .get_or_insert_with(|| "it was not evaluated".to_string());
                }
            }
        }
        // A sensor that failed has no value: what reads it cannot be decided, and the keys a
        // `partitions_from` takes from it are not known.
        if entry.error.is_some() {
            let prefix = format!("{base}[");
            ctx.state
                .sensor_outputs
                .retain(|k, _| k != base && !k.starts_with(&prefix));
            ctx.all_outputs
                .retain(|k, _| k != base && !k.starts_with(&prefix));
        }
    }
    Ok(())
}

/// The `sensors` block of a dry run: each sensor of the plan and where its value came from.
async fn sensors_report(
    steps: &[StepReport],
    state: &DecideState,
    cache: Option<&crate::cache::CacheReader>,
    poll_seconds: Option<f64>,
    evaluated: &HashMap<String, Evaluated>,
) -> Result<Option<barca_store::results::SensorsReport>, BarcaError> {
    use barca_store::results::{SensorReport, SensorValue, SensorsReport};
    let mut nodes = Vec::new();
    for step in steps.iter().filter(|r| r.kind == "sensor") {
        let partitioned = step.partitions.is_some();
        let observed_at = match cache {
            // Informational: a database an earlier release wrote, read without being
            // migrated (`barca status`), has no index for this read and reports no time.
            Some(cache) if !partitioned => cache.last_observed_at(&step.id).await.ok().flatten(),
            _ => None,
        };
        let found = evaluated.get(&step.id);
        nodes.push(SensorReport {
            id: step.id.clone(),
            value: match found {
                Some(e) if e.error.is_some() => SensorValue::Failed,
                Some(_) => SensorValue::Evaluated,
                None if has_sensor_output(state, &step.id) => SensorValue::Recorded,
                None => SensorValue::None,
            },
            changed: found.filter(|e| e.error.is_none()).map(|e| e.changed),
            observed_at,
            seconds: found.map(|e| e.seconds),
            error: found.and_then(|e| e.error.clone()),
        });
    }
    if nodes.is_empty() {
        return Ok(None);
    }
    let count = |value| nodes.iter().filter(|n| n.value == value).count();
    Ok(Some(SensorsReport {
        values: if poll_seconds.is_some() {
            SensorValue::Evaluated
        } else {
            SensorValue::Recorded
        },
        evaluated: count(SensorValue::Evaluated),
        changed: nodes.iter().filter(|n| n.changed == Some(true)).count(),
        failed: count(SensorValue::Failed),
        seconds: poll_seconds,
        nodes,
    }))
}

/// `plan` without the steps outside `subgraph_ids` (a target's cone), and without the streams
/// and phases that leaves empty.
pub fn filter_plan_to_subgraph(
    plan: barca_compile::planner::ExecutionPlan,
    subgraph_ids: &[&str],
) -> barca_compile::planner::ExecutionPlan {
    let subgraph_set: std::collections::HashSet<&str> = subgraph_ids.iter().copied().collect();
    let exec_plan = barca_compile::planner::ExecutionPlan {
        phases: plan
            .phases
            .into_iter()
            .map(|phase| {
                let filtered_streams: Vec<barca_compile::planner::WorkerStream> = phase
                    .streams
                    .into_iter()
                    .map(|s| barca_compile::planner::WorkerStream {
                        stream_id: s.stream_id,
                        steps: s
                            .steps
                            .into_iter()
                            .filter(|st| {
                                let base_id = st.step_id.base_id();
                                subgraph_set.contains(base_id)
                            })
                            .collect(),
                    })
                    .filter(|s| !s.steps.is_empty())
                    .collect();
                Phase {
                    reason: phase.reason,
                    streams: filtered_streams,
                }
            })
            .filter(|p| !p.streams.is_empty())
            .collect(),
        total_steps: 0,
    };
    barca_compile::planner::ExecutionPlan {
        total_steps: exec_plan
            .phases
            .iter()
            .flat_map(|p| &p.streams)
            .flat_map(|s| &s.steps)
            .map(|st| {
                if st.partition_keys.is_empty() {
                    1
                } else {
                    st.partition_keys.len()
                }
            })
            .sum(),
        ..exec_plan
    }
}
