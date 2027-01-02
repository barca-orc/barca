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
use crate::freshness::{Planned, pin_manual_with_snapshot};
use crate::recover;
use crate::sizing::{planned_weights, sizing_for, warn_over_capacity};
use crate::stream::{self, Item, Needs, Streamed};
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
    explain_dag_polled(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        &rules,
        file_args,
        None,
    )
    .await
}

/// What a prediction holds of the keys of a `partitions_from` node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keys {
    /// Every key, for as long as the prediction runs: what a caller that is handed the keys
    /// (the membership, the keys that would run, the run hashes) needs.
    Held,
    /// This many at a time ([`crate::stream`], #656), where the plan allows it
    /// ([`crate::stream::plan`]); the keys handed back are then those of the other nodes only.
    Windows(usize),
    /// Decided as [`Keys::Windows`], and the keys handed back are every node's: the ids of a
    /// windowed node's keys and of those that would run are listed once it is decided
    /// ([`crate::stream::Streamed::list_keys`]), without the step, run hash and cached output
    /// [`Keys::Held`] keeps for each. For a caller that is handed the keys and not the run
    /// hashes: a node's key views and `barca sql`'s membership.
    Listed(usize),
    /// As [`Keys::Held`], for the error alone ([`check_upstream_cached`]): the run that asked
    /// prints the plan's capacity warnings itself.
    Check,
}

impl Keys {
    /// The size of the windows, and whether the windowed nodes' keys are listed afterwards.
    fn windows(self) -> Option<(usize, bool)> {
        match self {
            Keys::Held | Keys::Check => None,
            Keys::Windows(window) => Some((window, false)),
            Keys::Listed(window) => Some((window, true)),
        }
    }
}

/// The prediction of [`explain_dag_with_keys`] without the keys: the report and the
/// [`HeldNodes`], which is all `barca status` and the server's read routes use. `keys` says
/// what is held meanwhile ([`Keys::Windows`] of [`stream::WINDOW`] for a command); the report
/// is the same either way, which `python/tests/test_predict_windows.py` compares on one
/// project (`BARCA_TEST_PREDICT_WINDOW`).
#[allow(clippy::too_many_arguments)]
pub async fn explain_dag_report(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    keys: Keys,
) -> Result<(ExplainResult, HeldNodes), BarcaError> {
    let (explained, _, _, held) = explain_dag_inner(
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
        None,
        keys,
    )
    .await?;
    Ok((explained, held))
}

/// The nodes a status prediction decided on their own that a run reads as they are, by id
/// ([`crate::cache::read_as_held`]). Empty under any other rules.
pub type HeldNodes = HashMap<String, crate::cache::ReadAsIs>;

mod poll_once;

/// What one sensor step returned during this dry run, including its scratch output.
pub use barca_store::poll_replay::PolledSensor;

/// The sensor steps a dry run evaluated, by display id: what each returned, or its error.
pub type Polled = HashMap<String, Result<PolledSensor, String>>;

/// Evaluates sensors for a dry run (`--dry-run --poll-sensors`, #1160): runs their functions
/// as a run does first, and records nothing. The prediction consumes one batch at a time;
/// a private replay preserves observations on disk if its key strategy has to retry.
/// Implemented by the run orchestrator, which drives the engine; this crate does not name it.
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

/// The prediction with its membership, the keys of each partitioned node the dry run predicts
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
    explain_dag_inner(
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
        None,
        Keys::Listed(stream::WINDOW),
    )
    .await
}

/// [`explain_dag_with_keys`], and the run hash it gives each key of the nodes `hashes` names
/// that a run would take from the cache ([`crate::cache::KeyHashes::cached`]): what
/// `barca sql` reads a partitioned view at (#1388). A windowed node's hashes are listed from
/// its scratch file once it is decided, as its keys are, so the prediction holds no more
/// meanwhile than [`Keys::Listed`] does.
#[allow(clippy::too_many_arguments)]
pub async fn explain_dag_with_key_hashes(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    hashes: &mut crate::cache::KeyHashes,
) -> Result<
    (
        ExplainResult,
        crate::cache::ExpandedMembership,
        crate::cache::ExpandedMembership,
        HeldNodes,
    ),
    BarcaError,
> {
    hashes.cached = true;
    explain_dag_inner(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        rules,
        file_args,
        Some(hashes),
        None,
        None,
        Keys::Listed(stream::WINDOW),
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
        Keys::Windows(stream::WINDOW),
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
    let mut wanted = hashes.is_some().then(crate::cache::KeyHashes::default);
    let result = explain_dag_inner(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        partition,
        rules,
        file_args,
        wanted.as_mut(),
        phases,
        None,
        Keys::Held,
    )
    .await;
    if let (Some(hashes), Some(wanted)) = (hashes, wanted) {
        *hashes = wanted.hashes;
    }
    result
}

/// The prediction, a window of keys at a time where `keys` asks for it and the request allows
/// it (a plain cache-aware prediction of every key, whose caller is handed no key), and
/// holding every key otherwise, or when the windows had to stop on the way
/// ([`Streamed::stop`]): nothing was reported by then, and nothing is recorded by either.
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
    mut hashes: Option<&mut crate::cache::KeyHashes>,
    mut phases: Option<&mut usize>,
    poll: Option<&dyn PollSensors>,
    keys: Keys,
) -> Result<
    (
        ExplainResult,
        crate::cache::ExpandedMembership,
        crate::cache::ExpandedMembership,
        HeldNodes,
    ),
    BarcaError,
> {
    let started = std::time::Instant::now();
    // A test compares the windows of a few keys with every key held.
    let keys = match (keys, barca_model::test_hooks::predict_window()) {
        (Keys::Windows(_) | Keys::Listed(_), Some(0)) => Keys::Held,
        (Keys::Windows(_), Some(window)) => Keys::Windows(window),
        (Keys::Listed(_), Some(window)) => Keys::Listed(window),
        (keys, _) => keys,
    };
    let mut prediction_cfg = cfg.clone();
    if keys.windows().is_some()
        && let Some(ledger) = barca_store::ledger::attached(cfg)
    {
        prediction_cfg.ledger = Some(ledger.for_prediction().attach());
    }
    let cfg = &prediction_cfg;
    let user_pins = crate::freshness::capture_pins(cfg).await?;
    let replay = poll.map(poll_once::Once::new);
    let poll = replay.as_ref().map(|replay| replay as &dyn PollSensors);
    // A caller handed run hashes is handed a windowed node's only where its keys are listed.
    if let Some((window, listed)) = keys.windows()
        && (hashes.is_none() || listed)
    {
        let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let result = explain_dag_once(
            dag,
            cfg,
            target_names,
            policy.clone(),
            command_label,
            partition,
            rules,
            file_args,
            hashes.as_deref_mut(),
            phases.as_deref_mut(),
            poll,
            Some((window, stopped.clone())),
            listed,
            false,
            user_pins.clone(),
        )
        .await;
        if !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            return poll_timing(result, replay.as_ref());
        }
        // Stopped on the way: decided again below, holding every key.
        let why = result.err().map(|e| e.to_string()).unwrap_or_default();
        barca_store::text::trace_since(&format!("dry run: windows stopped ({why})"), started);
    }
    let result = explain_dag_once(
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
        poll,
        None,
        false,
        keys == Keys::Check,
        user_pins,
    )
    .await;
    poll_timing(result, replay.as_ref())
}

type Explanation = (
    ExplainResult,
    crate::cache::ExpandedMembership,
    crate::cache::ExpandedMembership,
    HeldNodes,
);

fn poll_timing(
    result: Result<Explanation, BarcaError>,
    replay: Option<&poll_once::Once<'_>>,
) -> Result<Explanation, BarcaError> {
    result.map(|mut result| {
        if let (Some(replay), Some(sensors)) = (replay, result.0.sensors.as_mut()) {
            sensors.seconds = Some(replay.seconds());
        }
        result
    })
}

#[allow(clippy::too_many_arguments)]
async fn explain_dag_once(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: Option<&barca_compile::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
    mut hashes: Option<&mut crate::cache::KeyHashes>,
    phases: Option<&mut usize>,
    poll: Option<&dyn PollSensors>,
    by_window: Option<(usize, std::sync::Arc<std::sync::atomic::AtomicBool>)>,
    // With `by_window`: hand back the keys of the windowed nodes too ([`Keys::Listed`]).
    listed: bool,
    // Print no capacity warning: the caller's run prints it ([`Keys::Check`]).
    quiet: bool,
    user_pins: std::sync::Arc<barca_store::pins::Snapshot>,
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
    let Planned {
        cone,
        pinned,
        user_pins,
        ..
    } = pin_manual_with_snapshot(dag, &mut targets, cfg, &policy, rules, file_args, user_pins)
        .await?;
    let target_ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    // What the selected keys of the targets read whole keeps every key (#1390).
    let scoped = partition.map(|selection| selection.scoped_to(dag, &target_ids));
    let partition = scoped.as_ref();
    if let (Some((_, stopped)), Some(selection)) = (&by_window, partition)
        && selection.reads_whole()
    {
        // The windows narrow every node with a selected dimension: decided holding the keys.
        stopped.store(true, std::sync::atomic::Ordering::Relaxed);
        return Err(BarcaError::Other(
            "a node the selected keys read whole requires the held predictor".into(),
        ));
    }
    let pool_size = sizing_for(cfg, None).pool_size;
    let config = ResourceConfig {
        pool_size,
        concurrency_groups: HashMap::new(),
    };
    let range_plan = by_window.is_some();
    let mut exec_plan = if range_plan {
        match &cone {
            Some(cone) => filter_plan_to_subgraph(
                barca_compile::planner::plan_from_dag_ranges_narrowed(dag, &config, partition),
                cone,
            ),
            None => barca_compile::targets::plan_for_targets_ranges(
                dag,
                &target_ids,
                &config,
                command_label,
                partition,
            ),
        }
    } else {
        match &cone {
            Some(cone) => filter_plan_to_subgraph(
                barca_compile::planner::plan_from_dag_narrowed(dag, &config, partition),
                cone,
            ),
            None => plan_for_targets(dag, &target_ids, &config, command_label, partition),
        }
    };
    let has_ranges = exec_plan
        .phases
        .iter()
        .flat_map(|phase| &phase.streams)
        .flat_map(|stream| &stream.steps)
        .any(|step| step.partition_range.is_some());
    let mut stream_bases = range_plan.then(|| stream::plan(dag, &exec_plan)).flatten();
    if has_ranges && stream_bases.is_none() {
        if let Some((_, stopped)) = &by_window {
            stopped.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        return Err(BarcaError::Other(
            "static ranges require the held predictor for this plan".into(),
        ));
    }
    let static_domains = match partition {
        Some(selection) if range_plan => stream::StaticDomains::build(dag, &exec_plan, selection)?,
        _ => stream::StaticDomains::default(),
    };
    let mut narrowing = match partition {
        Some(selection) if range_plan => Some(selection.apply_ranges(
            dag,
            &mut exec_plan,
            &target_ids,
            |base, range| static_domains.range(base, range),
        )?),
        Some(selection) => Some(selection.apply(dag, &mut exec_plan, &target_ids)?),
        None => None,
    };
    if let Some(bases) = &mut stream_bases {
        let planned: std::collections::HashSet<&str> = exec_plan.step_ids().collect();
        bases.retain(|base| planned.contains(base.as_str()));
    }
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
    // posts nothing). Held plans prefetch their known cone; windowed plans ask as each
    // window is hashed. Answers are read through a cache reader, so the database is created
    // if there is none.
    if let Some(ledger) = barca_store::ledger::attached(cfg) {
        ledger.prepare(cfg, false).await?;
        if by_window.is_none() {
            ledger
                .prefetch(crate::cache::cone_keys(dag, &exec_plan.phases))
                .await?;
        }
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
    state.use_pin_snapshot(user_pins.clone());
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
            .filter(|id| {
                !stream_bases
                    .as_ref()
                    .is_some_and(|bases| bases.contains(*id))
            })
            .collect();
        state.sensor_outputs = db::last_output_hashes(cache, &sensors).await?;
        if let Some(bases) = &stream_bases {
            let sensors: Vec<&str> = bases
                .iter()
                .map(String::as_str)
                .filter(|base| {
                    dag.get_node(base)
                        .is_some_and(|node| node.kind() == barca_model::NodeKind::Sensor)
                })
                .collect();
            state.sensor_output_bases = db::output_hash_bases(cache, &sensors).await?;
        }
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
    let mut requested = recover::requested(&exec_plan, &target_ids);
    // A caller that reads results by run hash reads those of the nodes it names.
    if let Some(crate::cache::KeyHashes {
        of: Some(of),
        cached: true,
        ..
    }) = hashes.as_deref()
    {
        requested.extend(of.iter().cloned());
    }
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

    let mut streamed = match by_window {
        Some((window, stopped)) => stream_bases.map(|bases| Streamed::new(bases, window, stopped)),
        _ => None,
    };
    if let Some(streamed) = streamed.as_mut() {
        streamed.select(partition, static_domains);
        if !rules.status {
            streamed.prune_pins(&target_ids, user_pins.clone());
        }
    }
    // Keys decided a window at a time are read from the database once, in order: the pages
    // behind them are not read again, so the connection keeps a view's page cache and not a
    // writer's (#656). A prediction that holds every key reads as it always did, and says
    // what it read through only when traced.
    let page_cache_kib = match (&streamed, &cache) {
        (Some(_), Some(cache)) => cache.bound_page_cache().await,
        (None, Some(cache)) if std::env::var_os("BARCA_TRACE_TIMING").is_some() => {
            cache.page_cache_kib().await
        }
        _ => None,
    };
    if let Some(streamed) = &streamed {
        state.streamed = streamed.bases().clone();
        state.uniform_refresh = !matches!(&policy, CachePolicy::RefreshSelective { names, .. }
            if names.iter().any(|name| name.contains('[')));
    }
    let mut prediction = Prediction {
        stream: streamed.as_mut(),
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
    // The keys this prediction holds one by one, the windows it decided the others in, and
    // the page cache its connection to the metadata DB could fill (0 KiB: no database):
    // `scripts/perf-gate.py` reads this line.
    barca_store::text::trace_since(
        &format!(
            "dry run: decided ({} keys held, {} windows, {} run hashes after a window, \
             {} KiB of page cache)",
            state.registered_steps(),
            streamed.as_ref().map_or(0, |s| s.windows),
            streamed.as_ref().map_or(0, |s| s.hashes),
            page_cache_kib.unwrap_or(0)
        ),
        t0,
    );

    // The outputs the command was asked for are read by whoever ran it.
    let returned = all_outputs
        .iter()
        .filter(|(id, _)| requested.contains(recover::base_of(id)))
        .map(|(_, o)| o.path.clone())
        .collect();
    let needs = Needs {
        paths: returned,
        all_of: requested
            .iter()
            .filter(|id| streamed.as_ref().is_some_and(|s| s.is_streamed(id)))
            .cloned()
            .collect(),
        ..Needs::default()
    };
    predict_lost(
        streamed.as_mut(),
        needs,
        &mut cached_steps,
        &mut all_outputs,
        layout.as_ref(),
        cache.as_ref(),
        &mut steps,
        &mut summary,
        &state.pinned,
        &user_pins,
        state.run_hashes(),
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
        r.memory = memory.get(recover::base_of(&r.id)).copied().or_else(|| {
            // No recorded peak: what `[execution] memory_default` reserves for it, when set.
            // A sensor that is not counted against the capacity reserves nothing.
            let counted = r.kind != "sensor" || r.weight.is_some();
            let (bytes, _) = cfg.memory_default.filter(|_| counted)?;
            Some(barca_model::node_estimate::MemoryEstimate {
                bytes,
                observations: 0,
                source: barca_model::node_estimate::MemorySource::Default,
            })
        });
    }
    let capacity = sizing_for(cfg, None).capacity;
    if !quiet {
        warn_over_capacity(&weights, capacity, sizing_for(cfg, None).capacity_source);
    }
    // Results of an earlier run still waiting for the store that the real run would take
    // and upload beside its steps: not the ones a run alive on this machine holds, and for
    // a command that takes its targets' only (`get -o url`), those.
    let uploads = if cfg.remote_artifacts() {
        let mut taken = barca_db::pending_uploads::retryable(&cfg.db_path, None).await?;
        if cfg.returned_uploads_only {
            taken.retain(|p| {
                targets
                    .iter()
                    .any(|(_, id)| id == recover::base_of(&p.node_id))
            });
        }
        barca_db::pending_uploads::report(&taken, None)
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
    if let Some(wanted) = hashes.as_deref_mut() {
        // What is left in `all_outputs` is cached: a step decided to run was never there,
        // and one whose result is gone was taken out.
        let held = state.run_hashes().iter().filter(|(id, _)| {
            wanted.wants(recover::base_of(id)) && (!wanted.cached || all_outputs.contains_key(*id))
        });
        wanted.hashes = held.map(|(id, hash)| (id.clone(), hash.clone())).collect();
    }
    let (mut members, mut will_run) = state.into_key_sets();
    if let Some(n) = &narrowing
        && !n.selection.with_upstream
    {
        refuse_uncached_upstream(n, &steps, &will_run)?;
    }
    if listed && let Some(streamed) = &streamed {
        streamed.list_keys(&mut members, &mut will_run)?;
        if let Some(wanted) = hashes {
            streamed.list_hashes(wanted)?;
            // An undecided consumer has no confirmed current hashes. The full
            // predictor omits it from all_outputs, but windows may already have
            // staged provisional hashes before seeing the upstream decision.
            if wanted.cached && !unknown_ids.is_empty() {
                wanted
                    .hashes
                    .retain(|id, _| !unknown_ids.contains_key(recover::base_of(id)));
            }
        }
        barca_store::text::trace_since("dry run: keys listed", t0);
    }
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
            uploads_before_steps: cfg.returned_uploads_only,
            capacity,
            memory_budget: cfg.memory_budget.map(|(bytes, _)| bytes),
            memory_default: cfg.memory_default.map(|(bytes, _)| bytes),
            partition_selection: narrowing.as_ref().map(|n| n.report()),
            sensors,
            sinks_mode: cfg.sinks.report(),
        },
        members,
        will_run,
        held,
    ))
}

/// A usage error when a run without `--with-upstream` would execute a step outside the
/// selection: a step of a node planned whole because the selected keys of a target read it
/// ([`barca_compile::selection::Narrowing::upstream`]), other than its selected keys (#1390).
/// Cache hits cost nothing and need no flag; a step that cannot be decided counts as one that
/// would run.
fn refuse_uncached_upstream(
    narrowing: &barca_compile::selection::Narrowing,
    steps: &[StepReport],
    will_run: &crate::cache::ExpandedMembership,
) -> Result<(), BarcaError> {
    let mut total = 0;
    let mut counted: Vec<String> = Vec::new();
    // Nodes whose steps are not decided before the run (keys known late, a sensor never read).
    let mut undecided: Vec<&str> = Vec::new();
    for id in &narrowing.upstream {
        let Some(report) = steps.iter().find(|r| r.id == *id) else {
            continue;
        };
        let name = short_name(id);
        if report.action.as_deref() == Some("unknown") {
            undecided.push(name);
        } else if report.partitions.is_some() {
            let keys = will_run.get(id).map_or(0, |keys| {
                keys.iter()
                    .filter(|key| narrowing.outside_selection(key))
                    .count()
            });
            if keys > 0 {
                total += keys;
                counted.push(format!(
                    "{name}: {keys} key{}",
                    if keys == 1 { "" } else { "s" }
                ));
            }
        } else if report.action.as_deref() == Some("run") {
            total += 1;
            counted.push(name.to_string());
        }
    }
    if total == 0 && undecided.is_empty() {
        return Ok(());
    }
    let names: Vec<String> = narrowing
        .upstream
        .iter()
        .map(|id| format!("'{}'", short_name(id)))
        .collect();
    let would = match (total, undecided.is_empty()) {
        (0, _) => format!(
            "may run steps outside the selection: what {} would run is not known before the run",
            undecided.join(", ")
        ),
        (n, true) => format!(
            "would run {n} step{} outside the selection ({})",
            if n == 1 { "" } else { "s" },
            counted.join("; ")
        ),
        (n, false) => format!(
            "would run {n} step{} outside the selection ({}), and what {} would run is not \
             known before the run",
            if n == 1 { "" } else { "s" },
            counted.join("; "),
            undecided.join(", ")
        ),
    };
    Err(BarcaError::Usage(format!(
        "--partition: the selected keys read {} whole, and bringing {} up to date {would}.\nAdd \
         --with-upstream to run what is not cached (with --dry-run, to list it first).",
        names.join(", "),
        if names.len() == 1 { "it" } else { "them" },
    )))
}

/// The check of [`refuse_uncached_upstream`] for a run that is about to start: the same
/// prediction a dry run of the request makes, for its error alone.
#[allow(clippy::too_many_arguments)]
pub async fn check_upstream_cached(
    dag: &Dag,
    cfg: &barca_model::config::ResolvedConfig,
    target_names: &[String],
    policy: CachePolicy,
    command_label: &str,
    partition: &barca_compile::selection::PartitionSelection,
    rules: &crate::freshness::RunRules,
    file_args: &[String],
) -> Result<(), BarcaError> {
    explain_dag_inner(
        dag,
        cfg,
        target_names,
        policy,
        command_label,
        Some(partition),
        rules,
        file_args,
        None,
        None,
        None,
        Keys::Check,
    )
    .await
    .map(|_| ())
}

/// [`recover::predict_recomputes`] of what `needs` names; with streamed nodes, their keys too
/// ([`stream::recompute`]).
#[allow(clippy::too_many_arguments)]
async fn predict_lost(
    streamed: Option<&mut Streamed>,
    needs: Needs,
    cached_steps: &mut recover::CachedSteps,
    all_outputs: &mut HashMap<String, OutputRef>,
    layout: Option<&ArtifactLayout>,
    cache: Option<&crate::cache::CacheReader>,
    steps: &mut [StepReport],
    summary: &mut ExplainSummary,
    pins: &HashMap<String, crate::freshness::Pin>,
    user_pins: &barca_store::pins::Snapshot,
    // The run hash of every step decided so far, cached or predicted to run: the steps that
    // exist, where `all_outputs` holds the cached ones only.
    decided: &HashMap<String, String>,
) -> Result<(), BarcaError> {
    match streamed {
        Some(streamed) => {
            stream::recompute(
                streamed,
                needs,
                cached_steps,
                all_outputs,
                layout,
                cache,
                steps,
                summary,
                pins,
                user_pins,
                decided,
            )
            .await
        }
        None => {
            recover::predict_recomputes(
                needs.paths,
                cached_steps,
                all_outputs,
                layout,
                cache,
                steps,
                summary,
                pins,
                decided,
            )
            .await
        }
    }
}

struct Prediction<'a> {
    /// The nodes decided a window of keys at a time, when the prediction does that.
    stream: Option<&'a mut Streamed>,
    targets: &'a [&'a str],
    user_pins: &'a barca_store::pins::Snapshot,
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
    let needs = Needs {
        paths: sources,
        ..Needs::default()
    };
    predict_lost(
        ctx.stream.as_deref_mut(),
        needs,
        ctx.cached_steps,
        ctx.all_outputs,
        ctx.layout,
        ctx.cache,
        ctx.steps,
        ctx.summary,
        &ctx.state.pinned,
        ctx.user_pins,
        ctx.state.run_hashes(),
    )
    .await?;

    // Dynamic partitions need their source's output to know their keys. If the source is
    // not available (it would have to run first) the step cannot be expanded.
    let mut ready = phase.clone();
    for stream in &mut ready.streams {
        stream.steps.retain(|st| {
            // Expansion visits dimensions by name too. Hash-map order must not choose a
            // different diagnostic between the held and windowed predictions.
            let missing_source = st
                .pending_partitions
                .iter()
                .filter(|(_, src)| {
                    !ctx.all_outputs
                        .keys()
                        .any(|k| k.ends_with(&format!(":{src}")) || k.as_str() == src.as_str())
                })
                .min_by_key(|(dimension, _)| *dimension)
                .map(|(_, source)| source);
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
        barca_store::pins::prune_expanded_inputs(ctx.dag, &mut pruned, ctx.targets, ctx.user_pins)?;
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
        predict_step(ctx, step, &mut to_run).await?;
    }

    Ok(to_run)
}

/// The base id of an input (`pipeline.py:a[k=x]` is `pipeline.py:a`).
fn up_base(up: &str) -> String {
    barca_model::names::base_id(up).to_string()
}

/// A step below a node whose partitions are not known is not known either: reported so, and
/// `true`. The node named is the least such input, so two predictions name the same one.
fn partitions_unknown_above(
    ctx: &mut Prediction<'_>,
    base: &str,
    step: &barca_compile::planner::StreamStep,
) -> bool {
    let unknown_dep = step
        .inputs
        .values()
        .filter(|up| ctx.unknown_ids.get(&up_base(up)) == Some(&"partitions_unknown"))
        .min();
    let Some(up) = unknown_dep else {
        return false;
    };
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
    true
}

/// What a prediction cannot tell of a step before it is decided: what it reads whose value
/// is not known. Each names the least input it applies to.
struct Above {
    /// A sensor it reads that has no recorded output.
    missing_sensor: Option<String>,
    /// An input whose own run hash is not known.
    hash_unknown_dep: Option<String>,
    /// An input that is (or depends on) a cutoff asset that would run, and that asset
    /// (short names).
    cutoff_dep: Option<(String, String)>,
}

impl Above {
    fn of(
        ctx: &Prediction<'_>,
        base: &str,
        step: &barca_compile::planner::StreamStep,
        read_sensors: &[&str],
    ) -> Self {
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
            .filter(|up| ctx.hash_unknown.contains(&up_base(up)))
            .min()
            .cloned();
        let cutoff_dep = step
            .inputs
            .values()
            .map(|up| up_base(up))
            .filter(|up| ctx.cutoff_unknown.contains_key(up))
            .min()
            .map(|up| {
                let root = ctx.cutoff_unknown[&up].clone();
                (short_name(&up).to_string(), root)
            });
        Above {
            missing_sensor,
            hash_unknown_dep,
            cutoff_dep,
        }
    }

    /// Records what the step passes to its readers (unless it is `read_as_is`), and, unless
    /// it is `forced` to run whatever the cache holds, reports its `keys` unknown: `true`
    /// then, and the step is decided no further.
    fn reported(
        &self,
        ctx: &mut Prediction<'_>,
        base: &str,
        read_as_is: bool,
        forced: bool,
        keys: usize,
        report: &mut StepReport,
    ) -> bool {
        let (missing_sensor, hash_unknown_dep) = (&self.missing_sensor, &self.hash_unknown_dep);
        if missing_sensor.is_some() || hash_unknown_dep.is_some() {
            // Under `--poll-sensors`: the sensor was evaluated and failed, here or above.
            let failed = match (missing_sensor, hash_unknown_dep) {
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
                let detail = match (missing_sensor, hash_unknown_dep) {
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
                ctx.summary.unknown += keys.max(1);
                return true;
            }
        }
        // It reads a cutoff asset that would run, or depends on one (#628): whether it runs
        // depends on the bytes that asset writes, which only running it tells.
        if let Some((up, root)) = &self.cutoff_dep {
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
                // Status can still identify keys blocked by a failed aligned input.
                // Keep provisional counts internal until it checks that evidence.
                let counts = ctx.held.is_some() && report.partitions.is_some();
                if counts || !ctx.steps.iter().any(|r| r.id == base) {
                    let mut pending = unknown_report(ctx.dag, base, "cutoff_pending", detail);
                    if counts {
                        pending.partitions = report.partitions.take();
                    }
                    ctx.steps.push(pending);
                }
                ctx.unknown_ids.insert(base.to_string(), "cutoff_pending");
                ctx.summary.unknown += keys.max(1);
                return true;
            }
        }
        false
    }
}

/// Decide one step as planned (a node, or a chunk of a partitioned node's keys) and report
/// it. A step that would run joins `to_run`.
async fn predict_step(
    ctx: &mut Prediction<'_>,
    step: &barca_compile::planner::StreamStep,
    to_run: &mut Vec<barca_compile::planner::StreamStep>,
) -> Result<(), BarcaError> {
    let base = step.step_id.base_id();
    if partitions_unknown_above(ctx, base, step) {
        return Ok(());
    }

    // Sensors this step reads, and whether the dry run knows their output.
    let read_sensors = sensor_inputs(ctx.dag, step);
    // A node read as it is (a `Manual` or pinned one) is not hashed from its sensors: one
    // with no recorded output leaves nothing unknown. A run does not even plan the
    // sensors above a pinned asset.
    let above = Above::of(ctx, base, step, &read_sensors);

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
            .await?;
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
    let mut report = report_for(ctx.dag, &step, &decision, true);
    if above.reported(
        ctx,
        base,
        read_as_is,
        forced,
        step.partition_keys.len(),
        &mut report,
    ) {
        return Ok(());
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
        let note = sensor_note(ctx.evaluated, &read_sensors);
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
                        | crate::cache::Held::Given
                        | crate::cache::Held::Recorded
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
    Ok(())
}

async fn predict_phase(ctx: &mut Prediction<'_>, phase: &Phase) -> Result<(), BarcaError> {
    let ready = expand_prediction(ctx, phase).await?;
    let pending = ready
        .streams
        .iter()
        .flat_map(|s| &s.steps)
        .any(|st| !st.pending_partitions.is_empty() || st.partition_range.is_some());
    let to_run = if ctx.stream.is_some() && pending {
        predict_streamed(ctx, &ready).await?
    } else {
        let expansion = dispatch::expand_pending_partitions_filtered(
            ctx.dag,
            &ready,
            ctx.all_outputs,
            ctx.pool_size,
            &mut dispatch::SourceReads::default(),
            |base, dim, source| {
                dispatch::selected_source(
                    ctx.all_outputs,
                    ctx.narrowing
                        .as_ref()
                        .and_then(|n| n.selection.for_node(base)),
                    dim,
                    source,
                )
            },
            |base, dims| {
                if let Some(selection) = ctx
                    .narrowing
                    .as_ref()
                    .and_then(|n| n.selection.for_node(base))
                {
                    selection.prefilter(dims);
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
        // A step that reads a streamed node whole (a `collect()`) is hashed against every
        // key of it.
        if let Some(streamed) = ctx.stream.as_deref_mut() {
            streamed.hold_all(ctx.state, phase_ref.streams.iter().flat_map(|s| &s.steps))?;
        }
        let to_run = predict_steps(ctx, phase_ref).await?;
        if let Some(streamed) = ctx.stream.as_deref_mut() {
            streamed.release_all(ctx.state);
        }
        to_run
    };
    // The steps of this phase that would execute: what they read has to be there.
    if let Some(poll) = ctx.poll {
        evaluate_sensors(ctx, poll, &to_run).await?;
        poll_streamed_sensors(ctx, poll).await?;
    }
    let running = Phase {
        reason: ready.reason.clone(),
        streams: vec![barca_compile::planner::WorkerStream {
            stream_id: "dry-run".to_string(),
            steps: to_run,
        }],
    };
    let mut needs = match ctx.stream.as_deref_mut() {
        Some(streamed) => streamed.take_needs(ctx.all_outputs),
        None => Needs::default(),
    };
    needs.paths.extend(recover::input_paths(
        &dispatch::build_provided_inputs_known(&running, ctx.all_outputs, &|id| {
            ctx.state.run_hashes().contains_key(id)
        }),
    ));
    if let Some(streamed) = ctx.stream.as_deref() {
        let steps = || running.streams.iter().flat_map(|s| &s.steps);
        needs
            .in_phase
            .extend(steps().map(|st| st.step_id.base_id().to_string()));
        // A step that runs and reads a streamed node whole reads every cached key of it.
        for up in steps().flat_map(|st| st.inputs.values()) {
            let up = recover::base_of(up);
            if streamed.is_streamed(up) && !needs.in_phase.contains(up) {
                needs.all_of.push(up.to_string());
            }
        }
    }
    predict_lost(
        ctx.stream.as_deref_mut(),
        needs,
        ctx.cached_steps,
        ctx.all_outputs,
        ctx.layout,
        ctx.cache,
        ctx.steps,
        ctx.summary,
        &ctx.state.pinned,
        ctx.user_pins,
        ctx.state.run_hashes(),
    )
    .await?;
    Ok(())
}

/// [`predict_steps`] of a phase with streamed nodes: their keys are read from their sources
/// and decided a window at a time, in the order an expansion of the phase gives its steps.
async fn predict_streamed(
    ctx: &mut Prediction<'_>,
    ready: &Phase,
) -> Result<Vec<barca_compile::planner::StreamStep>, BarcaError> {
    let Some(streamed) = ctx.stream.take() else {
        return Ok(Vec::new());
    };
    let result = predict_streamed_with(ctx, streamed, ready).await;
    ctx.stream = Some(streamed);
    result
}

async fn predict_streamed_with(
    ctx: &mut Prediction<'_>,
    streamed: &mut Streamed,
    ready: &Phase,
) -> Result<Vec<barca_compile::planner::StreamStep>, BarcaError> {
    let mut expanded: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for step in ready.streams.iter().flat_map(|s| &s.steps) {
        let base = step.step_id.base_id();
        if !streamed.is_streamed(base) || !seen.insert(base) {
            continue;
        }
        match streamed.expand(ctx.dag, step, ctx.all_outputs)? {
            Ok(()) => {
                if let Some(narrowing) = ctx.narrowing.as_deref_mut()
                    && let Some((selected, total)) = streamed.counts(base)
                {
                    narrowing.counted_domain(base, selected, total);
                }
                if streamed.omit_empty_selection(base) {
                    ctx.state.streamed.remove(base);
                }
                expanded.push(base.to_string());
            }
            Err(message) => {
                ctx.steps
                    .push(unknown_report(ctx.dag, base, "partitions_unknown", message));
                ctx.unknown_ids
                    .insert(base.to_string(), "partitions_unknown");
                ctx.summary.unknown += 1;
            }
        }
    }
    let items = streamed.order(ctx.dag, ready, &expanded, ctx.pool_size)?;
    // The steps planned with their keys are registered as an expanded phase's are.
    let planned = items.iter().filter_map(|item| match item {
        Item::Step(step) => Some(*step),
        Item::Chunk { .. } => None,
    });
    streamed.hold_all(ctx.state, planned.clone())?;
    ctx.state.register_steps(planned);
    let mut to_run = Vec::new();
    for item in &items {
        match item {
            Item::Step(step) => predict_step(ctx, step, &mut to_run).await?,
            Item::Chunk {
                base,
                range,
                pinned,
            } => predict_chunk(ctx, streamed, base, range.clone(), *pinned).await?,
        }
    }
    streamed.release_all(ctx.state);
    streamed.decided(expanded);
    Ok(to_run)
}

/// What the windows of one chunk of a streamed node's keys add up to: what
/// [`crate::cache::Decision`] says of the chunk decided at once, in counts.
#[derive(Default)]
struct ChunkDecision {
    /// Every key runs whatever the cache holds, and why (a task; an input unknown).
    run: Option<RunReason>,
    counts: crate::cache::PartitionCounts,
    cutoff_stopped: bool,
    /// The least of the keys that run, as many as a report lists.
    listed: Vec<String>,
    /// What changed since the last success of the chunk's first key that runs; `None` until
    /// a key runs.
    first: Option<Option<Vec<String>>>,
    /// The same for each listed key that has an earlier success.
    changed: std::collections::BTreeMap<String, Vec<String>>,
    /// The positions of the keys that run.
    runs: stream::Bits,
}

/// [`predict_step`] of one chunk of a streamed node (`range` of its keys): each window of it
/// is decided as a step is, and the chunk is reported from what the windows add up to.
async fn predict_chunk(
    ctx: &mut Prediction<'_>,
    streamed: &mut Streamed,
    base: &str,
    range: std::ops::Range<usize>,
    pinned: bool,
) -> Result<(), BarcaError> {
    let Some(node) = streamed.node(base) else {
        return Err(streamed.stop("a chunk of a node whose keys were not read"));
    };
    // The node's step with no key: what does not depend on the keys reads this.
    let mut probe = node.window_step(range.start..range.start)?;
    if pinned {
        probe.inputs.clear();
    }
    if partitions_unknown_above(ctx, base, &probe) {
        return Ok(());
    }
    // Empty domains return before selector validation in the full-held decider too.
    if node.len() > 0 {
        ctx.state
            .validate_indexed_refresh(base, ctx.policy, |selected| {
                node.matches_selection(selected)
            })?;
    }
    let read_sensors = sensor_inputs(ctx.dag, &probe);
    let above = Above::of(ctx, base, &probe, &read_sensors);
    // A forced refresh is reported even when an upstream cutoff's future bytes are unknown.
    // Its change evidence is still computed, as in the full-domain predictor.

    let mut found = ChunkDecision {
        runs: streamed.positions(range.end)?,
        ..Default::default()
    };
    let mut start = range.start;
    loop {
        let window = start..(start + streamed.window()).min(range.end);
        start = window.end;
        if !pinned {
            streamed.hold_inputs(ctx.state, base, window.clone())?;
        }
        let mut step = match streamed.node(base) {
            Some(node) => node.window_step(window.clone())?,
            None => return Err(streamed.stop("a chunk of a node whose keys were not read")),
        };
        if pinned {
            step.inputs.clear();
        }
        if crate::cache::folds_output(ctx.dag, base)
            && !crate::cache::is_cutoff(ctx.dag, base)
            && let Some(cache) = ctx.cache
        {
            let ids: Vec<String> = step
                .partition_keys
                .iter()
                .map(|key| key.display_id(base))
                .collect();
            ctx.state
                .sensor_outputs
                .extend(db::output_hashes_for(cache, &ids).await?);
        }
        let (step, decision) =
            decide_step(ctx.dag, ctx.policy, ctx.cache, ctx.state, &step).await?;
        match decision {
            Decision::Run(reason) => {
                found.counts.missing += window.len();
                found.listed = barca_store::results::key_preview(
                    std::mem::take(&mut found.listed)
                        .into_iter()
                        .chain(step.partition_keys.iter().map(|k| k.suffix())),
                );
                for i in window.clone() {
                    found.runs.set(i)?;
                }
                found.run.get_or_insert(reason);
            }
            Decision::Partitioned {
                cached,
                missing,
                refresh,
                cutoff_stopped,
                refreshed,
                stale_root,
            } => {
                found.cutoff_stopped |= cutoff_stopped;
                if found.counts.refresh.is_none() {
                    found.counts.refresh = refresh;
                }
                found.counts.refreshed |= refreshed;
                if found.counts.stale_root.is_none() {
                    found.counts.stale_root = stale_root;
                }
                found.counts.cached += cached.len();
                found.counts.missing += missing.len();
                let before = std::mem::take(&mut found.listed);
                found.listed = barca_store::results::key_preview(
                    before.into_iter().chain(missing.iter().map(|k| k.suffix())),
                );
                if !missing.is_empty() {
                    // What changed is told from a key's display id read back
                    // ([`crate::changes`]), and a key the id does not read back as itself
                    // (one ending in `]`, say) may read another aligned key or every input
                    // key. Indexed components preserve that rule outside the window.
                    let read_back = |pk: &barca_model::PartitionKey| {
                        let id = pk.display_id(&step.step_id.base);
                        let parsed = barca_model::StepId::parse(&id);
                        parsed.base_id() == base && parsed.partition.suffix() == pk.suffix()
                    };
                    if found.first.is_none() {
                        let id = missing[0].display_id(&step.step_id.base);
                        found.first = Some(if read_back(&missing[0]) {
                            crate::changes::since_last_success(ctx.cache, ctx.dag, ctx.state, &id)
                                .await
                        } else {
                            let current =
                                streamed.explanation_components(ctx.dag, ctx.state, base, &id)?;
                            crate::changes::since_last_success_components(ctx.cache, &id, || {
                                current
                            })
                            .await
                        });
                    }
                    for pk in &missing {
                        let suffix = pk.suffix();
                        if !found.listed.contains(&suffix) {
                            continue;
                        }
                        let id = pk.display_id(&step.step_id.base);
                        let changed = if read_back(pk) {
                            crate::changes::since_last_success(ctx.cache, ctx.dag, ctx.state, &id)
                                .await
                        } else {
                            let current =
                                streamed.explanation_components(ctx.dag, ctx.state, base, &id)?;
                            crate::changes::since_last_success_components(ctx.cache, &id, || {
                                current
                            })
                            .await
                        };
                        if let Some(changed) = changed {
                            found.changed.insert(suffix, changed);
                        }
                    }
                    let listed = &found.listed;
                    found.changed.retain(|key, _| listed.contains(key));
                }
                // The keys that run, by position: the window's keys are in order.
                let mut at = window.clone();
                for pk in &missing {
                    let suffix = pk.suffix();
                    let node = streamed.node(base);
                    let mut position = None;
                    for i in at.by_ref() {
                        if let Some(node) = node
                            && node.suffix(i)? == suffix
                        {
                            position = Some(i);
                            break;
                        }
                    }
                    match position {
                        Some(i) => {
                            found.runs.set(i)?;
                        }
                        None => return Err(streamed.stop("a key that is not of its window")),
                    }
                }
            }
            // A result held as it is must not enter the partition-window path.
            _ => return Err(streamed.stop("a decision a window does not add up")),
        }
        streamed.release(ctx.state, base, window, &step)?;
        if start >= range.end {
            break;
        }
    }

    let keys = range.len();
    // Forced to run whatever the cache holds (a task or a refresh).
    let forced = matches!(&found.run, Some(reason) if *reason != RunReason::NotMaterialized)
        || found.counts.refresh.is_some();
    let mut report = crate::cache::report_for_keys(
        ctx.dag,
        &probe,
        found.run.as_ref(),
        &found.counts,
        found.listed,
    );
    if above.reported(ctx, base, false, forced, keys, &mut report) {
        return Ok(());
    }

    if found.counts.missing > 0 && crate::cache::is_cutoff(ctx.dag, base) {
        ctx.cutoff_unknown
            .insert(base.to_owned(), short_name(base).to_owned());
    }

    if found.cutoff_stopped && found.counts.missing == 0 && !found.counts.refreshed {
        report.detail = Some("unchanged cutoff bytes: refresh propagation stopped".to_owned());
    }
    if let Some(Some(changed)) = found.first {
        report.detail = Some(format!("changed: {}", crate::changes::summary(&changed)));
        report.changed = Some(changed);
    }
    if found.run.is_none()
        && let Some(summary) = report.partitions.as_mut()
    {
        let per_key = found.changed;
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
    let user_pinned = ctx
        .state
        .pinned
        .get(base)
        .is_some_and(|pin| pin.user.is_some());
    if !forced && !read_sensors.is_empty() && !user_pinned {
        let note = sensor_note(ctx.evaluated, &read_sensors);
        report.detail = Some(match report.detail.take() {
            Some(d) => format!("{d}; {note}"),
            None => note,
        });
    }
    ctx.steps.push(report);
    ctx.summary.cached += found.counts.cached;
    ctx.summary.will_run += found.counts.missing;
    if found.counts.missing > 0 {
        streamed.runs(&probe, found.runs)?;
    }
    Ok(())
}

/// What a report says of the sensors a step reads: evaluated, or assumed unchanged.
fn sensor_note(evaluated: &HashMap<String, Evaluated>, read_sensors: &[&str]) -> String {
    read_sensors
        .iter()
        .map(|s| match evaluated.get(*s) {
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
        .join("; ")
}

/// `--poll-sensors`: run the sensors among `to_run` (the steps of a phase a run would run) and
/// decide what is below them with what they returned. A sensor's readers are in a later
/// phase, so this is before any of them is decided. Nothing is recorded: the values live in
/// `ctx.state` for this prediction only.
async fn poll_streamed_sensors(
    ctx: &mut Prediction<'_>,
    poll: &dyn PollSensors,
) -> Result<(), BarcaError> {
    let Some(streamed) = ctx.stream.take() else {
        return Ok(());
    };
    let result = async {
        for base in streamed.take_polls() {
            let len = streamed.node(&base).expect("polled node").len();
            let mut start = 0;
            while start < len {
                let range = start..(start + streamed.window()).min(len);
                start = range.end;
                if let Some(step) = streamed.poll_step(&base, range.clone())? {
                    evaluate_sensors(ctx, poll, std::slice::from_ref(&step)).await?;
                    let failed = ctx
                        .evaluated
                        .get(&base)
                        .is_some_and(|entry| entry.error.is_some());
                    streamed.save_polled(ctx.state, &base, range, failed)?;
                }
            }
        }
        Ok(())
    }
    .await;
    ctx.stream = Some(streamed);
    result
}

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
    let polled = poll.poll(&sensors, &previous).await?;
    *ctx.poll_seconds += started.elapsed().as_secs_f64();
    for st in &sensors {
        let base = st.step_id.base_id();
        let entry = ctx.evaluated.entry(base.to_string()).or_default();
        for id in ids(st) {
            match polled.get(&id) {
                Some(Ok(found)) => {
                    entry.seconds += found.seconds;
                    entry.changed |= previous.get(&id).map(|(rev, _)| rev) != Some(&found.revision);
                    ctx.state
                        .sensor_outputs
                        .insert(id.clone(), found.revision.clone());
                    // A `partitions_from` source: its consumers are expanded from what it
                    // returned now.
                    if st.keyed.is_source && barca_model::packs::is_file(&found.output.path) {
                        ctx.all_outputs.insert(id, found.output.clone());
                    }
                }
                Some(Err(error)) => {
                    entry.error.get_or_insert_with(|| error.clone());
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
            ctx.state.sensor_output_bases.remove(base);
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
            .map(|step| step.partition_count().max(1))
            .fold(0usize, usize::saturating_add),
        ..exec_plan
    }
}
