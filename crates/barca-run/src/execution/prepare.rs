//! Preparing a run: the plan, the targets it computes and those blocked on a Manual node, the
//! existing cache and the pins the run holds.

use super::*;
use std::collections::HashSet;

pub(super) struct Prepared {
    pub(super) user_pins: std::sync::Arc<barca_store::pins::Snapshot>,
    pub(super) dag: std::sync::Arc<Dag>,
    pub(super) targets: Vec<(String, String)>,
    pub(super) job_name: String,
    pub(super) keep_going: bool,
    pub(super) target_label: Option<String>,
    pub(super) pool_size: usize,
    pub(super) sensor_pool: usize,
    /// The capacity the run's steps share (#436).
    pub(super) capacity: usize,
    pub(super) exec_plan: ExecutionPlan,
    pub(super) plan_warnings: Vec<barca_compile::warnings::PlanWarning>,
    /// `Manual` nodes read as they are (RFC-0008), by id.
    pub(super) pinned: HashMap<String, barca_decide::freshness::Pin>,
    /// Under a tick: the targets that read a `Manual` node that has never been computed.
    pub(super) blocked: Vec<(String, TargetOutcome)>,
    /// Under a tick: the paused nodes (`barca_store::pauses`); a blocked target whose `failed_node`
    /// is one of them was skipped because it is paused.
    pub(super) paused: HashSet<String>,
    /// `--partition`: what the selection narrowed and skipped.
    pub(super) narrowing: Option<barca_compile::selection::Narrowing>,
}

/// The step reports of a tick's targets blocked on a `Manual` node that has never been
/// computed: `skipped`, reason `blocked`, the detail naming the `Manual` node.
/// A target skipped because it (or a never-computed node it reads) is paused has reason `paused`.
pub(super) fn blocked_steps(
    dag: &Dag,
    blocked: &[(String, TargetOutcome)],
    paused: &HashSet<String>,
) -> Vec<StepReport> {
    blocked
        .iter()
        .map(|(id, outcome)| StepReport {
            id: id.clone(),
            kind: kind_str(dag.get_node(id).map(|n| n.kind())),
            status: Some(StepStatus::Skipped.to_string()),
            reason: Some(
                if outcome
                    .failed_node
                    .as_ref()
                    .is_some_and(|n| paused.contains(n))
                {
                    "paused".to_string()
                } else {
                    StepStatus::Blocked.to_string()
                },
            ),
            detail: outcome.error.clone(),
            ..Default::default()
        })
        .collect()
}

/// Load the graph of a run started from files with the frontend's loader, on the blocking
/// pool, with cancellation reaching its resolver subprocesses.
async fn load_dag(
    load: LoadDag,
    file_args: &[String],
    python: &std::path::Path,
    until: barca_model::process::Until<'_>,
) -> Result<Dag, BarcaError> {
    let files = file_args.to_vec();
    let py = python.to_path_buf();
    let cancel = until.cancel.cloned();
    let deadline = until.deadline;
    tokio::task::spawn_blocking(move || {
        load(
            &files,
            &py,
            barca_model::process::Until {
                cancel: cancel.as_ref(),
                deadline,
            },
        )
    })
    .await
    .map_err(|e| BarcaError::Other(format!("DAG analysis task failed: {e}")))?
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_run(
    supplied_dag: Option<std::sync::Arc<Dag>>,
    request: &ExecuteRequest<'_>,
    trace: impl Fn(&str),
) -> Result<Prepared, BarcaError> {
    let (target_names, file_args, python, policy, command_label, partition) = (
        request.target_names,
        request.file_args,
        request.python,
        &request.policy,
        request.command_label,
        request.partition.as_ref(),
    );
    let dag = match supplied_dag {
        Some(dag) => dag,
        None => std::sync::Arc::new(
            load_dag(
                request.frontend.load,
                file_args,
                python,
                barca_model::process::Until::cancelled(&request.interrupt.cancel),
            )
            .await?,
        ),
    };
    // The run's sinks mode (`--sinks`, #1389) takes effect here and nowhere else: from this
    // point every reader of a node's sinks sees the paths this run writes.
    // A directory the run cannot redirect under is a usage error here, before any step.
    request.cfg.sinks.check(&dag, &request.cfg.project_root)?;
    // Not said of an evaluation: its sinks are off by what it is, not by a setting.
    if !request.options.is_evaluation()
        && let Some(line) = request.cfg.sinks.run_line(request.cfg.sinks_source, &dag)
    {
        barca_model::run_line!(Always, "{line}");
    }
    let dag = match request.cfg.sinks.applied(&dag) {
        Some(applied) => std::sync::Arc::new(applied),
        None => dag,
    };
    trace("dag_built");

    // A tick's targets are its scheduled node and the `Always` nodes below it, of any kind.
    let resolve_as = if request.rules.tick.is_some() {
        ""
    } else {
        command_label
    };
    let mut targets = resolve_targets(&dag, target_names, resolve_as)?;
    let Planned {
        user_pins,
        cone,
        pinned,
        blocked,
        paused,
    } = pin_manual(
        &dag,
        &mut targets,
        request.cfg,
        policy,
        &request.rules,
        file_args,
        &request.options.given,
    )
    .await?;
    let cone: Option<Vec<String>> = cone.map(|c| c.into_iter().map(str::to_string).collect());
    // Destination holds suppress worker writes, cached republishing and dataset
    // pruning alike. Keep the declarations for the existing cache identity.
    let mut dag = dag;
    let held: HashSet<_> = paused
        .iter()
        .filter_map(|id| id.strip_prefix("sink="))
        .collect();
    let server = request.options.host.server_owned();
    if paused.contains("*")
        || !held.is_empty()
        || (!server
            && dag
                .graph
                .node_weights()
                .any(|n| n.decl.sinks.iter().any(|s| s.server_only)))
    {
        for node in std::sync::Arc::make_mut(&mut dag).graph.node_weights_mut() {
            let decl = &mut node.decl;
            if decl.sinks.is_empty() {
                continue;
            }
            let keep = |s: &barca_model::SinkDecl| {
                (server || !s.server_only)
                    && !paused.contains("*")
                    && !held.contains(s.declared.as_deref().unwrap_or(&s.path))
            };
            if !decl.sinks.iter().all(keep) {
                if decl.declared_sinks.is_none() {
                    decl.declared_sinks = Some(decl.sinks.clone().into_vec().into_boxed_slice());
                }
                decl.sinks.retain(|s| keep(s));
            }
        }
    }
    let target_ids: Vec<&str> = targets.iter().map(|(_, id)| id.as_str()).collect();
    // A tick reports as its scheduled node's job, as a skipped tick does.
    let job_name = match &request.rules.tick {
        Some(scheduled) => scheduled.clone(),
        None => canonical_job(&target_ids),
    };
    if command_label == "get"
        && target_ids.is_empty()
        && let Some(note) = skipped_tasks_note(&dag, file_args)
    {
        barca_model::run_line!(Always, "{note}");
    }
    // Several targets: a step failure stops only what depends on it, so every target that can
    // still run does (one run reports every failure). One target keeps the stop-at-first-failure
    // behavior: nothing else in its cone could produce its value.
    let keep_going = targets.len() > 1;
    // For the run record: the targets as given, comma-separated.
    let target_label: Option<String> = (!targets.is_empty()).then(|| {
        targets
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(",")
    });

    let sizing = sizing_for(
        request.cfg,
        request
            .options
            .host
            .shared_capacity()
            .map(|s| (s.total as usize, s.source)),
    );
    let pool_size = sizing.pool_size;
    let config = ResourceConfig {
        pool_size,
        concurrency_groups: HashMap::new(),
    };
    // What the selected keys of the targets read whole keeps every key (#1390).
    let scoped = partition.map(|selection| selection.scoped_to(&dag, &target_ids));
    let requested = partition;
    let partition = scoped.as_ref();
    let mut exec_plan = match &cone {
        Some(cone) => {
            let cone: Vec<&str> = cone.iter().map(String::as_str).collect();
            barca_compile::planner::plan_for_nodes(&dag, &cone, &config, partition)
        }
        None => plan_for_targets(&dag, &target_ids, &config, command_label, partition),
    };
    let narrowing = match partition {
        Some(selection) => Some(selection.apply(&dag, &mut exec_plan, &target_ids)?),
        None => None,
    };
    barca_store::pins::prune_partition_inputs(&dag, &mut exec_plan, &target_ids, &user_pins)?;
    trace("planned");

    if let CachePolicy::RefreshSelective { names, .. } = policy {
        let planned: Option<Vec<&str>> = cone
            .as_ref()
            .map(|c| c.iter().map(String::as_str).collect());
        validate_refresh_names(
            &dag,
            &target_ids,
            names,
            command_label == "get",
            planned.as_deref(),
        )?;
        if let Some(n) = &narrowing {
            n.check_refresh(names)?;
        }
    }
    if let Some(note) = narrowing.as_ref().and_then(|n| n.note()) {
        barca_model::run_line!(Always, "{note}");
    }
    // Steps outside the selection run only under --with-upstream: without it they must all
    // be cache hits, which the dry run's prediction of this request decides (a usage error
    // naming the flag otherwise), before anything of the run starts.
    if let (Some(n), Some(requested)) = (&narrowing, requested)
        && !n.upstream.is_empty()
    {
        if !requested.with_upstream {
            barca_decide::predict::check_upstream_cached(
                &dag,
                request.cfg,
                target_names,
                policy.clone(),
                command_label,
                requested,
                &request.rules,
                file_args,
            )
            .await?;
        }
        if let Some(note) = n.upstream_note() {
            barca_model::run_line!(Always, "{note}");
        }
    }
    // A planned step whose file imports a helper that does not parse cannot run (#550).
    dag.check_imports(exec_plan.step_ids())?;
    // Nor can a step of a runtime this run will not have (#1205): refused here, with the
    // plan in hand and nothing of the run started or recorded.
    super::workers::refuse_other_runtimes(&exec_plan)?;
    // Plan-time warnings for the steps this command planned, before anything runs.
    let plan_warnings = barca_compile::warnings::for_plan(&dag, &exec_plan);
    barca_compile::warnings::print(&plan_warnings);
    let capacity = sizing.capacity;
    warn_over_capacity(
        &planned_weights(&exec_plan),
        capacity,
        sizing.capacity_source,
    );
    if let Some(shared) = request.options.host.shared_capacity() {
        warn_over_capacity(
            &planned_weights(&exec_plan),
            shared.total as usize,
            shared.source,
        );
    }

    Ok(Prepared {
        user_pins,
        dag,
        targets,
        job_name,
        keep_going,
        target_label,
        pool_size,
        sensor_pool: sizing.sensor_pool,
        capacity,
        exec_plan,
        plan_warnings,
        pinned,
        blocked,
        paused,
        narrowing,
    })
}
