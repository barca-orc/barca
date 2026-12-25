//! History command implementation: the run table (filtered as asked), one run in detail, or
//! `--reconcile`.

use barca_service::history_filter::HistoryFilter;

pub(crate) struct HistoryArgs<'a> {
    pub(crate) limit: Option<usize>,
    pub(crate) json: bool,
    pub(crate) fields: Option<&'a [String]>,
    pub(crate) reconcile: Option<&'a str>,
    pub(crate) filter: HistoryFilter,
    /// The interpreter a run in progress is inspected with (`--status running`).
    pub(crate) python: &'a std::path::Path,
}

pub(crate) async fn history_cmd(
    env: Option<&str>,
    args: HistoryArgs<'_>,
) -> Result<(), barca_service::BarcaError> {
    let cfg = barca_service::config::resolve(env)?;
    let (runs, total) = if args.reconcile == Some("all") {
        let (runs, alive) = barca_service::queries::reconcile_all(&cfg).await?;
        barca_service::errln!(
            "[barca] reconciled {} run{} as interrupted{}",
            runs.len(),
            if runs.len() == 1 { "" } else { "s" },
            if alive.is_empty() {
                String::new()
            } else {
                format!(
                    "; left {} with a live owner ({})",
                    alive.len(),
                    alive.join(", ")
                )
            }
        );
        let total = runs.len();
        (runs, total)
    } else if let Some(run_id) = args.reconcile {
        (
            vec![barca_service::queries::reconcile_run(&cfg, run_id).await?],
            1,
        )
    } else {
        barca_service::queries::history(&cfg, args.limit, &args.filter).await?
    };
    // Asked for the runs in progress: each with what it is working on now (#991).
    let now = if args.filter.statuses.iter().any(|s| s == "running")
        && runs.iter().any(|r| r.status == "running")
    {
        barca_service::queries::history_now(&cfg, &runs, args.python).await
    } else {
        Default::default()
    };
    super::emit(barca_service::report::render_history(
        &runs,
        total,
        args.json,
        args.fields,
        &barca_service::report::HistoryExtras::now(now),
    ));
    Ok(())
}

/// `barca history --activity` on this machine: the runs of the last 24 hours, hour by hour.
pub(crate) async fn activity_cmd(
    env: Option<&str>,
    filter: &HistoryFilter,
    json: bool,
) -> Result<(), barca_service::BarcaError> {
    let cfg = barca_service::config::resolve(env)?;
    let activity = barca_service::queries::activity(&cfg, filter).await?;
    super::emit(barca_service::report::render_activity(&activity, json));
    Ok(())
}

/// `barca history RUN_ID` on this machine.
pub(crate) async fn run_detail_cmd(
    env: Option<&str>,
    run_id: &str,
    limit: Option<usize>,
    json: bool,
    select: &str,
    python: &std::path::Path,
) -> Result<(), barca_service::BarcaError> {
    let cfg = barca_service::config::resolve(env)?;
    let detail = barca_service::served::run_detail(&cfg, run_id, limit, python).await?;
    super::emit(barca_service::report::render_run_detail(
        &detail, json, select,
    ));
    Ok(())
}

/// `barca history RUN_ID --keys`: each step and partition key of the run with the stored
/// result it resolved to, a line at a time as they are read.
pub(crate) async fn run_keys_cmd(
    env: Option<&str>,
    run_id: &str,
    node: Option<&str>,
    json: bool,
) -> Result<(), barca_service::BarcaError> {
    use barca_service::resolutions::Line;
    let cfg = barca_service::config::resolve(env)?;
    barca_service::resolutions::visit(&cfg.db_path, run_id, node, |line| {
        if json {
            barca_service::outln!(
                "{}",
                serde_json::to_string(&line).expect("a resolution line is JSON")
            );
            return;
        }
        match line {
            Line::Run(run) if !run.recorded => barca_service::errln!(
                "[barca] run {} ({}) did not record what its cached keys resolved to ({}): \
                 only the steps it computed are listed",
                run.run_id,
                run.status,
                match run.reason {
                    Some("run_not_successful") => "it did not succeed",
                    _ =>
                        "it ran on an older barca, against a server's ledger, or its record \
                          was trimmed",
                }
            ),
            Line::Run(_) => {}
            // A `?` after the status: the key is listed from the node's recorded results,
            // and may not have been one of the run's (the node's line says why).
            Line::Key(key) => barca_service::outln!(
                "{}  {}{}  {}  {}",
                key.node_id,
                key.status,
                if key.exact { "" } else { "?" },
                key.run_hash
                    .as_deref()
                    .map_or("-", |hash| hash.get(..12).unwrap_or(hash)),
                key.artifact.as_deref().unwrap_or("-")
            ),
            Line::Node(node) => {
                let also = |count: u64, what: &str| {
                    if count > 0 {
                        format!(", {count} {what}")
                    } else {
                        String::new()
                    }
                };
                barca_service::errln!(
                    "[barca] {}: {} computed, {} cached{}{}{}{}",
                    node.node,
                    node.computed,
                    node.cached,
                    also(node.skipped, "skipped"),
                    also(node.failed, "failed"),
                    also(
                        node.unknown,
                        "unknown (which result they resolved to is no longer in the history)"
                    ),
                    if node.listed != node.expected {
                        format!(
                            "; the run had {} keys and {} are listed{}",
                            node.expected,
                            node.listed,
                            if node.keys == "counted" {
                                ": the run recorded how many keys the node had and not which, \
                                 so a key that left the node's partitions before the run is \
                                 listed with its last result (the lines marked `?`)"
                            } else {
                                ""
                            }
                        )
                    } else {
                        String::new()
                    }
                )
            }
        }
    })
    .await
}
