//! Run command implementation.

use super::execute::{cancel_on_ctrl_c, explain_cmd, print_failed_run, print_multi};
use crate::args::OutputMode;
use std::path::PathBuf;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_cmd(
    env: Option<&str>,
    targets: Vec<String>,
    files: Vec<PathBuf>,
    python: &std::path::Path,
    policy: barca_service::cache::CachePolicy,
    dry_run: bool,
    poll_sensors: bool,
    mode: OutputMode,
    agent: bool,
    fields: Option<&[String]>,
    ledger: Option<barca_service::ledger::Ledger>,
    partition: Option<barca_service::selection::PartitionSelection>,
    batch: barca_service::batch::BatchOverride,
    allow_paused: bool,
    sinks: Option<String>,
) -> Result<(), barca_service::BarcaError> {
    let mut cfg = barca_service::config::resolve(env)?;
    cfg.sinks_flag(sinks.as_deref())?;
    // The configured server's ledger, unless --local (RFC-0007 section 4.1).
    cfg.ledger = ledger.map(barca_service::ledger::Ledger::attach);
    // The server backs up the ledger; this machine backs up nothing (barca docs server-mode).
    cfg.as_server_client();
    if let Some(line) = cfg.startup_line() {
        barca_service::errln!("{line}");
    }
    let file_args: Vec<String> = files.iter().map(|p| p.display().to_string()).collect();
    if dry_run {
        return explain_cmd(
            &cfg,
            &targets,
            &file_args,
            python,
            policy,
            "run",
            mode,
            fields,
            partition.as_ref(),
            &batch,
            poll_sensors,
        )
        .await;
    }
    if !allow_paused {
        barca_service::pauses::check_request(&cfg.db_path, &targets).await?;
    }
    let (events, log_task) = super::execute::user_logs(!matches!(mode, OutputMode::Json));
    if targets.len() > 1 {
        let result = barca_service::commands::run_many_streaming(
            &cfg,
            &targets,
            &file_args,
            python,
            policy,
            agent,
            cancel_on_ctrl_c(),
            Some(events),
            partition,
            batch.clone(),
        )
        .await;
        let _ = log_task.await;
        let result = result?;
        return print_multi(&result, mode, "ran", fields, false, &cfg, python).await;
    }
    let target = targets.into_iter().next().unwrap_or_default();
    let result = barca_service::commands::run_streaming(
        &cfg,
        &target,
        &file_args,
        python,
        policy,
        agent,
        cancel_on_ctrl_c(),
        Some(events),
        partition,
        batch,
    )
    .await;
    let _ = log_task.await;
    let result = result.inspect_err(|e| print_failed_run(e, mode))?;
    let output = barca_service::values::task_output(
        python,
        &cfg,
        result.final_output.as_ref(),
        result.partitions.as_deref(),
        result.key_summary.as_ref(),
    )
    .await;
    super::emit(barca_service::report::render_run(
        &result,
        &target,
        output,
        mode.into(),
        fields,
    ));
    Ok(())
}
