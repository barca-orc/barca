//! Execute command implementation.

use crate::args::OutputMode;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn explain_cmd(
    cfg: &barca_service::config::ResolvedConfig,
    targets: &[String],
    file_args: &[String],
    python: &std::path::Path,
    policy: barca_service::cache::CachePolicy,
    label: &str,
    mode: OutputMode,
    fields: Option<&[String]>,
    partition: Option<&barca_service::selection::PartitionSelection>,
    batch: &barca_service::batch::BatchOverride,
    poll_sensors: bool,
) -> Result<(), barca_service::BarcaError> {
    let result = if poll_sensors {
        barca_service::queries::explain_polled(
            cfg,
            targets,
            file_args,
            python,
            policy,
            label,
            partition,
            batch,
            cancel_on_ctrl_c(),
        )
        .await?
    } else {
        barca_service::queries::explain(
            cfg, targets, file_args, python, policy, label, partition, batch,
        )
        .await?
    };
    super::emit(barca_service::report::render_explain(
        &result,
        label,
        mode.into(),
        fields,
    ));
    // A sensor that failed when evaluated: the prediction is printed, with what it could not
    // decide, and the command ends as a failed step does (exit 1).
    match result.sensors.as_ref().and_then(|s| s.first_failure()) {
        Some((node, message)) => Err(barca_service::BarcaError::WorkerFailed(Box::new(
            barca_service::FailedStep {
                node: node.to_string(),
                message: message.to_string(),
                phase: None,
                artifact_dir: None,
                run: None,
            },
        ))),
        None => Ok(()),
    }
}

/// Print a multi-target run (`barca get|run a,b`) and exit 1 if any target failed.
///
/// JSON: the run fields of a single-target run without `final_output`, plus `targets`, keyed by
/// target name in the order given: `{"status": "success", "final_output": ...}` or
/// `{"status": "failed", "failed_node": ..., "error": ...}`.
/// Print a multi-target result. When any target failed this returns the first failure as a
/// step failure (exit 1, and the error envelope on stderr), after the full result was printed.
pub(crate) async fn print_multi(
    result: &barca_service::results::MultiResult,
    mode: OutputMode,
    verb: &str,
    fields: Option<&[String]>,
    sql_only: bool,
    cfg: &barca_service::config::ResolvedConfig,
    python: &std::path::Path,
) -> Result<(), barca_service::BarcaError> {
    let mut values = Vec::with_capacity(result.targets.len());
    for (_, target) in &result.targets {
        if sql_only {
            values.push(barca_service::values::graph_artifacts(
                target.final_output.as_ref(),
                target.partitions.as_deref(),
                target.key_summary.as_ref(),
            ));
            continue;
        }
        values.push(
            barca_service::values::task_output(
                python,
                cfg,
                target.final_output.as_ref(),
                target.partitions.as_deref(),
                target.key_summary.as_ref(),
            )
            .await,
        );
    }
    super::emit(barca_service::report::render_multi(
        result,
        &values,
        mode.into(),
        verb,
        fields,
    ));
    match barca_service::report::first_multi_failure(result) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// On a failed run in JSON mode, still print the one-line result on stdout so agents need not
/// parse stderr: `status: "failed"`, the failing step and its error, and what ran before it.
/// The error itself still goes to stderr as the envelope.
pub(crate) fn print_failed_run(err: &barca_service::BarcaError, mode: OutputMode) {
    super::emit(barca_service::report::render_failed_run(err, mode.into()));
}

/// The run's stop signals, driven by Ctrl-C (SIGINT) and by SIGTERM, which is what a
/// supervisor, a CI runner's timeout or `docker stop` sends. Both mean the same. The first
/// one cancels the run: its workers and transfers are stopped and it is recorded as
/// `cancelled` instead of lingering as `running`, then it wraps up (it shares its record, for
/// a bounded time). A second one, of either kind, abandons the wrap-up. Every signal counts,
/// whether the terminal sent it to the whole job or something sent it to barca alone.
///
/// The handlers are installed here, before the run starts. SIGTERM used to keep its default
/// action: the process died at once, its workers were left to notice, and the run stayed
/// `running` until a later command reported it `interrupted`. As process 1 of a container
/// (`docker run image barca get`) the kernel discarded the signal instead, because process 1
/// only receives signals it has a handler for (#289).
pub(crate) fn cancel_on_ctrl_c() -> barca_service::interrupt::Interrupt {
    use tokio::signal::unix::{SignalKind, signal};
    let interrupt = barca_service::interrupt::Interrupt::new();
    for kind in [SignalKind::interrupt(), SignalKind::terminate()] {
        let Ok(mut stream) = signal(kind) else {
            continue;
        };
        let seen = interrupt.clone();
        tokio::spawn(async move {
            while stream.recv().await.is_some() {
                seen.interrupt();
            }
        });
    }
    interrupt
}

/// Drain streamed events through completion; stdout remains exclusively the command result.
pub(crate) fn user_logs(
    show: bool,
) -> (
    tokio::sync::mpsc::UnboundedSender<barca_service::RunEvent>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            // A step's stderr already reached this stderr from the worker, as it was written.
            if show
                && let barca_service::RunEvent::Log {
                    node_id,
                    line,
                    stream: barca_service::LogStream::Stdout,
                    ..
                } = event
            {
                barca_service::errln!("[{node_id}] {line}");
            }
        }
    });
    (tx, task)
}
