//! The sinks at the end of a run: waiting for the publisher, warning about the sinks that are
//! owed, and deleting the keys a dataset sink's asset no longer has.

use super::*;

/// Wait for the run's publisher (`publisher`): every sink the steps prepared is then at its
/// path, or owed. An owed sink fails neither its step nor the run (#1006): it is warned
/// about, reported in the run JSON's `sinks`, and published by the next run.
pub(super) async fn publish_sinks(session: &mut RunSession<'_, '_>) {
    let waiting = session.publisher.waiting();
    let started = Instant::now();
    let cancel = session.started.cancel.clone();
    let cancelled = {
        let drain = session.publisher.drain();
        tokio::pin!(drain);
        let mut progress = tokio::time::interval_at(
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(10),
        );
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break true,
                _ = &mut drain => break false,
                _ = progress.tick(), if waiting > 0 => note(
                    &session.pb,
                    &format!(
                        "[barca] still publishing sinks ({:.0}s)",
                        started.elapsed().as_secs_f64()
                    ),
                ),
            }
        }
    };
    let published = session
        .publisher
        .stop(if cancelled {
            "the run was cancelled before the sink was published"
        } else {
            "the sink publisher stopped before it published the sink"
        })
        .await;
    trace_point!(
        session.started.trace,
        "sinks_published ({} sinks, {waiting} waited for)",
        published.len()
    );
    session.state.results.settle_sinks(published);
    // With what a cache hit's republishing left owed (`republish`).
    warn_owed_sinks(session);
}

/// One warning for the sinks that are owed, and the run JSON's `sinks`.
fn warn_owed_sinks(session: &mut RunSession<'_, '_>) {
    let owed = &session.state.results.owed_sinks;
    let Some(report) = session.state.results.sinks_report() else {
        return;
    };
    let shown: Vec<String> = owed
        .iter()
        .take(3)
        .map(|(node, sink, _)| format!("{node} -> {sink}"))
        .collect();
    note(
        &session.pb,
        &format!(
            "[barca] warning: {} sink{} not published ({}{}): {}; the steps' results are \
             recorded, and the next run publishes the sink{}",
            owed.len(),
            if owed.len() == 1 { "" } else { "s" },
            shown.join(", "),
            if owed.len() > shown.len() {
                ", ..."
            } else {
                ""
            },
            report.error.as_deref().unwrap_or("unknown"),
            if owed.len() == 1 { "" } else { "s" },
        ),
    );
    session.state.sinks = Some(report);
}

/// Delete the keys that assets with a dataset sink no longer have (`barca_engine::dataset_sinks`).
/// Not after a cancelled or broken run: its key sets may be incomplete.
pub(super) async fn prune_dataset_sinks(session: &mut RunSession<'_, '_>) {
    let datasets = std::mem::take(&mut session.state.dataset_keys);
    if datasets.is_empty()
        || session.started.cancel.is_cancelled()
        || session.state.phase_error.is_some()
        || session.state.usage_error.is_some()
        || session.state.transfer_error.is_some()
    {
        return;
    }
    let lines = barca_engine::dataset_sinks::prune(
        datasets,
        session.request.python,
        session.request.cfg.storage_options_json.as_deref(),
        session.request.cfg.sinks.as_setting().as_deref(),
    )
    .await;
    for line in lines {
        note(&session.pb, &line);
    }
}
