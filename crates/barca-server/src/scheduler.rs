//! Cron scheduler — the background task that gives `Freshness::Schedule(...)` teeth.
//!
//! `barca serve` parses `@asset(freshness=Schedule("0 5 * * *"))` into
//! `Freshness::Schedule(CronExpr)`, but nothing in the executor ever acts on it.
//! This module closes that gap: at startup it enumerates every scheduled node, and
//! then on each live cron match it triggers a run through the same
//! [`crate::runs`] run pool the HTTP `/run` endpoints use — so scheduled
//! runs are bounded the same way and land in the `runs` history table for free.
//! A scheduled task reuses cached upstream assets; `POST /run/{task}` does not.
//!
//! A tick is one run (RFC-0008): the scheduled node and every `Always` node below it or below
//! an unscheduled sensor the run polls ([`barca_service::freshness::tick_targets`]), a `Manual`
//! node read as it is. A job whose ticks failed `max_failures` times in a row is skipped and
//! reported `failing` until a node it failed on (or an input of one, or the scheduled node)
//! succeeds in another run.
//!
//! Semantics: cron is evaluated in the configured timezone (`--timezone`, local
//! by default). On startup a job fires once if a tick elapsed while the daemon
//! was down (catch-up), then fires on each live cron match. Last-fired times are
//! persisted so catch-up survives restarts; runs execute through the bounded run
//! pool and are visible via `GET /schedule`.
//!
//! The loop, catch-up and the `/schedule` registry are here; which jobs a tick fires or skips
//! is [`tick`], and the failing rule with the per-job bookkeeping is [`failures`].

use crate::runs;
use crate::state::AppState;
use crate::views::JobStatus;
use barca_service::schedule::ScheduledJob;
pub(crate) use barca_service::schedule::Zone;
use barca_service::{NodeKind, db};
use chrono::{DateTime, FixedOffset};
use std::sync::atomic::Ordering;

mod failures;
#[cfg(test)]
mod tests;
mod tick;

use failures::*;
use tick::*;

/// Note a skipped tick of `job` at `epoch`: the line on stderr, the `/schedule` entry, and a
/// `barca.run` span with status `skipped` when telemetry is on. `handle` is the run still in
/// flight; `None` for a paused job.
fn record_skip(
    book: &mut Bookkeeping,
    job: &ScheduledJob,
    handle: Option<&str>,
    epoch: i64,
    what: &str,
) {
    let (reason, line) = match handle {
        Some(handle) => (
            "in_flight",
            format!(
                "[barca] {what} {} skipped — run {handle} of the same node still in flight",
                job.id
            ),
        ),
        None => (
            "paused",
            format!("[barca] {what} {} skipped — the schedule is paused", job.id),
        ),
    };
    barca_service::jsonlog::line(barca_service::jsonlog::Level::Warning, Some(&job.id), &line);
    book.last_skip
        .insert(job.id.clone(), (epoch, reason, handle.map(str::to_string)));
    let report = skip_report(job, reason, handle, epoch);
    tokio::spawn(async move {
        let integrations = barca_service::telemetry::configured();
        if !integrations.is_empty() {
            // A skipped tick is not an outcome of the job: no history to read.
            let history = barca_service::telemetry::JobHistory::none();
            barca_service::telemetry::export(&integrations, &report, &history).await;
        }
    });
}

/// The `barca.run` report for a skipped tick: no steps, no duration, status `skipped`, its
/// reason (`in_flight` or `paused`) and the handle of the run that was in flight. It gets an
/// id of its own, so it is a trace of its own.
fn skip_report(
    job: &ScheduledJob,
    reason: &str,
    handle: Option<&str>,
    epoch: i64,
) -> barca_service::telemetry::RunReport {
    barca_service::telemetry::RunReport {
        run_id: db::generate_run_id(),
        command: match job.kind {
            NodeKind::Task => "run",
            NodeKind::Asset | NodeKind::Sensor => "get",
        }
        .to_string(),
        target: Some(job.id.clone()),
        job: job.id.clone(),
        env: None,
        targets: vec![barca_service::telemetry::short_name(&job.id).to_string()],
        files: Vec::new(),
        status: "skipped".to_string(),
        reason: Some(reason.to_string()),
        in_flight_run: handle.map(str::to_string),
        start_unix_ns: u64::try_from(epoch)
            .unwrap_or(0)
            .saturating_mul(1_000_000_000),
        duration_ns: 0,
        steps_total: 0,
        steps_executed: 0,
        steps_cached: 0,
        steps: Vec::new(),
        trigger: barca_service::outcome::Trigger::schedule(&job.id, epoch),
    }
}

/// Trigger the run for the tick of a due job at `epoch`: its node and the `Always` nodes below
/// it and below the unscheduled sensors the run polls, in one run under `run_id`. Returns the
/// run id: the run joins the queue (`None` when it could not be recorded there; the error is
/// printed).
///
/// A tick brings the nodes up to date, it does not force them: sensors upstream are polled,
/// anything whose inputs changed is recomputed, and an asset whose inputs did not change is
/// served from cache. The scheduled task itself always runs; a task below it fires only when
/// it is out of date. The run's command follows the scheduled node's kind: `run` for a task,
/// `get` for an asset or sensor.
async fn trigger(
    state: &AppState,
    job: &ScheduledJob,
    epoch: i64,
    run_id: String,
) -> Result<String, barca_service::BarcaError> {
    let command = match job.kind {
        NodeKind::Task => barca_service::outcome::RunCommand::Run,
        NodeKind::Asset | NodeKind::Sensor => barca_service::outcome::RunCommand::Get,
    };
    let targets = job.targets();
    runs::start_as(
        state.clone(),
        run_id,
        runs::RunSpec {
            command,
            targets: targets.clone(),
            nodes: targets,
            files: Vec::new(),
            policy: barca_service::cache::CachePolicy::CacheAware,
            trigger: barca_service::outcome::Trigger::schedule(&job.id, epoch),
            values: false,
            partition: None,
            batch: job.batch.iter().cloned().collect(),
            rules: barca_service::freshness::RunRules::tick(&job.id),
            timeout: job.timeout_seconds,
            kill_requeues: 0,
            queue: Default::default(),
            graphs: Default::default(),
            evaluation: None,
        },
    )
    .await
    .map_err(|e| match e {
        crate::error::ApiError::Barca(error) => error,
        other => barca_service::BarcaError::Other(other.parts().1.error),
    })
}

/// Admission commits the fired tick, queue row and restart cursor together.
async fn fire(
    state: &AppState,
    job: &ScheduledJob,
    epoch: i64,
) -> Result<String, barca_service::BarcaError> {
    let progress = &state.scheduling.progress;
    let handle = progress
        .bounded("trigger", trigger(state, job, epoch, db::generate_run_id()))
        .await??;
    progress.enqueued();
    Ok(handle)
}

/// Catch-up at startup, as of `now`: fire once each job whose scheduled tick elapsed while
/// the server was down, however many ticks that was, and move its last-fired record to `now`.
/// A job with no record is anchored to `now` and does not run (no stampede on first launch).
/// A job whose node already has a run in flight (one started over HTTP while the server was
/// loading, or a CLI run on the same project) is skipped like a tick, and its last-fired record still moves to `now`.
///
/// `now` is a parameter so a restart across a tick can be tested with fixed times, and `cli`
/// ([`db::alive_running_runs`]) so a CLI run can be given without another process.
async fn catch_up(
    state: &AppState,
    cli: &[db::AliveRun],
    jobs: &[ScheduledJob],
    zone: &Zone,
    now: &DateTime<FixedOffset>,
    db_path: &str,
) -> Result<Bookkeeping, barca_service::BarcaError> {
    let progress = &state.scheduling.progress;
    let mut saved = progress
        .startup("schedule_state", || db::get_schedule_state(db_path))
        .await?;
    if saved.values().any(|cursor| *cursor > now.timestamp()) {
        barca_service::errln!(
            "[barca] clamping future schedule cursors to startup time {}",
            now.timestamp()
        );
        progress
            .startup("clamp_schedule_cursors", || {
                db::clamp_schedule_cursors(db_path, now.timestamp())
            })
            .await?;
        for cursor in saved.values_mut() {
            *cursor = (*cursor).min(now.timestamp());
        }
    }
    let pauses = progress
        .startup("schedule_pauses", || db::get_schedule_pauses(db_path))
        .await?;
    let mut book = Bookkeeping {
        last_fired: saved.clone(),
        failures: progress
            .startup("schedule_failures", || db::get_schedule_failures(db_path))
            .await?,
        ..Bookkeeping::default()
    };
    for job in jobs {
        match saved.get(&job.id) {
            Some(&last_epoch) => {
                // Ticks skipped while a pause was on are not caught up: a pause that has
                // ended counts from when it ended.
                let pause = pauses.get(&job.id);
                let paused_now = pause.is_some_and(|p| p.until.is_none_or(|u| u > now.timestamp()));
                let since = match pause.and_then(|p| p.until) {
                    Some(until) if !paused_now => last_epoch.max(until),
                    _ => last_epoch,
                };
                if let Some(slot) = barca_service::schedule::prev_fire(
                    &job.cron,
                    zone,
                    now.with_timezone(&chrono::Utc),
                ) && slot.timestamp() > since
                {
                    state.scheduling.progress.due(slot.timestamp());
                    if !paused_now && book.failures(job) >= job.max_failures {
                        let failures = book.failures.get(&job.id).cloned().unwrap_or_default();
                        if failing_reset(state, job, &failures, db_path).await {
                            book.failures.remove(&job.id);
                            persist_failures(db_path, &job.id, &db::ScheduleFailures::default())
                                .await;
                        }
                    }
                    if paused_now {
                        record_skip(&mut book, job, None, now.timestamp(), "catch-up run");
                        record_tick(
                            db_path,
                            job,
                            now.timestamp(),
                            db::TickDecision::Paused,
                            None,
                        )
                        .await;
                    } else if book.failures(job) >= job.max_failures {
                        record_tick(
                            db_path,
                            job,
                            now.timestamp(),
                            db::TickDecision::Failing,
                            None,
                        )
                        .await;
                        barca_service::jsonlog::line(
                            barca_service::jsonlog::Level::Warning,
                            Some(&job.id),
                            &format!(
                                "[barca] catch-up run {} skipped — failing ({} consecutive failed ticks)",
                                job.id,
                                book.failures(job)
                            ),
                        );
                    } else if let Some(handle) = any_run_in_flight_for(state, cli, job) {
                        record_skip(
                            &mut book,
                            job,
                            Some(&handle),
                            now.timestamp(),
                            "catch-up run",
                        );
                        record_tick(
                            db_path,
                            job,
                            now.timestamp(),
                            db::TickDecision::Skipped,
                            Some(&handle),
                        )
                        .await;
                    } else {
                        let handle = progress
                            .startup("trigger", || {
                                trigger(state, job, now.timestamp(), db::generate_run_id())
                            })
                            .await?;
                        progress.enqueued();
                        barca_service::jsonlog::line(
                            barca_service::jsonlog::Level::Info,
                            Some(&job.id),
                            &format!("[barca] catch-up run {} → {handle}", job.id),
                        );
                        book.accepted(job, handle);
                    }
                    book.last_fired.insert(job.id.clone(), now.timestamp());
                    progress
                        .startup("persist_fired", || {
                            db::upsert_schedule_state(db_path, &job.id, now.timestamp())
                        })
                        .await?;
                }
            }
            None => {
                book.last_fired.insert(job.id.clone(), now.timestamp());
                progress
                    .startup("persist_fired", || {
                        db::upsert_schedule_state(db_path, &job.id, now.timestamp())
                    })
                    .await?;
            }
        }
    }
    Ok(book)
}

/// How often the scheduler trims the tick record by age across every schedule
/// ([`db::trim_ticks`]): the ticks of a schedule that no longer fires.
const TICK_TRIM_EVERY_SECONDS: i64 = 3600;
use crate::scheduler_progress::METADATA_WAIT;

async fn metadata<T>(
    name: &str,
    work: impl Future<Output = Result<T, barca_service::BarcaError>>,
) -> Result<T, barca_service::BarcaError> {
    tokio::time::timeout(METADATA_WAIT, work)
        .await
        .map_err(|_| barca_service::BarcaError::Db(format!("timed out waiting for {name}")))?
}

/// Record what the scheduler decided for `job`'s tick at `epoch` (#960): values it holds, one
/// write, no read. Best-effort: a failed write is logged and does not fail the tick.
async fn record_tick(
    db_path: &str,
    job: &ScheduledJob,
    epoch: i64,
    action: db::TickDecision,
    other: Option<&str>,
) {
    let (skipped_for, run_id) = match action {
        db::TickDecision::Skipped => (other, None),
        db::TickDecision::Fired => (None, other),
        db::TickDecision::Paused | db::TickDecision::Failing => (None, None),
    };
    let tick = db::NewTick {
        schedule_id: &job.id,
        scheduled_at: epoch,
        action,
        skipped_for,
        run_id,
    };
    if let Err(e) = metadata("record_tick", db::record_tick(db_path, tick)).await {
        barca_service::errln!("[barca] tick record write failed for {}: {e}", job.id);
    }
}

/// Trim the tick record by age when the last trim is [`TICK_TRIM_EVERY_SECONDS`] old.
async fn trim_ticks(db_path: &str, book: &mut Bookkeeping, epoch: i64) {
    if epoch - book.ticks_trimmed_at < TICK_TRIM_EVERY_SECONDS {
        return;
    }
    book.ticks_trimmed_at = epoch;
    if let Err(e) = metadata("trim_ticks", db::trim_ticks(db_path, epoch)).await {
        barca_service::errln!("[barca] tick record trim failed: {e}");
    }
}

/// Publish the current job set with its last-skip and failure bookkeeping into shared state
/// for `GET /schedule` to read.
fn publish_registry(state: &AppState, jobs: &[ScheduledJob], book: &Bookkeeping) {
    let snapshot: Vec<JobStatus> = jobs
        .iter()
        .map(|j| {
            let skip = book.last_skip.get(&j.id);
            JobStatus {
                id: j.id.clone(),
                cron: j.cron_str.clone(),
                kind: j.kind,
                last_skipped: skip.map(|(at, _, _)| *at),
                skipped_for: skip.and_then(|(_, _, handle)| handle.clone()),
                skip_reason: skip.map(|(_, reason, _)| *reason),
                failures: book.failures(j),
                max_failures: j.max_failures,
            }
        })
        .collect();
    if let Ok(mut w) = state.scheduling.jobs.write() {
        *w = snapshot;
    }
}

/// How long the scheduler uses jobs read from a graph whose files changed while it was
/// loading before it reads them again.
const UNSETTLED_REREAD: std::time::Duration = std::time::Duration::from_secs(5);

/// Re-run static analysis to enumerate scheduled jobs. The parse itself runs
/// on the blocking pool inside `barca_service::queries::list_assets`.
///
/// With whether the jobs are the graph's to keep: `false` when a file the graph was loaded
/// from changed while it was loading (`crate::sources::Graph::settled`). The jobs are used
/// for [`UNSETTLED_REREAD`] and then read again. `Err` with the message when the load failed.
async fn reload_jobs(state: &AppState) -> Result<(Vec<ScheduledJob>, bool), String> {
    let graph = state.reads.sources.loaded_graph().await;
    let graph = graph.map_err(|error| error.to_string())?;
    Ok((
        barca_service::schedule::jobs_from_dag(&graph.dag),
        graph.settled,
    ))
}

/// The jobs a read gave ([`reload_jobs`]), `None` when it failed.
///
/// A load that fails says nothing about the schedule: the scheduler keeps the `kept` jobs it
/// has and reads again after [`UNSETTLED_REREAD`], as for a graph that is not one to keep.
/// A failed read gave no jobs, to keep, before (#1362): a server without `--watch` whose
/// startup load was of files that were changing, and whose read five seconds later failed,
/// dropped every job and never read again. The failure is printed once for as long as it
/// stays the same (`failure` is the last one).
fn jobs_read(
    read: Result<(Vec<ScheduledJob>, bool), String>,
    kept: usize,
    failure: &mut Option<String>,
) -> Option<(Vec<ScheduledJob>, bool)> {
    match read {
        Ok(read) => {
            *failure = None;
            Some(read)
        }
        Err(error) => {
            if failure.as_ref() != Some(&error) {
                barca_service::errln!(
                    "[barca] scheduler load failed: {error}; keeping {kept} job(s) and reading \
                     again every {} s",
                    UNSETTLED_REREAD.as_secs()
                );
                *failure = Some(error);
            }
            None
        }
    }
}

/// How many nodes of each kind are scheduled, in words: `1 task`, `2 assets and 1 task`,
/// `1 asset, 2 sensors and 1 task`. Kinds are listed in the order asset, sensor, task.
fn count_by_kind(jobs: &[ScheduledJob]) -> String {
    let parts: Vec<String> = [
        (NodeKind::Asset, "asset"),
        (NodeKind::Sensor, "sensor"),
        (NodeKind::Task, "task"),
    ]
    .into_iter()
    .filter_map(|(kind, word)| {
        let n = jobs.iter().filter(|j| j.kind == kind).count();
        (n > 0).then(|| format!("{n} {word}{}", if n == 1 { "" } else { "s" }))
    })
    .collect();
    match parts.as_slice() {
        [] => "0 nodes".to_string(),
        [one] => one.clone(),
        [head @ .., last] => format!("{} and {last}", head.join(", ")),
    }
}

/// Log the current schedule and each job's next fire time.
fn log_schedule(jobs: &[ScheduledJob], zone: &Zone) {
    if jobs.is_empty() {
        barca_service::errln!("[barca] no scheduled nodes yet (watching for changes)");
        return;
    }
    barca_service::errln!("[barca] scheduling {}:", count_by_kind(jobs));
    let now = chrono::Utc::now();
    for job in jobs {
        let next = barca_service::schedule::next_fire(&job.cron, zone, now)
            .map(|t| t.format("%Y-%m-%d %H:%M:%S").to_string())
            .unwrap_or_else(|| "?".to_string());
        barca_service::errln!("  {} — {} (next {})", job.id, job.cron_str, next);
    }
}

/// The scheduler background task. Spawned from `serve_async` when scheduling is
/// enabled; runs for the lifetime of the server.
pub fn spawn(state: AppState) -> tokio::task::JoinHandle<()> {
    state.scheduling.progress.start();
    tokio::spawn(async move {
        tokio::join!(
            supervise(state.clone(), run_scheduler),
            refresh_loop(&state)
        );
    })
}

// The default pass has no catch-up cursor. It observes current inputs once,
// regardless of how long the server was down. Explicit schedules own their cones.
async fn refresh_loop(state: &AppState) {
    loop {
        tokio::select! {
            _ = state.lifecycle.draining.cancelled() => return,
            _ = tokio::time::sleep(std::time::Duration::from_secs(60)) => {}
        }
        if let Err(error) = refresh_once(state).await {
            barca_service::errln!("[barca] automatic refresh: {error}");
        }
    }
}

fn refresh_targets(dag: &barca_service::dag::Dag) -> Vec<String> {
    use barca_service::Freshness;
    let scheduled = dag
        .graph
        .node_weights()
        .filter(|n| matches!(n.decl.freshness, Freshness::Schedule(_)))
        .map(|n| n.id.as_str());
    let owned = barca_service::freshness::tick_reach(dag, scheduled);
    dag.topo_order()
        .into_iter()
        .filter(|id| {
            !owned.contains_key(*id)
                && dag.get_node(id).is_some_and(|n| {
                    n.kind() == NodeKind::Asset && matches!(n.decl.freshness, Freshness::Always)
                })
        })
        .map(str::to_owned)
        .collect()
}

async fn refresh_once(state: &AppState) -> Result<(), String> {
    let graph = state
        .reads
        .sources
        .loaded_graph()
        .await
        .map_err(|e| e.to_string())?;
    let mut targets = refresh_targets(&graph.dag);
    if targets.is_empty() {
        return Ok(());
    }
    let path = &state.config.resolved.db_path;
    // An idle cron scheduler has not opened metadata yet. A read of
    // running rows must not be the operation that creates the database.
    if !std::path::Path::new(path).exists() {
        db::ensure_env_dirs(&state.config.resolved.env).map_err(|e| e.to_string())?;
        db::init_db(path).await.map_err(|e| e.to_string())?;
    }
    let paused = barca_service::pauses::list(path)
        .await
        .map_err(|e| e.to_string())?;
    if paused.iter().any(|p| p.id == "*") {
        return Ok(());
    }
    targets.retain(|id| !paused.iter().any(|p| p.id == *id));
    let mut ids = targets.into_iter();
    let Some(id) = ids.next() else { return Ok(()) };
    let job = ScheduledJob {
        id,
        kind: NodeKind::Asset,
        followers: ids.collect(),
        cron_str: "* * * * *".into(),
        cron: barca_service::CronExpr::parse("* * * * *").expect("valid minute expression"),
        max_failures: u32::MAX,
        timeout_seconds: None,
        batch: None,
    };
    let cli = db::alive_running_runs(path).await;
    if state.lifecycle.is_draining() || any_run_in_flight_for(state, &cli, &job).is_some() {
        return Ok(());
    }
    trigger(
        state,
        &job,
        chrono::Utc::now().timestamp(),
        db::generate_run_id(),
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

async fn supervise<F>(state: AppState, run: impl Fn(AppState) -> F)
where
    F: Future<Output = Result<&'static str, String>> + Send + 'static,
{
    let progress = &state.scheduling.progress;
    let mut delay = std::time::Duration::from_secs(1);
    loop {
        if state.lifecycle.is_draining() {
            progress.exited("draining".into(), false);
            return;
        }
        progress.start();
        let started = tokio::time::Instant::now();
        // Dropping the supervisor (including the test server handle) aborts its child.
        let mut child = tokio::task::JoinSet::new();
        child.spawn(run(state.clone()));
        let why = match child.join_next().await.expect("one scheduler task") {
            Ok(Ok(expected)) => {
                progress.exited(expected.into(), false);
                return;
            }
            Ok(Err(reason)) => reason,
            Err(join) => join.to_string(),
        };
        if started.elapsed() >= std::time::Duration::from_secs(600) {
            delay = std::time::Duration::from_secs(1);
        }
        progress.exited(why.clone(), true);
        barca_service::jsonlog::line(
            barca_service::jsonlog::Level::Error,
            None,
            &format!(
                "[barca] scheduler exited: {why}; retrying in {}s",
                delay.as_secs()
            ),
        );
        tokio::select! {
            _ = state.lifecycle.draining.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }
        if !state.lifecycle.is_draining() {
            progress.restarted();
        }
        delay = (delay * 2).min(std::time::Duration::from_secs(60));
    }
}

async fn run_scheduler(state: AppState) -> Result<&'static str, String> {
    tokio::select! {
        biased;
        _ = state.lifecycle.draining.cancelled() => {
            // This arm wins a drain that lands anywhere in the loop, so the line the loop
            // logs on a drain it sees itself is logged here too (never both: one drops the other).
            barca_service::errln!("[barca] scheduler stopped: the server is draining");
            Ok("draining")
        }
        result = scheduler_loop(&state) => result,
    }
}

async fn scheduler_loop(state: &AppState) -> Result<&'static str, String> {
    let progress = &state.scheduling.progress;
    // `serve` checks the timezone before it starts anything, so this only fails for a caller
    // that spawned the scheduler on its own.
    let zone = match Zone::parse(&state.config.timezone) {
        Ok(zone) => zone,
        Err(e) => {
            barca_service::errln!("[barca] scheduler disabled: {e}");
            return Err(e.to_string());
        }
    };

    // Associate the initial jobs with the generation before loading them. Edits during
    // loading, DB initialization or catch-up must remain pending for the first tick.
    let startup = zone.now();
    let mut seen_gen = state.reads.sources.generation.load(Ordering::Relaxed);
    let read = progress
        .startup("reload_jobs", || async { Ok(reload_jobs(state).await) })
        .await
        .map_err(|e| e.to_string())?;
    let mut load_failure = None;
    // A load that failed: no jobs yet, and they are read again.
    let (mut jobs, mut settled) =
        jobs_read(read, 0, &mut load_failure).unwrap_or((Vec::new(), false));
    let mut read_at = std::time::Instant::now();

    // `--watch` and `[server] operations` can both bring a schedule after startup, and so can
    // the next read of a graph whose files changed while it was loading.
    let may_gain_jobs =
        state.config.watch || !state.config.resolved.server_operations.is_empty() || !settled;
    if jobs.is_empty() && !may_gain_jobs {
        barca_service::errln!("[barca] no scheduled nodes — scheduler idle");
        return Ok("idle");
    }
    log_schedule(&jobs, &zone);

    // Resolve the metadata DB path (same `.barca` a CLI run uses) and ensure the
    // schedule_state table exists. `None` → durability disabled, live-match only.
    let db_path = match db::ensure_env_dirs(&state.config.resolved.env) {
        Ok(_) => {
            let path = state.config.resolved.db_path.clone();
            // `serve` initialized it before binding and exits 3 when it cannot; this is for a
            // caller that spawned the scheduler on its own, or a database broken since.
            if let Err(error) = progress.startup("init_db", || db::init_db(&path)).await {
                barca_service::errln!(
                    "[barca] scheduler disabled: metadata initialization failed: {error}"
                );
                state.scheduler_failed(error.to_string());
                return Err(error.to_string());
            }
            if let Err(error) = progress
                .startup("record_writer", || state.record_writer())
                .await
            {
                state.scheduler_failed(error.to_string());
                return Err(error.to_string());
            }
            Some(path)
        }
        Err(_) => {
            barca_service::errln!("[barca] scheduler: durability disabled (no metadata db)");
            None
        }
    };

    // Paused schedules, for the tick to skip. They are kept in step by the pause routes.
    if let Err(e) = progress
        .startup("pauses", || async {
            crate::schedule_view::pauses(state)
                .await
                .map_err(|e| match e {
                    crate::error::ApiError::Barca(err) => err,
                    other => barca_service::BarcaError::Other(other.parts().1.error),
                })
        })
        .await
    {
        barca_service::errln!("[barca] scheduler: cannot read paused schedules: {}", e);
        state.scheduler_failed(e.to_string());
        return Err(e.to_string());
    }

    // Handle issued, last-fired epoch and last skip per job, for the `/schedule` view;
    // `last_fired` also powers durability. The overlap skip reads `state.runs.registry` and the
    // `running` rows of the metadata database, not these. Entries for jobs removed on reload are harmless.
    // Catch-up requires durability; it is skipped entirely if the DB is unavailable.
    let mut evaluated = startup.timestamp();
    let mut book = match &db_path {
        Some(dbp) => match progress
            .waiting(
                "catch_up",
                catch_up(
                    state,
                    &progress
                        .startup("alive_running_runs", || async {
                            Ok(db::alive_running_runs(dbp).await)
                        })
                        .await
                        .map_err(|e| e.to_string())?,
                    &jobs,
                    &zone,
                    &startup,
                    dbp,
                ),
            )
            .await
        {
            Ok(caught_up) => caught_up,
            Err(error) => {
                barca_service::errln!(
                    "[barca] scheduler disabled: cannot read schedule history: {error}"
                );
                state.scheduler_failed(format!("cannot read schedule history: {error}"));
                return Err(format!("cannot read schedule history: {error}"));
            }
        },
        None => Bookkeeping::default(),
    };
    if let Some(dbp) = &db_path {
        let _ = progress
            .bounded(
                "trim_ticks",
                trim_ticks(dbp, &mut book, zone.now().timestamp()),
            )
            .await;
    }
    if let Some(path) = &db_path
        && let Err(e) = progress
            .bounded(
                "record_scheduler",
                barca_service::liveness::record_scheduler(
                    path,
                    zone.now().timestamp(),
                    jobs.iter().map(|j| j.id.clone()).collect(),
                    &state.config.timezone,
                ),
            )
            .await
            .and_then(|v| v)
    {
        barca_service::errln!("[barca] could not record scheduler: {e}");
    }
    if state.scheduling.stopped.swap(false, Ordering::Relaxed) {
        *state.reads.metadata_error.write().unwrap() = None;
    }
    publish_registry(state, &jobs, &book);

    let mut last_heartbeat = zone.now().timestamp();
    loop {
        progress.beat();
        // A draining server starts no run: the scheduler stops, and a tick it misses is
        // caught up by the next server's startup catch-up.
        tokio::select! {
            _ = sleep_to_next_second(&zone) => {}
            _ = state.lifecycle.draining.cancelled() => {}
        }
        if state.lifecycle.is_draining() {
            barca_service::errln!("[barca] scheduler stopped: the server is draining");
            return Ok("draining");
        }

        // `--watch` and `POST /dynamic`: re-read the job set when the graph changed. And when
        // the jobs are of a graph whose files changed while it was loading: nothing else
        // says that they are not the files' jobs, with or without `--watch`.
        // Such a graph means files that change as fast as they are read: the jobs are read
        // again every [`UNSETTLED_REREAD`], not every second, or the scheduler would be
        // loading all the time and every request would wait behind it.
        let current_gen = state.reads.sources.generation.load(Ordering::Relaxed);
        let due = if settled {
            current_gen != seen_gen
        } else {
            read_at.elapsed() >= UNSETTLED_REREAD
        };
        if due {
            read_at = std::time::Instant::now();
            let Ok(read) = progress.bounded("reload_jobs", reload_jobs(state)).await else {
                continue;
            };
            'read: {
                let Some((fresh, kept)) = jobs_read(read, jobs.len(), &mut load_failure) else {
                    // The jobs stay as they are, and are read again.
                    settled = false;
                    break 'read;
                };
                let same = current_gen == seen_gen
                    && fresh.len() == jobs.len()
                    && fresh.iter().zip(&jobs).all(|(new, old)| {
                        new.id == old.id && new.kind == old.kind && new.cron_str == old.cron_str
                    });
                seen_gen = current_gen;
                settled = kept;
                if same {
                    // Read again only because the last graph was not one to keep, and it says
                    // the same: nothing to report or record.
                    jobs = fresh;
                    publish_registry(state, &jobs, &book);
                } else {
                    barca_service::errln!("[barca] schedule reloaded: {} job(s)", fresh.len());
                    let discovered = zone.now().timestamp() - 1;
                    for job in &fresh {
                        if !jobs.iter().any(|old| old.id == job.id) {
                            book.last_fired.insert(job.id.clone(), discovered);
                        }
                    }
                    discard_changed_retries(state, &mut book, &jobs, &fresh);
                    jobs = fresh;
                    if let Some(path) = &db_path
                        && let Err(e) = progress
                            .bounded(
                                "record_scheduler",
                                barca_service::liveness::record_scheduler(
                                    path,
                                    zone.now().timestamp(),
                                    jobs.iter().map(|j| j.id.clone()).collect(),
                                    &state.config.timezone,
                                ),
                            )
                            .await
                            .and_then(|v| v)
                    {
                        barca_service::errln!("[barca] could not record scheduler: {e}");
                    }
                    log_schedule(&jobs, &zone);
                    publish_registry(state, &jobs, &book);
                }
            }
        }

        evaluated = evaluate_through(
            state,
            &jobs,
            &mut book,
            &zone,
            evaluated,
            zone.now().timestamp(),
            db_path.as_deref(),
        )
        .await;
        let wall = zone.now();
        last_heartbeat = last_heartbeat.min(wall.timestamp());
        if let Some(path) = &db_path
            && wall.timestamp() - last_heartbeat >= barca_service::liveness::HEARTBEAT_SECONDS
        {
            if let Err(e) = progress
                .bounded(
                    "heartbeat",
                    barca_service::liveness::heartbeat(path, wall.timestamp()),
                )
                .await
                .and_then(|v| v)
            {
                barca_service::errln!("[barca] could not record scheduler heartbeat: {e}");
            }
            last_heartbeat = wall.timestamp();
        }
    }
}

/// A queued retry belongs to the cron expression that selected its slot.
fn discard_changed_retries(
    state: &AppState,
    book: &mut Bookkeeping,
    old: &[ScheduledJob],
    fresh: &[ScheduledJob],
) {
    for job in old {
        if !fresh
            .iter()
            .any(|next| next.id == job.id && next.cron_str == job.cron_str)
        {
            book.retries.remove(&job.id);
            state.scheduling.progress.admission_recovered(&job.id);
        }
    }
}

/// Coalesce (last, wall] to the latest cron slot per job, independent of downtime length.
async fn evaluate_through(
    state: &AppState,
    jobs: &[ScheduledJob],
    book: &mut Bookkeeping,
    zone: &Zone,
    last: i64,
    wall: i64,
    db_path: Option<&str>,
) -> i64 {
    let progress = &state.scheduling.progress;
    progress.beat();
    if wall < last {
        barca_service::errln!(
            "[barca] scheduler clock stepped back from {last} to {wall}; clamping cursors"
        );
        book.rewind = Some(book.rewind.unwrap_or(wall).min(wall));
        for cursor in book.last_fired.values_mut() {
            *cursor = (*cursor).min(wall);
        }
        book.retries.retain(|_, (slot, _)| *slot <= wall);
    }
    let since = book.rewind.unwrap_or(last).min(wall);
    if let Some(anchor) = book.rewind {
        if let Some(path) = db_path {
            match progress
                .bounded(
                    "clamp_schedule_cursors",
                    db::clamp_schedule_cursors(path, anchor),
                )
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    barca_service::errln!("[barca] could not clamp schedule cursors: {e}");
                    return since;
                }
                Err(_) => return since,
            }
        }
        book.rewind = None;
    }
    let mut changed = progress
        .waiting("count_outcomes", count_outcomes(state, jobs, book, db_path))
        .await;
    let now = zone.timestamp(wall);
    let mut due = Vec::new();
    for job in jobs {
        let retry = book.retries.get(&job.id).copied();
        let lower = retry
            .map(|(epoch, _)| epoch)
            .unwrap_or(since)
            .max(book.last_fired.get(&job.id).copied().unwrap_or(i64::MIN));
        let latest = if lower >= wall {
            None
        } else if lower == wall - 1 {
            job.cron
                .is_time_matching(&now)
                .unwrap_or(false)
                .then_some(wall)
        } else {
            barca_service::schedule::prev_fire(&job.cron, zone, now.with_timezone(&chrono::Utc))
                .map(|slot| slot.timestamp())
                .filter(|slot| *slot > lower)
        };
        // Preserve a permanently failing slot until its bounded retry finishes. Lock
        // timeouts instead coalesce with newer due work as the backlog grows.
        let slot = match retry {
            Some((epoch, n)) if n > 0 => Some(epoch),
            _ => latest.or(retry.map(|(epoch, _)| epoch)),
        };
        if let Some(epoch) = slot {
            due.push((epoch, job, latest.filter(|t| *t > epoch)));
        }
    }
    due.sort_by_key(|(epoch, _, _)| *epoch);
    let cli = match db_path {
        Some(path) if !due.is_empty() => match progress
            .bounded("alive_running_runs", db::alive_running_runs(path))
            .await
        {
            Ok(rows) => rows,
            Err(_) => return since,
        },
        _ => Vec::new(),
    };
    progress.recovered();
    for (epoch, job, deferred) in due {
        if state.lifecycle.is_draining() {
            break;
        }
        progress.beat();
        progress.due(epoch);
        let slot = zone.timestamp(epoch);
        let one = std::slice::from_ref(job);
        if let Some(path) = db_path {
            progress
                .waiting(
                    "reset_failing",
                    reset_failing(state, &slot, one, book, path),
                )
                .await;
        }
        let Some(action) = plan_tick(
            &slot,
            one,
            |j| {
                crate::schedule_view::active(state, &j.id, epoch)
                    .is_some_and(|p| p.paused_at <= epoch)
            },
            |j| any_run_in_flight_for(state, &cli, j),
            |j| book.failures(j),
        )
        .pop() else {
            book.retries.remove(&job.id);
            progress.admission_recovered(&job.id);
            if let Some(latest) = deferred {
                book.retries.insert(job.id.clone(), (latest, 0));
            }
            continue;
        };
        let mut persist_decision = true;
        match action {
            TickAction::Paused(job) => {
                record_skip(book, job, None, epoch, "scheduled run");
                if let Some(dbp) = db_path {
                    progress
                        .waiting(
                            "record_tick",
                            record_tick(dbp, job, epoch, db::TickDecision::Paused, None),
                        )
                        .await;
                }
            }
            TickAction::Skip { job, handle } => {
                record_skip(book, job, Some(&handle), epoch, "scheduled run");
                if let Some(dbp) = db_path {
                    progress
                        .waiting(
                            "record_tick",
                            record_tick(dbp, job, epoch, db::TickDecision::Skipped, Some(&handle)),
                        )
                        .await;
                }
            }
            TickAction::Failing { job, failures } => {
                barca_service::jsonlog::line(
                    barca_service::jsonlog::Level::Warning,
                    Some(&job.id),
                    &format!(
                        "[barca] scheduled run {} skipped — failing ({failures} consecutive \
                             failed ticks, max_failures={})",
                        job.id, job.max_failures
                    ),
                );
                if let Some(dbp) = db_path {
                    progress
                        .waiting(
                            "record_tick",
                            record_tick(dbp, job, epoch, db::TickDecision::Failing, None),
                        )
                        .await;
                }
            }
            TickAction::Fire(job) => {
                match fire(state, job, epoch).await {
                    Ok(handle) => {
                        barca_service::jsonlog::line(
                            barca_service::jsonlog::Level::Info,
                            Some(&job.id),
                            &format!("[barca] scheduled run {} → {handle}", job.id),
                        );
                        book.accepted(job, handle);
                        // Admission already committed this cursor with the queue row.
                        persist_decision = false;
                    }
                    Err(error) => {
                        let retry = book.retries.entry(job.id.clone()).or_insert((epoch, 0));
                        retry.0 = epoch;
                        if crate::scheduler_progress::transient(&error) {
                            progress.admission_failure(
                                &job.id,
                                format!(
                                    "schedule {} waiting for trigger at {epoch}: {error}",
                                    job.id
                                ),
                            );
                            continue;
                        }
                        retry.1 += 1;
                        let reason = format!(
                            "schedule {} failed to enqueue slot {epoch} (attempt {}): {error}",
                            job.id, retry.1
                        );
                        progress.admission_failure(&job.id, reason.clone());
                        if retry.1 < 3 {
                            barca_service::errln!("[barca] {reason}");
                            continue;
                        }
                        barca_service::jsonlog::line(
                            barca_service::jsonlog::Level::Error,
                            Some(&job.id),
                            &format!("[barca] abandoning slot: {reason}"),
                        );
                    }
                }
            }
        }
        progress.admission_recovered(&job.id);
        if persist_decision
            && let Some(path) = db_path
            && let Err(error) = metadata(
                "persist_decision",
                db::upsert_schedule_state(path, &job.id, epoch),
            )
            .await
        {
            barca_service::errln!(
                "[barca] failed to persist cursor for {} at {epoch}: {error}",
                job.id
            );
        }
        book.retries.remove(&job.id);
        if let Some(latest) = deferred {
            book.retries.insert(job.id.clone(), (latest, 0));
        }
        book.last_fired.insert(job.id.clone(), epoch);
        changed = true;
    }
    if let Some(path) = db_path {
        for job in std::mem::take(&mut book.dirty_failures) {
            let streak = book.failures.get(&job).cloned().unwrap_or_default();
            persist_failures(path, &job, &streak).await;
        }
    }
    if changed {
        publish_registry(state, jobs, book);
        if let Some(dbp) = db_path {
            progress
                .waiting("trim_ticks", trim_ticks(dbp, book, wall))
                .await;
        }
    }
    wall
}
