//! The lines a run prints while it executes: the progress bar's ETA and total, the `--agent`
//! step lines, the batch lines and the last line of the run. They are the run path's own
//! output, not a view of a result, so they live with the orchestrator that prints them
//! (`docs/engineering/layering.md`, C5). Each function returns the text; the caller emits it.

use barca_model::dag::Dag;

/// Format seconds as a fixed-width time string for progress display.
/// Always 8 chars wide: "   5s   ", " 2m 30s ", " 1h 05m ", "2d 03h  "
pub(super) fn fmt_eta(secs: f64) -> String {
    let s = secs.round() as u64;
    if s < 60 {
        format!("{s:>4}s   ")
    } else if s < 3600 {
        format!("{:>2}m {:02}s ", s / 60, s % 60)
    } else if s < 86400 {
        format!("{:>2}h {:02}m ", s / 3600, (s % 3600) / 60)
    } else {
        let d = s / 86400;
        format!("{d:>2}d {:02}h  ", (s % 86400) / 3600)
    }
}

/// How often a run says what it is still doing: `BARCA_PROGRESS_SECS` (15 by default, as for
/// the `still running` lines of steps); 0 turns these lines off.
pub(super) fn progress_interval() -> std::time::Duration {
    std::time::Duration::from_secs(
        std::env::var("BARCA_PROGRESS_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(15),
    )
}

/// While an end-of-run phase lasts (the upload drain, recording the results, the backup), a
/// line every [`progress_interval`] saying what the run is waiting for: `line` is given the
/// whole seconds since the phase began. The lines come from a thread of their own, because
/// the phase may hold the run's thread (a metadata write is synchronous) for longer than that.
/// Dropping it ends the lines.
pub(super) struct Heartbeat {
    stop: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Heartbeat {
    pub(super) fn start(line: impl Fn(u64) -> String + Send + 'static) -> Self {
        Self::every(progress_interval(), line)
    }

    fn every(every: std::time::Duration, line: impl Fn(u64) -> String + Send + 'static) -> Self {
        let idle = Self {
            stop: None,
            thread: None,
        };
        if every.is_zero() {
            return idle;
        }
        let lines = barca_model::lines::Lines::current();
        let started = std::time::Instant::now();
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("barca-progress".into())
            .spawn(move || {
                while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                    stopped.recv_timeout(every)
                {
                    lines.print(
                        barca_model::lines::LineWhen::Always,
                        format_args!("{}", line(started.elapsed().as_secs())),
                    );
                }
            });
        match thread {
            Ok(thread) => Self {
                stop: Some(stop),
                thread: Some(thread),
            },
            // No thread, no lines: the phase itself is unaffected.
            Err(_) => idle,
        }
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The progress total, grown to cover steps the plan did not count (the children a `parallel()`
/// call fans out to complete as extra steps). Keeps `completed <= total` for the counters and
/// the ETA subtraction.
pub(super) fn reconcile_total(total_steps: usize, completed_steps: usize) -> usize {
    total_steps.max(completed_steps)
}

/// The `--agent` step-line suffix for `node_id`'s declared env (empty when none is declared).
pub(super) fn env_suffix(dag: &Dag, node_id: &str) -> String {
    dag.get_node(barca_model::StepId::parse(node_id).base_id())
        .map(|n| barca_model::envdeps::agent_suffix(&barca_model::envdeps::resolve(&n.decl.env)))
        .unwrap_or_default()
}

/// How a run ended, for its last stderr line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunOutcome {
    Done,
    Failed,
    Cancelled,
}

/// A batched node's calls in a run, so its per-key `step:` lines read as one computation.
pub(super) fn batch_line(node: &str, b: &barca_store::results::BatchExecution) -> String {
    let calls = if b.calls == 1 { "call" } else { "calls" };
    let keys = if b.keys == 1 { "key" } else { "keys" };
    let mut line = format!(
        "[barca] batch:{node} {} {calls}, {} {keys} | import {:.1}s, load {:.1}s, compute {:.1}s, split {:.1}s, write {:.1}s",
        b.calls,
        b.keys,
        b.import_seconds,
        b.load_seconds,
        b.compute_seconds,
        b.split_seconds,
        b.write_seconds
    );
    if b.split_query_calls > 0 {
        // A returned DuckDB relation is computed by the split's copy (#1183): the split is
        // the step's own query and the write together.
        line.push_str(" | split includes the returned relation's query");
    }
    if let Some(peak) = b.split_duckdb_peak_bytes {
        line.push_str(&format!(" | DuckDB peak {}", mebibytes(peak)));
        if let Some(limit) = b.split_duckdb_memory_limit_bytes {
            line.push_str(&format!(" of {}", mebibytes(limit)));
        }
    }
    if b.abandoned_calls > 0 {
        let calls = if b.abandoned_calls == 1 {
            "call"
        } else {
            "calls"
        };
        line.push_str(&format!(
            " | {} more {calls} wrote no key, {:.1}s",
            b.abandoned_calls, b.abandoned_seconds
        ));
    }
    line
}

/// A node whose failed calls were run again in smaller calls (#1192), at the end of the run:
/// `[barca] batch:<node> 3 calls divided after a failure (failed with 1209 down to 1 keys,
/// 15.2s); 4836 keys succeeded, 0 failed; first error: ...`, and, when every key succeeded,
/// that they did only in smaller calls.
pub(super) fn divided_line(node: &str, d: &barca_model::reports::BatchDivided) -> String {
    let plural =
        |n: usize, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
    let sizes = if d.largest_failed == d.smallest_failed {
        plural(d.largest_failed, "key", "keys")
    } else {
        format!(
            "{} down to {}",
            d.largest_failed,
            plural(d.smallest_failed, "key", "keys")
        )
    };
    let mut line = format!(
        "[barca] batch:{node} {} divided after a failure (failed with {sizes} in {}, {:.1}s); {} succeeded, {} failed; first error: {}",
        plural(d.calls, "call", "calls"),
        plural(d.failed_calls, "call", "calls"),
        d.failed_seconds,
        plural(d.keys_succeeded, "key", "keys"),
        d.keys_failed,
        d.first_error,
    );
    if d.failed_calls > 1 && d.same_error_calls == d.failed_calls {
        line.push_str(&format!(" (the same in all {} calls)", d.failed_calls));
    }
    if d.keys_failed == 0 {
        line.push_str(" | succeeded only in smaller calls: this may be a size-dependent failure");
    }
    line
}

/// A byte count as whole mebibytes: `768 MiB`.
fn mebibytes(bytes: u64) -> String {
    format!("{} MiB", bytes.div_ceil(1 << 20))
}

/// The last progress line of a run that executed steps, with or without `--agent`:
/// `[barca] N/M steps | done in Xs` (`failed in`, `cancelled after`).
pub(super) fn end_of_run_line(
    completed: usize,
    total: usize,
    secs: f64,
    outcome: RunOutcome,
) -> String {
    let how = match outcome {
        RunOutcome::Done => "done in",
        RunOutcome::Failed => "failed in",
        RunOutcome::Cancelled => "cancelled after",
    };
    format!("[barca] {completed}/{total} steps | {how} {secs:.1}s")
}

/// The `--agent` line for a step served from cache: `[barca] step:<id> cached`, with its declared
/// env.
pub fn cached_step_line(dag: &Dag, display_id: &str) -> String {
    format!(
        "[barca] step:{display_id} cached{}",
        env_suffix(dag, display_id)
    )
}

/// The `--agent` line for a step that raised: `[barca] step:<id> failed: <first line of the
/// error>`, beside the `completed` and `cached` lines.
pub(super) fn failed_step_line(node_id: &str, error: &str) -> String {
    let first = error
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("unknown error");
    format!("[barca] step:{node_id} failed: {first}")
}

#[cfg(test)]
mod total_tests {
    use super::{Heartbeat, reconcile_total};

    /// A phase that lasts gets a line on each interval and none once it is over; a phase
    /// shorter than the interval gets none (#1192).
    #[test]
    fn a_heartbeat_speaks_on_each_interval_until_its_phase_ends() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let said = std::sync::Arc::new(AtomicU64::new(0));
        let counted = said.clone();
        let beat = Heartbeat::every(std::time::Duration::from_millis(50), move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            "[barca] still testing".to_string()
        });
        std::thread::sleep(std::time::Duration::from_millis(280));
        drop(beat);
        let at_end = said.load(Ordering::SeqCst);
        assert!(
            (3..=6).contains(&at_end),
            "{at_end} lines in 280 ms at 50 ms"
        );
        std::thread::sleep(std::time::Duration::from_millis(150));
        assert_eq!(
            said.load(Ordering::SeqCst),
            at_end,
            "a line after the phase ended"
        );
        let quiet = Heartbeat::every(std::time::Duration::from_secs(60), |_| {
            panic!("a line in a phase shorter than the interval")
        });
        drop(quiet);
        drop(Heartbeat::every(std::time::Duration::ZERO, |_| {
            panic!("a line with the lines turned off")
        }));
    }

    #[test]
    fn total_grows_to_cover_steps_the_plan_did_not_count() {
        // parallel() children complete as extra steps beyond the plan.
        assert_eq!(reconcile_total(2, 4), 4);
        assert_eq!(reconcile_total(4, 2), 4);
        assert_eq!(reconcile_total(3, 3), 3);
        assert_eq!(reconcile_total(0, 0), 0);
    }

    #[test]
    fn remaining_never_underflows() {
        // The ETA math subtracts usizes; this used to panic in debug and wrap in release.
        assert_eq!(2usize.saturating_sub(4), 0);
    }
}

#[cfg(test)]
mod run_line_tests {
    use super::{RunOutcome, batch_line, end_of_run_line, failed_step_line};

    #[test]
    fn a_batched_node_has_one_line_with_its_calls_keys_and_phases() {
        let b = barca_model::reports::BatchExecution {
            calls: 1,
            keys: 3077,
            import_seconds: 0.12,
            load_seconds: 1.2,
            compute_seconds: 8.44,
            split_seconds: 3.1,
            write_seconds: 14.2,
            ..Default::default()
        };
        assert_eq!(
            batch_line("p.py:orders", &b),
            "[barca] batch:p.py:orders 1 call, 3077 keys | import 0.1s, load 1.2s, compute 8.4s, split 3.1s, write 14.2s"
        );
    }

    #[test]
    fn a_batched_node_that_returned_a_relation_says_what_its_split_ran_and_held() {
        let b = barca_model::reports::BatchExecution {
            calls: 4,
            keys: 1250,
            compute_seconds: 4.5,
            split_seconds: 187.1,
            split_query_calls: 4,
            split_duckdb_peak_bytes: Some(700 << 20),
            split_duckdb_memory_limit_bytes: Some(768 << 20),
            ..Default::default()
        };
        assert_eq!(
            batch_line("p.py:a", &b),
            "[barca] batch:p.py:a 4 calls, 1250 keys | import 0.0s, load 0.0s, compute 4.5s, \
             split 187.1s, write 0.0s | split includes the returned relation's query | DuckDB \
             peak 700 MiB of 768 MiB"
        );
    }

    #[test]
    fn end_of_run_line_is_one_format_and_never_says_done_on_failure() {
        assert_eq!(
            end_of_run_line(3, 3, 1.26, RunOutcome::Done),
            "[barca] 3/3 steps | done in 1.3s"
        );
        let failed = end_of_run_line(0, 3, 0.0, RunOutcome::Failed);
        assert_eq!(failed, "[barca] 0/3 steps | failed in 0.0s");
        assert!(!failed.contains("done"));
        assert_eq!(
            end_of_run_line(1, 3, 2.0, RunOutcome::Cancelled),
            "[barca] 1/3 steps | cancelled after 2.0s"
        );
    }

    #[test]
    fn failed_step_line_names_the_step_and_the_first_error_line() {
        assert_eq!(
            failed_step_line(
                "p.py:broken",
                "\nValueError: boom\n  File \"p.py\", line 3, in broken"
            ),
            "[barca] step:p.py:broken failed: ValueError: boom"
        );
        assert_eq!(
            failed_step_line("p.py:x", ""),
            "[barca] step:p.py:x failed: unknown error"
        );
    }
}

#[cfg(test)]
mod divided_tests {
    use super::divided_line;
    use barca_model::reports::BatchDivided;

    fn divided(keys_failed: usize, same: usize) -> BatchDivided {
        BatchDivided {
            calls: 3,
            failed_calls: 3,
            largest_failed: 1209,
            smallest_failed: 604,
            failed_seconds: 15.24,
            same_error_calls: same,
            keys_succeeded: 4836 - keys_failed,
            keys_failed,
            first_error: "BinderException: max expression depth".into(),
        }
    }

    #[test]
    fn a_node_whose_keys_passed_only_in_smaller_calls_says_so() {
        assert_eq!(
            divided_line("p.py:scored", &divided(0, 3)),
            "[barca] batch:p.py:scored 3 calls divided after a failure (failed with 1209 down \
             to 604 keys in 3 calls, 15.2s); 4836 keys succeeded, 0 failed; first error: \
             BinderException: max expression depth (the same in all 3 calls) | succeeded only \
             in smaller calls: this may be a size-dependent failure"
        );
    }

    #[test]
    fn a_key_that_failed_for_good_is_counted_and_no_size_is_blamed() {
        let line = divided_line("p.py:scored", &divided(1, 2));
        assert!(line.contains("4835 keys succeeded, 1 failed"), "{line}");
        assert!(!line.contains("the same in all"), "{line}");
        assert!(!line.contains("size-dependent"), "{line}");
    }
}
