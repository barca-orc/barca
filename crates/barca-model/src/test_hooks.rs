//! Hooks for barca's own test suites: every `BARCA_TEST_*` environment variable is read here and
//! nowhere else. They are not part of the contract (`barca docs contract`, "Environment
//! variables"); each only shortens a wait or relaxes a check so a test can reach a state quickly.

use std::time::Duration;

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// `BARCA_TEST_BEFORE_START_WORKERS_SECS`: how long a run sleeps after it is recorded and before
/// its workers start, so a test can cancel it in that window. `None` unless a whole number.
pub fn before_start_workers() -> Option<Duration> {
    var("BARCA_TEST_BEFORE_START_WORKERS_SECS")?
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

/// `BARCA_TEST_CACHE_CHECKPOINT_SECS`: the period of `barca serve`'s cache-size checkpoint, so
/// the simulation need not wait a real minute per check. `None` unless a whole number.
pub fn cache_checkpoint_secs() -> Option<u64> {
    var("BARCA_TEST_CACHE_CHECKPOINT_SECS")?.parse().ok()
}

/// `BARCA_TEST_LOAD_WINDOW`: how many steps a run hands its coordinator at a time
/// (`barca_run::execution::window`), so a test of a few keys runs through several windows.
/// `None` unless a whole number.
pub fn load_window() -> Option<usize> {
    var("BARCA_TEST_LOAD_WINDOW")?.parse().ok()
}

/// `BARCA_TEST_PREDICT_WINDOW`: how many keys of a `partitions_from` node a prediction decides at
/// a time (`barca_decide::stream`), so a test of a few keys goes through several windows; `0`
/// holds every key, which is the prediction the windows are compared with. `None` unless a
/// whole number.
pub fn predict_window() -> Option<usize> {
    var("BARCA_TEST_PREDICT_WINDOW")?.parse().ok()
}

/// `BARCA_TEST_EVALUATE_HELD_BYTES`: how many bytes of given values a server's unfinished
/// evaluations may hold together, in place of 256 MiB, so a test reaches the bound with a few
/// kilobytes. `None` unless a whole number.
pub fn evaluate_held_bytes() -> Option<usize> {
    var("BARCA_TEST_EVALUATE_HELD_BYTES")?.parse().ok()
}

/// `BARCA_TEST_PACK_CRASH`: the step of `barca gc`'s pack pass at which the process aborts
/// (`after-pack-written`, `after-repoint`, `after-first-unlink`, `after-rewrite-written`,
/// `after-rewrite-repoint`), so a test can look at what a crash there leaves.
pub fn pack_crash() -> Option<String> {
    var("BARCA_TEST_PACK_CRASH")
}

/// `BARCA_TEST_PACK_HOLD=<step>:<dir>`: the step of the pack pass (as for
/// [`pack_crash`]) at which the process writes `<dir>/<step>.started` and waits, for at most a
/// minute, until `<dir>/release` exists, so a test can change the database between a pack being
/// written and its places being recorded.
pub fn pack_hold() -> Option<(String, std::path::PathBuf)> {
    let spec = var("BARCA_TEST_PACK_HOLD")?;
    let (step, dir) = spec.split_once(':')?;
    Some((step.to_string(), dir.into()))
}

/// `BARCA_TEST_PACK_SETTLE_SECS`: how long a result stays a file before the check after a
/// command may pack it, in place of the minute it waits. `None` unless a whole number.
pub fn pack_settle() -> Option<Duration> {
    var("BARCA_TEST_PACK_SETTLE_SECS")?
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

/// Slack's variables are read trimmed, an empty value as unset.
fn slack_var(name: &str) -> Option<String> {
    var(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// `BARCA_TEST_SLACK_ALLOW_HTTP`: a fake Slack webhook may speak plain `http://`.
pub fn slack_allow_http() -> bool {
    slack_var("BARCA_TEST_SLACK_ALLOW_HTTP").is_some()
}

/// `BARCA_TEST_SLACK_REMIND_SECS`: when a still-failing job's Slack reminder is due, in place of
/// a day. `None` unless a whole number.
pub fn slack_remind_after() -> Option<Duration> {
    slack_var("BARCA_TEST_SLACK_REMIND_SECS")?
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

// The three items below serve only `barca-service`'s unit tests. A crate's `cfg(test)` does not
// reach its dependents' tests, so they are compiled always, and hidden.

/// Set on the child process `helper_proc`'s storage-options test re-executes itself as.
#[doc(hidden)]
pub const HELPER_OPTIONS_PROBE: &str = "BARCA_TEST_HELPER_OPTIONS_PROBE";

/// Set on the child process `db`'s lock test re-executes itself as: the path of the database
/// that child writes once and then closes.
#[doc(hidden)]
pub const LAST_CONNECTION_WRITER: &str = "BARCA_TEST_LAST_CONNECTION_WRITER";

/// The database path from [`LAST_CONNECTION_WRITER`], when this process is that child.
#[doc(hidden)]
pub fn last_connection_writer() -> Option<std::ffi::OsString> {
    std::env::var_os(LAST_CONNECTION_WRITER)
}
