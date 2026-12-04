//! Run and server lifecycle telemetry, handed to whichever
//! integrations are switched on.
//!
//! The engine builds one [`RunReport`] per run and knows nothing about where it
//! goes. An integration is a module that implements [`Integration`] and is
//! listed in the `integrations!` table below; `BARCA_TELEMETRY=<name>[,<name>]`
//! switches it on. Slack is the exception: it is not named there, and
//! `BARCA_SLACK_WEBHOOK_URL` alone switches it on. Exporting never fails a run: an
//! integration that cannot deliver gets one warning line on stderr.

pub mod datadog;
pub mod history;
pub mod slack;

pub use history::JobHistory;
pub mod dogstatsd;

use barca_model::step_status::StepStatus;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// How long one integration may take to deliver a signal before it is abandoned.
pub(crate) const EXPORT_TIMEOUT: Duration = Duration::from_secs(3);

/// What happened to one step of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    /// The step's function ran and produced a result.
    Ran,
    /// A cached result was reused; the function did not run.
    Cached,
    /// The step failed (its own error, or its artifact could not be stored).
    Failed,
    /// The step was planned but did not run: something it depends on failed, or the run
    /// stopped before reaching it.
    Skipped,
}

impl StepOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            StepOutcome::Ran => StepStatus::Ran.as_str(),
            StepOutcome::Cached => StepStatus::Cached.as_str(),
            StepOutcome::Failed => StepStatus::Failed.as_str(),
            StepOutcome::Skipped => StepStatus::Skipped.as_str(),
        }
    }
}

pub(crate) use barca_engine::step_trace::node_contexts;
pub use barca_engine::step_trace::{NodeContext, short_name};

/// One step of a finished run. Times are Unix nanoseconds.
#[derive(Debug, Clone)]
pub struct StepReport {
    /// Display id, e.g. `pipeline.py:orders` or `pipeline.py:weekly[week=w1]`.
    pub node_id: String,
    /// The node this step is a step of.
    pub node: std::sync::Arc<NodeContext>,
    /// The partition key, `week=w1` (`key=value` pairs joined by `,`), for one partition of a
    /// partitioned node.
    pub partition: Option<String>,
    pub outcome: StepOutcome,
    pub start_unix_ns: u64,
    pub duration_ns: u64,
    /// Attempts made, when known for this step alone. Not known for one partition of a
    /// partitioned step: attempts are counted per step, not per key.
    pub attempts: Option<u32>,
    pub run_hash: Option<String>,
    /// The node's direct upstream node ids, sorted.
    pub upstream: Vec<String>,
    pub size_bytes: Option<u64>,
    /// SHA-256 of the result's bytes, for a step that ran.
    pub digest: Option<String>,
    pub cpu_seconds: Option<f64>,
    pub max_rss_bytes: Option<u64>,
    /// Seconds the step spent writing its `@sink`s after its own work (#1004); inside
    /// `duration_ns`, at its end.
    pub sink_seconds: Option<f64>,
    pub error_type: Option<String>,
    pub error_message: Option<String>,
    pub error_traceback: Option<String>,
}

/// A finished run. Times are Unix nanoseconds.
#[derive(Debug, Clone)]
pub struct RunReport {
    pub run_id: String,
    /// `get` or `run`.
    pub command: String,
    pub target: Option<String>,
    /// Canonical resolved job ids, independent of how a target was entered.
    pub job: String,
    /// The barca environment the run used (`--env`, `BARCA_ENV`, ...), when known.
    pub env: Option<String>,
    /// The targets' short names (see [`NodeContext::name`]), sorted; empty for a run of
    /// everything in its files.
    pub targets: Vec<String>,
    /// The pipeline files the command was given, as given.
    pub files: Vec<String>,
    /// `success`, `failed` or `cancelled`; `skipped` for a `barca serve` tick that did not
    /// start a run.
    pub status: String,
    /// Why a run was skipped: `in_flight` when a run of the same node was still going.
    pub reason: Option<String>,
    /// The handle of the run in flight that caused a skip.
    pub in_flight_run: Option<String>,
    pub start_unix_ns: u64,
    pub duration_ns: u64,
    pub steps_total: usize,
    pub steps_executed: usize,
    pub steps_cached: usize,
    pub steps: Vec<StepReport>,
    /// What started the run (`barca.trigger`), and for a scheduled run the tick
    /// (`barca.scheduled_at`) and the schedule (`barca.schedule_id`).
    pub trigger: barca_model::trigger::Trigger,
}

/// A server lifecycle signal, independent of materialization runs.
#[derive(Debug, Clone)]
pub struct ServerReport {
    pub phase: ServerPhase,
    pub start_unix_ns: u64,
    pub files: usize,
    /// Present only when the server has already cached node metadata.
    pub nodes: Option<usize>,
    pub schedules: usize,
    pub read_only: bool,
    pub watch: bool,
    pub scheduling: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerPhase {
    Start,
    Heartbeat,
    Stop,
}

impl ServerPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Heartbeat => "heartbeat",
            Self::Stop => "stop",
        }
    }
}

pub(crate) type Export<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

/// Somewhere run reports and optional server lifecycle signals can be sent.
pub trait Integration: Send + Sync {
    /// Deliver one finished run. `history` reads the job's earlier runs and the last post an
    /// integration recorded for it. An `Err` is reported as a warning; it never fails the run,
    /// and it must not contain a secret such as a webhook URL.
    fn export<'a>(&'a self, run: &'a RunReport, history: &'a JobHistory) -> Export<'a>;
    /// Optional server lifecycle support. Integrations can remain run-only.
    fn export_server<'a>(&'a self, _server: &'a ServerReport) -> Export<'a> {
        Box::pin(async { Ok(()) })
    }
}

/// The table of integrations: `"name" => constructor`. A constructor reads its own settings
/// from the environment. It returns `Ok(None)` when those settings switch the integration
/// off, and `Err` with what is missing or malformed.
macro_rules! integrations {
    ($($name:literal => $ctor:path),+ $(,)?) => {
        /// Names accepted in `BARCA_TELEMETRY`.
        pub(crate) const KNOWN: &[&str] = &[$($name),+];

        fn build(name: &str) -> Option<Result<Option<Box<dyn Integration>>, String>> {
            match name {
                $($name => Some(
                    $ctor().map(|on| on.map(|i| Box::new(i) as Box<dyn Integration>)),
                ),)+
                _ => None,
            }
        }
    };
}

integrations! {
    "datadog" => datadog::Datadog::from_env,
}

/// The names in a `BARCA_TELEMETRY` value: comma-separated, case-insensitive, blanks ignored.
fn parse_names(raw: &str) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for name in raw.split(',').map(|n| n.trim().to_ascii_lowercase()) {
        if !name.is_empty() && !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

/// The integrations `BARCA_TELEMETRY` switches on, and Slack when `BARCA_SLACK_WEBHOOK_URL`
/// is set. An unknown name or a misconfigured integration is a warning, not an error:
/// telemetry must not stop a run.
pub fn configured() -> Vec<(String, Box<dyn Integration>)> {
    let mut out = Vec::new();
    let names = std::env::var("BARCA_TELEMETRY")
        .map(|raw| parse_names(&raw))
        .unwrap_or_default();
    for name in names {
        match build(&name) {
            Some(Ok(Some(integration))) => out.push((name, integration)),
            // Switched off by its own settings: nothing to send, nothing to say.
            Some(Ok(None)) => {}
            Some(Err(e)) => {
                barca_compile::warnings::warn_once(&format!("telemetry '{name}' is off: {e}"));
            }
            None => {
                let hint = if name == slack::NAME {
                    format!("; Slack is switched on by setting {}", slack::WEBHOOK_VAR)
                } else {
                    String::new()
                };
                barca_compile::warnings::warn_once(&format!(
                    "unknown telemetry integration '{name}' in BARCA_TELEMETRY (known: {}){hint}",
                    KNOWN.join(", ")
                ));
            }
        }
    }
    // Slack's switch is its own variable, which is barca's alone (see `slack.rs`).
    match slack::Slack::from_env() {
        Ok(Some(slack)) => out.push((slack::NAME.to_string(), Box::new(slack))),
        Ok(None) => {}
        Err(e) => {
            barca_compile::warnings::warn_once(&format!("telemetry '{}' is off: {e}", slack::NAME));
        }
    }
    out
}

/// Whether `BARCA_TELEMETRY` switches integration `name` on and its settings let it run.
/// Says nothing: [`configured`] warns about a misconfiguration when a run starts.
pub fn is_on(name: &str) -> bool {
    std::env::var("BARCA_TELEMETRY").is_ok_and(|raw| {
        parse_names(&raw).iter().any(|n| n == name) && matches!(build(name), Some(Ok(Some(_))))
    })
}

/// Send `run` to every integration, each bounded by [`EXPORT_TIMEOUT`].
///
/// A delivery failure is reported when it starts and when it ends, not on every run:
/// `barca serve` exports a run per tick, and a backend that is down for a day should not
/// write a line every few minutes.
pub async fn export(
    integrations: &[(String, Box<dyn Integration>)],
    run: &RunReport,
    history: &JobHistory,
) {
    for (name, integration) in integrations {
        let outcome = tokio::time::timeout(EXPORT_TIMEOUT, integration.export(run, history)).await;
        let result = match outcome {
            Ok(result) => result,
            Err(_) => Err(format!("no reply within {}s", EXPORT_TIMEOUT.as_secs())),
        };
        delivered(name, &format!("run {}", run.run_id), result);
    }
}

/// Record how one delivery to integration `name` went. `what` names what was delivered
/// (`run <id>`, `step <node id>`). A failure is reported when it starts and when it ends, not
/// on every delivery: a backend that is down for a day should not write a line per step.
pub(crate) fn delivered(name: &str, what: &str, result: Result<(), String>) {
    match result {
        Ok(()) => {
            if failing()
                .lock()
                .map(|mut f| f.remove(name))
                .unwrap_or(false)
            {
                barca_model::errln!("[barca] telemetry '{name}' is receiving runs again");
            }
        }
        Err(problem) => {
            if failing()
                .lock()
                .map(|mut f| f.insert(name.to_string()))
                .unwrap_or(true)
            {
                barca_model::errln!(
                    "[barca] warning: telemetry '{name}' did not receive {what}: {problem}"
                );
            }
        }
    }
}

/// Lifecycle exports have the same bounded delivery as runs, with independent warning state.
pub async fn export_server(integrations: &[(String, Box<dyn Integration>)], server: &ServerReport) {
    for (name, integration) in integrations {
        let key = format!("{name}:serve");
        let problem =
            match tokio::time::timeout(EXPORT_TIMEOUT, integration.export_server(server)).await {
                Ok(Ok(())) => {
                    if failing()
                        .lock()
                        .map(|mut f| f.remove(&key))
                        .unwrap_or(false)
                    {
                        barca_model::errln!(
                            "[barca] telemetry '{name}' is receiving server signals again"
                        );
                    }
                    continue;
                }
                // Integration error strings may contain addresses or credentials. Lifecycle
                // diagnostics deliberately report only the failure category.
                Ok(Err(_)) => "delivery failed",
                Err(_) => "no reply within 3s",
            };
        if failing().lock().map(|mut f| f.insert(key)).unwrap_or(true) {
            barca_model::errln!(
                "[barca] warning: telemetry '{name}' did not receive server signal: {problem}"
            );
        }
    }
}

/// Integrations whose last delivery in this process failed.
fn failing() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static FAILING: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    FAILING.get_or_init(Default::default)
}

/// The exception a step failure carries, as (type, message, traceback): see
/// [`barca_db::db::split_exception`]. The type is what groups errors in a telemetry backend.
pub(crate) fn exception_of(
    error: &barca_compile::dispatch::StepError,
) -> (String, String, Option<String>) {
    barca_db::db::split_exception(&error.error_type, &error.message, &error.traceback)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_trimmed_lowercased_and_deduplicated() {
        assert_eq!(
            parse_names(" Datadog, ,sentry,datadog "),
            vec!["datadog".to_string(), "sentry".to_string()]
        );
        assert!(parse_names("").is_empty());
    }

    #[test]
    fn every_known_name_builds_or_explains_itself() {
        for name in KNOWN {
            assert!(build(name).is_some(), "{name} is listed but not built");
        }
        assert!(build("nope").is_none());
    }
}

#[cfg(test)]
mod exception_tests {
    use super::*;

    fn worker_error(message: &str) -> barca_compile::dispatch::StepError {
        barca_compile::dispatch::StepError {
            error_type: "WorkerError".to_string(),
            message: message.to_string(),
            traceback: String::new(),
            phase: None,
            attempts: 1,
            started_unix_ns: None,
            elapsed_seconds: None,
        }
    }

    #[test]
    fn the_exception_type_message_and_frames_are_separated() {
        let (ty, msg, stack) = exception_of(&worker_error(
            "ValueError: cannot publish\n  File \"p.py\", line 3, in publish\n    raise ValueError(\"cannot publish\")",
        ));
        assert_eq!(
            (ty.as_str(), msg.as_str()),
            ("ValueError", "cannot publish")
        );
        assert_eq!(
            stack.as_deref(),
            Some("  File \"p.py\", line 3, in publish\n    raise ValueError(\"cannot publish\")")
        );
    }

    #[test]
    fn a_message_that_quotes_a_traceback_stays_whole() {
        let (ty, msg, stack) = exception_of(&worker_error(
            "RuntimeError: bad config:\n  File \"/etc/x.conf\" is missing\nplease fix\n  File \"p.py\", line 9, in load\n    raise RuntimeError(m)",
        ));
        assert_eq!(ty, "RuntimeError");
        assert_eq!(
            msg,
            "bad config:\n  File \"/etc/x.conf\" is missing\nplease fix"
        );
        assert_eq!(
            stack.as_deref(),
            Some("  File \"p.py\", line 9, in load\n    raise RuntimeError(m)")
        );
    }

    #[test]
    fn an_error_without_frames_or_a_python_type_is_passed_through() {
        let mut upload = worker_error("upload to s3://b/x failed: ConnectionError: reset");
        upload.error_type = "UploadError".to_string();
        let (ty, msg, stack) = exception_of(&upload);
        assert_eq!(ty, "UploadError");
        assert_eq!(msg, "upload to s3://b/x failed: ConnectionError: reset");
        assert_eq!(stack, None);
        assert_eq!(
            exception_of(&worker_error("worker disconnected")).0,
            "WorkerError"
        );
    }
}
