//! Datadog: one APM trace per step execution and one per run, sent to the local Datadog
//! Agent as each finishes, and `barca serve`'s lifecycle as DogStatsD metrics.
//!
//! An asset DAG has thousands of steps and partitions; a run of it is not one request but
//! thousands. So a step execution is the unit of a trace, as a request is for a web service,
//! and the run is a small trace of its own:
//!
//! ```text
//! barca.step       orders                 the step (root), one trace per step that ran or failed
//!   barca.execute  orders                 Python, from ddtrace in the worker (optional)
//!     library spans                       opted in with DD_PATCH_MODULES and friends
//!
//! barca.run        get daily_revenue      the run: status, counts, the first failure
//! ```
//!
//! Every span reports as one service, `DD_SERVICE` (default `barca`), with `type: worker` and
//! `span.kind: internal`. A partitioned node is one trace per key, the key in the tag
//! `barca.partition` and never in the resource, so a node with 20,000 keys is one resource
//! with 20,000 traces behind it. A cached or skipped step sends nothing; the run span counts
//! them. A run's traces share `barca.run_id`.
//!
//! A step's trace is queued when the step ends ([`Dispatch::step_finished`],
//! [`Dispatch::step_failed`]) and one background sender per run delivers the queue, each
//! request carrying every trace waiting at the time, so a failure is in Datadog seconds after
//! it happens and a killed run has sent every step that finished. The queue is bounded
//! ([`QUEUE_TRACES`]): when the Agent cannot keep up a step's trace is dropped and counted,
//! never waited for, and a run's memory does not grow with its steps' spans. The run's trace
//! goes at the end of the run ([`Integration::export`]), after the queue has drained (bounded
//! by [`FLUSH_TIMEOUT`]), with any step the live path did not send. A step's trace that did
//! not reach the Agent, for whichever reason (the queue was full, its request failed, or it was
//! still waiting when the run's wait ended), is counted on the run's span and said on stderr
//! ([`Lost`]). Each request goes to the
//! Agent's trace intake as JSON over plain HTTP, the same place `ddtrace` sends to, so nothing
//! but the Agent is needed.
//!
//! Settings are Datadog's own environment variables:
//!
//! - `DD_TRACE_AGENT_URL` (`http://host:port` or `unix:///path/to/apm.socket`),
//!   else `DD_AGENT_HOST` (default `localhost`) and `DD_TRACE_AGENT_PORT`
//!   (default `8126`);
//! - `DD_TRACE_ENABLED`: when set to anything other than `true` or `1`, this integration is
//!   off, as with Python's `ddtrace`, so one environment file can turn tracing off for a
//!   whole stack;
//! - `DD_SERVICE` (default `barca`), `DD_ENV`, `DD_VERSION`;
//! - `DD_TAGS` (`key:value` pairs separated by commas or spaces), added to every span;
//! - `DD_TRACE_SAMPLE_RATE` (0 to 1): the share of step traces kept (run traces are always
//!   kept); the Agent still counts the others in the trace metrics;
//! - DogStatsD for `barca serve` metrics: see [`super::dogstatsd`].

use super::dogstatsd;
use super::{Integration, NodeContext, RunReport, ServerReport, StepOutcome, StepReport};
use barca_engine::step_trace::{StepTrace, node_meta};
pub use barca_model::trace_ids::step_trace_ref;
use barca_model::trace_ids::{KEEP, Sampling, step_sampling};
pub(crate) use barca_model::trace_ids::{
    run_span_id, step_span_id, step_trace_id, step_trace_id_high, trace_id, trace_id_high,
};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The trace intake. It takes JSON (by `Content-Type`) as well as `ddtrace`'s msgpack.
const INTAKE_PATH: &str = "/v0.4/traces";
/// Error text longer than this is cut. An exception message can be arbitrarily large, and an
/// oversized payload makes the Agent refuse the trace, which loses the failed step.
const MAX_MESSAGE_CHARS: usize = 2000;
const MAX_STACK_CHARS: usize = 4000;
/// How many step traces of a run may wait for the Agent. Past it a step's trace is dropped and
/// counted: a slow or stalled Agent never holds a step up, and memory does not grow with a run.
pub(crate) const QUEUE_TRACES: usize = 16_384;
/// The most traces one request carries, and the size past which no more are added.
const BATCH_TRACES: usize = 256;
const BATCH_BYTES: usize = 1 << 20;
/// How long the end of a run waits for the step traces still queued before sending its own,
/// within the run's [`super::EXPORT_TIMEOUT`].
pub(crate) const FLUSH_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) use barca_engine::step_trace::BARCA_VERSION;

/// The first `max_chars` characters of `text`, marked when something was dropped.
fn cut(text: &str, max_chars: usize) -> String {
    match text.char_indices().nth(max_chars) {
        Some((end, _)) => format!("{}… [cut]", &text[..end]),
        None => text.to_string(),
    }
}

/// The last `max_chars` characters of `text`: a traceback ends with the frame that raised.
fn cut_keeping_the_end(text: &str, max_chars: usize) -> String {
    let total = text.chars().count();
    if total <= max_chars {
        return text.to_string();
    }
    let start = text
        .char_indices()
        .nth(total - max_chars)
        .map_or(0, |(i, _)| i);
    format!("[cut] …{}", &text[start..])
}

/// Where the Agent's trace intake listens.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Agent {
    Tcp { host: String, port: u16 },
    Unix { path: String },
}

#[derive(Debug, Clone)]
pub struct Datadog {
    agent: Agent,
    service: String,
    env: Option<String>,
    version: Option<String>,
    tags: Vec<(String, String)>,
    /// `barca.project`: the name of the project root directory.
    project: Option<String>,
    /// Where `barca serve` metrics go, or why that is not configured right.
    statsd: Result<dogstatsd::Target, String>,
    /// `DD_TRACE_SAMPLE_RATE`: the share of step traces kept, when set.
    sample_rate: Option<f64>,
}

pub(crate) fn env_var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// The Agent address from `DD_TRACE_AGENT_URL`, or from host and port.
fn agent_from(url: Option<&str>, host: Option<&str>, port: Option<&str>) -> Result<Agent, String> {
    let parse_port = |raw: &str| {
        raw.parse::<u16>()
            .map_err(|_| "Agent port is not a port number".to_string())
    };
    if let Some(url) = url {
        if let Some(path) = url.strip_prefix("unix://") {
            if path.is_empty() {
                return Err("DD_TRACE_AGENT_URL=unix:// names no socket path".to_string());
            }
            return Ok(Agent::Unix {
                path: path.to_string(),
            });
        }
        if !url
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
        {
            return Err(
                "DD_TRACE_AGENT_URL is not supported: use http://host:port or unix:///path"
                    .to_string(),
            );
        }
        let authority = url[7..].split(['/', '?', '#']).next().unwrap_or("");
        if authority.contains('@') {
            // Not echoed: it may hold a password.
            return Err("DD_TRACE_AGENT_URL must not contain credentials (user@host)".to_string());
        }
        // An IPv6 literal is written in brackets: http://[::1]:8126.
        let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
            let Some((host, after)) = rest.split_once(']') else {
                return Err("DD_TRACE_AGENT_URL has an unclosed '['".to_string());
            };
            match after.strip_prefix(':') {
                Some(p) => (host, parse_port(p)?),
                None if after.is_empty() => (host, 8126),
                None => {
                    return Err("DD_TRACE_AGENT_URL has unexpected text after ']'".to_string());
                }
            }
        } else {
            match authority.rsplit_once(':') {
                Some((h, p)) => (h, parse_port(p)?),
                None => (authority, 8126),
            }
        };
        if host.is_empty() {
            return Err("DD_TRACE_AGENT_URL names no host".to_string());
        }
        return Ok(Agent::Tcp {
            host: host.to_string(),
            port,
        });
    }
    Ok(Agent::Tcp {
        host: host.unwrap_or("localhost").to_string(),
        port: port.map(parse_port).transpose()?.unwrap_or(8126),
    })
}

/// `DD_TAGS`: `key:value` pairs separated by commas or spaces. A tag with no value is skipped.
pub(crate) fn parse_tags(raw: &str) -> Vec<(String, String)> {
    raw.split([',', ' '])
        .filter_map(|pair| pair.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .filter(|(k, v)| !k.is_empty() && !v.is_empty())
        .collect()
}

/// `DD_TRACE_SAMPLE_RATE` read: a number from 0 to 1, else `Err` with what is wrong.
fn sample_rate_from(raw: Option<&str>) -> Result<Option<f64>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    match raw.parse::<f64>() {
        Ok(rate) if (0.0..=1.0).contains(&rate) => Ok(Some(rate)),
        _ => Err(format!(
            "DD_TRACE_SAMPLE_RATE={raw} is not a number from 0 to 1; every step trace is kept"
        )),
    }
}

/// `DD_TRACE_SAMPLE_RATE`: the share of step traces kept. A malformed value keeps every trace
/// and is a warning, once: sampling is never a reason to switch tracing off.
pub(crate) fn sample_rate_from_env() -> Option<f64> {
    sample_rate_from(env_var("DD_TRACE_SAMPLE_RATE").as_deref()).unwrap_or_else(|problem| {
        barca_compile::warnings::warn_once(&format!("telemetry 'datadog': {problem}"));
        None
    })
}

/// `DD_TRACE_ENABLED`: on when unset, and when set only for `true` or `1` (any case). This is
/// what Python's `ddtrace` does, so `false`, `0`, `no`, `off` and an empty value all silence
/// barca together with the services around it.
fn tracing_enabled(raw: Option<&str>) -> bool {
    raw.is_none_or(|v| v.eq_ignore_ascii_case("true") || v == "1")
}

/// What the live path did for one run, shared by its sender and the end of the run.
#[derive(Default)]
struct Live {
    /// Steps whose traces were queued or dropped: the end of the run sends only the others.
    steps: Mutex<HashSet<String>>,
    /// Traces queued or in flight.
    pending: AtomicUsize,
    /// Woken when `pending` reaches zero.
    idle: tokio::sync::Notify,
    /// Traces dropped because [`QUEUE_TRACES`] were already waiting, and the first of them.
    dropped: AtomicUsize,
    first_dropped: Mutex<Option<String>>,
    /// Traces in a request that failed: the Agent refused it, could not be reached or did not
    /// answer in time. They are not sent again.
    failed: AtomicUsize,
    /// The end of the run stopped waiting: what is still queued is discarded, not sent.
    abandoned: AtomicBool,
}

/// The step traces of a run that did not reach the Agent, by why.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Lost {
    /// Dropped when they were queued: [`QUEUE_TRACES`] were already waiting.
    pub queue_full: usize,
    /// In a request that failed.
    pub failed: usize,
    /// Still queued, or in a request the Agent had not answered, when the end of the run
    /// stopped waiting ([`FLUSH_TIMEOUT`]).
    pub unsent: usize,
}

impl Lost {
    pub(crate) fn total(self) -> usize {
        self.queue_full + self.failed + self.unsent
    }
}

impl Live {
    fn note(&self, node_id: String) {
        if let Ok(mut steps) = self.steps.lock() {
            steps.insert(node_id);
        }
    }

    /// `n` traces left the queue, delivered or not.
    fn done(&self, n: usize) {
        if self.pending.fetch_sub(n, Ordering::SeqCst) == n {
            self.idle.notify_waiters();
        }
    }

    /// Wait until nothing is queued or in flight.
    async fn flush(&self) {
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.pending.load(Ordering::SeqCst) == 0 {
                return;
            }
            idle.await;
        }
    }

    /// The end of the run: wait up to `wait` for the queue to drain, then give up on what is
    /// left. Says what did not reach the Agent.
    async fn settle(&self, wait: Duration) -> Lost {
        let drained = tokio::time::timeout(wait, self.flush()).await.is_ok();
        let unsent = if drained {
            0
        } else {
            // The sender discards what is queued from here on: a `barca serve` run must not
            // leave a sender behind it that is still working through a slow Agent's queue.
            self.abandoned.store(true, Ordering::SeqCst);
            self.pending.load(Ordering::SeqCst)
        };
        Lost {
            queue_full: self.dropped.load(Ordering::SeqCst),
            failed: self.failed.load(Ordering::SeqCst),
            unsent,
        }
    }
}

fn live_runs() -> &'static Mutex<HashMap<String, Arc<Live>>> {
    static LIVE: OnceLock<Mutex<HashMap<String, Arc<Live>>>> = OnceLock::new();
    LIVE.get_or_init(Default::default)
}

/// The live path of run `run_id`; forgets the run.
fn take_live(run_id: &str) -> Option<Arc<Live>> {
    live_runs()
        .lock()
        .ok()
        .and_then(|mut all| all.remove(run_id))
}

/// One run's queue of step traces and the task that sends it.
struct Queue {
    tx: tokio::sync::mpsc::Sender<Queued>,
    live: Arc<Live>,
}

/// A step's trace ready to send: its spans as a JSON array.
struct Queued {
    node_id: String,
    trace: Vec<u8>,
}

impl std::fmt::Debug for Queue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queue")
            .field("pending", &self.live.pending.load(Ordering::Relaxed))
            .finish()
    }
}

impl Queue {
    /// The queue of run `run_id` and its sender, on the current runtime; `None` without one
    /// (a test's sync caller), and then the end of the run sends every step.
    fn start(exporter: Arc<Datadog>, run_id: &str) -> Option<Self> {
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let (tx, rx) = tokio::sync::mpsc::channel(QUEUE_TRACES);
        let live = Arc::new(Live::default());
        if let Ok(mut all) = live_runs().lock() {
            all.insert(run_id.to_string(), Arc::clone(&live));
        }
        runtime.spawn(deliver(exporter, Arc::clone(&live), rx));
        Some(Self { tx, live })
    }

    /// Queue `trace`, or drop and count it when the queue is full. Never waits.
    fn push(&self, node_id: String, trace: Vec<u8>) {
        self.live.note(node_id.clone());
        self.live.pending.fetch_add(1, Ordering::SeqCst);
        if let Err(refused) = self.tx.try_send(Queued { node_id, trace }) {
            let node_id = match refused {
                tokio::sync::mpsc::error::TrySendError::Full(q)
                | tokio::sync::mpsc::error::TrySendError::Closed(q) => q.node_id,
            };
            self.live.dropped.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut first) = self.live.first_dropped.lock() {
                first.get_or_insert(node_id);
            }
            self.live.done(1);
        }
    }
}

/// Send a run's queued step traces until the run's [`Dispatch`] is gone: each request takes
/// what is waiting (up to [`BATCH_TRACES`] and [`BATCH_BYTES`]) and has
/// [`super::EXPORT_TIMEOUT`]. One request is in flight at a time.
async fn deliver(
    exporter: Arc<Datadog>,
    live: Arc<Live>,
    mut rx: tokio::sync::mpsc::Receiver<Queued>,
) {
    while let Some(first) = rx.recv().await {
        if live.abandoned.load(Ordering::SeqCst) {
            // The run is over and stopped waiting; these were counted as not sent.
            live.done(1);
            continue;
        }
        let mut bytes = first.trace.len();
        let mut batch = vec![first];
        while batch.len() < BATCH_TRACES && bytes < BATCH_BYTES {
            let Ok(next) = rx.try_recv() else {
                break;
            };
            bytes += next.trace.len();
            batch.push(next);
        }
        let traces: Vec<&[u8]> = batch.iter().map(|q| q.trace.as_slice()).collect();
        let result = tokio::time::timeout(
            super::EXPORT_TIMEOUT,
            exporter.send(&request_body(&traces), traces.len()),
        )
        .await
        .unwrap_or_else(|_| {
            Err(format!(
                "no reply within {}s",
                super::EXPORT_TIMEOUT.as_secs()
            ))
        });
        let what = match batch.len() {
            1 => format!("step {}", batch[0].node_id),
            n => format!("step {} and {} more", batch[0].node_id, n - 1),
        };
        if result.is_err() {
            live.failed.fetch_add(batch.len(), Ordering::SeqCst);
        }
        super::delivered("datadog", &what, result);
        live.done(batch.len());
    }
}

/// A request body of `traces`, each a JSON array of spans: `[[...],[...]]`.
fn request_body(traces: &[&[u8]]) -> Vec<u8> {
    let mut body = Vec::with_capacity(traces.iter().map(|t| t.len() + 1).sum::<usize>() + 2);
    body.push(b'[');
    for (i, trace) in traces.iter().enumerate() {
        if i > 0 {
            body.push(b',');
        }
        body.extend_from_slice(trace);
    }
    body.push(b']');
    body
}

/// `traces` in request-sized groups: at most [`BATCH_TRACES`] each, and no more once one
/// reaches [`BATCH_BYTES`].
fn batches(traces: &[Vec<u8>]) -> Vec<Vec<&[u8]>> {
    let mut out: Vec<Vec<&[u8]>> = Vec::new();
    let mut bytes = 0;
    for trace in traces {
        match out.last_mut() {
            Some(last) if last.len() < BATCH_TRACES && bytes < BATCH_BYTES => {
                bytes += trace.len();
                last.push(trace);
            }
            _ => {
                bytes = trace.len();
                out.push(vec![trace]);
            }
        }
    }
    out
}

/// Whether the last run's live path dropped traces: the warning is printed when dropping
/// starts, not on every run, like a delivery failure.
static DROPPING: AtomicBool = AtomicBool::new(false);

/// Say once, when it starts, that the Agent did not keep up and traces were dropped.
fn report_dropped(run_id: &str, dropped: usize, first: Option<&str>) {
    if dropped == 0 {
        DROPPING.store(false, Ordering::SeqCst);
        return;
    }
    if !DROPPING.swap(true, Ordering::SeqCst) {
        let first = first
            .map(|f| format!(", the first {f}"))
            .unwrap_or_default();
        barca_model::errln!(
            "[barca] warning: telemetry 'datadog' dropped {dropped} step traces of run \
             {run_id}{first}: {QUEUE_TRACES} were already waiting for the Agent"
        );
    }
}

/// Whether the last run ended with step traces the Agent had not taken, like [`DROPPING`].
static UNSENT: AtomicBool = AtomicBool::new(false);

/// Say once, when it starts, that runs end with step traces still waiting for the Agent. A
/// request that failed has its own line ([`super::delivered`]), and a full queue
/// [`report_dropped`]'s.
fn report_undelivered(run_id: &str, lost: Lost) {
    if lost.unsent == 0 {
        UNSENT.store(false, Ordering::SeqCst);
    } else if !UNSENT.swap(true, Ordering::SeqCst) {
        barca_model::errln!(
            "[barca] warning: telemetry 'datadog' dropped {} step traces of run {run_id}: \
             the Agent had not taken them {}s after the run ended",
            lost.unsent,
            FLUSH_TIMEOUT.as_secs()
        );
    }
}

/// The steps of `run` whose traces the end of the run sends: those that ran or failed and
/// are not in `sent`. A cached or skipped step has no trace.
fn to_send<'a>(
    run: &'a RunReport,
    sent: &'a HashSet<String>,
) -> impl Iterator<Item = &'a StepReport> {
    run.steps.iter().filter(move |s| {
        matches!(s.outcome, StepOutcome::Ran | StepOutcome::Failed) && !sent.contains(&s.node_id)
    })
}

/// `DD_SERVICE`, or `barca`: the one service every span reports as.
pub(crate) fn service_from_env() -> String {
    env_var("DD_SERVICE").unwrap_or_else(|| "barca".to_string())
}

/// One run's live exporter: it tells each worker the trace its `barca.execute` span joins,
/// and sends a step's trace the moment the step ends.
#[derive(Debug)]
pub(crate) struct Dispatch {
    /// What each step sent to a worker carries; the worker loop holds it too.
    trace: Arc<StepTrace>,
    /// Each node's direct upstream node ids, sorted, by base id.
    upstream: HashMap<String, Vec<String>>,
    /// `None` when `DD_TRACE_ENABLED` switches tracing off or the settings are malformed;
    /// the configured integration has already said so.
    exporter: Option<Arc<Datadog>>,
    /// The run's queue of step traces, started by the first step that ends.
    queue: OnceLock<Option<Queue>>,
}

impl Dispatch {
    pub fn new(dag: &barca_model::dag::Dag, job: &str, run_id: &str) -> Self {
        let upstream = dag
            .topo_order()
            .into_iter()
            .map(|id| {
                let mut ids: Vec<String> =
                    dag.upstream(id).into_iter().map(str::to_string).collect();
                ids.sort();
                ids.dedup();
                (id.to_string(), ids)
            })
            .collect();
        Self {
            trace: Arc::new(StepTrace::new(
                dag,
                job,
                run_id,
                service_from_env(),
                project_from_cwd(),
                sample_rate_from_env(),
            )),
            upstream,
            exporter: Datadog::from_env().ok().flatten().map(Arc::new),
            queue: OnceLock::new(),
        }
    }

    /// The trace context the worker loop attaches to each step it sends.
    pub(crate) fn trace(&self) -> Arc<StepTrace> {
        Arc::clone(&self.trace)
    }

    fn node(&self, base: &str) -> Arc<NodeContext> {
        self.trace.node(base)
    }

    /// The `datadog` object of a step sent to a worker ([`StepTrace::context`]).
    #[cfg(test)]
    pub fn context(&self, reported: &barca_model::StepId, attempt: u32) -> Value {
        self.trace.context(reported, attempt)
    }

    fn report(&self, node_id: &str, outcome: StepOutcome, start: u64, duration: u64) -> StepReport {
        let id = barca_model::StepId::parse(node_id);
        StepReport {
            node_id: node_id.to_string(),
            node: self.node(id.base_id()),
            partition: (!id.partition.is_empty()).then(|| id.partition.suffix()),
            outcome,
            start_unix_ns: start,
            duration_ns: duration,
            attempts: None,
            run_hash: None,
            upstream: self.upstream.get(id.base_id()).cloned().unwrap_or_default(),
            size_bytes: None,
            digest: None,
            cpu_seconds: None,
            max_rss_bytes: None,
            sink_seconds: None,
            error_type: None,
            error_message: None,
            error_traceback: None,
        }
    }

    /// A step ran: `artifact` is what its worker reported. Sends the step's trace.
    pub(crate) fn step_finished(
        &self,
        node_id: &str,
        artifact: &Value,
        attempts: u32,
        run_hash: &str,
    ) {
        self.send(self.finished_report(node_id, artifact, attempts, run_hash));
    }

    /// The report of a step that ran, from the artifact its worker reported.
    fn finished_report(
        &self,
        node_id: &str,
        artifact: &Value,
        attempts: u32,
        run_hash: &str,
    ) -> StepReport {
        let ns = |seconds: f64| (seconds.max(0.0) * 1e9) as u64;
        let number = |key: &str| artifact.get(key).and_then(|v| v.as_f64());
        let now = barca_model::time::unix_nanos(std::time::SystemTime::now()) as u64;
        // Placed by the worker's clock: the function, writing its result and then its sinks
        // (`finished_at` and `wall_seconds` are taken before the sinks, #1004).
        let sinks = number("sink_seconds").unwrap_or(0.0).max(0.0);
        let (start, duration) = match (number("finished_at"), number("wall_seconds")) {
            (Some(finished), Some(wall)) => (ns(finished - wall), ns(wall + sinks)),
            _ => {
                let wall = ns(number("elapsed_seconds").unwrap_or(0.0));
                (now.saturating_sub(wall), wall)
            }
        };
        let mut step = self.report(node_id, StepOutcome::Ran, start, duration);
        step.attempts = Some(attempts);
        step.run_hash = Some(run_hash.to_string());
        step.size_bytes = artifact.get("size_bytes").and_then(|v| v.as_u64());
        step.digest = artifact
            .get("content_hash")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        step.cpu_seconds = number("cpu_seconds");
        step.max_rss_bytes = artifact.get("max_rss_bytes").and_then(|v| v.as_u64());
        step.sink_seconds = number("sink_seconds");
        step
    }

    /// A step failed for good (its retries spent). Sends the step's trace.
    pub(crate) fn step_failed(&self, failure: &barca_compile::dispatch::StepFailure) {
        self.send(self.failed_report(failure));
    }

    /// The report of a step that failed for good.
    fn failed_report(&self, failure: &barca_compile::dispatch::StepFailure) -> StepReport {
        let (error_type, error_message, error_traceback) =
            crate::persist::exception_of(&failure.error);
        let now = barca_model::time::unix_nanos(std::time::SystemTime::now()) as u64;
        // From the first attempt's start to the failure, retries and backoff inside.
        let (start, duration) = match (failure.error.started_unix_ns, failure.error.elapsed_seconds)
        {
            (Some(started), Some(wall)) => (started, (wall.max(0.0) * 1e9) as u64),
            _ => (now, 0),
        };
        let mut step = self.report(&failure.node_id, StepOutcome::Failed, start, duration);
        step.attempts = Some(failure.error.attempts);
        step.error_type = Some(error_type);
        step.error_message = Some(error_message);
        step.error_traceback = error_traceback;
        step
    }

    /// Queue `step`'s trace for the run's sender. Never waits: a full queue drops it.
    fn send(&self, step: StepReport) {
        let Some(exporter) = &self.exporter else {
            return;
        };
        let queue = self
            .queue
            .get_or_init(|| Queue::start(Arc::clone(exporter), &self.trace.run_id));
        let Some(queue) = queue else {
            return;
        };
        let trace = exporter.step_trace(&self.trace.run_id, &self.trace.job, &step);
        queue.push(step.node_id, trace);
    }
}

/// The name of the directory barca runs in: the project root, which the CLI changes into.
fn project_from_cwd() -> Option<String> {
    std::env::current_dir()
        .ok()?
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
}

/// A span's fields before the tags every span shares are added.
struct Span {
    trace_id: u64,
    id: u64,
    parent: Option<u64>,
    name: &'static str,
    resource: String,
    start: u64,
    duration: u64,
    error: bool,
    meta: Map<String, Value>,
    metrics: Map<String, Value>,
}

/// Error tags for a failed step: the type, the message cut to its first characters, and the
/// end of the traceback.
fn error_meta(meta: &mut Map<String, Value>, step: &StepReport) {
    if let Some(t) = &step.error_type {
        meta.insert("error.type".into(), json!(t));
    }
    if let Some(m) = &step.error_message {
        meta.insert("error.message".into(), json!(cut(m, MAX_MESSAGE_CHARS)));
    }
    if let Some(trace) = &step.error_traceback {
        meta.insert(
            "error.stack".into(),
            json!(cut_keeping_the_end(trace, MAX_STACK_CHARS)),
        );
    }
}

/// Size, CPU and memory of a step.
fn cost_metrics(metrics: &mut Map<String, Value>, step: &StepReport) {
    if let Some(bytes) = step.size_bytes {
        metrics.insert("barca.bytes".into(), json!(bytes));
    }
    if let Some(cpu) = step.cpu_seconds {
        metrics.insert("barca.cpu_seconds".into(), json!(cpu));
    }
    if let Some(rss) = step.max_rss_bytes {
        metrics.insert("barca.max_rss_bytes".into(), json!(rss));
    }
    if let Some(sinks) = step.sink_seconds {
        metrics.insert("barca.sink_seconds".into(), json!(sinks));
    }
    if let Some(attempts) = step.attempts {
        metrics.insert("barca.attempts".into(), json!(attempts));
    }
}

impl Datadog {
    /// Tags every span and metric carries, in a fixed order: `DD_TAGS`, `env`, `version`,
    /// `barca.version`, `barca.project`.
    fn deployment_tags(&self) -> Vec<(String, String)> {
        let mut tags = self.tags.clone();
        if let Some(env) = &self.env {
            tags.push(("env".to_string(), env.clone()));
        }
        if let Some(version) = &self.version {
            tags.push(("version".to_string(), version.clone()));
        }
        tags.push(("barca.version".to_string(), BARCA_VERSION.to_string()));
        if let Some(project) = &self.project {
            tags.push(("barca.project".to_string(), project.clone()));
        }
        tags
    }

    fn finish(&self, run_id: &str, span: Span) -> Value {
        let mut meta: Map<String, Value> = self
            .deployment_tags()
            .into_iter()
            .map(|(k, v)| (k, json!(v)))
            .collect();
        meta.insert("component".into(), json!("barca"));
        meta.insert("span.kind".into(), json!("internal"));
        meta.insert("barca.run_id".into(), json!(run_id));
        meta.extend(span.meta);
        let mut value = json!({
            "trace_id": span.trace_id,
            "span_id": span.id,
            "name": span.name,
            "resource": span.resource,
            "service": self.service,
            "type": "worker",
            "start": span.start,
            "duration": span.duration,
            "error": i32::from(span.error),
            "meta": meta,
            "metrics": span.metrics,
        });
        if let Some(parent) = span.parent {
            value["parent_id"] = json!(parent);
        }
        value
    }

    /// `barca.run`: what ran, how it ended and, when it failed, which asset failed first.
    fn root_span(&self, run: &RunReport, dropped: usize) -> Value {
        let subject = if !run.targets.is_empty() {
            run.targets.join(",")
        } else if !run.files.is_empty() {
            run.files.join(",")
        } else {
            "all".to_string()
        };
        let mut meta = Map::new();
        meta.insert("barca.command".into(), json!(run.command));
        meta.insert("barca.status".into(), json!(run.status));
        meta.insert("barca.job".into(), json!(run.job));
        if let Some(target) = &run.target {
            meta.insert("barca.target".into(), json!(target));
        }
        if !run.targets.is_empty() {
            meta.insert("barca.targets".into(), json!(run.targets.join(",")));
        }
        if !run.files.is_empty() {
            meta.insert("barca.files".into(), json!(run.files.join(",")));
        }
        if let Some(reason) = &run.reason {
            meta.insert("barca.reason".into(), json!(reason));
        }
        if let Some(handle) = &run.in_flight_run {
            meta.insert("barca.in_flight_run".into(), json!(handle));
        }
        // What started the run, and for a scheduled run the tick and the schedule (#393).
        meta.insert(
            "barca.trigger".into(),
            json!(run.trigger.triggered_by.as_str()),
        );
        if let Some(at) = &run.trigger.scheduled_at {
            meta.insert("barca.scheduled_at".into(), json!(at));
        }
        if let Some(id) = &run.trigger.schedule_id {
            meta.insert("barca.schedule_id".into(), json!(id));
        }
        // The trace list shows a root span's error: say which asset failed, and why.
        let first_failure = run
            .steps
            .iter()
            .filter(|s| s.outcome == StepOutcome::Failed)
            .min_by_key(|s| (s.start_unix_ns.saturating_add(s.duration_ns), &s.node_id));
        let error = !matches!(run.status.as_str(), "success" | "skipped");
        if let Some(step) = first_failure {
            let at = match &step.partition {
                Some(key) => format!("{}[{key}]", step.node.name),
                None => step.node.name.clone(),
            };
            meta.insert("barca.failed_asset".into(), json!(step.node.name));
            meta.insert("barca.failed_node_id".into(), json!(step.node_id));
            if let Some(t) = &step.error_type {
                meta.insert("error.type".into(), json!(t));
            }
            let message = step.error_message.as_deref().unwrap_or("failed");
            meta.insert(
                "error.message".into(),
                json!(cut(&format!("{at}: {message}"), MAX_MESSAGE_CHARS)),
            );
        } else if run.status == "cancelled" {
            meta.insert("error.type".into(), json!("Cancelled"));
            let why = run.reason.as_deref().unwrap_or("the run was cancelled");
            meta.insert("error.message".into(), json!(why));
        } else if error {
            meta.insert("error.type".into(), json!("RunFailed"));
            meta.insert(
                "error.message".into(),
                json!(format!(
                    "the run failed outside its steps; see `barca logs {}`",
                    run.run_id
                )),
            );
        }
        let count = |outcome| run.steps.iter().filter(|s| s.outcome == outcome).count();
        let mut metrics = Map::new();
        metrics.insert("barca.steps.total".into(), json!(run.steps_total));
        metrics.insert("barca.steps.executed".into(), json!(run.steps_executed));
        metrics.insert("barca.steps.cached".into(), json!(run.steps_cached));
        metrics.insert(
            "barca.steps.failed".into(),
            json!(count(StepOutcome::Failed)),
        );
        metrics.insert(
            "barca.steps.skipped".into(),
            json!(count(StepOutcome::Skipped)),
        );
        if dropped > 0 {
            metrics.insert("barca.traces.dropped".into(), json!(dropped));
        }
        self.finish(
            &run.run_id,
            Span {
                trace_id: trace_id(&run.run_id),
                id: run_span_id(&run.run_id),
                parent: None,
                name: "barca.run",
                resource: format!("{} {subject}", run.command),
                start: run.start_unix_ns,
                duration: run.duration_ns,
                // A skipped tick is not an error: the run in flight brings the node up to date.
                error,
                meta,
                metrics,
            },
        )
    }

    /// `barca.step`, the root of a step's trace: the node, its place in the pipeline, how the
    /// step ended and what it cost. `job` is the run's `barca.job`.
    fn step_span(&self, run_id: &str, job: &str, step: &StepReport) -> Value {
        let node = &step.node;
        let mut meta = Map::new();
        meta.insert("barca.job".into(), json!(job));
        meta.insert("barca.node_id".into(), json!(step.node_id));
        node_meta(&mut meta, node);
        if let Some(partition) = &step.partition {
            meta.insert("barca.partition".into(), json!(partition));
        }
        meta.insert("barca.outcome".into(), json!(step.outcome.as_str()));
        if let Some(hash) = &step.run_hash {
            meta.insert("barca.run_hash".into(), json!(hash));
        }
        // Span tags are strings: the ids, comma-separated.
        if !step.upstream.is_empty() {
            meta.insert("barca.upstream".into(), json!(step.upstream.join(",")));
        }
        if let Some(digest) = &step.digest {
            meta.insert("barca.digest".into(), json!(digest));
        }
        error_meta(&mut meta, step);
        let mut metrics = Map::new();
        cost_metrics(&mut metrics, step);
        self.finish(
            run_id,
            Span {
                trace_id: step_trace_id(run_id, &step.node_id),
                id: step_span_id(run_id, &step.node_id),
                parent: None,
                name: "barca.step",
                resource: node.name.clone(),
                start: step.start_unix_ns,
                duration: step.duration_ns,
                error: step.outcome == StepOutcome::Failed,
                meta,
                metrics,
            },
        )
    }

    /// One trace, `[root, ...]` (a request body holds several: [`request_body`]). The root
    /// carries what Datadog reads from a trace's first span: the sampling decision and the
    /// trace id's upper half.
    fn trace_spans(
        &self,
        mut spans: Vec<Value>,
        trace_id_high: u64,
        sampling: Sampling,
    ) -> Vec<u8> {
        if let Some(root) = spans.first_mut() {
            root["meta"]["_dd.p.tid"] = json!(format!("{trace_id_high:016x}"));
            root["meta"]["_dd.p.dm"] = json!(sampling.decision_maker);
            root["metrics"]["_sampling_priority_v1"] = json!(sampling.priority);
            if let Some(rate) = sampling.rate {
                root["metrics"]["_dd.rule_psr"] = json!(rate);
            }
        }
        serde_json::to_vec(&Value::Array(spans)).unwrap_or_default()
    }

    /// The run's own trace: its `barca.run` span, always kept (these are jobs, not sampled
    /// requests). `dropped` counts the step traces that did not reach the Agent ([`Lost`]).
    pub(crate) fn run_trace(&self, run: &RunReport, dropped: usize) -> Vec<u8> {
        self.trace_spans(
            vec![self.root_span(run, dropped)],
            trace_id_high(&run.run_id),
            KEEP,
        )
    }

    /// A step's trace: its `barca.step` span (the worker's Python spans join it on their own),
    /// kept unless `DD_TRACE_SAMPLE_RATE` samples it out.
    pub(crate) fn step_trace(&self, run_id: &str, job: &str, step: &StepReport) -> Vec<u8> {
        let trace_id = step_trace_id(run_id, &step.node_id);
        self.trace_spans(
            vec![self.step_span(run_id, job, step)],
            step_trace_id_high(run_id, &step.node_id),
            step_sampling(trace_id, self.sample_rate),
        )
    }

    /// The root span of a trace body (tests).
    #[cfg(test)]
    fn root_of(trace: &[u8]) -> Value {
        let spans: Value = serde_json::from_slice(trace).unwrap();
        spans[0].clone()
    }
}

impl Datadog {
    /// `Ok(None)` when `DD_TRACE_ENABLED` switches tracing off.
    pub(crate) fn from_env() -> Result<Option<Self>, String> {
        // Read raw: an empty value is a setting too, and it means off.
        let enabled = std::env::var("DD_TRACE_ENABLED").ok();
        if !tracing_enabled(enabled.as_deref().map(str::trim)) {
            return Ok(None);
        }
        Ok(Some(Self {
            agent: agent_from(
                env_var("DD_TRACE_AGENT_URL").as_deref(),
                env_var("DD_AGENT_HOST").as_deref(),
                env_var("DD_TRACE_AGENT_PORT").as_deref(),
            )?,
            service: service_from_env(),
            env: env_var("DD_ENV"),
            version: env_var("DD_VERSION"),
            tags: env_var("DD_TAGS")
                .map(|raw| parse_tags(&raw))
                .unwrap_or_default(),
            project: project_from_cwd(),
            statsd: dogstatsd::Target::from_env(),
            sample_rate: sample_rate_from_env(),
        }))
    }
}

/// `PUT` the body to the Agent over an open connection and check it was accepted.
async fn put<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    host: &str,
    body: &[u8],
    traces: usize,
) -> Result<(), String> {
    let head = format!(
        "PUT {INTAKE_PATH} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nX-Datadog-Trace-Count: {traces}\r\nDatadog-Meta-Lang: rust\r\n\
         Datadog-Meta-Tracer-Version: {}\r\nConnection: close\r\n\r\n",
        body.len(),
        env!("CARGO_PKG_VERSION")
    );
    let io = |e: std::io::Error| e.to_string();
    stream.write_all(head.as_bytes()).await.map_err(io)?;
    stream.write_all(body).await.map_err(io)?;
    stream.flush().await.map_err(io)?;

    let mut reply = Vec::new();
    let mut chunk = [0u8; 256];
    while !reply.contains(&b'\n') {
        let n = stream.read(&mut chunk).await.map_err(io)?;
        if n == 0 {
            break;
        }
        reply.extend_from_slice(&chunk[..n]);
    }
    let status_line = String::from_utf8_lossy(&reply);
    let status_line = status_line.lines().next().unwrap_or("").trim();
    match status_line.split_whitespace().nth(1) {
        Some(code) if code.starts_with('2') => Ok(()),
        Some(_) => Err(format!("the Agent answered '{status_line}'")),
        None => Err("the Agent closed the connection without answering".to_string()),
    }
}

impl Datadog {
    /// `barca serve`'s state as DogStatsD gauges, and an event when it starts or stops.
    fn server_packets(&self, server: &ServerReport) -> Vec<String> {
        use super::ServerPhase;
        let mut tags: Vec<(String, String)> = vec![("service".into(), self.service.clone())];
        tags.extend(self.deployment_tags());
        tags.push(("barca.read_only".into(), server.read_only.to_string()));
        tags.push(("barca.watch".into(), server.watch.to_string()));
        tags.push(("barca.scheduling".into(), server.scheduling.to_string()));
        let up = if server.phase == ServerPhase::Stop {
            0
        } else {
            1
        };
        let mut packets = vec![
            dogstatsd::gauge("barca.serve.up", up as f64, &tags),
            dogstatsd::gauge("barca.serve.schedules", server.schedules as f64, &tags),
            dogstatsd::gauge("barca.serve.files", server.files as f64, &tags),
        ];
        if let Some(nodes) = server.nodes {
            packets.push(dogstatsd::gauge("barca.serve.nodes", nodes as f64, &tags));
        }
        let what = match server.phase {
            ServerPhase::Start => Some("started"),
            ServerPhase::Stop => Some("stopped"),
            ServerPhase::Heartbeat => None,
        };
        if let Some(what) = what {
            let text = format!(
                "barca {BARCA_VERSION} serve {what}: {} files, {} schedules{}",
                server.files,
                server.schedules,
                if server.read_only { ", read-only" } else { "" }
            );
            packets.push(dogstatsd::event(
                &format!("barca serve {what}"),
                &text,
                &tags,
            ));
        }
        packets
    }

    /// `PUT` a request body of `traces` traces to the Agent.
    async fn send(&self, body: &[u8], traces: usize) -> Result<(), String> {
        match &self.agent {
            Agent::Tcp { host, port } => {
                let stream = tokio::net::TcpStream::connect((host.as_str(), *port))
                    .await
                    .map_err(|e| format!("cannot reach the Datadog Agent at {host}:{port}: {e}"))?;
                let authority = if host.contains(':') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                put(stream, &authority, body, traces).await
            }
            Agent::Unix { path } => {
                let stream = tokio::net::UnixStream::connect(path)
                    .await
                    .map_err(|e| format!("cannot reach the Datadog Agent at {path}: {e}"))?;
                put(stream, "localhost", body, traces).await
            }
        }
    }
}

impl Integration for Datadog {
    fn export_server<'a>(&'a self, server: &'a ServerReport) -> super::Export<'a> {
        Box::pin(async move {
            let target = self.statsd.as_ref().map_err(Clone::clone)?;
            dogstatsd::send(target, &self.server_packets(server)).await
        })
    }

    /// The run's trace and the trace of every step that ran or failed and that the live
    /// path did not queue (a failure recorded without a worker, a run without a runtime), once
    /// the live queue has drained or [`FLUSH_TIMEOUT`] has passed. Cached and skipped steps
    /// send nothing.
    fn export<'a>(
        &'a self,
        run: &'a RunReport,
        _history: &'a super::JobHistory,
    ) -> super::Export<'a> {
        Box::pin(async move {
            let (sent, dropped) = match take_live(&run.run_id) {
                Some(live) => {
                    let lost = live.settle(FLUSH_TIMEOUT).await;
                    let first = live.first_dropped.lock().ok().and_then(|f| f.clone());
                    report_dropped(&run.run_id, lost.queue_full, first.as_deref());
                    report_undelivered(&run.run_id, lost);
                    let sent = live.steps.lock().map(|s| s.clone()).unwrap_or_default();
                    (sent, lost.total())
                }
                None => (HashSet::new(), 0),
            };
            let mut traces = vec![self.run_trace(run, dropped)];
            traces.extend(
                to_send(run, &sent).map(|step| self.step_trace(&run.run_id, &run.job, step)),
            );
            for batch in batches(&traces) {
                self.send(&request_body(&batch), batch.len()).await?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
