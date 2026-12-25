//! Starting a run on the server and following it to its outcome (`barca get|run --server`):
//! `POST /runs`, the event stream ([`super::follow`]), Ctrl-C and the outcome, printed as a
//! local run prints them.

use super::follow::{Follow, Followed, outcome_of};
use super::{Server, in_files, reconnect_window};
use crate::error::{CliError, Context, ErrorKind, list_hint};
use barca_service::BarcaError;
use barca_service::outcome::{Outcome, RunCommand, RunRequest};
use barca_service::{RunEvent, lines::LineWhen};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;

/// A `get` or `run` to start on the server, with how this machine prints it.
pub(crate) struct RunArgs {
    pub(crate) command: RunCommand,
    pub(crate) targets: Vec<String>,
    /// The files as typed (rebased onto the root by [`Server::deployed_files`]).
    pub(crate) files: Vec<PathBuf>,
    pub(crate) refresh: Option<Vec<String>>,
    pub(crate) no_cascade: bool,
    pub(crate) refresh_all: bool,
    pub(crate) dry_run: bool,
    pub(crate) agent: bool,
    /// How the result prints: for `get`, `Json` is `--json`, `Pretty` the summary and paths,
    /// and `Value` the paths alone (`-o path`); for `run`, as its `-o` says.
    pub(crate) mode: barca_service::report::ResultFormat,
    /// `get -o value`: the server reads the values, and they print as locally.
    pub(crate) values: bool,
    /// `get --partition`, as typed.
    pub(crate) partition: Option<String>,
    /// `--with-upstream`: sent as `with_upstream`, to a server that takes it
    /// ([`takes_with_upstream`]).
    pub(crate) with_upstream: bool,
    /// `--batch`, as typed (each `V` or `NODE=V`).
    pub(crate) batch: Vec<String>,
    pub(crate) fields: Option<Vec<String>>,
    pub(crate) env: Option<String>,
    /// `--allow-paused`.
    pub(crate) allow_paused: bool,
    /// `--queue`.
    pub(crate) queue: barca_service::outcome::QueuePlace,
    /// `--sinks`, as typed: checked against the server's mode ([`sinks_agree`]), never sent.
    pub(crate) sinks: Option<String>,
}

/// `barca get|run ... --server`: start the run on the server, print its lines as they come,
/// then its outcome, and end as a local run of the same command ends.
pub(crate) async fn run(server: &Server, args: RunArgs, ctx: &Context) -> Result<(), CliError> {
    let window = reconnect_window()?;
    let health = server.health(args.env.as_deref()).await?;
    sinks_agree(server, &health, &args)?;
    takes_with_upstream(server, &health, args.with_upstream)?;
    let files = server.deployed_files(&args.files).await?;
    let request = RunRequest {
        command: args.command,
        targets: args.targets.clone(),
        files,
        refresh: args.refresh.clone().unwrap_or_default(),
        refresh_all: args.refresh_all,
        include_manual: false,
        cascade: !args.no_cascade,
        dry_run: args.dry_run,
        agent: args.agent,
        values: args.values,
        partition: args.partition.clone(),
        with_upstream: args.with_upstream,
        batch: args.batch.clone(),
        allow_paused: args.allow_paused,
        queue: args.queue,
        reason: None,
    };
    let body = serde_json::to_value(&request).expect("a run request is JSON");
    let answer = server
        .post_json("/runs", &body)
        .await
        .map_err(|e| with_typed_files(e, ctx))?;
    if args.dry_run {
        return print_dry_run(server, &answer, &args, &request.files).await;
    }
    let accepted = serde_json::from_str::<Value>(&answer).unwrap_or_default();
    let run_id = accepted["run_id"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| server.unexpected("POST /runs", "no run_id in the answer"))?;
    if let Some(line) = waiting_line(server, &accepted) {
        barca_service::errln!("{line}");
    }
    let outcome = stream(server, &run_id, &args, window).await?;
    let (rendered, error) = outcome
        .render(
            args.command,
            &args.targets,
            args.mode,
            args.values,
            args.fields.as_deref(),
        )
        .map_err(|e| server.unexpected("the run's outcome", &e))?;
    crate::print::emit(rendered);
    match error {
        Some(envelope) => Err(with_typed_files(envelope, ctx)),
        None => Ok(()),
    }
}

/// The sinks mode this machine asks for against the one the server runs with (#1389). A
/// request does not carry the setting: the server's runs follow the `BARCA_SINKS` and
/// barca.toml it read when it started. So a client that sets one (`--sinks`, `BARCA_SINKS`,
/// or `sinks` under `[env.<name>]` of the barca.toml here, for the environment the server
/// runs) refuses, before anything is sent, a run the server would write differently: a
/// usage error naming both. A client that sets nothing takes the server's mode, which the
/// run says on stderr and in `sinks_mode`.
///
/// A server that reports no `sinks_mode` writes sinks as declared (so does one before
/// 0.64.0, which does not know the setting). A relative `local:<dir>` is under each side's
/// own project root: it agrees with another machine's server whose directory ends with it.
fn sinks_agree(server: &Server, health: &Value, args: &RunArgs) -> Result<(), CliError> {
    use barca_service::sinks_mode::SinksMode;
    let usage = |e: BarcaError| CliError::from_barca(e, &Context::default());
    let cwd = std::env::current_dir()
        .map_err(|e| usage(BarcaError::Other(format!("cannot determine cwd: {e}"))))?;
    let Some(mine) = barca_service::config::client_sinks(
        &cwd,
        args.sinks.as_deref(),
        args.env.as_deref(),
        health["env"].as_str(),
    )
    .map_err(usage)?
    else {
        return Ok(());
    };
    let theirs = health
        .get("sinks_mode")
        .and_then(|mode| serde_json::from_value(mode.clone()).ok())
        .map(|report| SinksMode::of_report(&report))
        .unwrap_or_default();
    let same_place = match (&mine.relative_dir, &theirs) {
        (Some(relative), SinksMode::Local(dir)) if !server.project => {
            std::path::Path::new(dir).ends_with(relative)
        }
        _ => false,
    };
    if mine.mode == theirs || same_place {
        return Ok(());
    }
    let setting = match mine.source {
        barca_service::sinks_mode::SinksSource::Flag => format!("--sinks {}", mine.raw),
        barca_service::sinks_mode::SinksSource::EnvVar => {
            format!("{}={}", barca_service::sinks_mode::ENV_VAR, mine.raw)
        }
        _ => format!(
            "sinks = \"{}\" under [env.{}] in barca.toml",
            mine.raw, mine.env
        ),
    };
    let version = health["version"].as_str().unwrap_or("unknown");
    Err(CliError::from_prose(
        ErrorKind::Usage,
        format!(
            "error: sinks are {} on this machine ({setting}) and {} on the barca server at {} \
             (barca {version}), which runs this `barca {}` and writes its sinks as its own \
             settings said when it started\nGive the server the same setting (`sinks` under \
             [env.{}] in its barca.toml, or {} in its environment) and restart it, or leave the \
             setting out here to run with the server's. {} (barca docs sinks)",
            mine.mode.describe(),
            theirs.describe(),
            server.shown_url,
            args.command.as_str(),
            mine.env,
            barca_service::sinks_mode::ENV_VAR,
            server.instead(),
        ),
    ))
}

/// `--with-upstream` goes to a server that takes it (#1390): `capabilities.with_upstream` of
/// its `GET /health`. A server that does not say so (0.64.0 and earlier) would run the request
/// without the flag, or refuse a body it does not know, so the command is a usage error here,
/// before anything is sent, naming the server's version. Without the flag nothing is checked
/// and nothing is sent: such a request is the one an older server knows.
pub(super) fn takes_with_upstream(
    server: &Server,
    health: &Value,
    with_upstream: bool,
) -> Result<(), CliError> {
    if !with_upstream || health["capabilities"]["with_upstream"].as_bool() == Some(true) {
        return Ok(());
    }
    let version = health["version"].as_str().unwrap_or("unknown");
    Err(CliError::from_prose(
        ErrorKind::Usage,
        format!(
            "error: --with-upstream is not taken by the barca server at {} (barca {version}): \
             it computes what the selected keys read whole only from cache\nUpgrade the server \
             (a barca after 0.64.0 takes the flag), or bring the upstream up to date there \
             without --partition and leave --with-upstream out. {} (barca docs partitions)",
            server.shown_url,
            server.instead(),
        ),
    ))
}

/// The line a run accepted by a draining server prints (every mode): it waits for the next
/// server, not for the runs ahead of it (#1011). `None` for any other answer.
fn waiting_line(server: &Server, accepted: &Value) -> Option<String> {
    if accepted["waiting_for"].as_str() != Some("restart") {
        return None;
    }
    let place = accepted["position"]
        .as_u64()
        .map_or(String::new(), |p| format!(" (position {p})"));
    Some(format!(
        "[barca] run {} is queued behind a restart{place}: the server at {} is draining and \
         starts no run; it starts when the next server is up",
        accepted["run_id"].as_str().unwrap_or("?"),
        server.shown_url
    ))
}

/// A server's target error (unknown or ambiguous) ends with the `barca list` pointer naming the
/// files the user typed, as a local `get`/`run` ends it (`get_run_error`): the server names its
/// own files, or none. Other usage errors keep the server's own remediation (#492).
fn with_typed_files(mut error: CliError, ctx: &Context) -> CliError {
    if error.kind != ErrorKind::Usage {
        return error;
    }
    error.remediation = Some(match error.remediation.take() {
        Some(r) if r.starts_with("Run `barca list") => list_hint(&ctx.files),
        Some(r) => r,
        // The envelope's remediation is always a string (`barca docs contract`).
        None => format!("See `barca {} --help`.", ctx.command),
    });
    error
}

/// `--dry-run`: the server answers with the `--dry-run --json` body at once. The stderr lines a
/// local dry run prints before it are rebuilt here: the tasks a `get` without a target skips
/// (from the server's `/list`) and the plan warnings (from the body).
async fn print_dry_run(
    server: &Server,
    answer: &str,
    args: &RunArgs,
    files: &[String],
) -> Result<(), CliError> {
    let result: barca_service::results::ExplainResult = serde_json::from_str(answer)
        .map_err(|e| server.unexpected("POST /runs (dry run)", &e.to_string()))?;
    if args.command == RunCommand::Get && args.targets.is_empty() {
        let list = server.get_json("/list").await?;
        let nodes: Vec<barca_service::report::ListNode> =
            serde_json::from_value(list["nodes"].clone())
                .map_err(|e| server.unexpected("GET /list", &e.to_string()))?;
        let kinds: Vec<(&str, barca_service::NodeKind)> = nodes
            .iter()
            .filter(|n| in_files(&n.id, files))
            .map(|n| (n.id.as_str(), n.kind))
            .collect();
        let file_args = if files.is_empty() {
            server.deployed().await?
        } else {
            files.to_vec()
        };
        if let Some(note) = barca_service::targets::skipped_tasks_note_among(&kinds, &file_args) {
            barca_service::errln!("{note}");
        }
    }
    // Where the server's run would write its sinks, as a local dry run says first (#1389).
    if let Some(mode) = &result.sinks_mode {
        barca_service::errln!(
            "[barca] sinks: {} for this run (the server's setting); no @sink writes its declared \
             destination",
            barca_service::sinks_mode::SinksMode::of_report(mode).describe()
        );
    }
    if let Some(note) = barca_service::selection::explain_note(&result) {
        barca_service::errln!("{note}");
    }
    barca_service::warnings::print(&result.warnings);
    crate::print::emit(barca_service::report::render_explain(
        &result,
        args.command.as_str(),
        // A `get` dry run prints its plan as `--json` or as text, as locally (`-o path` alone
        // has no plan form of its own).
        match (args.command, args.mode) {
            (RunCommand::Get, barca_service::report::ResultFormat::Value) => {
                barca_service::report::ResultFormat::Pretty
            }
            (_, mode) => mode,
        },
        args.fields.as_deref(),
    ));
    Ok(())
}

/// Stop signals during a streamed run: the first cancels the run on the server and keeps
/// streaming until it ends; the second ends this command at once (exit 130).
fn stop_signals() -> tokio::sync::mpsc::UnboundedReceiver<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    for kind in [SignalKind::interrupt(), SignalKind::terminate()] {
        let Ok(mut stream) = signal(kind) else {
            continue;
        };
        let tx = tx.clone();
        tokio::spawn(async move {
            while stream.recv().await.is_some() {
                if tx.send(()).is_err() {
                    break;
                }
            }
        });
    }
    rx
}

/// Read `GET /runs/{run_id}/events` to its `run_finished`, printing `line` and `log` events as
/// a local run prints them in this mode. Returns the run's outcome. A stream that breaks is
/// followed again when the server comes back within `window` ([`Follow`]).
async fn stream(
    server: &Server,
    run_id: &str,
    args: &RunArgs,
    window: Duration,
) -> Result<Outcome, CliError> {
    let path = format!("/runs/{run_id}/events");
    let mut signals = stop_signals();
    let mut follow = Follow::new(server, run_id, window).await;
    if !follow.open().await? {
        // Not live: it already ended (a restart in between, or a very short run).
        return follow.recorded_outcome().await;
    }
    let mut cancelled = false;
    loop {
        let item = tokio::select! {
            item = follow.next() => item?,
            Some(()) = signals.recv() => {
                if cancelled {
                    return Err(CliError::from_barca(BarcaError::Cancelled, &Context::default()));
                }
                cancelled = true;
                cancel(server, run_id).await;
                continue;
            }
        };
        let event = match item {
            Followed::Event(event) => event,
            Followed::Ended(body) => return outcome_of(server, &path, &body),
        };
        match event {
            RunEvent::Line { line, when } => {
                if when == LineWhen::Always || args.agent {
                    barca_service::errln!("{line}");
                }
            }
            RunEvent::Log {
                node_id,
                line,
                stream,
                ..
            } => {
                // A step's stderr stays on the server's stderr, as a local run's stays on
                // this machine's; it is recorded with the run either way (`barca logs`).
                if args.mode != barca_service::report::ResultFormat::Json
                    && stream == barca_service::LogStream::Stdout
                {
                    barca_service::errln!("[{node_id}] {line}");
                }
            }
            RunEvent::RunFinished { outcome, .. } => {
                let outcome = outcome.ok_or_else(|| {
                    server.unexpected(&format!("GET {path}"), "run_finished has no outcome")
                })?;
                return Outcome::from_text(outcome.get().to_string())
                    .map_err(|e| server.unexpected(&format!("GET {path}"), &e));
            }
            RunEvent::RunStarted { .. }
            | RunEvent::StepFinished { .. }
            | RunEvent::StepSkipped { .. } => {}
        }
    }
}

/// `DELETE /runs/{run_id}`. A failure is reported, not fatal: the stream still says how the
/// run ended.
pub(crate) async fn cancel_run(server: &Server, run_id: &str) -> Result<Value, CliError> {
    let path = format!("/runs/{}", super::encode(run_id));
    let what = format!("DELETE {path}");
    let request = server.http.request(reqwest::Method::DELETE, &path)?;
    let (_, body) = server.send(request, &what).await?;
    serde_json::from_slice(&body).map_err(|e| server.unexpected(&what, &e.to_string()))
}

async fn cancel(server: &Server, run_id: &str) {
    if let Err(e) = cancel_run(server, run_id).await {
        barca_service::errln!(
            "[barca] warning: could not cancel run {run_id} on the server: {}",
            e.error
        );
    }
}
