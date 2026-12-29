//! `barca evaluate` on a server (experimental): `POST /evaluate`, held until the evaluation
//! ends, its answer printed as the command prints it on this machine.

use super::Server;
use crate::error::{CliError, Context, ErrorKind};
use crate::request::EvaluateRequest;
use barca_service::{BarcaError, FailedStep};
use serde_json::Value;
use std::time::Duration;

/// How much longer than `--timeout` this command waits for the answer: the server ends the
/// evaluation at the timeout and answers 504, which is the answer to print.
const ANSWER_MARGIN: Duration = Duration::from_secs(30);

/// One `--given` as the JSON value a server takes: an inline value, or a `.json` file read
/// here. A table file is refused: the bytes of a `.parquet` or `.csv` are not sent.
fn value(server: &Server, node: &str, typed: &str) -> Result<Value, CliError> {
    let usage = |text: String| CliError::from_prose(ErrorKind::Usage, text);
    let Some(file) = typed.strip_prefix('@') else {
        return barca_service::evaluate::json_value(typed.as_bytes()).map_err(|why| {
            usage(if why.starts_with("is not valid JSON") {
                format!(
                    "error: the value given for '{node}' {why}\n\
                     Write an inline JSON value (a string needs its quotes: --given \
                     name='\"text\"'), or @file to read a .json file."
                )
            } else {
                format!("error: the value given for '{node}' {why}")
            })
        });
    };
    let ext = std::path::Path::new(file)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if ext != "json" {
        return Err(usage(format!(
            "error: --given {node}=@{file}: a barca server takes a given value as JSON, not as \
             a .{ext} file\nGive a table as its rows, a JSON list of objects (--given \
             {node}=@rows.json or inline). {}",
            server.instead()
        )));
    }
    // A regular file within the size a value may be, checked before it is read.
    let bytes = barca_service::evaluate::read_given_file(node, file)
        .map_err(|e| usage(format!("error: {e}")))?;
    barca_service::evaluate::json_value(&bytes).map_err(|why| {
        usage(format!(
            "error: the value given for '{node}': '{file}' {why}"
        ))
    })
}

/// The server has `POST /evaluate`: it says so under `capabilities` of `GET /health`. One
/// that does not would answer 404 or 405; nothing is sent to it.
fn takes_evaluate(server: &Server, health: &Value) -> Result<(), CliError> {
    if health["capabilities"]["evaluate"].as_bool() == Some(true) {
        return Ok(());
    }
    let version = health["version"].as_str().unwrap_or("unknown");
    Err(CliError::from_prose(
        ErrorKind::Usage,
        format!(
            "error: the barca server at {} (barca {version}) has no `evaluate`: it does not \
             report capabilities.evaluate\nUpgrade the server to a barca that has POST \
             /evaluate. {}",
            server.shown_url,
            server.instead(),
        ),
    ))
}

/// Ctrl-C or SIGTERM: the request is dropped, which the server takes as a cancellation.
async fn stopped() {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut interrupt), Ok(mut terminate)) = (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) else {
        return std::future::pending().await;
    };
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
}

pub(super) async fn evaluate(
    server: &Server,
    request: EvaluateRequest,
    ctx: &Context,
) -> Result<(), CliError> {
    let mut given = barca_service::evaluate::GivenValues::default();
    for (node, typed) in &request.given {
        if !given.insert(node.clone(), value(server, node, typed)?) {
            return Err(CliError::from_prose(
                ErrorKind::Usage,
                format!("error: '{node}' is given twice\nGive each node one value."),
            ));
        }
    }
    let health = server.health(request.env.as_deref()).await?;
    takes_evaluate(server, &health)?;
    let body = barca_service::evaluate::EvaluateRequest {
        targets: request.targets,
        given,
        files: server.deployed_files(&request.files).await?,
        queue: request.queue,
        timeout_seconds: Some(request.timeout.as_secs_f64()),
        wait: true,
        reason: None,
    };
    let what = "POST /evaluate";
    let sent = server
        .http
        .request(reqwest::Method::POST, "/evaluate")?
        .timeout(request.timeout + ANSWER_MARGIN)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_string(&body).expect("a request is JSON"))
        .send();
    let answer = async {
        let response = sent.await?;
        let status = response.status();
        Ok::<_, reqwest::Error>((status, response.bytes().await?))
    };
    let (status, body) = tokio::select! {
        answer = answer => answer.map_err(|e| {
            if e.is_timeout() {
                // The server did not answer at its own timeout either.
                CliError::from_barca(
                    barca_service::evaluate::timed_out(request.timeout, "--timeout"),
                    ctx,
                )
            } else {
                server.unreachable(&e)
            }
        })?,
        // The dropped request cancels the evaluation on the server.
        () = stopped() => return Err(CliError::from_barca(BarcaError::Cancelled, ctx)),
    };
    // The server's own timeout, said as this command names it (the server says
    // `timeout_seconds`, the field this flag was sent as).
    if status == reqwest::StatusCode::GATEWAY_TIMEOUT {
        return Err(CliError::from_barca(
            barca_service::evaluate::timed_out(request.timeout, "--timeout"),
            ctx,
        ));
    }
    if !status.is_success() {
        return Err(server.refusal(status, &body, what));
    }
    let text =
        std::str::from_utf8(&body).map_err(|_| server.unexpected(what, "the body is not UTF-8"))?;
    let answer: Value = serde_json::from_str(text)
        .map_err(|e| server.unexpected(what, &format!("not an evaluation: {e}")))?;
    barca_service::outln!("{}", barca_service::evaluate::pretty_json(text));
    if answer["status"].as_str() != Some("failed") {
        return Ok(());
    }
    // A failed step: the command ends as it does on this machine (exit 1), with the first
    // failed target's step and error. Parsed, the targets are by name; the request's order
    // decides which is first.
    let failed = barca_service::evaluate::target_names(text)
        .into_iter()
        .find_map(|name| {
            let target = &answer["targets"][&name];
            (target["status"].as_str() == Some("failed")).then(|| {
                (
                    target["failed_node"].as_str().unwrap_or(&name).to_string(),
                    target["error"]
                        .as_str()
                        .unwrap_or("a step failed")
                        .to_string(),
                )
            })
        })
        .unwrap_or_else(|| ("evaluation".to_string(), "a step failed".to_string()));
    Err(CliError::from_barca(
        BarcaError::WorkerFailed(Box::new(FailedStep {
            node: failed.0,
            message: failed.1,
            phase: None,
            artifact_dir: None,
            run: None,
        })),
        ctx,
    ))
}
