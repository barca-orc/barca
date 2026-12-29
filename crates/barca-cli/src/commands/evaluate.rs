//! `barca evaluate` on this machine: read each given value, load the project's graph and hand
//! both to the service operation. The answer is always JSON on stdout.

use super::execute::{cancel_on_ctrl_c, user_logs};
use crate::request::EvaluateRequest;
use barca_service::BarcaError;
use barca_service::evaluate::{Given, Request, Run, Supplied};
use std::path::Path;

/// One `--given`'s value: `@file` is read (its path was made absolute where the command was
/// typed), anything else is an inline JSON value.
fn supplied(node: &str, value: &str) -> Result<Supplied, BarcaError> {
    match value.strip_prefix('@') {
        Some(file) => {
            let bytes = std::fs::read(file).map_err(|e| {
                BarcaError::Usage(format!(
                    "cannot read the value given for '{node}' from {file}: {e}"
                ))
            })?;
            Supplied::from_file(file, bytes)
        }
        None => Supplied::from_json(value.as_bytes()).map_err(|e| {
            BarcaError::Usage(format!(
                "the value given for '{node}' is not JSON: {e}\n\
                 Write an inline JSON value (a string needs its quotes: --given name='\"text\"'), \
                 or @file to read a .json, .parquet or .csv file."
            ))
        }),
    }
}

pub(crate) async fn perform(request: EvaluateRequest, python: &Path) -> Result<(), BarcaError> {
    let cfg = barca_service::config::resolve(request.env.as_deref())?;
    if let Some(line) = cfg.startup_line() {
        barca_service::errln!("{line}");
    }
    let given = request
        .given
        .iter()
        .map(|(node, value)| {
            Ok(Given {
                node: node.clone(),
                value: supplied(node, value)?,
            })
        })
        .collect::<Result<Vec<_>, BarcaError>>()?;
    let files: Vec<String> = request
        .files
        .iter()
        .map(|p| p.display().to_string())
        .collect();
    let dag = std::sync::Arc::new(barca_service::load::build_dag(&files, python).await?);
    let (events, log_task) = user_logs(false);
    // `--timeout`: past it the run is cancelled as Ctrl-C cancels it, and the command fails
    // with the timeout instead of as a cancelled command.
    let interrupt = cancel_on_ctrl_c();
    let timed_out = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watchdog = tokio::spawn({
        let (interrupt, timed_out, limit) = (interrupt.clone(), timed_out.clone(), request.timeout);
        async move {
            tokio::time::sleep(limit).await;
            timed_out.store(true, std::sync::atomic::Ordering::SeqCst);
            interrupt.interrupt();
        }
    });
    let result = barca_service::evaluate::evaluate(
        &cfg,
        dag,
        python,
        Request {
            targets: &request.targets,
            given: &given,
            files: &files,
        },
        Run {
            interrupt,
            event_tx: Some(events),
            agent_mode: false,
            options: Default::default(),
        },
    )
    .await;
    watchdog.abort();
    let _ = log_task.await;
    let evaluation = match result {
        Err(BarcaError::Cancelled) if timed_out.load(std::sync::atomic::Ordering::SeqCst) => {
            return Err(barca_service::evaluate::timed_out(
                request.timeout,
                "--timeout",
            ));
        }
        other => other?,
    };
    barca_service::outln!(
        "{}",
        serde_json::to_string_pretty(&evaluation)
            .map_err(|e| BarcaError::Other(format!("could not write the result as JSON: {e}")))?
    );
    match evaluation.failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
