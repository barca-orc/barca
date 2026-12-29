//! `POST /evaluate` (experimental; `specs/proposals/request-inputs.md`): what the target
//! assets would be if each given node had the value the request supplies.
//!
//! An evaluation is a run of this server: it joins the run queue, takes a run slot, waits for
//! the shared capacity, can be asked to queue first, shows in `GET /queue` and `GET
//! /runs/{run_id}` and is cancelled by `DELETE /runs/{run_id}`. What sets it apart:
//!
//! - **The request waits.** By default the answer is the result: the request is held until
//!   the evaluation has ended or `timeout_seconds` has passed since it was accepted. Past the
//!   deadline the evaluation is cancelled and the answer is `504`. A client that goes away
//!   while it waits cancels the evaluation too. With `"wait": false` the answer is `202` and
//!   the result is `outcome` of `GET /runs/{run_id}` for as long as this server keeps the
//!   run in memory.
//! - **The values stay in memory.** The given values and the values returned are never
//!   written to the metadata database: not to the run queue, not to the run's row. The steps
//!   are recorded in a scratch state beside the database (`barca_service::evaluate`). The
//!   run's row keeps what started it, how it ended and its outcome without the values.
//! - **It is not resumable.** A server that stops ends its evaluations `cancelled`; the next
//!   server starts none of them.
//! - **Only listed nodes can be given** (`[server] given`), so a token alone does not let a
//!   caller put a value into any node.

use crate::auth_http::Principal;
use crate::error::ApiError;
use crate::guards::{refuse_if_draining, refuse_if_read_only, refuse_queue_place};
use crate::respond::json_text;
use crate::run_model::{Evaluating, RunSpec, RunStatus};
use crate::state::AppState;
use axum::Extension;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use barca_service::envelope::Context;
use barca_service::evaluate::{EvaluateRequest, MAX_GIVEN_BYTES, MAX_REQUEST_BYTES};
use barca_service::outcome::{Outcome, QueuePlace, RunCommand, Trigger, TriggeredBy};
use barca_service::served::{RunHandle, RunViewStatus};
use std::sync::Arc;

/// The body of the request, as axum read it under the route's limit (`routes`).
type Body = Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>;

/// `POST /evaluate`.
pub(crate) async fn evaluate(
    State(state): State<AppState>,
    principal: Option<Extension<Principal>>,
    body: Body,
) -> Response {
    match respond(state, principal.map(|p| p.0.0), body).await {
        Ok(response) => response,
        Err(e) => e.into_response(),
    }
}

fn context() -> Context {
    Context {
        command: "evaluate",
        files: Vec::new(),
    }
}

/// The request, read and checked for what needs no state: a body this route reads, JSON of
/// the request's shape, at least one target and one given value, a queue place an evaluation
/// takes, a timeout in range.
fn parse(body: Body) -> Result<(EvaluateRequest, std::time::Duration), ApiError> {
    let body = body.map_err(|rejection| {
        if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::TooLarge(format!(
                "the request body is over the {MAX_REQUEST_BYTES} bytes POST /evaluate reads\n\
                 A given value may be {MAX_GIVEN_BYTES} bytes; an evaluation is for values the \
                 size of a request, not for a dataset."
            ))
        } else {
            ApiError::BadRequest(format!("the request body could not be read: {rejection}"))
        }
    })?;
    let request: EvaluateRequest = serde_json::from_slice(&body).map_err(|e| {
        ApiError::BadRequest(format!(
            "the request body is not an evaluation request: {e}\nSend JSON such as \
             {{\"targets\": [\"validated\"], \"given\": {{\"raw_form\": {{\"email\": \
             \"a@example.com\"}}}}}}."
        ))
    })?;
    if request.targets.is_empty() {
        return Err(ApiError::BadRequest(
            "`targets` is empty\nName at least one asset to evaluate.".into(),
        ));
    }
    if request.given.is_empty() {
        return Err(ApiError::BadRequest(
            "`given` is empty: without a given value there is nothing to evaluate\nGive at \
             least one node a value; POST /runs returns an asset as the pipeline has it."
                .into(),
        ));
    }
    if request.queue == QueuePlace::Last {
        return Err(ApiError::BadRequest(
            "an evaluation cannot be queued last: a caller waits for it\nSend \"queue\": \
             \"next\" (the default) or \"first\"."
                .into(),
        ));
    }
    let timeout = request.timeout().map_err(ApiError::BadRequest)?;
    Ok((request, timeout))
}

async fn respond(
    state: AppState,
    principal: Option<String>,
    body: Body,
) -> Result<Response, ApiError> {
    let (request, timeout) = parse(body)?;
    let reason = crate::runs::checked_reason(request.reason.as_deref())?;
    refuse_if_read_only(&state.config)?;
    refuse_if_draining(&state.lifecycle, &state.config)?;
    refuse_queue_place(&state.config, request.queue)?;
    let dag = crate::runs::admission_dag(&state).await?;
    let allowed = &state.config.resolved.server_given;
    if let Some(node) = request
        .given
        .keys()
        .find(|node| !barca_service::evaluate::given_allowed(&dag, allowed, node))
    {
        return Err(ApiError::Forbidden(format!(
            "'{node}' cannot be given on this server: it is not listed in [server] given\n\
             Add it to given = [...] under [server] in the server's barca.toml and restart \
             the server; only the nodes listed there can be given a value."
        )));
    }
    let files = crate::runs::check_files(&state, &request.files)?;
    let names: Vec<String> = request.given.keys().cloned().collect();
    barca_service::evaluate::slice(&dag, &request.targets, &names)
        .map_err(|e| ApiError::run(e, context()))?;
    for (node, value) in &request.given {
        // As it is stored: compact JSON.
        let bytes = serde_json::to_vec(value).map_or(0, |text| text.len());
        if bytes > MAX_GIVEN_BYTES {
            return Err(ApiError::TooLarge(format!(
                "the value given for '{node}' is {bytes} bytes, more than the \
                 {MAX_GIVEN_BYTES} a given value may be"
            )));
        }
    }
    let evaluating = Arc::new(Evaluating {
        given: request.given(),
        timeout,
        deadline: tokio::time::Instant::now() + timeout,
        timed_out: Default::default(),
        outcome: Default::default(),
    });
    let spec = RunSpec {
        files,
        trigger: Trigger {
            triggered_by: TriggeredBy::Evaluation,
            principal: principal.clone(),
            reason,
            ..Trigger::default()
        },
        values: true,
        queue: request.queue,
        evaluation: Some(evaluating.clone()),
        // No node of the pipeline is this run's: it computes them in a state of its own, so
        // it is in flight for none (a tick of one of them is not skipped for it).
        ..RunSpec::api(RunCommand::Get, request.targets.clone(), Vec::new())
    };
    let admitted = crate::runs::admit(&state, spec).await?;
    let run_id = admitted.run_id.clone();
    let Some(channel) = state.runs.events.get(&run_id).map(|c| c.clone()) else {
        return Err(ApiError::Barca(barca_service::BarcaError::Other(format!(
            "evaluation {run_id} was accepted and is not tracked"
        ))));
    };
    // The deadline holds whether or not the request waits: a queued evaluation leaves the
    // queue at it, a running one is cancelled.
    tokio::spawn({
        let (state, run_id, channel) = (state.clone(), run_id.clone(), channel.clone());
        let deadline = evaluating.deadline;
        async move {
            tokio::select! {
                _ = channel.finished() => {}
                // A server that stops cancels its runs itself.
                _ = state.lifecycle.shutdown.cancelled() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    crate::runs::time_out_evaluation(&state, &run_id).await;
                }
            }
        }
    });
    if !request.wait {
        return Ok((
            StatusCode::ACCEPTED,
            axum::Json(RunHandle {
                run_id,
                status: match admitted.status {
                    RunStatus::Pending => RunViewStatus::Pending,
                    _ => RunViewStatus::Running,
                },
                position: admitted.position,
                waiting_for: admitted.waiting_for,
                queue: request.queue.shown(),
            }),
        )
            .into_response());
    }
    // From here the request waits. If it is dropped (the client went away), nobody is left to
    // read the answer: the evaluation is cancelled.
    let mut waiting = CancelUnlessAnswered {
        state: state.clone(),
        run_id: run_id.clone(),
        principal,
        answered: false,
    };
    let timed_out = |evaluating: &Evaluating| {
        ApiError::GatewayTimeout(format!(
            "evaluation {run_id} did not finish within {}s (timeout_seconds) and was \
             cancelled\nGive it longer with timeout_seconds, or see what it waited for: GET \
             /runs/{run_id}.",
            evaluating.timeout.as_secs_f64()
        ))
    };
    tokio::select! {
        _ = channel.finished() => {}
        _ = tokio::time::sleep_until(evaluating.deadline) => {
            // Answered now; the run ends in the background. Unless it ended just before: then
            // nothing was stopped, and its result is the answer.
            if crate::runs::time_out_evaluation(&state, &run_id).await {
                waiting.answered = true;
                return Err(timed_out(&evaluating));
            }
            channel.finished().await;
        }
        _ = state.lifecycle.shutdown.cancelled() => {
            // The server stops its runs; this one is not started again.
            waiting.answered = true;
            return Err(stopping(&state));
        }
    }
    waiting.answered = true;
    let outcome: Option<Outcome> = evaluating.outcome.get().cloned();
    let Some(outcome) = outcome else {
        return Err(ApiError::Barca(barca_service::BarcaError::Other(format!(
            "evaluation {run_id} ended without an outcome"
        ))));
    };
    if let Some(answer) = barca_service::evaluate::answer_of(&outcome) {
        return Ok(json_text(StatusCode::OK, answer));
    }
    if evaluating
        .timed_out
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        return Err(timed_out(&evaluating));
    }
    let envelope = outcome.envelope().unwrap_or_else(|| {
        barca_service::envelope::ErrorEnvelope::from_prose(
            barca_service::envelope::ErrorKind::Infra,
            format!("evaluation {run_id} ended without a result"),
        )
    });
    // Cancelled by the server as it began to stop, not by a request.
    if envelope.kind == barca_service::envelope::ErrorKind::Cancelled
        && state.lifecycle.is_draining()
    {
        return Err(stopping(&state));
    }
    Err(ApiError::Ended(Box::new(envelope)))
}

/// The answer to a request whose evaluation the stopping server ended.
fn stopping(state: &AppState) -> ApiError {
    ApiError::Unavailable {
        message: "this server is shutting down and cancelled the evaluation: an evaluation is \
                  not started again by the server that replaces it\nSend the request again \
                  to the server that replaces it."
            .to_string(),
        retry_after: crate::guards::retry_after_secs(&state.config),
    }
}

/// Cancels the evaluation when the request that waits for it is dropped before it answered.
struct CancelUnlessAnswered {
    state: AppState,
    run_id: String,
    principal: Option<String>,
    answered: bool,
}

impl Drop for CancelUnlessAnswered {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        let (state, run_id, principal) = (
            self.state.clone(),
            std::mem::take(&mut self.run_id),
            self.principal.take(),
        );
        // Dropped inside the server's runtime (the connection's task); when the runtime
        // itself is going there is nothing left to cancel.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                // `409` when it ended in the meantime: nothing to do.
                let _ = crate::runs::cancel_run(&state, run_id, principal).await;
            });
        }
    }
}
