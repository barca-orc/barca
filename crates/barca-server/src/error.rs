//! HTTP errors. Every error body is the CLI's stderr error envelope
//! (`{error, code, kind, remediation, node?, traceback?, artifact_dir?}`, see
//! `barca docs contract`), and the HTTP status follows its kind: `usage` is 400 (404 for
//! something that does not exist, 409 for an ambiguous name or a conflict with the state of
//! a run, 403 on a `--read-only` server, 408 for a query cancelled at its time limit), `infra`
//! is 500, and a server that is shutting down, or a route whose helper process is missing,
//! answers 503; a route that admits no more requests at once answers 429; an evaluation
//! stopped at its timeout answers 504. A failed step is never an HTTP error: it is a run whose outcome is `failed`.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use barca_service::BarcaError;
use barca_service::envelope::{Context, ErrorEnvelope, ErrorKind};

/// Error type returned by route handlers. Implements `IntoResponse` so handlers
/// can use `?` directly.
#[derive(Debug)]
pub enum ApiError {
    EventCursor(CursorError),
    /// A core engine error (parse/dag/db/worker).
    Barca(BarcaError),
    /// A core engine error of a command run with this context (its remediation names it).
    Run(Box<(BarcaError, Context)>),
    /// A resource (asset, run) was not found.
    NotFound(String),
    /// Ambiguous lookup, or a request that conflicts with the state of a run.
    Conflict(String),
    /// A conflict a client may handle on its own: `409` with this envelope `reason`.
    ConflictBecause {
        message: String,
        reason: &'static str,
    },
    /// Refused by server mode (e.g. a run requested of a `--read-only` server).
    Forbidden(String),
    /// The request cannot be served as asked (e.g. `POST /get/{target}` naming a task).
    BadRequest(String),
    /// The request took longer than the route allows and was cancelled: `408`.
    Timeout(String),
    /// The request body is over the size the route reads: `413`.
    TooLarge(String),
    /// A helper process the route needs is not there (it died, or what it runs is not
    /// installed): `503`. The other routes are not affected.
    NoHelper(String),
    /// The route is answering as many requests as it admits at once: `429` with a
    /// `Retry-After` of this many seconds.
    Busy {
        message: String,
        retry_after: u64,
    },
    /// The server is draining before it stops and admits no new run: `503` with a
    /// `Retry-After` of this many seconds.
    Unavailable {
        message: String,
        retry_after: u64,
    },
    /// What the request waited for did not end within the time the request gave it
    /// (`timeout_seconds` of `POST /evaluate`) and was cancelled: `504`.
    GatewayTimeout(String),
    /// An envelope a run ended with, answered as the error of the request that waited for
    /// the run: the status follows its kind ([`envelope_status`]).
    Ended(Box<ErrorEnvelope>),
}

/// The HTTP status of a request answered with the envelope a run ended with: `usage` is 400,
/// a cancelled run 409, a missing cached result 404, anything else 500.
pub(crate) fn envelope_status(kind: ErrorKind) -> StatusCode {
    match kind {
        ErrorKind::Usage => StatusCode::BAD_REQUEST,
        ErrorKind::CacheMiss => StatusCode::NOT_FOUND,
        ErrorKind::Cancelled => StatusCode::CONFLICT,
        ErrorKind::StepFailed | ErrorKind::Infra => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

impl From<BarcaError> for ApiError {
    fn from(e: BarcaError) -> Self {
        ApiError::Barca(e)
    }
}

impl ApiError {
    /// An engine error of a command run with this context.
    pub fn run(err: BarcaError, ctx: Context) -> Self {
        ApiError::Run(Box::new((err, ctx)))
    }

    /// The HTTP status and the envelope.
    pub fn parts(self) -> (StatusCode, ErrorEnvelope) {
        let usage =
            |status, msg: String| (status, ErrorEnvelope::from_prose(ErrorKind::Usage, msg));
        match self {
            ApiError::EventCursor(error) => {
                let status = match error {
                    CursorError::Invalid => StatusCode::BAD_REQUEST,
                    CursorError::Mismatch => StatusCode::CONFLICT,
                    CursorError::Expired => StatusCode::GONE,
                };
                let mut envelope = ErrorEnvelope::from_prose(
                    ErrorKind::Infra,
                    match error {
                        CursorError::Invalid => "invalid event cursor",
                        CursorError::Mismatch => "event cursor belongs to another run attempt",
                        CursorError::Expired => {
                            "event replay is incomplete; read the existing run outcome and recorded logs"
                        }
                    },
                );
                envelope.reason = Some(error.reason().into());
                (status, envelope)
            }
            ApiError::NotFound(msg) => usage(StatusCode::NOT_FOUND, msg),
            ApiError::Conflict(msg) => usage(StatusCode::CONFLICT, msg),
            ApiError::ConflictBecause { message, reason } => {
                let (status, mut envelope) = usage(StatusCode::CONFLICT, message);
                envelope.reason = Some(reason.into());
                (status, envelope)
            }
            ApiError::Forbidden(msg) => usage(StatusCode::FORBIDDEN, msg),
            ApiError::BadRequest(msg) => usage(StatusCode::BAD_REQUEST, msg),
            ApiError::Timeout(msg) => usage(StatusCode::REQUEST_TIMEOUT, msg),
            ApiError::TooLarge(msg) => usage(StatusCode::PAYLOAD_TOO_LARGE, msg),
            ApiError::Busy { message, .. } => (
                StatusCode::TOO_MANY_REQUESTS,
                ErrorEnvelope::from_prose(ErrorKind::Infra, message),
            ),
            ApiError::NoHelper(msg) => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorEnvelope::from_prose(ErrorKind::Infra, msg),
            ),
            ApiError::Unavailable { message, .. } => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorEnvelope::from_prose(ErrorKind::Infra, message),
            ),
            ApiError::GatewayTimeout(msg) => (
                StatusCode::GATEWAY_TIMEOUT,
                ErrorEnvelope::from_prose(ErrorKind::Infra, msg),
            ),
            ApiError::Ended(envelope) => (envelope_status(envelope.kind), *envelope),
            ApiError::Barca(err) => engine(err, &Context::default()),
            ApiError::Run(run) => {
                let (err, ctx) = *run;
                engine(err, &ctx)
            }
        }
    }
}

fn engine(err: BarcaError, ctx: &Context) -> (StatusCode, ErrorEnvelope) {
    let status = match &err {
        BarcaError::AssetNotFound(..) => StatusCode::NOT_FOUND,
        BarcaError::AmbiguousTarget(_) => StatusCode::CONFLICT,
        e => envelope_status(ErrorKind::of(e)),
    };
    (status, barca_service::outcome::envelope_of(err, ctx))
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let event_cursor = matches!(&self, ApiError::EventCursor(_));
        // A draining server says when to try again (`Retry-After`, in seconds).
        let retry_after = match &self {
            ApiError::Unavailable { retry_after, .. } | ApiError::Busy { retry_after, .. } => {
                Some(*retry_after)
            }
            _ => None,
        };
        let (status, envelope) = self.parts();
        let mut response = (status, Json(envelope.to_json())).into_response();
        if event_cursor {
            response.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                "no-store".parse().unwrap(),
            );
        }
        if let Some(secs) = retry_after {
            response
                .headers_mut()
                .insert(axum::http::header::RETRY_AFTER, secs.into());
        }
        response
    }
}

/// Why an event cursor (`Last-Event-ID`, `?after=`) cannot be resumed from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CursorError {
    Invalid,
    Mismatch,
    Expired,
}
impl CursorError {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Invalid => "invalid_event_cursor",
            Self::Mismatch => "event_cursor_mismatch",
            Self::Expired => "event_cursor_expired",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_follow_the_kind_and_bodies_are_the_envelope() {
        let cases = [
            (
                ApiError::NotFound("no such run\nGET /runs lists them.".into()),
                404,
                "usage",
            ),
            (ApiError::Conflict("ambiguous".into()), 409, "usage"),
            (ApiError::BadRequest("bad".into()), 400, "usage"),
            (ApiError::Forbidden("read-only".into()), 403, "usage"),
            (
                ApiError::Unavailable {
                    message: "shutting down".into(),
                    retry_after: 30,
                },
                503,
                "infra",
            ),
            (ApiError::Timeout("too slow".into()), 408, "usage"),
            (ApiError::TooLarge("too large".into()), 413, "usage"),
            (ApiError::NoHelper("no duckdb".into()), 503, "infra"),
            (
                ApiError::Busy {
                    message: "busy".into(),
                    retry_after: 1,
                },
                429,
                "infra",
            ),
            (
                ApiError::GatewayTimeout("timed out (run r1)".into()),
                504,
                "infra",
            ),
            (
                ApiError::Ended(Box::new(ErrorEnvelope::from_prose(
                    ErrorKind::Usage,
                    "'x' has no recorded result\nbarca get x",
                ))),
                400,
                "usage",
            ),
            (
                ApiError::Ended(Box::new(ErrorEnvelope::from_prose(
                    ErrorKind::Cancelled,
                    "run cancelled",
                ))),
                409,
                "cancelled",
            ),
            (
                ApiError::Ended(Box::new(ErrorEnvelope::from_prose(
                    ErrorKind::Infra,
                    "no worker",
                ))),
                500,
                "infra",
            ),
            (
                ApiError::Barca(BarcaError::Db("locked".into())),
                500,
                "infra",
            ),
            (
                ApiError::Barca(BarcaError::Usage("nope".into())),
                400,
                "usage",
            ),
        ];
        for (error, status, kind) in cases {
            let (got, envelope) = error.parts();
            assert_eq!(got.as_u16(), status);
            let body = envelope.to_json();
            assert_eq!(body["kind"], kind);
            assert_eq!(body["code"], envelope.code());
            assert!(body["error"].is_string());
            assert!(body.get("remediation").is_some());
        }
        let (_, envelope) = ApiError::NotFound("no such run\nGET /runs lists them.".into()).parts();
        assert_eq!(envelope.error, "no such run");
        assert_eq!(
            envelope.remediation.as_deref(),
            Some("GET /runs lists them.")
        );
    }
}
