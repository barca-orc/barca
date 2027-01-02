//! The body of a ledger post (`POST /ledger/runs`) and the answer to it: a finished run and its
//! step rows as the posting machine recorded them. Plain data: `barca_service::ledger` sends and
//! accepts them, and the metadata DB records them (`ledger_posts`, barca-db's `recording`).

use serde::{Deserialize, Serialize};

/// The run row of a ledger post: a finished run on the machine that posts it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerRun {
    /// The graph captured at computation, retained through multipart retries.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub graph_digest: String,
    /// The run id on the posting machine. The server records it as `client_run_id` and
    /// answers a repeated post of the same run with the run it already recorded.
    pub run_id: String,
    pub command: String,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub target: Option<String>,
    pub status: String,
    #[serde(default)]
    pub steps_total: Option<i64>,
    #[serde(default)]
    pub steps_executed: i64,
    #[serde(default)]
    pub steps_cached: i64,
    pub started_at: String,
    #[serde(default)]
    pub finished_at: Option<String>,
    #[serde(default)]
    pub elapsed_seconds: Option<f64>,
    /// The posting machine's host name.
    #[serde(default)]
    pub host: Option<String>,
}

/// One step row of a ledger post: a materialization the run recorded.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerStep {
    pub node_id: String,
    pub run_hash: String,
    /// `success` or `failed`.
    pub status: String,
    /// The artifact's location in the store; required for a successful step.
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub size_bytes: Option<u64>,
    /// SHA-256 of the artifact's bytes; required for a successful step.
    #[serde(default)]
    pub digest: Option<String>,
    /// Sensor freshness revision; independent of the artifact digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_hash: Option<String>,
    #[serde(default)]
    pub elapsed_seconds: Option<f64>,
    #[serde(default)]
    pub attempts: Option<i64>,
    #[serde(default)]
    pub error: Option<String>,
}

/// The largest body `POST /ledger/runs`, `POST /ledger/lookup` and `POST /ledger/refresh`
/// accept, in bytes. `GET
/// /health` reports it as `capabilities.ledger_post_bytes`; a server that reports it accepts a
/// run in parts ([`LedgerPost::partial`]).
pub const POST_MAX_BYTES: usize = 2 * 1024 * 1024;

/// The most bytes of step rows a client puts in one request of a run sent in parts, whatever
/// larger limit the server reports: under the 1 MiB many reverse proxies allow by default.
pub const PART_MAX_BYTES: usize = 1_000_000;

/// The most step rows in one request of a run sent in parts. The server checks every object of
/// a request in the store before it answers, so this bounds how long one request takes.
pub const PART_MAX_STEPS: usize = 2000;

/// The highest request number (`part`) the server takes; a higher one, or 0, is a usage error
/// (`400`) decided before the database is opened. A client fills a request with
/// [`PART_MAX_STEPS`] step rows or [`PART_MAX_BYTES`] of them, so this is a run of two
/// billion steps, or a terabyte of step rows: far past what one run records. The bound keeps
/// what the server holds and reads for one unfinished run (a `ledger_parts` row a request)
/// finite whatever number a client names (#1357).
pub const PART_MAX_NUMBER: u32 = 1_000_000;

/// The most `(node id, run hash)` pairs a client asks about in one `POST /ledger/lookup`.
pub const LOOKUP_MAX_KEYS: usize = 4000;

/// The most step ids a client names in one `POST /ledger/refresh`.
pub const REFRESH_MAX_NODES: usize = 20_000;

/// The envelope `reason` of the `409` that refuses the last request of a run sent in parts
/// because the server does not hold every request before it.
pub const REASON_PARTS_MISSING: &str = "ledger_parts_missing";

/// The run id a server records the run a client names `client_run_id` under: 12 hex digits, as
/// every run id, of a digest of the client's run id.
pub fn server_run_id(client_run_id: &str) -> String {
    let digest =
        crate::hash::sha256_hex(format!("barca ledger post\0{}", client_run_id.trim()).as_bytes());
    digest[..12].to_string()
}

/// The body of `POST /ledger/runs`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerPost {
    pub run: LedgerRun,
    pub steps: Vec<LedgerStep>,
    /// `true` on every request of a run sent in parts except the last: more steps of this run
    /// follow. The server verifies and records the steps of such a request and no run row;
    /// the request without it (the last part, or a run sent whole) records the run. Never
    /// kept in `ledger_posts`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
    /// Which request of its run this is, counted from 1, when the run is sent in several
    /// (#1357). The server keeps which numbered requests of an unfinished run it recorded,
    /// and refuses the last one (not `partial`, numbered `n`) unless it holds requests 1 to
    /// `n - 1`. Absent on a run sent whole, and from a client of 0.63.7 or earlier, whose
    /// requests the server cannot count. From 1 to [`PART_MAX_NUMBER`]
    /// ([`LedgerPost::part_problem`]). Never kept in `ledger_posts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part: Option<u32>,
    /// The base ids of the steps whose new bytes under an unchanged run hash are expected, not
    /// a sign of a nondeterministic function (`barca_service::cache::checks_bytes`): a `Manual`
    /// asset. Taken from the graph when the post is built and kept with it in `ledger_posts`,
    /// so a post sent later, when no graph is at hand (#570), warns for the same steps. Never
    /// sent to the server.
    #[serde(skip)]
    pub bytes_unchecked: Vec<String>,
}

impl LedgerPost {
    /// The run id a server records this post's run under ([`server_run_id`]). Every part of a
    /// run sent in several requests names the same run before the run row exists, and a part
    /// that is sent again finds its rows.
    pub fn server_run_id(&self) -> String {
        server_run_id(&self.run.run_id)
    }

    /// Why the server does not take this request's `part`: a number outside 1 to
    /// [`PART_MAX_NUMBER`]. `None` for a request without one, or with one in range.
    pub fn part_problem(&self) -> Option<String> {
        let part = self.part.filter(|n| !(1..=PART_MAX_NUMBER).contains(n))?;
        Some(format!(
            "\"part\": {part} is not a request number: the requests of a run are numbered \
             from 1 to at most {PART_MAX_NUMBER}; nothing of this request (run {}) was \
             recorded\n\
             Number the requests of a run from 1, or leave \"part\" out of a run sent in one \
             request.",
            self.run.run_id.trim()
        ))
    }

    /// The steps of `bytes_changed` (the server's answer to this post) that get the
    /// non-determinism warning: those whose node promises the same bytes for the same code and
    /// inputs.
    pub fn warns_for(&self, bytes_changed: Vec<String>) -> Vec<String> {
        bytes_changed
            .into_iter()
            .filter(|node| {
                let base = crate::StepId::parse(node).base_id().to_string();
                !self.bytes_unchecked.contains(&base)
            })
            .collect()
    }
}

/// The answer to an accepted post (`201`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PostAccepted {
    /// The run id the server recorded the run under.
    pub run_id: String,
    /// Steps whose run hash the ledger already held with a different digest. A step the run's
    /// refresh named (`POST /ledger/refresh`) replaces that row, whenever it was recorded;
    /// otherwise the ledger keeps its row. The posting machine prints the non-determinism
    /// warning for ordinary assets in either case.
    #[serde(default)]
    pub bytes_changed: Vec<String>,
}
