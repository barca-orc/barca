//! Server mode's ledger (RFC-0007 section 3.4 "The ledger" and section 4.1).
//!
//! With a server configured, `barca get` and `barca run` still run on this machine, but the
//! answer to "is this computed?" comes from the server, and what this machine computes is
//! recorded there:
//!
//! 1. [`Ledger::prepare`]: `GET /health` (API version, and the server's store must be this
//!    machine's `[remote]`), then every run this machine could not post before is posted again.
//! 2. [`Ledger::prefetch`]: `POST /ledger/lookup` (at most [`LOOKUP_MAX_KEYS`] pairs a
//!    request) with every run hash of the cone that is known
//!    before anything runs ([`barca_model::cache::cone_keys`]); a phase whose hashes depend on what
//!    ran before it asks for the rest ([`barca_model::cache::phase_keys`]). Cache decisions then read
//!    [`Ledger::answer`] instead of this machine's history. A hit is fetched from the store by
//!    the transfer helper like any store-backed cache hit, and a local copy whose digest differs
//!    from the server's is replaced by the store's copy. Windowed predictions use an
//!    independent [`Ledger::for_prediction`] scope: each decision/recovery window loads its
//!    pairs, with earlier answers replayed from private disk instead of retained in RAM.
//! 3. [`Ledger::record_run`]: after the run's uploads are confirmed, `POST /ledger/runs` with
//!    the run and its step rows, in several requests when they do not fit one (#1343: each
//!    part verified and recorded on its own, the run by the last). The server verifies each
//!    object before it writes anything of a request. A
//!    rejected post (`409`) or a server that cannot be reached leaves the run a success here:
//!    a warning names what was not recorded, and the post is kept in this machine's database
//!    (`ledger_posts`, `unsynced`) until a later command sends it. A run with a result whose
//!    upload is pending (#390) is held there unsent, and [`Ledger::post_uploaded`] sends it
//!    once a retry has uploaded it (#507).
//!
//! The HTTP transport is behind [`LedgerTransport`], so the command decides how to reach the
//! server (the CLI's client) and this module stays free of HTTP.
//!
//! The server half, [`lookup`] and [`accept`], is what `barca serve` answers those requests
//! with: the existing cache lookup, and `persist`'s rows with a verification in front of them.

use crate::envelope::ErrorEnvelope;
use barca_db::db;
use barca_model::BarcaError;
use barca_model::step_result::OutputRef;
/// A boxed `Send` future, the return type of the [`Ledger`] and [`ObjectStat`] methods (what
/// `futures::future::BoxFuture` spells; barca-cli implements the traits without `futures`).
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
use serde::Deserialize;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

mod reader;
mod rows;
pub use reader::{CacheReader, lookup_cached};

// ─── Wire types ──────────────────────────────────────────────────────────────

/// One `(node id, run hash)` pair: a node id with a partition suffix for a partition key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LedgerKey {
    pub node_id: String,
    pub run_hash: String,
}

/// The body of `POST /ledger/lookup`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LookupRequest {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub graph_digest: String,
    pub hashes: Vec<LedgerKey>,
    /// Historical partition identities needed to prepare a refresh before execution.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<String>,
}

/// What the ledger holds for one pair: the latest successful result, or `exists: false`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LookupEntry {
    pub node_id: String,
    pub run_hash: String,
    pub exists: bool,
    /// The artifact's location in the store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// SHA-256 of the artifact's bytes; `null` for a row recorded before digests were.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

/// The answer to `POST /ledger/lookup`: one entry per pair asked, in the order asked.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LookupResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_digest: Option<String>,
    pub results: Vec<LookupEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identities: Option<Vec<String>>,
}

/// Supersede old successes before a remote computation can change their inputs.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefreshRequest {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub graph_digest: String,
    pub run_id: String,
    /// Unix seconds of the request. A server of 0.63.9 or earlier invalidates only what it
    /// recorded before this; a later one invalidates what it holds and does not read it
    /// (#1381).
    pub accepted_at: f64,
    pub nodes: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefreshAccepted {
    pub run_id: String,
}

pub use barca_model::ledger_post::{
    LOOKUP_MAX_KEYS, LedgerPost, LedgerRun, LedgerStep, PART_MAX_BYTES, PART_MAX_NUMBER,
    PART_MAX_STEPS, POST_MAX_BYTES, PostAccepted, REASON_PARTS_MISSING, REFRESH_MAX_NODES,
};

/// What a client needs from `GET /health`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ServerHealth {
    #[serde(default)]
    pub api_version: Option<u32>,
    /// The artifact store the server writes to; `null` when it has none.
    #[serde(default)]
    pub store_uri: Option<String>,
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub capabilities: Option<HealthCapabilities>,
}

/// What a client reads of `capabilities` in `GET /health`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HealthCapabilities {
    /// The largest body `POST /ledger/runs` accepts. A server that reports it accepts a run
    /// in parts; one that does not (0.63 and earlier) takes a run in one request only.
    #[serde(default)]
    pub ledger_post_bytes: Option<u64>,
}

// ─── The transport ───────────────────────────────────────────────────────────

/// Why a request to the ledger did not succeed.
#[derive(Clone, Debug)]
pub enum LedgerError {
    /// `409`: the server refused a post (an object missing or not matching); the envelope
    /// names the node. Nothing from the run was recorded.
    Rejected(Box<ErrorEnvelope>),
    /// Any other answer with an error envelope (`400`, `503`, `500`).
    Refused {
        status: u16,
        envelope: Box<ErrorEnvelope>,
    },
    /// The server could not be reached, or answered something that is not the API.
    Unreachable(String),
    /// `413`: the request body (of this many bytes) is larger than the server, or a proxy in
    /// front of it, accepts.
    TooLarge(usize),
    /// The post was not sent: it does not fit one request and the server takes no parts.
    NotSent(String),
    /// Request `part` of the `of` a run was sent in failed (`of` is not known for a run whose
    /// step rows are read a request at a time). The server acknowledged the requests before
    /// it (it holds their steps, unless it lost its database since); the run is not recorded.
    Part {
        part: usize,
        of: Option<usize>,
        error: Box<LedgerError>,
    },
}

impl LedgerError {
    /// One line saying what happened, for a warning or an error message.
    pub fn describe(&self) -> String {
        match self {
            LedgerError::Rejected(e) => format!("the server refused it: {}", e.error),
            LedgerError::Refused { status, envelope } => {
                format!("the server answered {status}: {}", envelope.error)
            }
            LedgerError::Unreachable(why) => format!("the server could not be reached: {why}"),
            LedgerError::TooLarge(bytes) => format!(
                "the server answered 413: the request ({bytes} bytes) is larger than the \
                 server, or a proxy in front of it, accepts"
            ),
            LedgerError::NotSent(why) => why.clone(),
            LedgerError::Part { part, of, error } => format!(
                "request {part} of the {} failed ({}); the server acknowledged the requests \
                 before it, and the run is not recorded there",
                match of {
                    Some(of) => format!("{of} the run is sent in"),
                    None => "run".to_string(),
                },
                error.describe()
            ),
        }
    }
}

/// How a command reaches the server. The CLI implements it over HTTP; tests implement it in
/// memory.
pub trait LedgerTransport: Send + Sync {
    /// The server's base URL, as configured.
    fn url(&self) -> &str;
    /// `GET /health`.
    fn health(&self) -> BoxFuture<'_, Result<ServerHealth, LedgerError>>;
    /// `POST /ledger/lookup`.
    fn lookup<'a>(
        &'a self,
        request: &'a LookupRequest,
    ) -> BoxFuture<'a, Result<LookupResponse, LedgerError>>;
    /// `POST /ledger/refresh`. Must succeed before a refresh starts computing.
    fn refresh<'a>(
        &'a self,
        request: &'a RefreshRequest,
    ) -> BoxFuture<'a, Result<RefreshAccepted, LedgerError>>;
    /// `POST /ledger/runs`: one request, a whole run or one part of it.
    fn post_run<'a>(
        &'a self,
        post: &'a LedgerPost,
    ) -> BoxFuture<'a, Result<PostAccepted, LedgerError>>;
}

// ─── The client ──────────────────────────────────────────────────────────────

mod replay;

type Answers = HashMap<(String, String), Option<OutputRef>>;

struct Inner {
    transport: Arc<dyn LedgerTransport>,
    answers: Mutex<Answers>,
    replay: Option<Mutex<replay::Replay>>,
    prepared: tokio::sync::OnceCell<()>,
    /// `capabilities.ledger_post_bytes` of the server's `GET /health`, once it was read:
    /// `Some(None)` for a server that does not report it.
    post_bytes: Mutex<Option<Option<usize>>>,
    /// Where the server's URL came from (`BARCA_SERVER`, `[server] url in barca.toml`), for
    /// the `[barca] server <url> (<source>)` line.
    source: Option<String>,
}

/// The ledger `cfg` runs against ([`Ledger::attach`]), when its command runs against a server.
pub fn attached(cfg: &barca_model::config::ResolvedConfig) -> Option<&Ledger> {
    cfg.ledger
        .as_ref()
        .and_then(barca_model::config::AttachedLedger::get)
}

/// One command's link to a server's ledger. Cheap to clone; clones share the answers.
#[derive(Clone)]
pub struct Ledger {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Ledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("url", &crate::http::diagnostic_url(self.url()))
            .finish()
    }
}

impl Ledger {
    pub fn new(transport: impl LedgerTransport + 'static) -> Self {
        Self::with_source(transport, None)
    }

    /// A ledger whose URL came from `source` (e.g. `BARCA_SERVER`), which the
    /// `[barca] server <url> (<source>)` line names.
    pub fn with_source(transport: impl LedgerTransport + 'static, source: Option<&str>) -> Self {
        Self {
            inner: Arc::new(Inner {
                transport: Arc::new(transport),
                answers: Mutex::new(HashMap::new()),
                replay: None,
                prepared: tokio::sync::OnceCell::new(),
                post_bytes: Mutex::new(None),
                source: source.map(str::to_string),
            }),
        }
    }

    /// A prediction's independent answer scope: only its current lookup batch stays in
    /// RAM. First answers remain replayable on private disk across windows and retries.
    pub fn for_prediction(&self) -> Self {
        Self {
            inner: Arc::new(Inner {
                transport: self.inner.transport.clone(),
                answers: Mutex::new(HashMap::new()),
                replay: Some(Mutex::new(replay::Replay::default())),
                prepared: tokio::sync::OnceCell::new(),
                post_bytes: Mutex::new(None),
                source: self.inner.source.clone(),
            }),
        }
    }

    pub fn is_windowed(&self) -> bool {
        self.inner.replay.is_some()
    }

    pub fn url(&self) -> &str {
        self.inner.transport.url()
    }

    /// This client as a command's `cfg.ledger`, which [`attached`] reads back.
    pub fn attach(self) -> barca_model::config::AttachedLedger {
        let url = self.url().to_string();
        barca_model::config::AttachedLedger::new(&url, self)
    }

    pub async fn check_graph(&self, digest: String) -> Result<(), BarcaError> {
        let head = self
            .transport()
            .lookup(&LookupRequest {
                graph_digest: digest.clone(),
                ..Default::default()
            })
            .await
            .map_err(|e| unreachable_error(self.url(), "POST /ledger/lookup", &e))?;
        if head.graph_digest.as_deref() != Some(digest.as_str()) {
            return Err(BarcaError::Usage(
                "the server did not confirm this graph. Upgrade the server and sync its sources, or use --local.".into(),
            ));
        }
        Ok(())
    }

    fn transport(&self) -> &dyn LedgerTransport {
        self.inner.transport.as_ref()
    }

    /// What the ledger said about this pair: `Some(Some(_))` a hit, `Some(None)` a miss, `None`
    /// when the current batch has not loaded it (or it was never asked).
    pub(crate) fn answer(&self, node_id: &str, run_hash: &str) -> Option<Option<OutputRef>> {
        self.inner
            .answers
            .lock()
            .unwrap()
            .get(&(node_id.to_string(), run_hash.to_string()))
            .cloned()
    }

    /// Answer a pair the ledger said is not computed with this machine's record of it
    /// (#1364): the result a `get -o url` returns, computed by a run alive on this machine
    /// whose upload of it the command has just waited for. That run is posted when it ends,
    /// so the server cannot have the result yet, and the command would compute it again and
    /// upload a second copy to the location the run has just filled. Returns whether the
    /// answer changed: a hit, or a pair that was not asked about, is left as it is.
    pub fn computed_here(&self, node_id: &str, run_hash: &str, output: OutputRef) -> bool {
        let mut answers = self.inner.answers.lock().unwrap();
        match answers.get_mut(&(node_id.to_string(), run_hash.to_string())) {
            Some(answer @ None) => {
                *answer = Some(output);
                true
            }
            _ => false,
        }
    }

    /// Once per command: print which server this command uses, check that it is one this
    /// machine can share results with, and (unless `retry` is false, as for a dry run, which
    /// writes nothing) post again the runs this machine could not post before.
    pub async fn prepare(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
        retry: bool,
    ) -> Result<(), BarcaError> {
        self.inner
            .prepared
            .get_or_try_init(|| async {
                match &self.inner.source {
                    Some(source) => {
                        barca_model::run_line!(
                            Always,
                            "[barca] server {} ({source})",
                            crate::http::diagnostic_url(self.url())
                        )
                    }
                    None => barca_model::run_line!(
                        Always,
                        "[barca] server {}",
                        crate::http::diagnostic_url(self.url())
                    ),
                }
                self.check_health(cfg).await?;
                if retry {
                    self.retry_unsynced(cfg, None).await;
                }
                Ok::<(), BarcaError>(())
            })
            .await?;
        Ok(())
    }

    async fn check_health(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
    ) -> Result<(), BarcaError> {
        let url = crate::http::diagnostic_url(self.url());
        if !cfg.remote_artifacts() {
            return Err(BarcaError::Usage(format!(
                "a server is configured ({url}) but this project has no artifact store: the \
                 server never moves artifact bytes, so results are shared through the store\n\
                 Add a [remote] section with the uri the server uses (its GET /health \
                 reports it as store_uri), or pass --local to keep this run on this machine."
            )));
        }
        let health = self
            .transport()
            .health()
            .await
            .map_err(|e| unreachable_error(&url, "GET /health", &e))?;
        self.learn_post_bytes(&health);
        match health.api_version {
            Some(crate::envelope::API_VERSION) => {}
            other => {
                return Err(BarcaError::Other(format!(
                    "the barca server at {url} speaks API version {}, this barca speaks {}\n\
                     Use a barca release that matches the server, or pass --local to run \
                     against this machine's ledger only.",
                    other.map_or("(none)".to_string(), |v| v.to_string()),
                    crate::envelope::API_VERSION
                )));
            }
        }
        same_store(
            cfg,
            &url,
            health.store_uri.as_deref(),
            "pass --local to keep this run on this machine",
        )
    }

    /// Ask the ledger about every pair in `keys` it has not been asked about yet, in one
    /// request. A server that cannot be reached ends the command (exit 3): a run that silently
    /// fell back to this machine's ledger would stop agreeing with everyone else's.
    pub async fn prefetch(&self, keys: Vec<(String, String)>) -> Result<(), BarcaError> {
        if let Some(replay) = &self.inner.replay {
            let mut active = self.inner.answers.lock().unwrap();
            active.clear();
            let replay = replay.lock().unwrap();
            for (id, hash) in &keys {
                if let Some(answer) = replay.get(id, hash)? {
                    active.insert((id.clone(), hash.clone()), answer);
                }
            }
        }
        let ask: Vec<LedgerKey> = {
            let answers = self.inner.answers.lock().unwrap();
            let mut seen = HashSet::new();
            keys.into_iter()
                .filter(|k| !answers.contains_key(k) && seen.insert(k.clone()))
                .map(|(node_id, run_hash)| LedgerKey { node_id, run_hash })
                .collect()
        };
        if ask.is_empty() {
            return Ok(());
        }
        // Several requests for a large cone: each stays under the server's body limit.
        for hashes in lookup_batches(ask) {
            let request = LookupRequest {
                hashes,
                ..Default::default()
            };
            let response = self
                .transport()
                .lookup(&request)
                .await
                .map_err(|e| unreachable_error(self.url(), "POST /ledger/lookup", &e))?;
            let mut answers = self.inner.answers.lock().unwrap();
            for key in &request.hashes {
                answers.insert((key.node_id.clone(), key.run_hash.clone()), None);
            }
            for entry in response.results {
                if self.is_windowed()
                    && !answers.contains_key(&(entry.node_id.clone(), entry.run_hash.clone()))
                {
                    continue;
                }
                let hit = match (entry.exists, entry.path, entry.format) {
                    (true, Some(path), Some(format)) => Some(OutputRef {
                        path,
                        format,
                        size_bytes: entry.size_bytes.unwrap_or(0),
                        elapsed_seconds: None,
                        content_hash: entry.digest.filter(|d| !d.is_empty()),
                    }),
                    _ => None,
                };
                answers.insert((entry.node_id, entry.run_hash), hit);
            }
        }
        let answers = self.inner.answers.lock().unwrap();
        if let Some(replay) = &self.inner.replay {
            replay.lock().unwrap().insert(&answers)?;
        }
        Ok(())
    }

    pub async fn recorded_step_ids(&self, base: &str) -> Result<Vec<String>, BarcaError> {
        let request = LookupRequest {
            nodes: vec![base.to_string()],
            ..Default::default()
        };
        let response = self
            .transport()
            .lookup(&request)
            .await
            .map_err(|e| unreachable_error(self.url(), "POST /ledger/lookup", &e))?;
        response.identities.ok_or_else(|| BarcaError::Other(
            "the server does not support refresh invalidation; upgrade the server before refreshing against its ledger".to_string()))
    }

    /// `POST /ledger/refresh`, in as many requests as the step ids need to stay under the
    /// server's body limit (#1357): each names at most [`REFRESH_MAX_NODES`] ids and
    /// [`PART_MAX_BYTES`] of them, with the same `run_id`, and invalidates the ids it names
    /// (`accepted_at` is sent with each and a server after 0.63.9 does not read it). Every
    /// one must be accepted before the refresh computes.
    pub async fn invalidate_refresh(&self, request: &RefreshRequest) -> Result<(), BarcaError> {
        let sizes: Vec<usize> = request.nodes.iter().map(json_len).collect();
        let mut parts = part_ranges(&sizes, PART_MAX_BYTES, REFRESH_MAX_NODES);
        if parts.is_empty() {
            parts.push(0..0);
        }
        let whole = parts.len() == 1;
        for range in parts {
            let part;
            let request = if whole {
                request
            } else {
                part = RefreshRequest {
                    graph_digest: request.graph_digest.clone(),
                    run_id: request.run_id.clone(),
                    accepted_at: request.accepted_at,
                    nodes: request.nodes[range].to_vec(),
                };
                &part
            };
            let accepted = self
                .transport()
                .refresh(request)
                .await
                .map_err(|e| unreachable_error(self.url(), "POST /ledger/refresh", &e))?;
            if accepted.run_id != request.run_id {
                return Err(BarcaError::Other(
                    "the server acknowledged a different refresh run".to_string(),
                ));
            }
        }
        // Existing prefetch answers were taken before invalidation. The caller reloads
        // the cone so unaffected results remain reusable.
        self.inner.answers.lock().unwrap().clear();
        if let Some(replay) = &self.inner.replay {
            *replay.lock().unwrap() = replay::Replay::default();
        }
        Ok(())
    }

    /// Forget every "not computed" answer, so that the next [`Ledger::prefetch`] asks about
    /// those pairs again: another run on this machine has posted results since they were
    /// asked about.
    pub fn forget_misses(&self) {
        self.inner
            .answers
            .lock()
            .unwrap()
            .retain(|_, hit| hit.is_some());
        if let Some(replay) = &self.inner.replay {
            *replay.lock().unwrap() = replay::Replay::default();
        }
    }

    /// Post the finished run `run_id` to the ledger and say which of its steps the ledger
    /// already held with different bytes and get the warning ([`LedgerPost::warns_for`]).
    /// Never fails the run: a post that is refused or does
    /// not arrive prints a warning and is kept `unsynced` for the next command.
    pub async fn record_run(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
        run_id: &str,
        dag: &barca_model::dag::Dag,
    ) -> Vec<String> {
        // A run some of whose results are not in the store yet (#390: their upload failed and
        // is pending) is not posted now: the server would refuse objects it cannot find, and
        // the team must not be told of results only this machine holds. Its post is kept
        // `unsynced`, and the command whose retry uploads them sends it (#507).
        let mut post = match build_post(&cfg.db_path, run_id, dag).await {
            Ok(Some(post)) => post,
            Ok(None) => return Vec::new(),
            Err(e) => {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: run {run_id} was not recorded on the server {}: {e}",
                    crate::http::diagnostic_url(self.url())
                );
                return Vec::new();
            }
        };
        if is_held(&cfg.db_path, &post, &pending_paths(cfg).await).await {
            let kept = posts::record(&cfg.db_path, self.url(), &post, Err(NOT_UPLOADED)).await;
            barca_model::run_line!(
                Always,
                "[barca] warning: run {run_id} is not recorded on the server {} yet: some of its \
                 results are not in the artifact store yet (barca status shows them unsynced); \
                 the next command that uploads them sends it{}",
                crate::http::diagnostic_url(self.url()),
                kept.err()
                    .map(|e| format!(" (could not keep the post: {e})"))
                    .unwrap_or_default()
            );
            return Vec::new();
        }
        match self.send(cfg, &mut post).await {
            Ok(accepted) => post.post.warns_for(accepted.bytes_changed),
            Err(e) => {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: run {run_id} was not recorded on the server {}: {}; it \
                     stays on this machine (unsynced) and the next command against the server \
                     sends it again",
                    crate::http::diagnostic_url(self.url()),
                    e.describe()
                );
                Vec::new()
            }
        }
    }

    /// Post `post` and record the outcome in this machine's `ledger_posts`.
    async fn send(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
        post: &mut Outgoing,
    ) -> Result<PostAccepted, LedgerError> {
        let result = if post.rows.is_some() {
            self.send_rows(&cfg.db_path, post).await
        } else {
            let result = self.send_requests(&post.post).await;
            if let Ok(accepted) = &result {
                self.remember(&post.post.steps, &accepted.bytes_changed);
            }
            result
        };
        let outcome = match &result {
            Ok(accepted) => Ok(accepted.run_id.clone()),
            Err(e) => Err(e.describe()),
        };
        let recorded = posts::record(
            &cfg.db_path,
            self.url(),
            post,
            outcome.as_deref().map_err(String::as_str),
        )
        .await;
        if let Err(e) = recorded {
            barca_model::run_line!(
                Always,
                "[barca] warning: could not record the ledger post of run {}: {e}",
                post.post.run.run_id
            );
        }
        result
    }

    /// Send a post kept as where its step rows are ([`rows::Rows`], #1357): each request's
    /// rows are read from this machine's database, sent and dropped, so what is held of the
    /// run is the request being sent and the one after it (read first, to know whether this
    /// one is the last). Each `201` is kept in `ledger_posts` before the next request, and a
    /// post that failed part way is taken up after its last acknowledged request: the
    /// requests the server answered are not sent again. A server that says it does not hold
    /// them ([`REASON_PARTS_MISSING`]: another database since) gets the run from its first
    /// request, once.
    async fn send_rows(
        &self,
        db_path: &str,
        out: &mut Outgoing,
    ) -> Result<PostAccepted, LedgerError> {
        let run_id = out.post.run.run_id.clone();
        let unread =
            |e: BarcaError| LedgerError::NotSent(format!("its step rows could not be read: {e}"));
        let wire = |steps: Vec<LedgerStep>, partial: bool, part: Option<u32>| LedgerPost {
            run: out.post.run.clone(),
            steps,
            partial,
            part,
            bytes_unchecked: Vec::new(),
        };
        let Some(limit) = self.post_bytes().await? else {
            // A server of 0.63.4 or earlier: one request, when the run fits it.
            let source = out.rows.clone().unwrap_or_default();
            let room = POST_MAX_BYTES.saturating_sub(json_len(&out.post.run) + 32);
            let first = rows::next_part(db_path, &run_id, &source, 0, room, usize::MAX)
                .await
                .map_err(unread)?;
            let (steps, through) = first.map_or((Vec::new(), 0), |p| (p.steps, p.through));
            let more = rows::next_part(db_path, &run_id, &source, through, 1, 1)
                .await
                .map_err(unread)?;
            if more.is_some() {
                return Err(LedgerError::NotSent(format!(
                    "its post is over the {POST_MAX_BYTES} bytes a request to this server \
                     carries, and this server does not take a run in several requests \
                     (barca 0.63 or earlier): upgrade the server"
                )));
            }
            let whole = wire(steps, false, None);
            let accepted = self.transport().post_run(&whole).await?;
            self.remember(&whole.steps, &accepted.bytes_changed);
            return Ok(accepted);
        };
        let budget = (limit / 2).clamp(1, PART_MAX_BYTES);
        // The post is kept before its first request, so that what the server acknowledges
        // can be kept with it as it goes.
        let _ = posts::begin(db_path, self.url(), out).await;
        let mut restarted = false;
        'run: loop {
            let source = out.rows.clone().unwrap_or_default();
            let (mut index, mut after) = (source.parts, source.through);
            let mut accepted = PostAccepted {
                run_id: String::new(),
                bytes_changed: source.bytes_changed.clone(),
            };
            let mut current =
                rows::next_part(db_path, &run_id, &source, after, budget, PART_MAX_STEPS)
                    .await
                    .map_err(unread)?;
            loop {
                let (steps, through) = current
                    .take()
                    .map_or((Vec::new(), after), |part| (part.steps, part.through));
                let next = if steps.is_empty() {
                    None
                } else {
                    rows::next_part(db_path, &run_id, &source, through, budget, PART_MAX_STEPS)
                        .await
                        .map_err(unread)?
                };
                index += 1;
                let last = next.is_none();
                let part = wire(steps, !last, (index > 1 || !last).then_some(index));
                match self.transport().post_run(&part).await {
                    Ok(answer) => {
                        self.remember(&part.steps, &answer.bytes_changed);
                        accepted.run_id = answer.run_id;
                        accepted.bytes_changed.extend(answer.bytes_changed);
                        if last {
                            return Ok(accepted);
                        }
                        after = through;
                        if let Some(kept) = out.rows.as_mut() {
                            kept.parts = index;
                            kept.through = through;
                            kept.bytes_changed.clone_from(&accepted.bytes_changed);
                        }
                        // Not kept (a database that cannot be written): the next attempt
                        // sends these requests again, as before.
                        let _ = posts::keep(db_path, out).await;
                        current = next;
                    }
                    Err(LedgerError::Rejected(envelope))
                        if envelope.reason.as_deref() == Some(REASON_PARTS_MISSING)
                            && source.parts > 0
                            && !restarted =>
                    {
                        restarted = true;
                        if let Some(kept) = out.rows.as_mut() {
                            kept.parts = 0;
                            kept.through = 0;
                            kept.bytes_changed.clear();
                        }
                        let _ = posts::keep(db_path, out).await;
                        barca_model::run_line!(
                            Always,
                            "[barca] run {run_id}: the server no longer holds the requests of \
                             its post that it acknowledged; sending the run from its first \
                             request"
                        );
                        continue 'run;
                    }
                    Err(error) => {
                        return Err(LedgerError::Part {
                            part: index as usize,
                            of: None,
                            error: Box::new(error),
                        });
                    }
                }
            }
        }
    }

    /// Remember what `health` says of the size of a post.
    fn learn_post_bytes(&self, health: &ServerHealth) -> Option<usize> {
        let limit = health
            .capabilities
            .as_ref()
            .and_then(|c| c.ledger_post_bytes)
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
        *self.inner.post_bytes.lock().unwrap() = Some(limit);
        limit
    }

    /// The largest post the server says it accepts; `None` for a server that does not say
    /// (0.63 and earlier), which takes a run in one request only.
    async fn post_bytes(&self) -> Result<Option<usize>, LedgerError> {
        if let Some(known) = *self.inner.post_bytes.lock().unwrap() {
            return Ok(known);
        }
        let health = self.transport().health().await?;
        Ok(self.learn_post_bytes(&health))
    }

    /// Send `post` in as many requests as its size needs (`specs/interfaces/server-api.openapi.yaml`):
    /// one when it fits, otherwise parts of at most [`PART_MAX_BYTES`] and
    /// [`PART_MAX_STEPS`], each marked `partial` except the last, which records the run. For
    /// a post that carries its step rows: one that fits a request, or one an earlier release
    /// kept. Every request is sent again after a failure ([`Ledger::send_rows`] is how a
    /// larger run is sent).
    async fn send_requests(&self, post: &LedgerPost) -> Result<PostAccepted, LedgerError> {
        let sizes: Vec<usize> = post.steps.iter().map(json_len).collect();
        let whole = json_len(&post.run) + sizes.iter().sum::<usize>() + sizes.len() + 32;
        let limit = self.post_bytes().await?;
        let Some(limit) = limit else {
            if whole <= POST_MAX_BYTES {
                return self.transport().post_run(post).await;
            }
            return Err(LedgerError::NotSent(format!(
                "its post is {whole} bytes, a request to this server carries at most \
                 {POST_MAX_BYTES}, and this server does not take a run in several requests \
                 (barca 0.63 or earlier): upgrade the server"
            )));
        };
        let budget = (limit / 2).clamp(1, PART_MAX_BYTES);
        let parts = part_ranges(&sizes, budget, PART_MAX_STEPS);
        if parts.len() <= 1 {
            return self.transport().post_run(post).await;
        }
        let of = parts.len();
        let mut accepted = PostAccepted::default();
        for (index, range) in parts.into_iter().enumerate() {
            let part = LedgerPost {
                run: post.run.clone(),
                steps: post.steps[range].to_vec(),
                partial: index + 1 < of,
                part: Some(index as u32 + 1),
                bytes_unchecked: Vec::new(),
            };
            let answer =
                self.transport()
                    .post_run(&part)
                    .await
                    .map_err(|error| LedgerError::Part {
                        part: index + 1,
                        of: Some(of),
                        error: Box::new(error),
                    })?;
            accepted.run_id = answer.run_id;
            accepted.bytes_changed.extend(answer.bytes_changed);
        }
        Ok(accepted)
    }

    /// The steps of an accepted post are hits for the rest of this command: a run whose post
    /// was held for its uploads, posted once the retry uploaded them, is not computed again.
    fn remember(&self, steps: &[LedgerStep], bytes_changed: &[String]) {
        // Posting changes the authority; no earlier replay may outlive that change.
        if let Some(replay) = &self.inner.replay {
            *replay.lock().unwrap() = replay::Replay::default();
        }
        let bytes_changed: HashSet<&str> = bytes_changed.iter().map(String::as_str).collect();
        let mut answers = self.inner.answers.lock().unwrap();
        for step in steps {
            if step.status != "success" {
                continue;
            }
            if bytes_changed.contains(step.node_id.as_str()) {
                // A changed digest can now be either a refused ordinary overwrite or an
                // accepted refresh replacement. Re-ask the authority before reusing it.
                answers.remove(&(step.node_id.clone(), step.run_hash.clone()));
                continue;
            }
            let (Some(path), Some(format)) = (&step.path, &step.format) else {
                continue;
            };
            answers.insert(
                (step.node_id.clone(), step.run_hash.clone()),
                Some(OutputRef {
                    path: path.clone(),
                    format: format.clone(),
                    size_bytes: step.size_bytes.unwrap_or(0),
                    elapsed_seconds: None,
                    content_hash: step.digest.clone().filter(|d| !d.is_empty()),
                }),
            );
        }
    }

    /// Post the held runs with a result at one of `store_paths`, whose pending uploads a retry
    /// has just settled (#507): before this command's own steps are decided for the results
    /// of nodes it plans, and when it ends for the ones it uploaded beside its steps.
    pub async fn post_uploaded(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
        store_paths: &HashSet<String>,
    ) {
        if !store_paths.is_empty() {
            self.retry_unsynced(cfg, Some(store_paths)).await;
        }
    }

    /// Post again every run this machine could not post to this server before (those with a
    /// result at one of `only`, when given). A run with a result still pending upload stays
    /// held: the server would refuse it.
    async fn retry_unsynced(
        &self,
        cfg: &barca_model::config::ResolvedConfig,
        only: Option<&HashSet<String>>,
    ) {
        if !std::path::Path::new(&cfg.db_path).exists() {
            return;
        }
        let unsynced = match posts::waiting(&cfg.db_path, self.url()).await {
            Ok(unsynced) => unsynced,
            Err(e) => {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: could not read the runs waiting for the server: {e}"
                );
                return;
            }
        };
        let pending = pending_paths(cfg).await;
        for mut post in unsynced {
            let run_id = post.post.run.run_id.clone();
            if is_held(&cfg.db_path, &post, &pending).await {
                continue;
            }
            if let Some(only) = only
                && !is_held(&cfg.db_path, &post, only).await
            {
                continue;
            }
            // A result another run computed again since, with other bytes, is at the same
            // store location: the object there is not the one this post names, and the
            // server would refuse the post each time it is sent (#1323).
            match posts::drop_superseded(&cfg.db_path, &mut post).await {
                Ok((dropped, empty)) if !dropped.is_empty() => {
                    barca_model::run_line!(
                        Always,
                        "[barca] run {run_id}: {} left out of its post to the server: {} computed again since with other bytes, and the store holds the later copy{}",
                        dropped.join(", "),
                        if dropped.len() == 1 {
                            "it was"
                        } else {
                            "they were"
                        },
                        if empty {
                            "; nothing of that run is left to record"
                        } else {
                            ""
                        }
                    );
                    if empty {
                        continue;
                    }
                }
                Ok(_) => {}
                Err(e) => barca_model::run_line!(
                    Always,
                    "[barca] warning: could not check the results of run {run_id} against later runs: {e}"
                ),
            }
            // A held post was built before its uploads, which record the digests they confirm.
            if let Err(e) = posts::refresh_digests(&cfg.db_path, &mut post).await {
                barca_model::run_line!(
                    Always,
                    "[barca] warning: could not read the digests of run {run_id}: {e}"
                );
            }
            match self.send(cfg, &mut post).await {
                Ok(accepted) => {
                    barca_model::run_line!(
                        Always,
                        "[barca] recorded run {run_id} on the server (run {})",
                        accepted.run_id
                    );
                    // The same rule as a post sent at the end of its run (#570).
                    for node in post.post.warns_for(accepted.bytes_changed) {
                        barca_model::run_line!(Always, "{}", bytes_changed_warning(&node));
                    }
                }
                Err(e) => barca_model::run_line!(
                    Always,
                    "[barca] warning: run {run_id} is still not recorded on the server {}: {}",
                    crate::http::diagnostic_url(self.url()),
                    e.describe()
                ),
            }
        }
    }
}

/// The length of `value` as JSON.
fn json_len<T: Serialize>(value: &T) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    // Plain data: serializing it cannot fail.
    let _ = serde_json::to_writer(&mut count, value);
    count.0
}

/// Consecutive ranges over rows of these JSON `sizes`, each of at most `max_bytes` (a row
/// larger than that is alone in its range) and `max_rows`.
fn part_ranges(sizes: &[usize], max_bytes: usize, max_rows: usize) -> Vec<std::ops::Range<usize>> {
    let mut parts = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (i, size) in sizes.iter().enumerate() {
        // One more byte a row for the comma between two of them.
        let size = size + 1;
        if i > start && (bytes + size > max_bytes || i - start >= max_rows) {
            parts.push(start..i);
            (start, bytes) = (i, 0);
        }
        bytes += size;
    }
    if start < sizes.len() {
        parts.push(start..sizes.len());
    }
    parts
}

/// `keys` in the requests a lookup is sent in: at most [`LOOKUP_MAX_KEYS`] pairs and
/// [`PART_MAX_BYTES`] each, so a cone of any size stays under the server's body limit.
fn lookup_batches(keys: Vec<LedgerKey>) -> Vec<Vec<LedgerKey>> {
    let sizes: Vec<usize> = keys.iter().map(json_len).collect();
    let mut keys = keys.into_iter();
    part_ranges(&sizes, PART_MAX_BYTES, LOOKUP_MAX_KEYS)
        .into_iter()
        .map(|range| keys.by_ref().take(range.len()).collect())
        .collect()
}

/// Why a held post (#507) is `unsynced`: the run's uploads are pending.
const NOT_UPLOADED: &str = "some of its results are not in the artifact store yet";

/// The store locations of this host's results whose upload is pending (#390).
async fn pending_paths(cfg: &barca_model::config::ResolvedConfig) -> HashSet<String> {
    barca_db::pending_uploads::list(&cfg.db_path)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|p| p.store_path)
        .collect()
}

/// Whether one of `post`'s results is at one of `paths`.
async fn is_held(db_path: &str, post: &Outgoing, paths: &HashSet<String>) -> bool {
    match &post.rows {
        Some(rows) => rows::any_at(db_path, &post.post.run.run_id, rows, paths)
            .await
            .unwrap_or(false),
        None => post
            .post
            .steps
            .iter()
            .any(|s| s.path.as_ref().is_some_and(|p| paths.contains(p))),
    }
}

/// A post as this machine keeps and sends it: with its step rows when they fit one request,
/// otherwise with where they are ([`rows::Rows`], and `post.steps` is empty).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Outgoing {
    pub(crate) post: LedgerPost,
    pub(crate) rows: Option<rows::Rows>,
}

/// The warning for a step whose bytes differ from what was recorded for the same run hash
/// (`specs/interfaces/materialization-digests.md`).
pub fn bytes_changed_warning(node: &str) -> String {
    format!(
        "[barca] warning: {node} produced different bytes for the same code and inputs; the \
         function is not deterministic"
    )
}

/// The server at `url`, whose `GET /health` reports `store_uri`, writes to this project's store:
/// what one records, the other can read. `instead` ends the remediation (`pass --local to ...`).
pub fn same_store(
    cfg: &barca_model::config::ResolvedConfig,
    url: &str,
    store_uri: Option<&str>,
    instead: &str,
) -> Result<(), BarcaError> {
    let url = crate::http::diagnostic_url(url);
    if !cfg.remote_artifacts() {
        return Err(BarcaError::Usage(format!(
            "a server is configured ({url}) but this project has no artifact store: the \
             server never moves artifact bytes, so results are shared through the store\n\
             Add a [remote] section with the uri the server uses (its GET /health \
             reports it as store_uri), or {instead}."
        )));
    }
    let theirs = store_uri.map(normalize_uri);
    let ours = normalize_uri(&cfg.artifact_root);
    if theirs.as_deref() != Some(ours.as_str()) {
        return Err(BarcaError::Usage(format!(
            "the barca server at {url} writes artifacts to {}, this project to {}: a \
             result one of them records could not be read by the other\n\
             Point [remote] uri at the server's store (and use the same environment), or \
             {instead}.",
            store_uri.map_or("no store".to_string(), crate::transfer::diagnostic_uri),
            crate::transfer::diagnostic_uri(&cfg.artifact_root),
        )));
    }
    Ok(())
}

/// A store URI compared as text, without a trailing `/` or `file://`.
/// A store URI as the ledger compares two of them: without `file://` and a trailing `/`.
pub fn normalize_uri(uri: &str) -> String {
    let uri = uri.strip_prefix("file://").unwrap_or(uri);
    uri.trim_end_matches('/').to_string()
}

fn unreachable_error(url: &str, route: &str, e: &LedgerError) -> BarcaError {
    let url = crate::http::diagnostic_url(url);
    match e {
        LedgerError::Refused { status, envelope } if (400..500).contains(status) => {
            BarcaError::Usage(format!(
                "the barca server at {url} refused {route}: {}{}",
                envelope.error,
                envelope
                    .remediation
                    .as_deref()
                    .map(|r| format!("\n{r}"))
                    .unwrap_or_default()
            ))
        }
        _ => BarcaError::Other(format!(
            "the barca server at {url} did not answer {route}: {}\n\
             Check that the server is running and reachable, or pass --local to run \
             against this machine's ledger only.",
            e.describe()
        )),
    }
}

/// The post for the finished run `run_id`: its row and the step rows of its assets, from this
/// machine's database. Sensors and tasks are never cache hits (and a sensor's recorded hash is
/// of its value, not its bytes), so their rows stay here. `None` for a run that is not posted:
/// one that did not succeed (its steps that did stay on this machine), or that computed no
/// asset. A run whose step rows do not fit one request ([`PART_MAX_STEPS`],
/// [`PART_MAX_BYTES`]) is not read whole: its post says where they are ([`rows::Rows`]).
async fn build_post(
    db_path: &str,
    run_id: &str,
    dag: &barca_model::dag::Dag,
) -> Result<Option<Outgoing>, BarcaError> {
    let Some(run) = db::get_run(db_path, run_id).await? else {
        return Ok(None);
    };
    if run.status != "success" {
        return Ok(None);
    }
    let mut bases = rows::run_bases(db_path, run_id).await?;
    bases.retain(|base| {
        dag.get_node(base)
            .is_some_and(|n| n.kind() == barca_model::NodeKind::Asset)
    });
    let source = rows::Rows {
        bases,
        ..Default::default()
    };
    let Some(first) =
        rows::next_part(db_path, run_id, &source, 0, PART_MAX_BYTES, PART_MAX_STEPS).await?
    else {
        return Ok(None);
    };
    let more = rows::next_part(db_path, run_id, &source, first.through, 1, 1)
        .await?
        .is_some();
    let steps = if more { Vec::new() } else { first.steps };
    let posted: HashSet<String> = if more {
        source.bases.iter().cloned().collect()
    } else {
        steps
            .iter()
            .map(|step| {
                barca_model::StepId::parse(&step.node_id)
                    .base_id()
                    .to_string()
            })
            .collect()
    };
    let mut bytes_unchecked: Vec<String> = posted
        .into_iter()
        .filter(|base| dag.get_node(base).is_some_and(|n| !n.checks_bytes()))
        .collect();
    bytes_unchecked.sort();
    Ok(Some(Outgoing {
        post: LedgerPost {
            run: LedgerRun {
                graph_digest: dag.ledger_digest(),
                run_id: run.run_id,
                command: run.command,
                files: run.files,
                target: run.target,
                status: run.status,
                steps_total: run.steps_total,
                steps_executed: run.steps_executed,
                steps_cached: run.steps_cached,
                started_at: run.started_at,
                finished_at: run.finished_at,
                elapsed_seconds: run.elapsed_seconds,
                host: Some(barca_model::process::local_host()),
            },
            steps,
            partial: false,
            part: None,
            bytes_unchecked,
        },
        rows: more.then_some(source),
    }))
}

// ─── This machine's posts ────────────────────────────────────────────────────

/// The runs this machine posted to a server's ledger, or has yet to (`ledger_posts`).
///
/// The table is created the first time a run is posted, never by a reader: a database that has
/// never been used with a server has no table, and every reader treats that as empty. It is an
/// additive table of metadata format 1 (`specs/interfaces/metadata-schema.md`).
pub mod posts {
    use super::{LedgerPost, LedgerStep, Outgoing, rows};
    use barca_db::db;
    use barca_model::BarcaError;
    use std::collections::HashSet;

    const CREATE: &str = "CREATE TABLE IF NOT EXISTS ledger_posts (
        client_run_id TEXT PRIMARY KEY,
        server TEXT NOT NULL,
        body TEXT NOT NULL,
        state TEXT NOT NULL,
        server_run_id TEXT,
        error TEXT,
        attempts INTEGER DEFAULT 0,
        created_at TEXT DEFAULT (datetime('now')),
        updated_at TEXT DEFAULT (datetime('now'))
    )";

    /// A post as `ledger_posts.body` keeps it: the post as sent, plus what this machine needs
    /// to answer the server's reply when the post is sent later
    /// ([`LedgerPost::bytes_unchecked`]).
    #[derive(serde::Serialize)]
    struct Stored<'a> {
        #[serde(flatten)]
        post: &'a LedgerPost,
        #[serde(skip_serializing_if = "<[String]>::is_empty")]
        bytes_unchecked: &'a [String],
    }

    /// A post too large for one request as `ledger_posts.body` keeps it (#1357): the run and
    /// where its step rows are, and no `steps`, so a release that does not know the form
    /// (0.63.7 or earlier) does not read the row as a post without steps.
    #[derive(serde::Serialize)]
    struct StoredRows<'a> {
        run: &'a super::LedgerRun,
        rows: &'a rows::Rows,
        #[serde(skip_serializing_if = "<[String]>::is_empty")]
        bytes_unchecked: &'a [String],
    }

    #[derive(serde::Deserialize)]
    struct Read {
        run: super::LedgerRun,
        #[serde(default)]
        steps: Option<Vec<LedgerStep>>,
        #[serde(default)]
        rows: Option<rows::Rows>,
        /// Missing from a post kept by 0.28 and earlier: every step is then checked, as before.
        #[serde(default)]
        bytes_unchecked: Vec<String>,
    }

    pub(super) fn encode(out: &Outgoing) -> Result<String, BarcaError> {
        let post = &out.post;
        match &out.rows {
            Some(rows) => serde_json::to_string(&StoredRows {
                run: &post.run,
                rows,
                bytes_unchecked: &post.bytes_unchecked,
            }),
            None => serde_json::to_string(&Stored {
                post,
                bytes_unchecked: &post.bytes_unchecked,
            }),
        }
        .map_err(|e| BarcaError::Other(format!("ledger post: {e}")))
    }

    pub(super) fn decode(body: &str) -> Option<Outgoing> {
        let read: Read = serde_json::from_str(body).ok()?;
        if read.steps.is_none() && read.rows.is_none() {
            return None;
        }
        Some(Outgoing {
            post: LedgerPost {
                run: read.run,
                steps: read.steps.unwrap_or_default(),
                partial: false,
                part: None,
                bytes_unchecked: read.bytes_unchecked,
            },
            rows: read.rows,
        })
    }

    /// A post that has not been accepted yet.
    pub const UNSYNCED: &str = "unsynced";
    /// A post the server accepted.
    pub(crate) const SHARED: &str = "shared";

    fn failed(what: &'static str) -> impl Fn(libsql::Error) -> BarcaError {
        move |e| BarcaError::Db(format!("ledger posts: {what}: {e}"))
    }

    async fn has_table(conn: &libsql::Connection) -> Result<bool, BarcaError> {
        let mut rows = conn
            .query(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'ledger_posts'",
                (),
            )
            .await
            .map_err(failed("reading the schema"))?;
        let found = rows
            .next()
            .await
            .map_err(failed("reading the schema"))?
            .is_some();
        while rows
            .next()
            .await
            .map_err(failed("reading the schema"))?
            .is_some()
        {}
        Ok(found)
    }

    /// Record the outcome of posting `post` to `server`: accepted under `Ok(server run id)`,
    /// or not, with why.
    pub(crate) async fn record(
        db_path: &str,
        server: &str,
        post: &Outgoing,
        outcome: Result<&str, &str>,
    ) -> Result<(), BarcaError> {
        let body = encode(post)?;
        let (state, server_run_id, error) = match outcome {
            Ok(id) => (super::posts::SHARED, id.to_string(), String::new()),
            Err(why) => (super::posts::UNSYNCED, String::new(), why.to_string()),
        };
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        conn.execute(CREATE, ())
            .await
            .map_err(failed("creating the table"))?;
        db::ledger_posts::upsert(
            &conn,
            &post.post.run.run_id,
            server,
            &body,
            state,
            &server_run_id,
            &error,
        )
        .await
        .map_err(failed("recording a post"))?;
        Ok(())
    }

    /// Keep `post` as waiting to be sent to `server`, unless it is kept already: before the
    /// first request of a post sent in parts, whose acknowledged requests [`keep`] records.
    pub(crate) async fn begin(
        db_path: &str,
        server: &str,
        post: &Outgoing,
    ) -> Result<(), BarcaError> {
        let body = encode(post)?;
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        conn.execute(CREATE, ())
            .await
            .map_err(failed("creating the table"))?;
        db::ledger_posts::insert_waiting(&conn, &post.post.run.run_id, server, &body)
            .await
            .map_err(failed("keeping a post"))?;
        Ok(())
    }

    /// Keep what `post` now says (how far the server acknowledged it, which steps it leaves
    /// out) in its row.
    pub(crate) async fn keep(db_path: &str, post: &Outgoing) -> Result<(), BarcaError> {
        let body = encode(post)?;
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        db::ledger_posts::set_body(&conn, &post.post.run.run_id, &body)
            .await
            .map_err(failed("updating a post"))?;
        Ok(())
    }

    /// The bodies of the posts that were not accepted (to `server`, when given), oldest first.
    async fn waiting_bodies(
        db_path: &str,
        server: Option<&str>,
    ) -> Result<Vec<Outgoing>, BarcaError> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        if !has_table(&conn).await? {
            return Ok(Vec::new());
        }
        let mut rows = match server {
            Some(server) => {
                conn.query(
                    "SELECT body FROM ledger_posts WHERE state = ?1 AND server = ?2 \
                     ORDER BY created_at, client_run_id",
                    [UNSYNCED, server],
                )
                .await
            }
            None => {
                conn.query(
                    "SELECT body FROM ledger_posts WHERE state = ?1 \
                     ORDER BY created_at, client_run_id",
                    [UNSYNCED],
                )
                .await
            }
        }
        .map_err(failed("reading posts"))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(failed("reading posts"))? {
            let body = row.get::<String>(0).map_err(failed("reading posts"))?;
            if let Some(post) = decode(&body) {
                out.push(post);
            }
        }
        Ok(out)
    }

    /// The posts to `server` that were not accepted, oldest first, as they are kept: a large
    /// one without its step rows.
    pub(crate) async fn waiting(db_path: &str, server: &str) -> Result<Vec<Outgoing>, BarcaError> {
        waiting_bodies(db_path, Some(server)).await
    }

    /// The posts to `server` that were not accepted, oldest first, each with every step row
    /// it carries: for a reader that needs them all (`barca status`, the uploads a run takes
    /// first). The step rows of a large post are read from the run's rows for it.
    pub async fn unsynced(db_path: &str, server: &str) -> Result<Vec<LedgerPost>, BarcaError> {
        let mut posts = Vec::new();
        for out in waiting(db_path, server).await? {
            let mut post = out.post;
            if let Some(rows) = &out.rows {
                post.steps = rows::all_steps(db_path, &post.run.run_id, rows).await?;
            }
            posts.push(post);
        }
        Ok(posts)
    }

    /// Whether nothing of `post` is left to send: no step, and no request the server
    /// acknowledged (whose run the last request still has to record).
    async fn nothing_left(db_path: &str, post: &Outgoing) -> Result<bool, BarcaError> {
        Ok(match &post.rows {
            Some(rows) => {
                rows.parts == 0
                    && rows::next_part(db_path, &post.post.run.run_id, rows, 0, 1, 1)
                        .await?
                        .is_none()
            }
            None => post.post.steps.is_empty(),
        })
    }

    /// Keep `post` after steps were taken out of it, or remove it when nothing is left.
    /// Returns whether it was removed.
    async fn keep_or_remove(db_path: &str, post: &Outgoing) -> Result<bool, BarcaError> {
        let empty = nothing_left(db_path, post).await?;
        if empty {
            let _g = db::db_guard().await;
            let (_db, conn) = db::open_conn(db_path).await?;
            db::ledger_posts::delete(&conn, &post.post.run.run_id)
                .await
                .map_err(failed("removing a post"))?;
        } else {
            keep(db_path, post).await?;
        }
        Ok(empty)
    }

    /// One row of `ledger_posts`, as `barca status` and the tests read it.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct PostRecord {
        pub client_run_id: String,
        pub server: String,
        pub state: String,
        pub server_run_id: Option<String>,
        pub error: Option<String>,
        /// The step ids the post carries; none for a post too large for one request, whose
        /// step rows are not in its row.
        pub nodes: Vec<String>,
    }

    /// Every post this machine made or has yet to make, oldest first.
    pub async fn all(db_path: &str) -> Result<Vec<PostRecord>, BarcaError> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        if !has_table(&conn).await? {
            return Ok(Vec::new());
        }
        let mut rows = conn
            .query(
                "SELECT client_run_id, server, state, server_run_id, error, body FROM ledger_posts \
                 ORDER BY created_at, client_run_id",
                (),
            )
            .await
            .map_err(failed("reading posts"))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(failed("reading posts"))? {
            let text = |i| row.get::<String>(i).ok().filter(|s| !s.is_empty());
            let nodes = text(5)
                .and_then(|b| decode(&b))
                .map(|p| p.post.steps.into_iter().map(|s| s.node_id).collect())
                .unwrap_or_default();
            out.push(PostRecord {
                client_run_id: text(0).unwrap_or_default(),
                server: text(1).unwrap_or_default(),
                state: text(2).unwrap_or_default(),
                server_run_id: text(3),
                error: text(4),
                nodes,
            });
        }
        Ok(out)
    }

    /// Fill in the digest of each successful step of `post` that has none from this
    /// machine's rows: a retried upload records the digest it confirmed (#507). A large post
    /// reads its step rows when it is sent, with the digests they have then.
    pub(crate) async fn refresh_digests(
        db_path: &str,
        out: &mut Outgoing,
    ) -> Result<(), BarcaError> {
        let post = &mut out.post;
        if out.rows.is_some()
            || !post
                .steps
                .iter()
                .any(|s| s.status == "success" && s.digest.is_none())
        {
            return Ok(());
        }
        let recorded = run_steps(db_path, &post.run.run_id).await?;
        for step in &mut post.steps {
            if step.digest.is_none()
                && let Some(row) = recorded.iter().find(|r| r.node_id == step.node_id)
            {
                step.digest.clone_from(&row.digest);
            }
        }
        Ok(())
    }

    /// Take out of `post`, a post still waiting to be sent, the steps whose result a later
    /// run of this machine computed again with other bytes: the last successful row at the
    /// step's store location is another run's, with another digest. The store holds, or will
    /// hold, that later copy, so the server would refuse this post for as long as it names
    /// the earlier digest. The later run's own post carries the result. The change is kept
    /// (`ledger_posts.body`); a post with nothing left is removed. Returns the step ids, and
    /// whether the post was removed.
    pub(crate) async fn drop_superseded(
        db_path: &str,
        out: &mut Outgoing,
    ) -> Result<(Vec<String>, bool), BarcaError> {
        let dropped = match &out.rows {
            Some(rows) => rows::superseded(db_path, &out.post.run.run_id, rows).await?,
            None => superseded(db_path, &out.post).await?,
        };
        if dropped.is_empty() {
            return Ok((dropped, false));
        }
        match &mut out.rows {
            Some(rows) => rows.left_out.extend(dropped.iter().cloned()),
            None => out.post.steps.retain(|s| !dropped.contains(&s.node_id)),
        }
        let removed = keep_or_remove(db_path, out).await?;
        Ok((dropped, removed))
    }

    /// [`drop_superseded`] for a post that carries its step rows: the ids to take out.
    async fn superseded(db_path: &str, post: &LedgerPost) -> Result<Vec<String>, BarcaError> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        let mut dropped = Vec::new();
        for step in &post.steps {
            let (Some(path), Some(digest)) = (&step.path, &step.digest) else {
                continue;
            };
            if step.status != "success" || digest.is_empty() {
                continue;
            }
            let mut rows = conn
                .query(
                    "SELECT run_id, output_hash FROM materializations \
                     WHERE artifact_path = ?1 AND status = 'success' ORDER BY id DESC LIMIT 1",
                    [path.as_str()],
                )
                .await
                .map_err(failed("reading the latest result"))?;
            let Some(row) = rows
                .next()
                .await
                .map_err(failed("reading the latest result"))?
            else {
                continue;
            };
            let text = |i| row.get::<String>(i).ok().filter(|s| !s.is_empty());
            if let (Some(run), Some(latest)) = (text(0), text(1))
                && run != post.run.run_id
                && latest != *digest
            {
                dropped.push(step.node_id.clone());
            }
        }
        Ok(dropped)
    }

    /// Take the steps whose result is at one of `store_paths` out of the posts still waiting
    /// to be sent: a pending upload that was dropped (its local file is gone) leaves an object
    /// the server would never find. A post with nothing left is removed.
    pub async fn forget_steps(
        db_path: &str,
        store_paths: &HashSet<String>,
    ) -> Result<(), BarcaError> {
        if store_paths.is_empty() {
            return Ok(());
        }
        for mut out in waiting_bodies(db_path, None).await? {
            match &mut out.rows {
                Some(rows) => {
                    let at =
                        rows::steps_at(db_path, &out.post.run.run_id, rows, store_paths).await?;
                    if at.is_empty() {
                        continue;
                    }
                    rows.left_out.extend(at);
                }
                None => {
                    let before = out.post.steps.len();
                    out.post
                        .steps
                        .retain(|s| !s.path.as_ref().is_some_and(|p| store_paths.contains(p)));
                    if out.post.steps.len() == before {
                        continue;
                    }
                }
            }
            keep_or_remove(db_path, &out).await?;
        }
        Ok(())
    }

    /// The step rows `run_id` recorded, as a ledger post carries them.
    pub(crate) async fn run_steps(
        db_path: &str,
        run_id: &str,
    ) -> Result<Vec<LedgerStep>, BarcaError> {
        let _g = db::db_guard().await;
        let (_db, conn) = db::open_conn(db_path).await?;
        let mut rows = conn
            .query(
                "SELECT node_id, run_hash, status, artifact_path, artifact_format, \
                 artifact_size_bytes, output_hash, elapsed_seconds, attempts, error_message, observation_hash \
                 FROM materializations WHERE run_id = ?1 ORDER BY id",
                [run_id],
            )
            .await
            .map_err(failed("reading the run's steps"))?;
        let mut steps: Vec<LedgerStep> = Vec::new();
        let mut index: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        while let Some(row) = rows
            .next()
            .await
            .map_err(failed("reading the run's steps"))?
        {
            let text = |i| row.get::<String>(i).ok().filter(|s| !s.is_empty());
            let step = LedgerStep {
                node_id: text(0).unwrap_or_default(),
                run_hash: text(1).unwrap_or_default(),
                status: text(2).unwrap_or_else(|| "success".to_string()),
                path: text(3),
                format: text(4),
                size_bytes: row.get::<i64>(5).ok().map(|n| n.max(0) as u64),
                digest: text(6),
                elapsed_seconds: row.get::<f64>(7).ok(),
                attempts: row.get::<i64>(8).ok(),
                error: text(9),
                observation_hash: text(10),
            };
            // A step is recorded as it finishes and again at the end of the run: the last
            // row of a node is its outcome.
            match index.get(&step.node_id) {
                Some(&at) => steps[at] = step,
                None => {
                    index.insert(step.node_id.clone(), steps.len());
                    steps.push(step);
                }
            }
        }
        Ok(steps)
    }
}

// ─── The server ──────────────────────────────────────────────────────────────

/// `POST /ledger/lookup` on the server: the existing cache lookup for each pair.
pub async fn lookup(
    cfg: &barca_model::config::ResolvedConfig,
    request: &LookupRequest,
) -> Result<LookupResponse, BarcaError> {
    if !std::path::Path::new(&cfg.db_path).exists() {
        return Ok(LookupResponse {
            graph_digest: None,
            results: request
                .hashes
                .iter()
                .map(|k| miss(&k.node_id, &k.run_hash))
                .collect(),
            identities: (!request.nodes.is_empty()).then(Vec::new),
        });
    }
    let cache = CacheReader::for_config(cfg).await?;
    let mut results = Vec::with_capacity(request.hashes.len());
    for key in &request.hashes {
        results.push(match confirmed(&cache, &key.node_id, &key.run_hash).await {
            Some(found) => LookupEntry {
                node_id: key.node_id.clone(),
                run_hash: key.run_hash.clone(),
                exists: true,
                path: Some(found.path),
                format: Some(found.format),
                size_bytes: Some(found.size_bytes),
                digest: found.content_hash,
            },
            None => miss(&key.node_id, &key.run_hash),
        });
    }
    let identities = if request.nodes.is_empty() {
        None
    } else {
        let mut ids = Vec::new();
        for base in &request.nodes {
            ids.extend(cache.recorded_step_ids(base).await?);
        }
        Some(ids)
    };
    Ok(LookupResponse {
        graph_digest: None,
        results,
        identities,
    })
}

/// What the ledger tells another machine it holds for `node_id` at `run_hash`: its latest
/// successful result, unless the upload of that result's object is pending (#390, #1006).
/// The asker would be sent to fetch an object the store does not have; it computes the
/// result instead, and is told once the upload is confirmed. The server's own runs still read
/// the result from its local artifact.
async fn confirmed(cache: &CacheReader, node_id: &str, run_hash: &str) -> Option<OutputRef> {
    let found = lookup_cached(cache, node_id, run_hash).await?;
    // A packed result (`barca_model::packs`) is a range of a pack file on this machine, not an
    // object another machine can fetch: the asker computes it.
    if barca_model::packs::is_packed(&found.path) {
        return None;
    }
    if barca_db::pending_uploads::is_pending(cache.conn(), &found.path).await {
        return None;
    }
    Some(found)
}

/// Server-side refresh acceptance, durable before the caller starts its workers.
pub async fn invalidate_refresh(
    cfg: &barca_model::config::ResolvedConfig,
    request: &RefreshRequest,
) -> Result<RefreshAccepted, BarcaError> {
    if request.run_id.trim().is_empty()
        || !request.accepted_at.is_finite()
        || request.accepted_at < 0.0
    {
        return Err(BarcaError::Usage(
            "refresh needs a run_id and a finite acceptance timestamp".to_string(),
        ));
    }
    db::init_db(&cfg.db_path).await?;
    // `accepted_at` is not what decides which rows are invalidated: every success held when
    // the request is recorded is (#1381).
    barca_db::recording::accept_refresh(&cfg.db_path, &request.run_id, &request.nodes).await?;
    Ok(RefreshAccepted {
        run_id: request.run_id.clone(),
    })
}

/// When a server starts: drop the step ids of refreshes whose runs were never recorded and
/// that are 30 days old (`ledger_refreshes`). A refresh request and a recorded post do the
/// same, so this is for a server that gets neither for a long time. How many were dropped.
pub async fn prune_refreshes(cfg: &barca_model::config::ResolvedConfig) -> Result<u64, BarcaError> {
    barca_db::recording::prune_refreshes(&cfg.db_path).await
}

fn miss(node_id: &str, run_hash: &str) -> LookupEntry {
    LookupEntry {
        node_id: node_id.to_string(),
        run_hash: run_hash.to_string(),
        exists: false,
        path: None,
        format: None,
        size_bytes: None,
        digest: None,
    }
}

/// Why the server did not accept a post.
#[derive(Debug)]
pub enum Rejection {
    /// `409`: an object is missing or does not match, or the request contradicts what the
    /// run already recorded; nothing was recorded.
    Conflict(String),
    /// `409` with the envelope reason [`REASON_PARTS_MISSING`]: the last request of a run in
    /// parts, and the server does not hold every request before it.
    PartsMissing(String),
    /// `400`: the post itself is wrong, or this server cannot take posts.
    Usage(String),
    /// `500`: the store or the database failed.
    Infra(BarcaError),
}

impl From<BarcaError> for Rejection {
    fn from(e: BarcaError) -> Self {
        Rejection::Infra(e)
    }
}

impl From<barca_db::recording::PostRefused> for Rejection {
    fn from(refused: barca_db::recording::PostRefused) -> Self {
        use barca_db::recording::PostRefused;
        match refused {
            PostRefused::PartsMissing(message) => Rejection::PartsMissing(message),
            PostRefused::Conflict(message) => Rejection::Conflict(message),
        }
    }
}

use crate::store_inspect::StoreObject;

/// How the server asks its store about the objects a post names. `barca serve` uses
/// [`crate::store_inspect::stat_objects`]; tests use a closure.
pub trait ObjectStat: Send + Sync {
    fn stat<'a>(&'a self, paths: &'a [String]) -> BoxFuture<'a, Result<Vec<StoreObject>, String>>;
}

/// [`ObjectStat`] through `python -m barca._state stat` with the server's storage options.
pub struct HelperStat<'a> {
    pub python: &'a std::path::Path,
    pub cfg: &'a barca_model::config::ResolvedConfig,
}

impl ObjectStat for HelperStat<'_> {
    fn stat<'a>(&'a self, paths: &'a [String]) -> BoxFuture<'a, Result<Vec<StoreObject>, String>> {
        Box::pin(async move {
            let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
            crate::store_inspect::stat_objects(self.python, self.cfg, &paths).await
        })
    }
}

/// `POST /ledger/runs` on the server: verify every object the post names, then record the run
/// (`triggered_by: client`) and its steps. A missing or mismatched object rejects the whole
/// request, and nothing of it is recorded (earlier `partial` requests of the run stay).
///
/// An object is compared by SHA-256 when the store reports one (a local directory) and by
/// size otherwise (an object store). A size says the object is there and as long as the
/// post's result, not that it is those bytes, so a step checked that way does not replace a
/// result recorded between this run's refresh and this post: both are invalidated
/// (`barca_db::recording::record_checked_post`).
pub async fn accept(
    cfg: &barca_model::config::ResolvedConfig,
    store: &dyn ObjectStat,
    post: &LedgerPost,
) -> Result<PostAccepted, Rejection> {
    accept_checked(cfg, store, post, async { Ok(()) }).await
}

/// Recheck the deployed graph after potentially slow object verification.
pub async fn accept_checked(
    cfg: &barca_model::config::ResolvedConfig,
    store: &dyn ObjectStat,
    post: &LedgerPost,
    check: impl std::future::Future<Output = Result<(), Rejection>>,
) -> Result<PostAccepted, Rejection> {
    if !cfg.remote_artifacts() {
        return Err(Rejection::Usage(
            "this barca server has no artifact store, so it cannot verify a ledger post\n\
             Configure [remote] on the server (and the same on every client)."
                .to_string(),
        ));
    }
    let client_run_id = post.run.run_id.trim();
    if client_run_id.is_empty() {
        return Err(Rejection::Usage("the post's run has no run_id".to_string()));
    }
    // Before the database is opened: the number is the client's (#1357).
    if let Some(problem) = post.part_problem() {
        return Err(Rejection::Usage(problem));
    }
    if let Some(dir) = std::path::Path::new(&cfg.db_path).parent() {
        std::fs::create_dir_all(dir)
            .map_err(|e| BarcaError::Db(format!("failed to create {}: {e}", dir.display())))?;
    }
    db::init_db(&cfg.db_path).await?;
    if let Some(answer) = barca_db::recording::recorded_post(&cfg.db_path, post).await? {
        // The client did not see the answer to an earlier post of this run.
        return answer.map_err(Rejection::from);
    }

    // Every successful step with an artifact is checked; a step without one is never a cache
    // hit (`lookup` skips it) and is recorded as history only.
    let artifacts: Vec<&LedgerStep> = post
        .steps
        .iter()
        .filter(|s| s.status == "success" && s.path.as_deref().is_some_and(|p| !p.is_empty()))
        .collect();
    let root = normalize_uri(&cfg.artifact_root);
    for step in &artifacts {
        let node = &step.node_id;
        let path = step.path.as_deref().unwrap_or_default();
        if !normalize_uri(path).starts_with(&format!("{root}/")) {
            return Err(Rejection::Conflict(format!(
                "{node}: {path} is not in this server's artifact store ({}); nothing of this request \
                 (run {client_run_id}) was recorded\n\
                 Point [remote] uri at the server's store.",
                crate::transfer::diagnostic_uri(&cfg.artifact_root)
            )));
        }
        if step.digest.as_deref().is_none_or(str::is_empty) {
            return Err(Rejection::Conflict(format!(
                "{node}: the post has no content digest for {path}; nothing of this request \
                 (run {client_run_id}) was recorded"
            )));
        }
    }
    let paths: Vec<String> = artifacts.iter().filter_map(|s| s.path.clone()).collect();
    // The steps whose object the store gave no digest of (an object store gives a size only):
    // their bytes are not known to be the post's (`record_checked_post`).
    let mut by_size = HashSet::new();
    if !paths.is_empty() {
        let objects = store.stat(&paths).await.map_err(|why| {
            Rejection::Infra(BarcaError::Other(format!(
                "could not check the posted objects in the store {}: {why}",
                crate::transfer::diagnostic_uri(&cfg.artifact_root)
            )))
        })?;
        for (step, object) in artifacts.iter().zip(objects) {
            let node = &step.node_id;
            let path = step.path.as_deref().unwrap_or_default();
            let digest = step.digest.as_deref().unwrap_or_default();
            let problem = if !object.exists {
                Some(format!("there is no object at {path}"))
            } else if let Some(sha) = object.sha256.as_deref() {
                (sha != digest).then(|| {
                    format!("the object at {path} has digest {sha}, the post says {digest}")
                })
            } else {
                by_size.insert(step.node_id.clone());
                match (object.size_bytes, step.size_bytes) {
                    (Some(have), Some(said)) if have != said => Some(format!(
                        "the object at {path} has {have} bytes, the post says {said}"
                    )),
                    _ => None,
                }
            };
            if let Some(problem) = problem {
                return Err(Rejection::Conflict(format!(
                    "{node}: {problem}; nothing of this request (run {client_run_id}) was \
                     recorded\n\
                     The next barca command on that machine posts the run again; a result \
                     that is still missing is computed again there."
                )));
            }
        }
    }
    check.await?;
    barca_db::recording::record_checked_post(&cfg.db_path, post, &by_size)
        .await?
        .map_err(Rejection::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(node_id: &str) -> LedgerStep {
        LedgerStep {
            node_id: node_id.to_string(),
            run_hash: "h".to_string(),
            status: "success".to_string(),
            path: Some(format!("/store/{node_id}.json")),
            format: Some("json".to_string()),
            size_bytes: Some(1),
            digest: Some("d".to_string()),
            observation_hash: None,
            elapsed_seconds: None,
            attempts: None,
            error: None,
        }
    }

    fn post(bytes_unchecked: &[&str]) -> LedgerPost {
        LedgerPost {
            run: LedgerRun {
                graph_digest: String::new(),
                run_id: "r1".to_string(),
                command: "get".to_string(),
                files: Vec::new(),
                target: None,
                status: "success".to_string(),
                steps_total: None,
                steps_executed: 2,
                steps_cached: 0,
                started_at: "2026-10-21T00:00:00Z".to_string(),
                finished_at: None,
                elapsed_seconds: None,
                host: None,
            },
            steps: vec![step("p.py:pinned[day=a]"), step("p.py:noisy")],
            partial: false,
            part: None,
            bytes_unchecked: bytes_unchecked.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// A server in memory: what `GET /health` says of posts, and every request it was sent.
    /// `fail_at` is the 1-based request it answers `413`.
    struct Recorder {
        post_bytes: Option<u64>,
        fail_at: Mutex<Option<usize>>,
        /// The 1-based request it answers `409` with [`REASON_PARTS_MISSING`].
        lost_at: Mutex<Option<usize>>,
        posts: Mutex<Vec<LedgerPost>>,
        lookups: Mutex<Vec<LookupRequest>>,
        refreshes: Mutex<Vec<RefreshRequest>>,
    }

    impl Recorder {
        fn new(post_bytes: Option<u64>) -> Arc<Self> {
            Arc::new(Self {
                post_bytes,
                fail_at: Mutex::new(None),
                lost_at: Mutex::new(None),
                posts: Mutex::new(Vec::new()),
                lookups: Mutex::new(Vec::new()),
                refreshes: Mutex::new(Vec::new()),
            })
        }
    }

    impl LedgerTransport for Arc<Recorder> {
        fn url(&self) -> &str {
            "http://recorder"
        }
        fn health(&self) -> BoxFuture<'_, Result<ServerHealth, LedgerError>> {
            Box::pin(async move {
                Ok(ServerHealth {
                    capabilities: Some(HealthCapabilities {
                        ledger_post_bytes: self.post_bytes,
                    }),
                    ..Default::default()
                })
            })
        }
        fn refresh<'a>(
            &'a self,
            request: &'a RefreshRequest,
        ) -> BoxFuture<'a, Result<RefreshAccepted, LedgerError>> {
            Box::pin(async move {
                self.refreshes.lock().unwrap().push(request.clone());
                Ok(RefreshAccepted {
                    run_id: request.run_id.clone(),
                })
            })
        }
        fn post_run<'a>(
            &'a self,
            post: &'a LedgerPost,
        ) -> BoxFuture<'a, Result<PostAccepted, LedgerError>> {
            Box::pin(async move {
                let mut posts = self.posts.lock().unwrap();
                posts.push(post.clone());
                if *self.fail_at.lock().unwrap() == Some(posts.len()) {
                    return Err(LedgerError::TooLarge(
                        serde_json::to_vec(post).unwrap().len(),
                    ));
                }
                if *self.lost_at.lock().unwrap() == Some(posts.len()) {
                    let mut envelope = ErrorEnvelope::from_prose(
                        crate::envelope::ErrorKind::Usage,
                        "this server does not hold request 1 of it",
                    );
                    envelope.reason = Some(REASON_PARTS_MISSING.to_string());
                    return Err(LedgerError::Rejected(Box::new(envelope)));
                }
                Ok(PostAccepted {
                    run_id: "server-run".to_string(),
                    // The first step of each request, so the answers of every part are kept.
                    bytes_changed: post
                        .steps
                        .iter()
                        .take(1)
                        .map(|s| s.node_id.clone())
                        .collect(),
                })
            })
        }
        fn lookup<'a>(
            &'a self,
            request: &'a LookupRequest,
        ) -> BoxFuture<'a, Result<LookupResponse, LedgerError>> {
            Box::pin(async move {
                self.lookups.lock().unwrap().push(request.clone());
                Ok(LookupResponse::default())
            })
        }
    }

    /// A post of `n` steps, each some 300 bytes of JSON.
    fn wide(n: usize) -> LedgerPost {
        let mut wide = post(&[]);
        wide.steps = (0..n)
            .map(|i| {
                let mut step = step(&format!("p.py:wide[k={i:06}]"));
                step.run_hash = "a".repeat(64);
                step.digest = Some("b".repeat(64));
                step
            })
            .collect();
        wide
    }

    #[test]
    fn parts_hold_every_row_once_in_order_within_both_limits() {
        assert!(part_ranges(&[], 100, 10).is_empty());
        // By bytes (each row counts one more, for its comma), then by rows.
        assert_eq!(part_ranges(&[49, 49, 49], 100, 10), [0..2, 2..3]);
        assert_eq!(part_ranges(&[9, 9, 9, 9, 9], 100, 2), [0..2, 2..4, 4..5]);
        // A row larger than a part is alone in one.
        assert_eq!(part_ranges(&[10, 500, 10, 10], 100, 10), [0..1, 1..2, 2..4]);
        let sizes: Vec<usize> = (0..10_000).map(|i| 200 + (i * 7919) % 900).collect();
        let parts = part_ranges(&sizes, PART_MAX_BYTES, PART_MAX_STEPS);
        let mut next = 0;
        for part in &parts {
            assert_eq!(part.start, next);
            assert!(!part.is_empty() && part.len() <= PART_MAX_STEPS);
            let bytes: usize = sizes[part.clone()].iter().map(|s| s + 1).sum();
            assert!(bytes <= PART_MAX_BYTES, "{bytes}");
            next = part.end;
        }
        assert_eq!(next, sizes.len());
    }

    #[tokio::test]
    async fn a_large_run_is_sent_in_parts_each_under_the_limits_and_only_the_last_records_it() {
        let server = Recorder::new(Some(POST_MAX_BYTES as u64));
        let ledger = Ledger::new(server.clone());
        let post = wide(9000);
        assert!(serde_json::to_vec(&post).unwrap().len() > POST_MAX_BYTES);
        let accepted = ledger.send_requests(&post).await.unwrap();
        let sent = server.posts.lock().unwrap();
        assert!(sent.len() >= 5, "{}", sent.len());
        for (i, part) in sent.iter().enumerate() {
            assert_eq!(part.run, post.run);
            assert_eq!(part.partial, i + 1 < sent.len());
            assert!(part.steps.len() <= PART_MAX_STEPS);
            let bytes = serde_json::to_vec(part).unwrap().len();
            assert!(bytes <= PART_MAX_BYTES + 1024, "{bytes}");
            // Only the wire fields: what this machine keeps beside a post is never sent.
            assert!(part.bytes_unchecked.is_empty());
        }
        let steps: Vec<&LedgerStep> = sent.iter().flat_map(|p| &p.steps).collect();
        assert_eq!(steps.len(), post.steps.len());
        assert!(steps.iter().zip(&post.steps).all(|(a, b)| *a == b));
        // The answer is the last part's run and what every part said changed.
        assert_eq!(accepted.run_id, "server-run");
        let firsts: Vec<String> = sent.iter().map(|p| p.steps[0].node_id.clone()).collect();
        assert_eq!(accepted.bytes_changed, firsts);
    }

    #[tokio::test]
    async fn a_run_that_fits_one_request_is_sent_whole_as_before() {
        for post_bytes in [None, Some(POST_MAX_BYTES as u64)] {
            let server = Recorder::new(post_bytes);
            let post = wide(100);
            Ledger::new(server.clone())
                .send_requests(&post)
                .await
                .unwrap();
            let sent = server.posts.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0], post);
            assert!(!sent[0].partial);
            let wire = serde_json::to_value(&sent[0]).unwrap();
            assert!(wire.get("partial").is_none(), "{wire}");
        }
    }

    /// A server of 0.63 or earlier records the first request of a run and answers every later
    /// one with it, recording nothing: it is never sent a part.
    #[tokio::test]
    async fn a_server_that_takes_no_parts_is_sent_one_request_or_none() {
        let server = Recorder::new(None);
        let ledger = Ledger::new(server.clone());
        // Over the parts' size and under the old limit of one request: one request.
        let fits = wide(5000);
        let bytes = serde_json::to_vec(&fits).unwrap().len();
        assert!(bytes > PART_MAX_BYTES && bytes < POST_MAX_BYTES, "{bytes}");
        ledger.send_requests(&fits).await.unwrap();
        assert_eq!(server.posts.lock().unwrap().len(), 1);
        assert!(!server.posts.lock().unwrap()[0].partial);
        // Over the limit: nothing is sent, and the error says what to do.
        let error = ledger.send_requests(&wide(9000)).await.unwrap_err();
        assert_eq!(server.posts.lock().unwrap().len(), 1);
        let why = error.describe();
        assert!(
            why.contains("does not take a run in several requests"),
            "{why}"
        );
        assert!(why.contains("upgrade the server"), "{why}");
    }

    #[tokio::test]
    async fn a_part_that_fails_stops_the_run_and_the_next_attempt_sends_every_part_again() {
        let server = Recorder::new(Some(POST_MAX_BYTES as u64));
        let ledger = Ledger::new(server.clone());
        let post = wide(9000);
        *server.fail_at.lock().unwrap() = Some(3);
        let error = ledger.send_requests(&post).await.unwrap_err();
        assert_eq!(
            server.posts.lock().unwrap().len(),
            3,
            "nothing after the failure"
        );
        assert!(server.posts.lock().unwrap().iter().all(|p| p.partial));
        let why = error.describe();
        assert!(why.starts_with("request 3 of the "), "{why}");
        assert!(why.contains("413"), "{why}");
        assert!(why.contains("the run is not"), "{why}");
        *server.fail_at.lock().unwrap() = None;
        server.posts.lock().unwrap().clear();
        ledger.send_requests(&post).await.unwrap();
        let sent = server.posts.lock().unwrap();
        assert_eq!(
            sent.iter().map(|p| p.steps.len()).sum::<usize>(),
            post.steps.len()
        );
        assert!(!sent.last().unwrap().partial);
    }

    /// A database holding the run `run_id` with the step rows of `wide(n)`, and its post as
    /// [`build_post`] makes it for a run of that size: where the rows are.
    async fn kept_run(dir: &std::path::Path, n: usize) -> (String, Outgoing, Vec<LedgerStep>) {
        let path = dir.join("metadata.db").display().to_string();
        db::init_db(&path).await.unwrap();
        // Recorded as a server records a post: a run and a step row each, under one run id.
        let source = wide(n);
        barca_db::recording::record_post(&path, &source)
            .await
            .unwrap()
            .unwrap();
        let mut post = source.clone();
        post.run.run_id = source.server_run_id();
        post.steps = Vec::new();
        let out = Outgoing {
            post,
            rows: Some(rows::Rows {
                bases: vec!["p.py:wide".to_string()],
                ..Default::default()
            }),
        };
        // As the rows read back: a row without `attempts` has the column's default.
        let mut steps = source.steps;
        for step in &mut steps {
            step.attempts = Some(1);
        }
        (path, out, steps)
    }

    /// The post `ledger_posts` keeps for the run of `out`.
    async fn kept(path: &str, out: &Outgoing) -> (String, Outgoing) {
        let (_db, conn) = db::open_conn(path).await.unwrap();
        let mut rows = conn
            .query(
                "SELECT state, body FROM ledger_posts WHERE client_run_id = ?1",
                [out.post.run.run_id.as_str()],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        let body = row.get::<String>(1).unwrap();
        (row.get::<String>(0).unwrap(), posts::decode(&body).unwrap())
    }

    /// #1357: a run too large for one request is not read whole. Each request's rows are read
    /// from the run's rows, numbered, and the body kept for the post has no step row.
    #[tokio::test]
    async fn a_large_run_is_read_and_sent_a_request_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut out, steps) = kept_run(dir.path(), 9000).await;
        let server = Recorder::new(Some(POST_MAX_BYTES as u64));
        let ledger = Ledger::new(server.clone());
        let accepted = ledger.send_rows(&path, &mut out).await.unwrap();
        let sent = server.posts.lock().unwrap();
        assert!(sent.len() >= 5, "{}", sent.len());
        for (i, part) in sent.iter().enumerate() {
            assert_eq!(part.run, out.post.run);
            assert_eq!(part.partial, i + 1 < sent.len());
            assert_eq!(part.part, Some(i as u32 + 1));
            assert!(!part.steps.is_empty() && part.steps.len() <= PART_MAX_STEPS);
            let bytes = serde_json::to_vec(part).unwrap().len();
            assert!(bytes <= PART_MAX_BYTES + 1024, "{bytes}");
        }
        let all: Vec<&LedgerStep> = sent.iter().flat_map(|p| &p.steps).collect();
        assert_eq!(all.len(), steps.len());
        assert!(all.iter().zip(&steps).all(|(a, b)| *a == b));
        let firsts: Vec<String> = sent.iter().map(|p| p.steps[0].node_id.clone()).collect();
        assert_eq!(accepted.bytes_changed, firsts);
        // What is kept of the post: the run and where its rows are, in under a kilobyte.
        let body = posts::encode(&out).unwrap();
        assert!(body.len() < 1024, "{}", body.len());
        assert!(!body.contains("\"steps\""), "{body}");
        // Every step is a hit for the rest of the command.
        let last = steps.last().unwrap();
        assert!(matches!(
            ledger.answer(&last.node_id, &last.run_hash),
            Some(Some(_))
        ));
    }

    /// #1357: a post that failed part way is taken up after the last request the server
    /// acknowledged; the requests before it are not sent again.
    #[tokio::test]
    async fn a_post_that_failed_part_way_resumes_after_its_last_acknowledged_request() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut out, steps) = kept_run(dir.path(), 9000).await;
        let server = Recorder::new(Some(POST_MAX_BYTES as u64));
        let ledger = Ledger::new(server.clone());
        *server.fail_at.lock().unwrap() = Some(3);
        let error = ledger.send_rows(&path, &mut out).await.unwrap_err();
        let why = error.describe();
        assert!(why.starts_with("request 3 of the run failed"), "{why}");
        assert!(why.contains("413"), "{why}");
        assert_eq!(server.posts.lock().unwrap().len(), 3);
        // The two acknowledged requests are kept with the post, which is waiting.
        let (state, on_disk) = kept(&path, &out).await;
        assert_eq!(state, posts::UNSYNCED);
        let progress = on_disk.rows.unwrap();
        assert_eq!(progress.parts, 2);
        assert_eq!(progress.bytes_changed.len(), 2);
        let acknowledged: usize = server.posts.lock().unwrap()[..2]
            .iter()
            .map(|p| p.steps.len())
            .sum();

        // The next command reads the post as it was kept, and sends from request 3.
        *server.fail_at.lock().unwrap() = None;
        server.posts.lock().unwrap().clear();
        let mut waiting = posts::waiting(&path, "http://recorder").await.unwrap();
        assert_eq!(waiting.len(), 1);
        let accepted = Ledger::new(server.clone())
            .send_rows(&path, &mut waiting[0])
            .await
            .unwrap();
        let sent = server.posts.lock().unwrap();
        assert_eq!(sent[0].part, Some(3));
        assert_eq!(sent[0].steps[0], steps[acknowledged]);
        assert_eq!(
            sent.iter().map(|p| p.steps.len()).sum::<usize>(),
            steps.len() - acknowledged
        );
        assert!(!sent.last().unwrap().partial);
        // What the acknowledged requests answered is still part of the post's answer.
        assert_eq!(accepted.bytes_changed.len(), 2 + sent.len());
        assert_eq!(accepted.bytes_changed[0], steps[0].node_id);
    }

    /// #1357: a server that no longer holds the acknowledged requests (another database
    /// since) says so, and the run is sent from its first request, once.
    #[tokio::test]
    async fn a_server_that_lost_the_acknowledged_requests_gets_the_run_from_its_first() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut out, steps) = kept_run(dir.path(), 9000).await;
        let server = Recorder::new(Some(POST_MAX_BYTES as u64));
        *server.fail_at.lock().unwrap() = Some(3);
        Ledger::new(server.clone())
            .send_rows(&path, &mut out)
            .await
            .unwrap_err();
        *server.fail_at.lock().unwrap() = None;
        server.posts.lock().unwrap().clear();
        // The first request of the second attempt (request 3) is refused for the parts.
        *server.lost_at.lock().unwrap() = Some(1);
        Ledger::new(server.clone())
            .send_rows(&path, &mut out)
            .await
            .unwrap();
        {
            let sent = server.posts.lock().unwrap();
            assert_eq!(sent[0].part, Some(3));
            assert_eq!(sent[1].part, Some(1));
            assert_eq!(
                sent[1..].iter().map(|p| p.steps.len()).sum::<usize>(),
                steps.len()
            );
        }
        // A server that refuses again after the restart is an error, not a loop: here the
        // resumed request 3 is refused for the parts, and request 1 of the restart fails.
        let (_, mut again) = kept(&path, &out).await;
        again.rows.as_mut().unwrap().parts = 2;
        let lost = Recorder::new(Some(POST_MAX_BYTES as u64));
        *lost.lost_at.lock().unwrap() = Some(1);
        *lost.fail_at.lock().unwrap() = Some(2);
        let error = Ledger::new(lost.clone())
            .send_rows(&path, &mut again)
            .await
            .unwrap_err();
        assert!(error.describe().contains("request 1 of the run failed"));
        assert_eq!(lost.posts.lock().unwrap().len(), 2);
    }

    /// #1357: a large post leaves out the steps another run computed again with other bytes
    /// and those whose pending upload was dropped, without holding its step rows.
    #[tokio::test]
    async fn steps_are_left_out_of_a_large_post_by_id() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut out, steps) = kept_run(dir.path(), 4500).await;
        posts::record(&path, "http://recorder", &out, Err("not sent"))
            .await
            .unwrap();
        // The pending upload of one result was dropped.
        let gone: HashSet<String> = [steps[7].path.clone().unwrap()].into();
        assert!(is_held(&path, &out, &gone).await);
        posts::forget_steps(&path, &gone).await.unwrap();
        // Another run computed a second one again, with other bytes at the same location.
        let mut later = wide(1);
        later.run.run_id = "later".to_string();
        later.steps[0] = steps[9].clone();
        later.steps[0].run_hash = "c".repeat(64);
        later.steps[0].digest = Some("e".repeat(64));
        barca_db::recording::record_post(&path, &later)
            .await
            .unwrap()
            .unwrap();
        let mut waiting = posts::waiting(&path, "http://recorder").await.unwrap();
        let (dropped, removed) = posts::drop_superseded(&path, &mut waiting[0])
            .await
            .unwrap();
        assert_eq!(dropped, [steps[9].node_id.clone()]);
        assert!(!removed);
        let left_out = &waiting[0].rows.as_ref().unwrap().left_out;
        assert_eq!(
            left_out,
            &[steps[7].node_id.clone(), steps[9].node_id.clone()]
        );
        assert!(!is_held(&path, &waiting[0], &gone).await);

        let server = Recorder::new(Some(POST_MAX_BYTES as u64));
        Ledger::new(server.clone())
            .send_rows(&path, &mut waiting[0])
            .await
            .unwrap();
        let sent: Vec<String> = server
            .posts
            .lock()
            .unwrap()
            .iter()
            .flat_map(|p| p.steps.iter().map(|s| s.node_id.clone()))
            .collect();
        assert_eq!(sent.len(), steps.len() - 2);
        assert!(!sent.contains(&steps[7].node_id) && !sent.contains(&steps[9].node_id));
        // A reader that needs every step (`barca status`) gets the same ones.
        out.rows = waiting[0].rows.clone();
        let all = posts::unsynced(&path, "http://recorder").await.unwrap();
        assert_eq!(all[0].steps.len(), steps.len() - 2);
    }

    /// A server of 0.63.4 or earlier takes a run in one request: a large post is sent whole
    /// when it fits one, and not at all when it does not.
    #[tokio::test]
    async fn a_large_post_goes_to_a_server_that_takes_no_parts_in_one_request_or_none() {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut out, steps) = kept_run(dir.path(), 5000).await;
        let server = Recorder::new(None);
        Ledger::new(server.clone())
            .send_rows(&path, &mut out)
            .await
            .unwrap();
        {
            let sent = server.posts.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].steps, steps);
            let wire = serde_json::to_value(&sent[0]).unwrap();
            assert!(wire.get("partial").is_none() && wire.get("part").is_none());
        }
        let dir = tempfile::tempdir().unwrap();
        let (path, mut out, _) = kept_run(dir.path(), 9000).await;
        let error = Ledger::new(server.clone())
            .send_rows(&path, &mut out)
            .await
            .unwrap_err();
        assert_eq!(server.posts.lock().unwrap().len(), 1);
        let why = error.describe();
        assert!(
            why.contains("does not take a run in several requests"),
            "{why}"
        );
        assert!(why.contains("upgrade the server"), "{why}");
    }

    /// #1357: `POST /ledger/refresh` had the default 2 MiB limit and no parts: a refresh of
    /// some 70,000 step ids was a `413`. The ids are sent in several requests, each under
    /// the limit, with the same run and time.
    #[tokio::test]
    async fn a_large_refresh_is_sent_in_several_requests_under_the_limit() {
        let server = Recorder::new(None);
        let ledger = Ledger::new(server.clone());
        let nodes: Vec<String> = (0..90_000)
            .map(|i| format!("pipeline.py:wide[k={i:06}]"))
            .collect();
        let request = RefreshRequest {
            graph_digest: String::new(),
            run_id: "r1".to_string(),
            accepted_at: 1_750_000_000.5,
            nodes: nodes.clone(),
        };
        assert!(serde_json::to_vec(&request).unwrap().len() > POST_MAX_BYTES);
        ledger.invalidate_refresh(&request).await.unwrap();
        let sent = server.refreshes.lock().unwrap().clone();
        assert!(sent.len() >= 3, "{}", sent.len());
        let mut named = Vec::new();
        for part in &sent {
            assert_eq!(part.run_id, "r1");
            assert_eq!(part.accepted_at, request.accepted_at);
            assert!(part.nodes.len() <= REFRESH_MAX_NODES);
            assert!(serde_json::to_vec(part).unwrap().len() <= PART_MAX_BYTES + 128);
            named.extend(part.nodes.iter().cloned());
        }
        assert_eq!(named, nodes);
        // A refresh that fits is one request, as before; so is one that names nothing.
        for nodes in [vec!["pipeline.py:a".to_string()], Vec::new()] {
            server.refreshes.lock().unwrap().clear();
            let small = RefreshRequest {
                nodes,
                ..request.clone()
            };
            ledger.invalidate_refresh(&small).await.unwrap();
            assert_eq!(server.refreshes.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn a_large_cone_is_looked_up_in_several_requests_in_order() {
        let server = Recorder::new(None);
        let ledger = Ledger::new(server.clone());
        let keys: Vec<(String, String)> = (0..2 * LOOKUP_MAX_KEYS + 5)
            .map(|i| (format!("p.py:wide[k={i:06}]"), "a".repeat(64)))
            .collect();
        ledger.prefetch(keys.clone()).await.unwrap();
        let asked: Vec<LookupRequest> = server.lookups.lock().unwrap().clone();
        assert_eq!(asked.len(), 3);
        let mut seen = Vec::new();
        for request in asked.iter() {
            assert!(request.hashes.len() <= LOOKUP_MAX_KEYS);
            assert!(serde_json::to_vec(request).unwrap().len() <= PART_MAX_BYTES + 64);
            seen.extend(
                request
                    .hashes
                    .iter()
                    .map(|k| (k.node_id.clone(), k.run_hash.clone())),
            );
        }
        assert_eq!(seen, keys);
        // Every pair was answered (a miss here), so none is asked again.
        assert_eq!(ledger.answer(&keys[0].0, &keys[0].1), Some(None));
        assert_eq!(
            ledger.answer(&keys.last().unwrap().0, &keys[0].1),
            Some(None)
        );
        ledger.prefetch(keys).await.unwrap();
        assert_eq!(server.lookups.lock().unwrap().len(), 3);
    }

    #[test]
    fn a_held_post_keeps_which_steps_are_not_checked_for_bytes_but_never_sends_it() {
        let held = post(&["p.py:pinned"]);
        // The wire body has no trace of it.
        let wire = serde_json::to_value(&held).unwrap();
        assert!(wire.get("bytes_unchecked").is_none(), "{wire}");
        // The kept body round-trips it.
        let whole = Outgoing {
            post: held.clone(),
            rows: None,
        };
        let kept = posts::decode(&posts::encode(&whole).unwrap()).unwrap();
        assert_eq!(kept, whole);
        let kept = kept.post;
        assert_eq!(kept.bytes_unchecked, ["p.py:pinned"]);
        // A body kept by 0.28 (no list) still reads, with every step checked.
        let legacy = posts::decode(&serde_json::to_string(&held).unwrap())
            .unwrap()
            .post;
        assert!(legacy.bytes_unchecked.is_empty());
        assert_eq!(legacy.steps, held.steps);
    }

    #[test]
    fn only_steps_whose_bytes_are_checked_warn_when_a_held_post_is_sent() {
        let changed = vec!["p.py:pinned[day=a]".to_string(), "p.py:noisy".to_string()];
        assert_eq!(
            post(&["p.py:pinned"]).warns_for(changed.clone()),
            ["p.py:noisy"]
        );
        assert_eq!(post(&[]).warns_for(changed.clone()), changed);
    }
    #[tokio::test]
    async fn equal_artifact_bytes_can_carry_a_new_sensor_revision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db").display().to_string();
        db::init_db(&path).await.unwrap();
        let mut first = post(&[]);
        first.steps.truncate(1);
        first.steps[0].observation_hash = Some("observation1".into());
        barca_db::recording::record_post(&path, &first)
            .await
            .unwrap()
            .unwrap();
        let mut next = first.clone();
        next.run.run_id = "r2".into();
        next.steps[0].observation_hash = Some("observation2".into());
        barca_db::recording::record_post(&path, &next)
            .await
            .unwrap()
            .unwrap();
        let cache = CacheReader::open(&path).await.unwrap();
        let revisions = db::last_output_hashes(&cache, &[first.steps[0].node_id.as_str()])
            .await
            .unwrap();
        assert_eq!(revisions[&first.steps[0].node_id], "observation2");
        let mut rows = cache
            .conn()
            .query(
                "SELECT output_hash FROM materializations ORDER BY id DESC LIMIT 1",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            "d"
        );
    }
    /// #1006: another machine is told of a result only once its object is in the store. A
    /// result whose upload is pending reads as a miss until the upload is confirmed.
    #[tokio::test]
    async fn a_result_whose_upload_is_pending_is_not_reported_to_another_machine() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db").display().to_string();
        db::init_db(&path).await.unwrap();
        let posted = post(&[]);
        barca_db::recording::record_post(&path, &posted)
            .await
            .unwrap()
            .unwrap();
        let node = "p.py:noisy";
        let store = format!("/store/{node}.json");
        let held = |path: String| async move {
            let cache = CacheReader::open(&path).await.unwrap();
            super::confirmed(&cache, node, "h").await.map(|o| o.path)
        };
        assert_eq!(held(path.clone()).await, Some(store.clone()));
        barca_db::pending_uploads::record(
            &path,
            &[barca_db::pending_uploads::PendingUpload {
                store_path: store.clone(),
                node_id: node.to_string(),
                run_hash: Some("h".to_string()),
                run_id: Some("r1".to_string()),
                local_path: "/local/noisy.json".to_string(),
                error: Some("denied".to_string()),
            }],
        )
        .await
        .unwrap();
        assert_eq!(held(path.clone()).await, None);
        barca_db::pending_uploads::settle(
            &path,
            &[(
                store.clone(),
                barca_db::pending_uploads::Settled::Uploaded(None),
            )],
        )
        .await
        .unwrap();
        assert_eq!(held(path).await, Some(store));
    }

    /// A store holding one object, whose bytes a test changes: it reports the length, and the
    /// SHA-256 only when `digests` (a local directory does, an object store does not).
    struct OneObject {
        digests: bool,
        bytes: Mutex<Vec<u8>>,
    }

    impl ObjectStat for OneObject {
        fn stat<'a>(
            &'a self,
            paths: &'a [String],
        ) -> BoxFuture<'a, Result<Vec<StoreObject>, String>> {
            Box::pin(async move {
                let bytes = self.bytes.lock().unwrap().clone();
                Ok(paths
                    .iter()
                    .map(|_| StoreObject {
                        exists: true,
                        size_bytes: Some(bytes.len() as u64),
                        sha256: self.digests.then(|| barca_model::hash::sha256_hex(&bytes)),
                    })
                    .collect())
            })
        }
    }

    /// The post of client run `run`: one step whose result is `bytes`.
    fn post_of(run: &str, bytes: &[u8]) -> LedgerPost {
        let mut post = post(&[]);
        post.run.run_id = run.to_string();
        post.steps.truncate(1);
        post.steps[0].size_bytes = Some(bytes.len() as u64);
        post.steps[0].digest = Some(barca_model::hash::sha256_hex(bytes));
        post
    }

    /// #1381 on a store that reports only a size. Machine A refreshes; machine B finds nothing
    /// valid, computes, overwrites the object and posts; then A's post arrives, describing
    /// bytes the store no longer holds. With the store's digest the post is refused. With a
    /// size alone it passes the check, and it must not replace B's row with a digest the
    /// store does not hold: neither row answers, and the next machine's result does.
    #[tokio::test]
    async fn a_refresh_run_checked_by_size_never_leaves_a_digest_the_store_may_not_hold() {
        barca_db::db::isolate_thread();
        for digests in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = barca_model::config::resolve_with(
                None,
                dir.path(),
                barca_model::config::Vars::NONE,
            )
            .unwrap();
            cfg.db_path = dir.path().join("metadata.db").display().to_string();
            cfg.artifact_root = "/store".to_string();
            cfg.local_artifact_dir = dir.path().join("local").display().to_string();
            let node = post_of("a", b"").steps[0].node_id.clone();
            let answer = || async {
                let request = LookupRequest {
                    graph_digest: String::new(),
                    hashes: vec![LedgerKey {
                        node_id: node.clone(),
                        run_hash: "h".to_string(),
                    }],
                    nodes: Vec::new(),
                };
                lookup(&cfg, &request)
                    .await
                    .unwrap()
                    .results
                    .remove(0)
                    .digest
            };
            let digest = |bytes: &[u8]| Some(barca_model::hash::sha256_hex(bytes));
            let store = OneObject {
                digests,
                bytes: Mutex::new(Vec::new()),
            };
            let write = |bytes: &[u8]| *store.bytes.lock().unwrap() = bytes.to_vec();

            let refresh = RefreshRequest {
                graph_digest: String::new(),
                run_id: "a".to_string(),
                accepted_at: 1.0,
                nodes: vec![node.clone()],
            };
            invalidate_refresh(&cfg, &refresh).await.unwrap();
            // A wrote first, B last: the store holds B's bytes, as long as A's.
            write(b"from a");
            write(b"from b");
            accept(&cfg, &store, &post_of("b", b"from b"))
                .await
                .unwrap();
            assert_eq!(answer().await, digest(b"from b"));

            let late = accept(&cfg, &store, &post_of("a", b"from a")).await;
            if digests {
                assert!(matches!(late, Err(Rejection::Conflict(_))), "{late:?}");
                assert_eq!(answer().await, digest(b"from b"));
                continue;
            }
            assert_eq!(late.unwrap().bytes_changed, std::slice::from_ref(&node));
            assert_eq!(
                answer().await,
                None,
                "no row claims bytes that were not verified"
            );
            // The next machine finds nothing, computes and posts: that is the answer.
            write(b"from c");
            accept(&cfg, &store, &post_of("c", b"from c"))
                .await
                .unwrap();
            assert_eq!(answer().await, digest(b"from c"));
        }
    }
}
