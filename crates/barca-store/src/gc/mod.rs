//! A size limit for `.barca/` (RFC-0012): measure, plan with [`plan::plan`], evict.
//!
//! `[cache] max_size` (or `BARCA_CACHE_MAX_SIZE`, default 10% of the filesystem) bounds
//! everything under the project's `.barca/` except recognized local metadata backups,
//! every environment included (RFC-0015). Physical totals retain backup bytes. After every `get` and
//! `run`, after every run under `serve` and on `serve`'s minute checkpoint, [`after_command`]
//! checks the size; past the limit it evicts, in the order [`plan`] defines, down to
//! [`LOW_WATERMARK_PERCENT`] of it. `barca gc` ([`gc`]) runs the same plan on demand.
//!
//! **Measuring.** The check after a command must be cheap: it adds the recorded sizes of the
//! results the metadata DBs say are on disk, a walk of everything outside the artifact
//! directories (staging, `sql-cache`, `range-cache`, the DB files), and a correction for the artifact
//! directories measured by the last full walk (files the DBs do not know about, moved-aside
//! directories, results fetched back after an eviction). A full walk ([`survey`]) runs when
//! that estimate is over the limit, at most a day after the last one, and under `barca gc`.
//!
//! **Unreferenced files.** A file in an artifact directory that no metadata row of any
//! environment names is a leftover (tier 1): `barca state reset` and `barca state restore` leave
//! the files the old database named, and nothing else would ever delete them (#552). One
//! written in the last [`UNREFERENCED_GRACE`] is kept, and so is every one while a run is in
//! flight on this `.barca/` (its rows are not written yet).
//!
//! **The metadata DBs** cannot be evicted, so each is kept within its own share of the limit
//! first ([`barca_db::metadata_size`]).
//!
//! **Never evicted:** the metadata DBs (and the copies `state reset` and `state restore` move
//! aside), their logs and locks, the backups, and anything else barca does not own (only files
//! under `.barca/` that a row or a leftover names are deleted); this
//! command's outputs and inputs; results a run in flight in this process holds ([`Pin`]); with
//! another live run on this `.barca/`, anything but tiers 1 and 2; the current result of a
//! `Manual` node with no store copy; the materialization an asset is pinned at (`barca pin`).
//!
//! **Deleting** a file comes first, recording `evicted_at` second: a crash between the two
//! leaves a row whose file is missing, which a run handles as before (#252).

pub mod packs;
pub mod plan;
pub use barca_model::cache_size as size;
pub use packs::GcPacks;

pub use plan::Plan;
pub(crate) use plan::{Eviction, Goal, LeftoverKind, Protections, Tier};
pub(crate) use size::MaxSize;

use crate::transfer::ArtifactLayout;
use barca_model::BarcaError;
use barca_model::config::ResolvedConfig;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Eviction stops once the size is at or below this share of the limit.
pub(crate) const LOW_WATERMARK_PERCENT: u64 = 80;

/// How long eviction after a command may take; what is left waits for the next command.
const AFTER_COMMAND_BUDGET: Duration = Duration::from_secs(5);

/// A full walk at least this often, even when the estimate is under the limit.
const SURVEY_EVERY: Duration = Duration::from_secs(24 * 3600);

/// Where lazy inputs keep the byte ranges they fetched (`barca._storage.RANGE_CACHE_DIR`).
pub(crate) const RANGE_CACHE_DIR: &str = "range-cache";
/// The scratch state of evaluations (`barca evaluate`), beside an environment's metadata
/// database: `.barca/evaluate/` and `.barca/envs/<env>/evaluate/`. It bounds itself (an hour
/// and 1 GiB a generation, `barca_service::evaluate::Scratch`), so nothing here measures it,
/// counts it against `[cache] max_size` or deletes anything in it ([`is_evaluate_scratch`]).
pub const EVALUATE_DIR: &str = "evaluate";

/// A `sql-cache` copy or a `range-cache` directory used this recently may be in use by a query:
/// it is not evicted.
const SQL_CACHE_GRACE: Duration = Duration::from_secs(300);

/// An artifact file no row names that was written this recently may belong to a step whose
/// row is about to be written: it is not evicted.
pub(crate) const UNREFERENCED_GRACE: Duration = Duration::from_secs(60);

/// What the last full walk found, kept in `.barca/gc-state.json`.
const STATE_FILE: &str = barca_model::layout::GC_STATE_FILE;

// `CacheReport`, the `cache` object of a `get`/`run` result, is declared with the results it
// is part of.
pub use crate::results::CacheReport;

// ─── Pins: runs in flight in this process ───────────────────────────────────

struct PinState {
    run_id: String,
    /// The project root the run is in: only runs on the same `.barca/` matter.
    root: PathBuf,
    /// False until the run's plan is known: until then, nothing but tiers 1 and 2 is evicted.
    resolved: bool,
    nodes: HashSet<String>,
    run_hashes: RunHashes,
}

/// The run hashes a run in flight decided on. A run hash is a SHA-256 in lowercase hex, and
/// a run over 400,000 partition keys holds one for each from the moment it is decided to the
/// end of the run: as its 32 bytes it is a third of the string (#655). Anything else that is
/// given as a run hash is kept as it is.
#[derive(Default)]
struct RunHashes {
    digests: HashSet<[u8; 32]>,
    other: HashSet<String>,
}

impl RunHashes {
    fn digest(hash: &str) -> Option<[u8; 32]> {
        let hex = hash.as_bytes();
        if hex.len() != 64 {
            return None;
        }
        let nibble = |c: u8| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        };
        let mut out = [0u8; 32];
        for (byte, [high, low]) in out.iter_mut().zip(hex.as_chunks::<2>().0) {
            *byte = nibble(*high)? << 4 | nibble(*low)?;
        }
        Some(out)
    }

    fn insert(&mut self, hash: &str) {
        match Self::digest(hash) {
            Some(digest) => {
                self.digests.insert(digest);
            }
            None if self.other.contains(hash) => {}
            None => {
                self.other.insert(hash.to_string());
            }
        }
    }

    /// Every hash, as it was given.
    fn iter(&self) -> impl Iterator<Item = String> + '_ {
        self.digests
            .iter()
            .map(|digest| barca_model::hash::hex(digest))
            .chain(self.other.iter().cloned())
    }
}

static PINS: Mutex<BTreeMap<u64, PinState>> = Mutex::new(BTreeMap::new());
static NEXT_PIN: AtomicU64 = AtomicU64::new(1);

/// The results a run in flight in this process may read. `serve` runs several at once; each
/// holds one from before it plans until it returns.
pub struct Pin {
    id: u64,
}

pub fn pin(run_id: &str) -> Pin {
    pin_at(run_id, &std::env::current_dir().unwrap_or_default())
}

/// Protect a read or run in an explicitly named project.
pub fn pin_at(run_id: &str, root: &Path) -> Pin {
    let id = NEXT_PIN.fetch_add(1, Ordering::Relaxed);
    pins().insert(
        id,
        PinState {
            run_id: run_id.to_string(),
            root: root.to_path_buf(),
            resolved: false,
            nodes: HashSet::new(),
            run_hashes: RunHashes::default(),
        },
    );
    Pin { id }
}

fn pins() -> std::sync::MutexGuard<'static, BTreeMap<u64, PinState>> {
    PINS.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Pin {
    /// The run's plan is known: protect the current results of these base node ids.
    pub fn nodes(&self, nodes: impl IntoIterator<Item = String>) {
        if let Some(state) = pins().get_mut(&self.id) {
            state.nodes.extend(nodes);
            state.resolved = true;
        }
    }

    /// Run hashes the run decided on (cached or to compute).
    pub fn run_hashes<'a>(&self, hashes: impl IntoIterator<Item = &'a String>) {
        if let Some(state) = pins().get_mut(&self.id) {
            for hash in hashes {
                state.run_hashes.insert(hash);
            }
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        pins().remove(&self.id);
    }
}

/// What the other runs in flight in this process hold.
#[derive(Default)]
struct Pinned {
    run_ids: HashSet<String>,
    /// Another run in this process is in flight on this `.barca/`.
    others: bool,
    unresolved: bool,
    nodes: HashSet<String>,
    run_hashes: HashSet<String>,
}

fn pinned_except(root: &Path, own: Option<u64>) -> Pinned {
    let mut out = Pinned::default();
    for (id, state) in pins().iter().filter(|(_, s)| s.root == root) {
        out.run_ids.insert(state.run_id.clone());
        if Some(*id) == own {
            continue;
        }
        out.others = true;
        out.unresolved |= !state.resolved;
        out.nodes.extend(state.nodes.iter().cloned());
        out.run_hashes.extend(state.run_hashes.iter());
    }
    out
}

impl Pinned {
    /// Whether `e` became untouchable since the plan was made.
    fn holds(&self, e: &Eviction) -> bool {
        if e.run_hashes.iter().any(|h| self.run_hashes.contains(h)) {
            return true;
        }
        // A run that started since the plan was made may be writing files no row names yet.
        // And reading the copies written out of packs.
        if self.others
            && matches!(
                e.leftover,
                Some(LeftoverKind::Unreferenced | LeftoverKind::Unpacked)
            )
        {
            return true;
        }
        e.tier >= Tier::StoreHeld
            && (self.unresolved
                || e.node
                    .as_deref()
                    .is_some_and(|n| self.nodes.contains(base_of(n))))
    }
}

fn base_of(id: &str) -> &str {
    id.split('[').next().unwrap_or(id)
}

// ─── The project's `.barca/` ────────────────────────────────────────────────

struct Project {
    root: PathBuf,
    /// `<root>/.barca`, absolute.
    barca: PathBuf,
    /// The same, with symlinks resolved (when it exists).
    barca_canon: Option<PathBuf>,
}

impl Project {
    /// The project in the current directory (the CLI and `serve` run from the project root).
    fn here() -> Result<Self, BarcaError> {
        let root = std::env::current_dir()
            .map_err(|e| BarcaError::Other(format!("cannot determine cwd: {e}")))?;
        Ok(Self::at(root))
    }

    fn at(root: PathBuf) -> Self {
        let barca = root.join(".barca");
        let barca_canon = std::fs::canonicalize(&barca).ok();
        Self {
            root,
            barca,
            barca_canon,
        }
    }

    /// `path` as an absolute path, if it is inside `.barca/`.
    fn owned(&self, path: &Path) -> Option<PathBuf> {
        let abs = barca_model::config::normalize_lexically(&self.root.join(path));
        let inside = abs.starts_with(&self.barca)
            || self
                .barca_canon
                .as_ref()
                .is_some_and(|c| abs.starts_with(c));
        (inside && abs != self.barca).then_some(abs)
    }

    /// `path` (absolute) spelled from `self.barca` when it is spelled from its resolved form, so
    /// a recorded path and a walked one compare equal.
    fn key(&self, path: &Path) -> PathBuf {
        match self
            .barca_canon
            .as_ref()
            .and_then(|c| path.strip_prefix(c).ok())
        {
            Some(rest) if self.barca_canon.as_deref() != Some(self.barca.as_path()) => {
                self.barca.join(rest)
            }
            _ => path.to_path_buf(),
        }
    }

    fn artifact_trees(&self) -> Vec<PathBuf> {
        let mut trees = vec![self.barca.join("artifacts")];
        if let Ok(entries) = std::fs::read_dir(self.barca.join("envs")) {
            for entry in entries.flatten() {
                trees.push(entry.path().join("artifacts"));
            }
        }
        trees
    }
}

/// One environment's metadata DB.
struct EnvDb {
    env: String,
    db_path: String,
    /// The artifact store's layout, when it is separate from the local artifact directory.
    layout: Option<ArtifactLayout>,
    /// What a pack pass may move in it ([`packs`]), when its configuration resolves.
    packing: Packing,
}

/// What a pack pass ([`packs`]) may move in an environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Packing {
    /// Nothing: the configuration does not resolve, or a server is configured without a store
    /// (its ledger then records paths of the server's own disk).
    No,
    /// The results themselves: the environment has no separate artifact store and no server,
    /// so a result is a file of this machine only, and its row is pointed at its place in a
    /// pack.
    Rows,
    /// The local copies of results recorded in a separate artifact store, with or without a
    /// server: the rows keep the store location of one object per result (what the ledger, the
    /// backups and other machines read), and the place of a packed copy is kept in
    /// `mirror_packs`.
    Mirror,
}

/// [`Packing`] of an environment, from its configuration: what it says decides, not whether
/// this command attached the ledger (`barca gc` never does). `mirror` is whether the local
/// artifact directory of an environment with a store could be resolved.
fn packing(cfg: &ResolvedConfig, mirror: bool) -> Packing {
    if cfg.remote_artifacts() {
        if mirror { Packing::Mirror } else { Packing::No }
    } else if cfg.server_url.is_none() && cfg.ledger.is_none() {
        Packing::Rows
    } else {
        Packing::No
    }
}

/// The layout of an environment with a separate artifact store: its local artifact directory
/// (which must be there) and the store root.
fn store_layout(project: &Project, cfg: &ResolvedConfig) -> Option<ArtifactLayout> {
    if !cfg.remote_artifacts() {
        return None;
    }
    let local = std::fs::canonicalize(project.root.join(&cfg.local_artifact_dir)).ok()?;
    Some(ArtifactLayout::new(local, &cfg.artifact_root))
}

impl EnvDb {
    /// With a store, the local artifact directory, below which the places of packed local
    /// copies are recorded (`barca_db::db::mirror_packs`); empty without one.
    pub(super) fn mirror_root(&self) -> String {
        self.layout
            .as_ref()
            .map(|l| l.local_root().to_string_lossy().into_owned())
            .unwrap_or_default()
    }
}

/// Every environment with a metadata DB under `.barca/`. An empty `metadata.db` records no
/// results and is left alone (`serve` warns about a stray one).
fn envs(project: &Project) -> Vec<EnvDb> {
    let has_db = |dir: &Path| {
        let db = dir.join("metadata.db");
        db.is_file() && !barca_db::db::empty_file(&db.display().to_string())
    };
    let mut names = Vec::new();
    if has_db(&project.barca) {
        names.push(barca_model::config::DEFAULT_ENV.to_string());
    }
    if let Ok(entries) = std::fs::read_dir(project.barca.join("envs")) {
        let mut found: Vec<String> = entries
            .flatten()
            .filter(|e| has_db(&e.path()))
            .filter_map(|e| e.file_name().to_str().map(String::from))
            .collect();
        found.sort();
        names.extend(found);
    }
    names
        .into_iter()
        .map(|env| {
            let local = barca_model::layout::env_local_paths(&env);
            let resolved = barca_model::config::resolve_in(Some(&env), &project.root).ok();
            let layout = resolved.as_ref().and_then(|cfg| store_layout(project, cfg));
            let packing = resolved
                .as_ref()
                .map_or(Packing::No, |cfg| packing(cfg, layout.is_some()));
            EnvDb {
                db_path: project.root.join(local.db_path).display().to_string(),
                env,
                layout,
                packing,
            }
        })
        .collect()
}

// ─── Measuring ──────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Measurement {
    size_bytes: u64,
    backup_bytes: u64,
}

impl Measurement {
    fn budget_bytes(self) -> u64 {
        self.size_bytes.saturating_sub(self.backup_bytes)
    }
}

/// What the last trim pass of one metadata DB did, kept in the state file with the backoff that
/// follows a pass that freed nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TrimMemory {
    env: String,
    /// Seconds since the epoch.
    at: u64,
    allowance_bytes: u64,
    /// Passes in a row that freed nothing (0: the last one freed something or got under).
    streak: u32,
    /// Seconds since the epoch before which a check does not trim again unless something
    /// changed ([`skip_trim`]).
    retry_at: u64,
    /// The file and its log after the pass: what growth is measured against.
    base_bytes: u64,
    outcome: barca_db::metadata_size::Trimmed,
}

/// Why a pass left the database over its share, or its file long:
/// - `busy`: the pass could not get the metadata lock within a quarter of a second and stopped;
/// - `needs_gc`: the database lacks an index a pass with a budget needs (an older format), or the
///   pass failed; `barca gc` (or the next full open) migrates it;
/// - `live_run`: the data is over the share and a run is running or queued (of any owner), so the
///   tiers that delete history (old results, old runs and logs) did not run;
/// - `nothing_eligible`: the data (the file less its free pages) is over the share and the pass
///   cleared nothing under the current retention;
/// - `vacuum_deferred`: the data fits the share but the file does not, because it only shrinks
///   through a `VACUUM`, which only `barca gc` runs (not with a run alive);
/// - `None`: the file is within its share, or the data is over it and the pass cleared records
///   and ran out of time, so a later pass goes on.
fn trim_reason(outcome: &barca_db::metadata_size::Trimmed, allowance: u64) -> Option<&'static str> {
    if outcome.busy {
        Some("busy")
    } else if outcome.needs_gc {
        Some("needs_gc")
    } else if outcome.used_after_bytes > allowance {
        if outcome.live_run.is_some() {
            Some("live_run")
        } else {
            (!outcome.removed()).then_some("nothing_eligible")
        }
    } else if outcome.after_bytes > allowance {
        Some("vacuum_deferred")
    } else {
        None
    }
}

fn trim_reason_words(reason: &str) -> &'static str {
    match reason {
        "busy" => "busy: the metadata lock was not free within 250 ms, so the pass was skipped",
        "needs_gc" => {
            "needs gc: this database lacks an index the online trim needs, or the pass failed; \
             `barca gc` migrates it"
        }
        "live_run" => {
            "live run: a run is running or queued, so old results, old runs and logs are not \
             removed while it is; `barca gc` in a quiet window removes them"
        }
        "vacuum_deferred" => {
            "VACUUM deferred: the data fits its share but the file keeps its length until \
             `barca gc` rewrites it (not while a run is alive)"
        }
        _ => {
            "nothing eligible: no component records, run reports, old results or old runs to \
             clear under the current retention (the last 100 outcomes, the last 1000 runs); what \
             is left is the current working set and the history retention keeps"
        }
    }
}

/// The last trim pass of a metadata DB, as `barca status` and the server's status report it
/// (`disk_usage.metadata_trim`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetadataTrim {
    pub env: String,
    /// When the pass ran (RFC 3339, UTC).
    pub at: String,
    /// The share of the limit the database may use, in bytes.
    pub allowance_bytes: u64,
    /// The file before and after the pass, in bytes.
    pub before_bytes: u64,
    pub after_bytes: u64,
    /// Records cleared, by tier: component records, run reports, old results, old runs.
    pub components: u64,
    pub outcomes: u64,
    pub rows: u64,
    pub runs: u64,
    /// The longest hold of the metadata lock in the pass, in milliseconds.
    pub longest_hold_ms: u64,
    /// The bytes the pages that hold data take after the pass (the file less its free pages):
    /// what a pass with a time budget measures against `allowance_bytes`.
    pub used_after_bytes: u64,
    /// `busy` (the pass could not get the metadata lock in 250 ms), `needs_gc` (an older database
    /// lacks an index the online pass needs, or the pass failed), `live_run` (the data is over
    /// its share and a run is running or queued, so no history was removed),
    /// `nothing_eligible` (the data is over its share and the pass cleared nothing),
    /// `vacuum_deferred` (the data fits but the file is longer than the share until `barca gc`)
    /// or `null` (the file is within its share, or the data is over it and the pass cleared
    /// records and ran out of time, so a later pass goes on).
    pub reason: Option<String>,
    /// The run that kept history from being removed, for `live_run`.
    pub run_id: Option<String>,
    /// The reason in words.
    pub detail: Option<String>,
    /// Passes in a row that freed nothing.
    pub zero_progress_passes: u32,
    /// When the next pass may start after one that freed nothing (RFC 3339, UTC), unless the
    /// file grows by a tenth, enough runs finish (`nothing_eligible`) or `barca gc` runs; `null`
    /// otherwise.
    pub next_attempt: Option<String>,
}

impl TrimMemory {
    /// The pass, read against the share in effect now (`allowance`): a share raised since the
    /// pass can leave the database within it.
    fn report(&self, allowance: u64) -> MetadataTrim {
        let o = &self.outcome;
        let reason = trim_reason(o, allowance);
        MetadataTrim {
            env: self.env.clone(),
            at: barca_model::time::rfc3339(self.at as i64),
            allowance_bytes: allowance,
            before_bytes: o.before_bytes,
            after_bytes: o.after_bytes,
            used_after_bytes: o.used_after_bytes,
            components: o.components,
            outcomes: o.outcomes,
            rows: o.rows,
            runs: o.runs,
            longest_hold_ms: o.longest_hold_ms,
            reason: reason.map(str::to_string),
            run_id: o.live_run.clone(),
            detail: reason.map(|r| trim_reason_words(r).to_string()),
            zero_progress_passes: self.streak,
            next_attempt: (self.streak > 0)
                .then(|| barca_model::time::rfc3339(self.retry_at as i64)),
        }
    }
}

/// Project-wide storage, using maintained cache evidence and a bounded backup survey.
/// No artifact walk or database scan is performed by status.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiskUsage {
    pub size_bytes: Option<u64>,
    pub budget_bytes: Option<u64>,
    pub backup_bytes: Option<u64>,
    pub limit_bytes: Option<u64>,
    /// The last trim pass of each metadata database that has had one. Absent until a database
    /// went over its share.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metadata_trim: Vec<MetadataTrim>,
}

pub fn disk_usage(cfg: &ResolvedConfig) -> DiskUsage {
    let Ok(project) = Project::here() else {
        return DiskUsage::default();
    };
    disk_usage_in(&project, Limits::of(cfg))
}

/// `[cache] max_size` and the metadata database's share of it (`[cache] metadata_max_size`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Limits {
    pub max_size: MaxSize,
    /// `None`: [`barca_db::metadata_size::allowance`] of the limit.
    pub metadata_max_size: Option<MaxSize>,
    /// `[cache] pack_small`: whether small results are packed ([`packs`]).
    pub pack_small: bool,
}

impl From<MaxSize> for Limits {
    fn from(max_size: MaxSize) -> Self {
        Self {
            max_size,
            metadata_max_size: None,
            pack_small: true,
        }
    }
}

impl Limits {
    fn of(cfg: &ResolvedConfig) -> Self {
        Self {
            max_size: cfg.cache_max_size,
            metadata_max_size: cfg.cache_metadata_max_size,
            pack_small: cfg.cache_pack_small,
        }
    }

    /// What the metadata database may use, given the resolved `limit`: the configured share
    /// (`off`: no share, never trimmed for size), else 10% of the limit, at most 1 GiB. A
    /// percentage whose filesystem cannot be read falls back to the default.
    fn metadata_allowance(&self, barca: &Path, limit: Option<u64>) -> u64 {
        match self.metadata_max_size {
            Some(MaxSize::Off) => u64::MAX,
            Some(share) => share
                .resolve(barca)
                .unwrap_or_else(|| barca_db::metadata_size::allowance(limit)),
            None => barca_db::metadata_size::allowance(limit),
        }
    }
}

fn disk_usage_in(project: &Project, limits: impl Into<Limits>) -> DiskUsage {
    let limits = limits.into();
    let max_size = limits.max_size;
    let backup_bytes = measure_backups(project);
    let state = read_state(project);
    let allowance = limits.metadata_allowance(&project.barca, max_size.resolve(&project.barca));
    let metadata_trim = state
        .as_ref()
        .map(|s| {
            s.metadata_trim
                .values()
                .map(|m| m.report(allowance))
                .collect()
        })
        .unwrap_or_default();
    let budget_bytes = state
        .and_then(|s| s.measurement)
        .map(Measurement::budget_bytes);
    DiskUsage {
        metadata_trim,
        size_bytes: budget_bytes
            .zip(backup_bytes)
            .map(|(budget, backups)| budget.saturating_add(backups)),
        budget_bytes,
        backup_bytes,
        limit_bytes: max_size.resolve(&project.barca),
    }
}

/// Fixed backup layout only; unexpected large directories return unknown rather than
/// walking without a bound. Symlinks are never followed or exempted from the budget.
fn measure_backups(project: &Project) -> Option<u64> {
    const MAX_ENTRIES: usize = 4096;
    fn entries(path: &Path) -> Option<Option<std::fs::ReadDir>> {
        match std::fs::symlink_metadata(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Some(None),
            Ok(meta) if !meta.is_dir() => return None,
            Err(_) => return None,
            _ => {}
        }
        std::fs::read_dir(path).ok().map(Some)
    }
    let mut remaining = MAX_ENTRIES;
    let mut directories = vec![project.barca.join("backups")];
    if let Some(envs) = entries(&project.barca.join("envs"))? {
        for env in envs {
            remaining = remaining.checked_sub(1)?;
            let env = env.ok()?;
            if env.file_type().ok()?.is_dir() {
                directories.push(env.path().join("backups"));
            }
        }
    }
    let mut bytes = 0u64;
    for dir in directories {
        if let Some(files) = entries(&dir)? {
            for file in files {
                remaining = remaining.checked_sub(1)?;
                let file = file.ok()?;
                let rel = file.path();
                if crate::backup::owned_local_file(rel.strip_prefix(&project.barca).ok()?) {
                    let meta = std::fs::symlink_metadata(&rel).ok()?;
                    if meta.is_file() {
                        bytes = bytes.saturating_add(meta.len());
                    }
                }
            }
        }
    }
    Some(bytes)
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    /// Physical/cache accounting at the last maintained measurement (RFC-0015).
    #[serde(default)]
    measurement: Option<Measurement>,
    /// Version 1 excludes owned metadata backups from quota comparisons.
    #[serde(default)]
    accounting_version: u32,
    /// Seconds since the epoch of the last full walk.
    surveyed_at: u64,
    /// Bytes in the artifact directories minus what the DBs say is there, at that walk.
    artifact_adjust: i64,
    /// When a completed plan could not get under the target, and the size it left.
    /// Diagnostic evidence only: protection changes can make files eligible without growth.
    #[serde(default)]
    short_at: u64,
    #[serde(default)]
    short_size: u64,
    /// The size the last check after a command found under the limit, and that limit: a
    /// command that wrote nothing ([`Own::wrote_nothing`]) under the same limit is not checked
    /// again (#560). 0 when unknown.
    #[serde(default)]
    checked_size: u64,
    #[serde(default)]
    checked_limit: u64,
    /// By metadata DB: what the last trim pass did and when the next may start
    /// ([`trim_metadata`]). A full survey keeps it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    metadata_trim: BTreeMap<String, TrimMemory>,
    /// When the artifact store was last checked and found there, by environment, store URI and
    /// storage options: seconds since the epoch ([`store_checked_recently`], #593).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    store_checks: Vec<StoreCheck>,
    /// Conservative artifact-byte estimates through each environment's last observed row.
    /// New polls inspect only appended rows. A full survey corrects duplicate paths.
    #[serde(default)]
    recorded: BTreeMap<String, Recorded>,
    /// By metadata DB: the small loose results recorded since each asset's last pack pass
    /// ([`packs::LooseCount`]). A full survey keeps it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pack: BTreeMap<String, packs::LooseCount>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Recorded {
    through: i64,
    bytes: u64,
}

/// One successful check of an artifact store (#593).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoreCheck {
    env: String,
    uri: String,
    /// SHA-256 of the storage options (endpoint, credentials) the check used; empty for none.
    #[serde(default)]
    options: String,
    at: u64,
}

impl StoreCheck {
    /// The store `cfg` uses, checked at `at`.
    fn of(cfg: &barca_model::config::ResolvedConfig, at: u64) -> Self {
        use sha2::{Digest, Sha256};
        let options = cfg
            .storage_options_json
            .as_deref()
            .map(|o| barca_model::hash::hex(&Sha256::digest(o.as_bytes())))
            .unwrap_or_default();
        Self {
            env: cfg.env.clone(),
            uri: cfg.artifact_root.clone(),
            options,
            at,
        }
    }

    fn same_store(&self, other: &Self) -> bool {
        (&self.env, &self.uri, &self.options) == (&other.env, &other.uri, &other.options)
    }
}

/// How long a successful check of the artifact store is trusted by a run that needs no
/// transfer (#593): such a run starts no transfer helper.
pub const STORE_CHECK_WINDOW: Duration = Duration::from_secs(300);

/// Whether the artifact store of `cfg` (its environment, store URI and storage options) was
/// checked and found there less than [`STORE_CHECK_WINDOW`] ago, by this project's
/// `.barca/gc-state.json`. A clock that went back counts as not recent.
pub fn store_checked_recently(cfg: &barca_model::config::ResolvedConfig) -> bool {
    let Ok(project) = Project::here() else {
        return false;
    };
    let now = now_secs();
    let store = StoreCheck::of(cfg, 0);
    read_state(&project).is_some_and(|s| {
        s.store_checks.iter().any(|c| {
            c.same_store(&store) && c.at <= now && now - c.at < STORE_CHECK_WINDOW.as_secs()
        })
    })
}

/// Remember that the artifact store of `cfg` was just checked and found there (#593).
pub fn remember_store_check(cfg: &barca_model::config::ResolvedConfig) {
    if let Ok(project) = Project::here() {
        update_store_checks(&project, StoreCheck::of(cfg, now_secs()), true);
    }
}

/// Forget the last check of the artifact store of `cfg`: a transfer to it failed, so the next
/// run checks it again (#593).
pub fn forget_store_check(cfg: &barca_model::config::ResolvedConfig) {
    if let Ok(project) = Project::here() {
        update_store_checks(&project, StoreCheck::of(cfg, 0), false);
    }
}

fn update_store_checks(project: &Project, check: StoreCheck, keep: bool) {
    if !project.barca.is_dir() {
        return;
    }
    let mut state = read_state(project).unwrap_or_default();
    let before = state.store_checks.clone();
    state.store_checks.retain(|c| !c.same_store(&check));
    if keep {
        state.store_checks.push(check);
    }
    if state.store_checks != before {
        write_state(project, &state);
    }
}

use barca_model::time::now_secs;

/// Record that a check found `size` under `limit` ([`State::checked_size`]).
fn checked(project: &Project, size: u64, limit: u64) {
    if let Some(mut state) = read_state(project)
        && ((state.checked_size, state.checked_limit) != (size, limit)
            || state.accounting_version != 1)
    {
        state.checked_size = size;
        state.checked_limit = limit;
        state.accounting_version = 1;
        write_state(project, &state);
    }
}

fn record_measurement(project: &Project, measured: Measurement) {
    if let Some(mut state) = read_state(project) {
        state.measurement = Some(measured);
        state.accounting_version = 1;
        write_state(project, &state);
    }
}

/// Forget the last full walk, so the next check walks `.barca/` again. What replaces the
/// metadata database (`barca state reset`, `barca state restore`) does the same through
/// `backup`, which is below this module and so names the file's owner, `layout`, not `gc`.
#[cfg(test)]
fn forget_survey_in(project: &Project) {
    barca_model::layout::forget_gc_survey(&project.barca);
}

fn read_state(project: &Project) -> Option<State> {
    let raw = std::fs::read_to_string(project.barca.join(STATE_FILE)).ok()?;
    serde_json::from_str(&raw).ok()
}

fn write_state(project: &Project, state: &State) {
    let path = project.barca.join(STATE_FILE);
    let tmp = project
        .barca
        .join(format!("{STATE_FILE}.{}.tmp", std::process::id()));
    let Ok(body) = serde_json::to_string(state) else {
        return;
    };
    if std::fs::write(&tmp, body).is_ok() && std::fs::rename(&tmp, &path).is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

/// What a walk of `.barca/` found.
#[derive(Default)]
struct Walk {
    /// Bytes outside the artifact directories.
    other: u64,
    /// Bytes inside them (only when walked).
    artifacts: u64,
    moved_aside: Vec<plan::Leftover>,
    /// Every file in the artifact directories (outside moved-aside ones): path, bytes,
    /// modification time.
    files: Vec<(PathBuf, u64, u64)>,
    /// In place of `files`, for a walk that only measures ([`walk_sizes`]): each of those
    /// files' size by the digest of its [`Project::key`]. A path is 100 to 200 bytes; this is
    /// 24 a file (#655).
    sizes: Option<HashMap<PathDigest, u64>>,
    /// The bytes outside the artifact directories, by what holds them.
    outside: BTreeMap<Held, u64>,
    /// Directories in the artifact trees (never a tree itself) that hold nothing and have not
    /// changed for [`EMPTY_DIR_GRACE`]: [`prune_empty_dirs`] removes them.
    empty_dirs: Vec<PathBuf>,
}

/// How long a directory in an artifact tree stays empty before gc removes it. A writer creates
/// the directory and then its temp file in it, and evicting a directory's last file sets the
/// directory's modification time, so the directory a gc just emptied goes at a later pass.
const EMPTY_DIR_GRACE: Duration = Duration::from_secs(300);

/// Remove the empty directories a walk found (`rmdir`: one that is not empty now stays). Barca
/// used to give every partition a directory of its own, left behind when its results were
/// evicted. A writer that loses its directory to this between creating it and creating its temp file
/// creates it again (`_storage.staged_beside`).
fn prune_empty_dirs(dirs: &[PathBuf]) {
    for dir in dirs {
        let _ = std::fs::remove_dir(dir);
    }
}

/// What holds the space under `.barca/`, as `barca gc` reports it (`held`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Held {
    /// Artifact files a metadata row names.
    Results,
    /// Artifact files no metadata row names (tier-1 leftovers, or kept for now).
    Unreferenced,
    /// The metadata databases, their logs and locks: never evicted.
    Metadata,
    /// Databases `barca state reset` and `barca state restore` moved aside: never evicted.
    DbCopies,
    /// Metadata backups (`backups/`), five per environment: never evicted.
    Backups,
    /// Everything else: staging, `sql-cache`, `range-cache`, moved-aside artifact directories.
    Other,
}

impl Held {
    /// The name in JSON.
    pub fn code(self) -> &'static str {
        match self {
            Held::Results => "results",
            Held::Unreferenced => "unreferenced",
            Held::Metadata => "metadata",
            Held::DbCopies => "db_copies",
            Held::Backups => "backups",
            Held::Other => "other",
        }
    }

    /// What eviction may free from it: nothing for the databases and backups.
    fn evictable(self) -> bool {
        matches!(self, Held::Results | Held::Unreferenced | Held::Other)
    }
}

/// Whether `path` is the evaluations' scratch directory of an environment ([`EVALUATE_DIR`]):
/// `evaluate/` directly under `.barca/` or under `.barca/envs/<env>/`.
fn is_evaluate_scratch(barca: &Path, path: &Path) -> bool {
    let Ok(rel) = path.strip_prefix(barca) else {
        return false;
    };
    let parts: Vec<&std::ffi::OsStr> = rel.iter().collect();
    match parts.as_slice() {
        [name] => *name == EVALUATE_DIR,
        [envs, _, name] => *envs == "envs" && *name == EVALUATE_DIR,
        _ => false,
    }
}

/// What a file outside the artifact directories is, by its path below `.barca/`.
fn outside_kind(barca: &Path, path: &Path) -> Held {
    let rel = path.strip_prefix(barca).unwrap_or(path);
    if crate::backup::owned_local_file(rel)
        && std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
    {
        return Held::Backups;
    }
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    match name.strip_prefix("metadata.db") {
        Some(rest) if rest.contains(".reset-") || rest.contains(".pre-restore") => Held::DbCopies,
        Some(_) => Held::Metadata,
        None if name == "serve.lock" || name == "serve.sock" => Held::Metadata,
        // A writing server's own lock (`servers/<pid>.<ms>.lock`), beside `serve.lock`.
        None if rel.parent().is_some_and(|p| p == Path::new("servers")) => Held::Metadata,
        None => Held::Other,
    }
}

fn modified_secs(meta: &std::fs::Metadata) -> u64 {
    meta.modified().map_or(0, barca_model::time::unix_secs)
}

/// Bytes under `path` (not following symlinks) and the newest modification time in it.
fn du(path: &Path) -> (u64, u64) {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return (0, 0);
    };
    let mut newest = modified_secs(&meta);
    if !meta.is_dir() {
        return (meta.len(), newest);
    }
    let mut bytes = 0;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let (b, m) = du(&entry.path());
            bytes += b;
            newest = newest.max(m);
        }
    }
    (bytes, newest)
}

/// Walk `.barca/`; the artifact directories only when `artifacts` is set.
fn walk(project: &Project, artifacts: bool) -> Walk {
    walk_into(project, artifacts, Walk::default())
}

/// [`walk`] of everything, keeping the size of each artifact file by the digest of its path
/// ([`Walk::sizes`]) and no path: what a check that plans no eviction needs of them.
fn walk_sizes(project: &Project) -> Walk {
    walk_into(
        project,
        true,
        Walk {
            sizes: Some(HashMap::new()),
            ..Walk::default()
        },
    )
}

fn walk_into(project: &Project, artifacts: bool, mut out: Walk) -> Walk {
    // The log of a database this process has open is not disk use: it is folded into the main
    // file, and gone, once the connection closes. Measured with it, the size moved by
    // megabytes between a measurement and the eviction planned from it.
    barca_db::db::close_connections();
    let trees: HashSet<PathBuf> = project.artifact_trees().into_iter().collect();
    let idle_before = now_secs().saturating_sub(EMPTY_DIR_GRACE.as_secs());
    /// Returns how many entries `dir` has.
    fn visit(
        project: &Project,
        dir: &Path,
        in_tree: bool,
        artifacts: bool,
        trees: &HashSet<PathBuf>,
        idle_before: u64,
        out: &mut Walk,
    ) -> usize {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 1;
        };
        let mut seen = 0;
        for entry in entries.flatten() {
            seen += 1;
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            let tree = in_tree || trees.contains(&path);
            if tree && !artifacts {
                continue;
            }
            // This module's own bookkeeping (a few bytes) is not counted, so that measuring
            // twice gives the same size.
            if !in_tree
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(STATE_FILE))
            {
                continue;
            }
            if meta.is_dir() {
                // Not measured and never evicted: the evaluations' scratch bounds itself, and
                // an evaluation under way reads and writes it.
                if !in_tree && is_evaluate_scratch(&project.barca, &path) {
                    continue;
                }
                if tree
                    && path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.contains(MOVED_ASIDE))
                {
                    let (bytes, modified) = du(&path);
                    out.artifacts += bytes;
                    out.moved_aside.push(plan::Leftover {
                        kind: LeftoverKind::MovedAside,
                        path,
                        with: Vec::new(),
                        bytes,
                        modified,
                    });
                    continue;
                }
                let held = visit(project, &path, tree, artifacts, trees, idle_before, out);
                if held == 0
                    && in_tree
                    && !trees.contains(&path)
                    && modified_secs(&meta) < idle_before
                {
                    out.empty_dirs.push(path);
                }
            } else if tree {
                out.artifacts += meta.len();
                match &mut out.sizes {
                    Some(sizes) => {
                        let key = project.key(&path);
                        sizes.insert(path_digest(key.as_os_str().as_encoded_bytes()), meta.len());
                    }
                    None => out.files.push((path, meta.len(), modified_secs(&meta))),
                }
            } else {
                out.other += meta.len();
                *out.outside
                    .entry(outside_kind(&project.barca, &path))
                    .or_default() += meta.len();
            }
        }
        seen
    }
    visit(
        project,
        &project.barca,
        false,
        artifacts,
        &trees,
        idle_before,
        &mut out,
    );
    out
}

/// What a directory found at an artifact's path is renamed to (`barca._storage.make_way`).
const MOVED_ASIDE: &str = ".moved-aside";

/// `.barca/staging/<pid>/` of processes that are not running.
fn staging_leftovers(project: &Project) -> Vec<plan::Leftover> {
    let Ok(entries) = std::fs::read_dir(project.barca.join("staging")) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter(|e| e.path().is_dir())
        .filter_map(|e| {
            let pid: i64 = e.file_name().to_str()?.parse().ok()?;
            (pid != i64::from(std::process::id()) && !barca_model::process::pid_alive(pid)).then(
                || {
                    let (bytes, modified) = du(&e.path());
                    plan::Leftover {
                        kind: LeftoverKind::Staging,
                        path: e.path(),
                        with: Vec::new(),
                        bytes,
                        modified,
                    }
                },
            )
        })
        .collect()
}

/// `.barca/sql-cache/` copies (each with its `.version` stamp), not used in the last few
/// minutes.
fn sql_cache_leftovers(project: &Project) -> Vec<plan::Leftover> {
    let mut files: Vec<(PathBuf, std::fs::Metadata)> = Vec::new();
    fn collect(dir: &Path, out: &mut Vec<(PathBuf, std::fs::Metadata)>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            match std::fs::symlink_metadata(&path) {
                Ok(m) if m.is_dir() => collect(&path, out),
                Ok(m) => out.push((path, m)),
                Err(_) => {}
            }
        }
    }
    collect(&project.barca.join("sql-cache"), &mut files);
    let by_path: HashMap<&Path, &std::fs::Metadata> =
        files.iter().map(|(p, m)| (p.as_path(), m)).collect();
    let fresh_after = now_secs().saturating_sub(SQL_CACHE_GRACE.as_secs());
    let mut out = Vec::new();
    for (path, meta) in &files {
        let name = path.to_string_lossy();
        let (data, stamp) = match name.strip_suffix(".version") {
            // A stamp goes with its copy; alone it is a leftover of its own.
            Some(copy) if by_path.contains_key(Path::new(copy)) => continue,
            Some(_) => (path.clone(), None),
            None => {
                let stamp = PathBuf::from(format!("{name}.version"));
                let found = by_path.contains_key(stamp.as_path()).then_some(stamp);
                (path.clone(), found)
            }
        };
        let stamp_meta = stamp.as_deref().and_then(|s| by_path.get(s).copied());
        let modified = modified_secs(meta).max(stamp_meta.map(modified_secs).unwrap_or(0));
        if modified > fresh_after {
            continue;
        }
        // A packed result written out as a file (`barca_model::packs::as_file`): what a
        // running step reads in place of the artifact file it had before the result was packed.
        let unpacked = path.starts_with(project.barca.join(barca_model::packs::UNPACKED_DIR));
        out.push(plan::Leftover {
            kind: if unpacked {
                LeftoverKind::Unpacked
            } else {
                LeftoverKind::SqlCache
            },
            path: data,
            bytes: meta.len() + stamp_meta.map(|m| m.len()).unwrap_or(0),
            with: stamp.into_iter().collect(),
            modified,
        });
    }
    out
}

/// `.barca/range-cache/` directories (the ranges kept of one store object each, #577), not
/// used in the last few minutes: a lazy input may be reading one.
fn range_cache_leftovers(project: &Project) -> Vec<plan::Leftover> {
    let Ok(entries) = std::fs::read_dir(project.barca.join(RANGE_CACHE_DIR)) else {
        return Vec::new();
    };
    let fresh_after = now_secs().saturating_sub(SQL_CACHE_GRACE.as_secs());
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_dir() {
            continue;
        }
        let (mut bytes, mut modified) = (0, modified_secs(&meta));
        for file in std::fs::read_dir(&path).into_iter().flatten().flatten() {
            if let Ok(m) = file.metadata() {
                bytes += m.len();
                modified = modified.max(modified_secs(&m));
            }
        }
        if modified > fresh_after {
            continue;
        }
        out.push(plan::Leftover {
            kind: LeftoverKind::RangeCache,
            path,
            bytes,
            with: Vec::new(),
            modified,
        });
    }
    out
}

/// A path as the first 16 bytes of its SHA-256: what a table that only adds up sizes is keyed
/// by. A path under `.barca/` is 100 to 200 bytes of text and a check after a first run of
/// 200,000 keys of two nodes held 400,000 of them twice, about 160 MB, to add up two totals
/// (#655). Two paths with one digest would count one file's size for the other's: a total a
/// few bytes off, at odds of one in 10^28 for a million files. Nothing is deleted by one.
type PathDigest = [u8; 16];

fn path_digest(path: &[u8]) -> PathDigest {
    let mut out = [0u8; 16];
    out.copy_from_slice(&<sha2::Sha256 as sha2::Digest>::digest(path)[..16]);
    out
}

/// The size of each file a walk found, by [`Project::key`].
enum FileSizes {
    /// By path: for a survey an eviction is planned from.
    Paths(HashMap<PathBuf, u64>),
    /// By the path's digest: for a check that only measures.
    Digests(HashMap<PathDigest, u64>),
}

impl FileSizes {
    #[cfg(test)]
    fn digests(files: impl IntoIterator<Item = (PathBuf, u64)>) -> Self {
        Self::Digests(
            files
                .into_iter()
                .map(|(path, bytes)| (path_digest(path.as_os_str().as_encoded_bytes()), bytes))
                .collect(),
        )
    }

    fn get(&self, key: &Path) -> Option<u64> {
        match self {
            Self::Paths(sizes) => sizes.get(key).copied(),
            Self::Digests(sizes) => sizes
                .get(&path_digest(key.as_os_str().as_encoded_bytes()))
                .copied(),
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        match self {
            Self::Paths(sizes) => sizes.len(),
            Self::Digests(sizes) => sizes.len(),
        }
    }
}

/// The bytes the recorded results of `db_path` take: each artifact path once, at its largest
/// recorded size, over the successful rows not evicted ([`scan`]).
async fn recorded_bytes(db_path: &str) -> Result<u64, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to measure the cache: {e}"));
    let mut largest: HashMap<PathDigest, u64> = HashMap::new();
    scan_chunks(
        db_path,
        "artifact_path, COALESCE(artifact_size_bytes, 0)",
        "status = 'success' AND artifact_path IS NOT NULL AND evicted_at IS NULL",
        |row| {
            Ok((
                row.get::<String>(1).map_err(failed)?,
                row.get::<i64>(2).unwrap_or(0).max(0) as u64,
            ))
        },
        |rows| {
            for (path, bytes) in rows {
                let size = largest.entry(path_digest(path.as_bytes())).or_default();
                *size = (*size).max(bytes);
            }
        },
    )
    .await?;
    Ok(largest.values().sum())
}

/// Open one environment's DB, bringing its schema up to date (the additive columns this
/// module reads), and run `f` on it.
async fn with_db<T>(
    db_path: &str,
    f: impl AsyncFnOnce(&libsql::Connection) -> Result<T, BarcaError>,
) -> Result<T, BarcaError> {
    barca_db::db::init_db(db_path).await?;
    let _g = barca_db::db::db_guard().await;
    let (_db, conn) = barca_db::db::open_conn(db_path).await?;
    f(&conn).await
}

/// Rows of `materializations` where `filter`, as `each` maps them, [`SCAN_CHUNK`] at a time in id
/// order, each chunk read under barca's lock and the lock let go between them. `select` lists
/// the columns after `id`, which is column 0. One query over every row held the lock until its
/// last row: a survey of 2.8M rows held a server's runs that long, and a run could not even
/// start.
async fn scan<T>(
    db_path: &str,
    select: &str,
    filter: &str,
    each: impl FnMut(&libsql::Row) -> Result<T, BarcaError>,
) -> Result<Vec<T>, BarcaError> {
    let mut out = Vec::new();
    scan_chunks(db_path, select, filter, each, |chunk| out.extend(chunk)).await?;
    rows_held(out.len());
    Ok(out)
}

/// [`scan`], handing each chunk of rows to `chunk` once the lock it was read under is let go,
/// so that a caller that only folds the rows holds [`SCAN_CHUNK`] of them, not every row (#655).
async fn scan_chunks<T>(
    db_path: &str,
    select: &str,
    filter: &str,
    mut each: impl FnMut(&libsql::Row) -> Result<T, BarcaError>,
    mut chunk: impl FnMut(Vec<T>),
) -> Result<(), BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {db_path}: {e}"));
    barca_db::db::init_db(db_path).await?;
    let sql = format!(
        "SELECT id, {select} FROM materializations WHERE id > ?1 AND ({filter}) \
         ORDER BY id LIMIT {SCAN_CHUNK}"
    );
    // Every row: ids start at 1, but nothing stops a database from holding a 0 or below.
    let mut after = i64::MIN;
    loop {
        let read = {
            let _g = barca_db::db::db_guard().await;
            let (_db, conn) = barca_db::db::open_conn(db_path).await?;
            let mut rows = conn.query(&sql, [after]).await.map_err(failed)?;
            let mut read = Vec::new();
            while let Some(row) = rows.next().await.map_err(failed)? {
                after = row.get::<i64>(0).map_err(failed)?;
                read.push(each(&row)?);
            }
            read
        };
        let last = read.len() < SCAN_CHUNK;
        rows_held(read.len());
        chunk(read);
        if last {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}

/// Rows read under the lock at a time by [`scan`]: tens of milliseconds.
const SCAN_CHUNK: usize = 20_000;

/// The most rows of `materializations` a check or a pack pass of this process held at once
/// since it was last asked: `BARCA_TRACE_TIMING` prints it, and the merge gate reads it there
/// (`scripts/perf-gate.py`, `cold`), because a count does not vary with the machine as peak
/// memory does (#655).
static MOST_ROWS_HELD: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn rows_held(rows: usize) {
    MOST_ROWS_HELD.fetch_max(rows, Ordering::Relaxed);
}

fn most_rows_held() -> usize {
    MOST_ROWS_HELD.swap(0, Ordering::Relaxed)
}

/// The fast size: recorded sizes, the small directories, and the last walk's correction.
async fn estimate(
    project: &Project,
    envs: &[EnvDb],
    state: &State,
) -> Result<Measurement, BarcaError> {
    let mut recorded = 0u64;
    let mut updated = BTreeMap::new();
    for env in envs {
        let previous = state.recorded.get(&env.db_path);
        let estimate = with_db(&env.db_path, async |conn| {
            let mut rows = conn.query(
                "SELECT COALESCE((SELECT id FROM materializations ORDER BY id DESC LIMIT 1),0)", ()
            ).await.map_err(|e| BarcaError::Db(format!("failed to measure the cache: {e}")))?;
            let through = rows.next().await
                .map_err(|e| BarcaError::Db(format!("failed to measure the cache: {e}")))?
                .and_then(|r| r.get::<i64>(0).ok()).unwrap_or(0);
            drop(rows);
            let bytes = match previous.filter(|p| p.through <= through) {
                Some(previous) => Some({
                    // An upper bound: reused paths can be counted again. Near the limit,
                    // the full survey measures actual files before planning eviction.
                    let mut rows = conn.query(
                        "SELECT COALESCE(SUM(artifact_size_bytes),0) FROM materializations NOT INDEXED WHERE id > ?1 AND status = 'success' AND artifact_path IS NOT NULL AND evicted_at IS NULL",
                        [previous.through]
                    ).await.map_err(|e| BarcaError::Db(format!("failed to measure the cache: {e}")))?;
                    let added = rows.next().await
                        .map_err(|e| BarcaError::Db(format!("failed to measure the cache: {e}")))?
                        .and_then(|r| r.get::<i64>(0).ok()).unwrap_or(0).max(0) as u64;
                    previous.bytes.saturating_add(added)
                }),
                None => None,
            };
            Ok((through, bytes))
        }).await?;
        // Every row's: read a chunk at a time, outside the lock this one held.
        let estimate = match estimate {
            (through, Some(bytes)) => Recorded { through, bytes },
            (through, None) => Recorded {
                through,
                bytes: recorded_bytes(&env.db_path).await?,
            },
        };
        recorded = recorded.saturating_add(estimate.bytes);
        updated.insert(env.db_path.clone(), estimate);
    }
    let walked = walk(project, false);
    let measured = Measurement {
        size_bytes: (recorded as i64 + state.artifact_adjust).max(0) as u64 + walked.other,
        backup_bytes: walked.outside.get(&Held::Backups).copied().unwrap_or(0),
    };
    if let Some(mut latest) = read_state(project) {
        latest.recorded = updated;
        latest.measurement = Some(measured);
        write_state(project, &latest);
    }
    Ok(measured)
}

/// Everything a plan needs, from a full walk.
struct Survey {
    total: u64,
    rows: Vec<plan::Row>,
    leftovers: Vec<plan::Leftover>,
    /// The total by what holds it.
    held: BTreeMap<Held, u64>,
    /// Empty directories in the artifact trees ([`Walk::empty_dirs`]).
    empty_dirs: Vec<PathBuf>,
}

/// The successful rows of one environment, with their files. `walked` is the size of each file
/// a walk just found, by [`Project::key`]: a row's file is looked up there, and looked at on
/// disk only when the walk did not see it (an artifact tree behind a symlink, which the walk
/// does not follow, or a file written since). A survey of 2.8M rows looked at a file for each.
async fn rows_of(
    project: &Project,
    env: &EnvDb,
    walked: Option<&FileSizes>,
) -> Result<(Vec<plan::Row>, u64), BarcaError> {
    let mut rows = Vec::new();
    let recorded = rows_each(project, env, walked, |row| rows.push(row)).await?;
    rows_held(rows.len());
    Ok((rows, recorded))
}

/// [`rows_of`], a row at a time to `each`: a chunk of the scan is held, not every row.
async fn rows_each(
    project: &Project,
    env: &EnvDb,
    walked: Option<&FileSizes>,
    mut each: impl FnMut(plan::Row),
) -> Result<u64, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let recorded = recorded_bytes(&env.db_path).await?;
    let mirror_root = env.mirror_root();
    scan_chunks(
        &env.db_path,
        // The last column: with a store, where this machine packed its copy of the result
        // (`barca_db::db::mirror_packs`), when the copy is the bytes the row records.
        "node_id, run_hash, COALESCE(artifact_path, ''), COALESCE(created_at, ''), \
         last_read_at, output_hash IS NOT NULL, evicted_at IS NOT NULL, \
         (SELECT p.place FROM mirror_packs p WHERE p.store_path = artifact_path \
          AND p.sha256 = output_hash)",
        "status = 'success'",
        |row| {
            Ok((
                row.get::<i64>(0).map_err(failed)?,
                row.get::<String>(1).map_err(failed)?,
                row.get::<String>(2).ok(),
                row.get::<String>(3).unwrap_or_default(),
                row.get::<String>(4).unwrap_or_default(),
                row.get::<String>(5).ok(),
                row.get::<i64>(6).unwrap_or(0) != 0,
                row.get::<i64>(7).unwrap_or(0) != 0,
                row.get::<String>(8).ok().filter(|p| !p.is_empty()),
            ))
        },
        |raw| {
            for (
                id,
                node_id,
                run_hash,
                recorded,
                created_at,
                last_read_at,
                digest,
                evicted,
                mirror_place,
            ) in raw
            {
                let (file, store_held) = local_file(project, env, &recorded, digest);
                let seen = file
                    .as_ref()
                    .and_then(|f| walked.and_then(|w| w.get(&project.key(f))));
                // With a store, a local copy that is a file is evicted as that file, also when
                // a packed copy is there too (a pass was killed before it removed the file, or
                // the result was fetched again): both go, the packed one with its entry.
                let loose_copy = mirror_place.is_some()
                    && (seen.is_some() || file.as_ref().is_some_and(|f| f.is_file()));
                let place = match mirror_place
                    .and_then(|p| barca_db::db::mirror_packs::absolute(&mirror_root, &p))
                {
                    Some(place) => Some(place),
                    None => barca_model::packs::is_packed(&recorded).then(|| recorded.clone()),
                };
                let file = match (&place, loose_copy) {
                    (Some(place), false) => project.owned(Path::new(place)),
                    _ => file,
                };
                // A packed result (`barca_model::packs`) is a range of its pack. Its row's
                // `file` is the range's own path, which no file has: evicting it deletes
                // nothing and marks the row, and [`packs::reclaim`] gives the space back. It is
                // there while its pack holds the range and the row is not marked evicted.
                let range = place
                    .as_deref()
                    .filter(|_| !loose_copy)
                    .and_then(barca_model::packs::packed);
                let packed = range.map(|range| {
                    let pack = project.owned(Path::new(range.pack));
                    let held = pack
                        .as_ref()
                        .and_then(|pack| walked.and_then(|w| w.get(&project.key(pack))))
                        .or_else(|| {
                            let meta = std::fs::metadata(pack.as_ref()?).ok()?;
                            meta.is_file().then_some(meta.len())
                        });
                    let present = !evicted
                        && held
                            .is_some_and(|size| size >= range.offset.saturating_add(range.length));
                    let bytes = barca_model::packs::entry_bytes(
                        run_hash.as_deref().unwrap_or(""),
                        barca_model::artifact_format::format_of(&recorded),
                        range.length,
                    );
                    (present, if present { bytes } else { 0 })
                });
                let (present, bytes) = match (packed, seen) {
                    (Some(packed), _) => packed,
                    (None, Some(bytes)) => (true, bytes),
                    (None, None) => {
                        let meta = file.as_ref().and_then(|f| std::fs::metadata(f).ok());
                        let present = meta.as_ref().is_some_and(|m| m.is_file());
                        (
                            present,
                            meta.filter(|_| present).map(|m| m.len()).unwrap_or(0),
                        )
                    }
                };
                each(plan::Row {
                    env: env.env.clone(),
                    id,
                    node_id,
                    run_hash,
                    recorded,
                    place,
                    file,
                    bytes,
                    present,
                    created_at,
                    last_read_at,
                    store_held,
                });
            }
        },
    )
    .await?;
    Ok(recorded)
}

/// The file on this disk that holds the artifact recorded as `recorded`, if barca may delete
/// it, and whether the artifact store holds a verified copy.
fn local_file(
    project: &Project,
    env: &EnvDb,
    recorded: &str,
    digest: bool,
) -> (Option<PathBuf>, bool) {
    if recorded.is_empty() {
        return (None, false);
    }
    if let Some(layout) = &env.layout
        && let Some(mirror) = layout.local_for(recorded)
    {
        // Recorded in the store with a confirmed upload digest. A store that is a directory on
        // this machine is looked at; a remote one is taken at its upload receipt.
        let in_store =
            digest && crate::transfer::local_path(recorded).is_none_or(|stored| stored.is_file());
        return (project.owned(&mirror), in_store);
    }
    match crate::transfer::local_path(recorded) {
        Some(path) => (project.owned(path), false),
        None => (None, false),
    }
}

/// The files on this disk that some row of `env` names (any status, evicted or not), keyed
/// by [`Project::key`]. `None` when a row names a store location this machine cannot map to
/// its local copy (the environment's configuration does not resolve): then no file is known
/// not to be named.
async fn named_of(project: &Project, env: &EnvDb) -> Result<Option<Vec<PathBuf>>, BarcaError> {
    let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
    let mut seen = HashSet::new();
    let recorded: Vec<String> = scan(
        &env.db_path,
        "artifact_path",
        "artifact_path IS NOT NULL AND artifact_path != ''",
        |row| row.get::<String>(1).map_err(failed),
    )
    .await?
    .into_iter()
    .filter(|path| seen.insert(path.clone()))
    .collect();
    let mut out = Vec::with_capacity(recorded.len());
    for path in recorded {
        // A packed result names its pack: the file is named while any row names a range of it.
        if let Some(range) = barca_model::packs::packed(&path) {
            if let Some(pack) = project.owned(Path::new(range.pack)) {
                out.push(project.key(&pack));
            }
            continue;
        }
        match local_file(project, env, &path, false).0 {
            Some(file) => out.push(project.key(&file)),
            // A store location with no local mirror known: its copy here cannot be told apart.
            None if env.layout.is_none() && crate::transfer::local_path(&path).is_none() => {
                return Ok(None);
            }
            None => {}
        }
    }
    // With a store, the packs that hold a packed local copy (`mirror_packs`): named while any
    // entry names a range of them.
    if env.layout.is_some() {
        for pack in barca_db::db::mirror_packs::packs_in(&env.db_path, &env.mirror_root()).await {
            if let Some(pack) = project.owned(Path::new(&pack)) {
                out.push(project.key(&pack));
            }
        }
    }
    Ok(Some(out))
}

/// The artifact files no row of any environment names, as leftovers. Empty when that cannot
/// be known (see [`named_of`]). Files written in the last [`UNREFERENCED_GRACE`] are left out
/// (they are still counted as [`Held::Unreferenced`]).
async fn unreferenced(
    project: &Project,
    files: &[(PathBuf, u64, u64)],
) -> Result<(Vec<plan::Leftover>, u64), BarcaError> {
    let mut named: HashSet<PathBuf> = HashSet::new();
    let mut known = true;
    // A file older than every metadata database cannot be waiting for its row: the run that
    // wrote it recorded into a database that is gone (`barca state reset`, `restore`).
    let mut born: Option<SystemTime> = None;
    for env in envs(project) {
        let created = std::fs::metadata(&env.db_path)
            .and_then(|m| m.created())
            .ok();
        born = match (born, created) {
            (Some(b), Some(c)) => Some(b.min(c)),
            (None, c) if c.is_some() => c,
            // A database whose creation time cannot be read: no file is known to predate it.
            _ => Some(UNIX_EPOCH),
        };
        match named_of(project, &env).await? {
            Some(paths) => named.extend(paths),
            None => known = false,
        }
    }
    let mut candidates: Vec<&(PathBuf, u64, u64)> = files
        .iter()
        .filter(|(path, _, _)| !named.contains(&project.key(path)))
        .collect();
    // A path spelled through a symlink below `.barca/`: compare resolved paths, only when there
    // is something to compare.
    if !candidates.is_empty() {
        let resolved: HashSet<PathBuf> = named
            .iter()
            .filter_map(|p| std::fs::canonicalize(p).ok())
            .collect();
        candidates.retain(|(path, _, _)| {
            std::fs::canonicalize(path).map_or(true, |c| !resolved.contains(&c))
        });
    }
    let bytes = candidates.iter().map(|(_, b, _)| b).sum();
    if !known {
        return Ok((Vec::new(), 0));
    }
    let fresh_after = now_secs().saturating_sub(UNREFERENCED_GRACE.as_secs());
    let leftovers = candidates
        .into_iter()
        .filter(|(path, _, modified)| {
            *modified <= fresh_after
                || born.is_some_and(|born| {
                    std::fs::symlink_metadata(path)
                        .and_then(|m| m.modified())
                        .is_ok_and(|m| m < born)
                })
        })
        .map(|(path, bytes, modified)| plan::Leftover {
            kind: LeftoverKind::Unreferenced,
            path: path.clone(),
            with: Vec::new(),
            bytes: *bytes,
            modified: *modified,
        })
        .collect();
    Ok((leftovers, bytes))
}

/// Walk everything and read every environment's rows; remember the correction for
/// [`estimate`].
async fn survey(project: &Project, envs: &[EnvDb]) -> Result<Survey, BarcaError> {
    let mut walked = walk(project, true);
    let measured = Measured::of(&mut walked);
    let sizes = FileSizes::Paths(
        walked
            .files
            .iter()
            .map(|(path, bytes, _)| (project.key(path), *bytes))
            .collect(),
    );
    let mut rows = Vec::new();
    let mut recorded = 0u64;
    for env in envs {
        let (env_rows, env_recorded) = rows_of(project, env, Some(&sizes)).await?;
        rows.extend(env_rows);
        recorded += env_recorded;
    }
    drop(sizes);
    let (unnamed, unnamed_bytes) = unreferenced(project, &walked.files).await?;
    let moved_aside: u64 = walked.moved_aside.iter().map(|l| l.bytes).sum();
    let mut held = walked.outside.clone();
    *held.entry(Held::Other).or_default() += moved_aside;
    *held.entry(Held::Unreferenced).or_default() += unnamed_bytes;
    *held.entry(Held::Results).or_default() += walked
        .artifacts
        .saturating_sub(moved_aside)
        .saturating_sub(unnamed_bytes);
    measured.record(
        project,
        walked.artifacts,
        recorded,
        packs::count_survey(envs, &rows),
    );
    let mut leftovers = staging_leftovers(project);
    leftovers.extend(walked.moved_aside);
    leftovers.extend(unnamed);
    leftovers.extend(sql_cache_leftovers(project));
    leftovers.extend(range_cache_leftovers(project));
    held.retain(|_, bytes| *bytes > 0);
    Ok(Survey {
        total: measured.total,
        rows,
        leftovers,
        held,
        empty_dirs: measured.empty_dirs,
    })
}

/// What [`survey_when`] found.
enum Surveyed {
    /// The walk's totals alone: the rows were counted and let go.
    Measured(Measured),
    Full(Survey),
}

/// A survey without its rows.
struct Measured {
    total: u64,
    backup_bytes: u64,
    /// [`Survey::empty_dirs`].
    empty_dirs: Vec<PathBuf>,
}

impl Measured {
    /// The totals of `walked`, with its empty directories.
    fn of(walked: &mut Walk) -> Self {
        Self {
            total: walked.other + walked.artifacts,
            backup_bytes: walked.outside.get(&Held::Backups).copied().unwrap_or(0),
            empty_dirs: std::mem::take(&mut walked.empty_dirs),
        }
    }

    /// Remember what a survey measured, for [`estimate`]: the walk found `artifacts` bytes in
    /// the artifact directories and the rows record `recorded`.
    fn record(
        &self,
        project: &Project,
        artifacts: u64,
        recorded: u64,
        pack: BTreeMap<String, packs::LooseCount>,
    ) {
        let previous = read_state(project);
        write_state(
            project,
            &State {
                measurement: Some(Measurement {
                    size_bytes: self.total,
                    backup_bytes: self.backup_bytes,
                }),
                accounting_version: 1,
                surveyed_at: now_secs(),
                recorded: BTreeMap::new(),
                artifact_adjust: artifacts as i64 - recorded as i64,
                store_checks: previous
                    .as_ref()
                    .map(|s| s.store_checks.clone())
                    .unwrap_or_default(),
                pack,
                // Backoff and the last outcome of a trim outlive a survey: `barca gc` and its
                // dry run survey too.
                metadata_trim: previous.map(|s| s.metadata_trim).unwrap_or_default(),
                ..Default::default()
            },
        );
    }
}

/// [`survey`], which keeps the rows and looks for the files no row names only when `plan`
/// says so, given the walk's totals: both are what an eviction is planned from, and a check
/// that finds `.barca/` under its limit plans none. It then counts each environment's rows a
/// chunk at a time ([`rows_each`]) for what it records, the same as a full survey records, and
/// holds 24 bytes for each file (its size, by the digest of its path), not its path five or
/// six times as a full survey does: the survey at the end of a first run of 50,000 keys took
/// more memory than the run had, and with one path a file it still set the peak of a run of
/// 200,000 (#655). The walk keeps no path, so a check that does plan walks again for them
/// ([`survey`]): a second walk, of directories the first has just read, before an eviction.
async fn survey_when(
    project: &Project,
    envs: &[EnvDb],
    plan: impl FnOnce(&Measured) -> bool,
) -> Result<Surveyed, BarcaError> {
    let mut walked = walk_sizes(project);
    let measured = Measured::of(&mut walked);
    if plan(&measured) {
        drop(walked);
        return Ok(Surveyed::Full(survey(project, envs).await?));
    }
    let sizes = FileSizes::Digests(walked.sizes.take().unwrap_or_default());
    let mut recorded = 0u64;
    let mut pack = BTreeMap::new();
    for env in envs {
        let mut count = packs::SurveyCount::of(env);
        recorded += rows_each(project, env, Some(&sizes), |row| count.add(&row)).await?;
        if env.packing != Packing::No {
            pack.insert(env.db_path.clone(), count.count);
        }
    }
    measured.record(project, walked.artifacts, recorded, pack);
    Ok(Surveyed::Measured(measured))
}

// ─── Protections ────────────────────────────────────────────────────────────

/// What a command protects of its own: its outputs, what it read and returned, and its run
/// hashes; and the `Manual` nodes of its DAG.
#[derive(Debug, Default, Clone)]
pub struct Own {
    pub recorded: HashSet<String>,
    pub run_hashes: HashSet<String>,
    /// More of both, listed only by a check that finds `.barca/` over its limit and is about
    /// to choose what to evict ([`OwnResults`]).
    pub results: Option<OwnResults>,
    /// Current results proven fresh without materializing each key's cache state.
    pub nodes: HashSet<String>,
    pub manual: HashSet<String>,
    /// The command added nothing to `.barca/`: no step ran and nothing was fetched from a
    /// store. Its check is skipped when the last check, under the same limit, found the cache
    /// under it (`State::checked_size`).
    pub wrote_nothing: bool,
}

/// The recorded paths and the run hashes of a command's results, listed when asked: a run of
/// 400,000 keys made a second copy of every path and run hash it held, at its end, for a check
/// that reads them only when `.barca/` is over its limit (#655).
#[derive(Clone)]
pub struct OwnResults(std::sync::Arc<dyn Fn() -> OwnListed + Send + Sync>);

/// What [`OwnResults`] lists: recorded paths, and run hashes.
#[derive(Debug, Default)]
pub struct OwnListed {
    pub recorded: Vec<String>,
    pub run_hashes: Vec<String>,
}

impl OwnResults {
    pub fn new(list: impl Fn() -> OwnListed + Send + Sync + 'static) -> Self {
        Self(std::sync::Arc::new(list))
    }

    fn list(&self) -> OwnListed {
        (self.0)()
    }
}

impl std::fmt::Debug for OwnResults {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OwnResults(..)")
    }
}

/// How gc reads the `freshness=Manual` nodes of a project: from the project root and the
/// root-relative `.py` files the recorded node ids name, the nodes' continuity keys, or `None`
/// when a file could not be read or parsed (then no node is known not to be `Manual`). The
/// caller supplies it (`barca_python::manual::manual_nodes`): this crate does not use the
/// Python frontend, and the files to read are known only once the recorded rows are, in a
/// check that found `.barca/` over its limit.
pub type ManualNodes = fn(&Path, &HashSet<String>) -> Option<HashSet<String>>;

/// The `.py` files the recorded node ids of `rows` name, root-relative.
fn named_files(rows: &[plan::Row]) -> HashSet<String> {
    let mut files = HashSet::new();
    for row in rows {
        if let Some((file, _)) = base_of(&row.node_id).rsplit_once(':')
            && file.ends_with(".py")
        {
            files.insert(file.to_string());
        }
    }
    files
}

/// The paused nodes of every environment. Nothing recomputes a paused node, and a run reads
/// its last result as it is (a keyed step reads it as its partition source), so that result
/// is kept like a `Manual` node's. `None` when a database could not be read: then no node is
/// known not to be paused.
async fn paused_nodes(envs: &[EnvDb]) -> Option<HashSet<String>> {
    let mut out = HashSet::new();
    for env in envs {
        let pauses = barca_db::db::get_asset_pauses(&env.db_path).await.ok()?;
        out.extend(pauses.into_iter().map(|p| p.id));
    }
    Some(out)
}

/// Runs in progress on this `.barca/` in other processes (any environment).
async fn live_elsewhere(envs: &[EnvDb], ours: &HashSet<String>) -> Vec<String> {
    let mut out = Vec::new();
    for env in envs {
        let live = with_db(&env.db_path, async |conn| {
            Ok(barca_db::db::live_runs(conn, &env.db_path).await)
        })
        .await
        .unwrap_or_default();
        out.extend(live.into_iter().filter(|id| !ours.contains(id)));
    }
    out.sort();
    out
}

/// Of the runs [`live_elsewhere`] found, those whose owner this machine can see is alive. The
/// rest are recorded as running by an owner that cannot be checked from here (a replaced
/// container, a moved volume): kept as in progress, and said to be so (#1082).
async fn seen_alive(envs: &[EnvDb]) -> HashSet<String> {
    let mut out = HashSet::new();
    for env in envs {
        let alive = with_db(&env.db_path, async |conn| {
            Ok(barca_db::db::runs_alive_here(conn, &env.db_path).await)
        })
        .await
        .unwrap_or_default();
        out.extend(alive);
    }
    out
}

/// Why eviction is restricted by the runs in `elsewhere`, of which `alive` are seen alive.
fn restricted_by_runs(elsewhere: &[String], alive: &HashSet<String>) -> Option<String> {
    let first_alive = elsewhere.iter().find(|id| alive.contains(*id));
    let unknown: Vec<&String> = elsewhere.iter().filter(|id| !alive.contains(*id)).collect();
    match (first_alive, unknown.first()) {
        (Some(first), _) => Some(format!("run {first} is in progress")),
        (None, Some(first)) => Some(format!(
            "{} run{} recorded as running by an owner this machine cannot check (the first is \
             {first}); once they are known to have stopped, `barca history --reconcile all` \
             records them as interrupted and eviction is no longer restricted",
            unknown.len(),
            if unknown.len() == 1 { " is" } else { "s are" },
        )),
        (None, None) => None,
    }
}

/// The recorded locations of this host's results whose upload is still pending (#390), in every
/// environment: the local copy is the only one, so it is never evicted until the upload succeeds.
/// The second value is set when a database could not be read; eviction then keeps to leftovers.
async fn pending_uploads(envs: &[EnvDb]) -> (HashSet<String>, Option<String>) {
    let mut out = HashSet::new();
    let mut unread = None;
    for env in envs {
        match barca_db::pending_uploads::list(&env.db_path).await {
            Ok(rows) => out.extend(rows.into_iter().map(|p| p.store_path)),
            Err(e) => unread = Some(e.to_string()),
        }
    }
    (out, unread)
}

async fn protections(
    project: &Project,
    manual: ManualNodes,
    envs: &[EnvDb],
    rows: &[plan::Row],
    own: &Own,
    pinned: &Pinned,
) -> (Protections, Option<String>) {
    let elsewhere = live_elsewhere(envs, &pinned.run_ids).await;
    let (pending, pending_unread) = pending_uploads(envs).await;
    let pending_failed = pending_unread.is_some();
    let by_runs = if elsewhere.is_empty() {
        None
    } else {
        restricted_by_runs(&elsewhere, &seen_alive(envs).await)
    };
    let restricted = if by_runs.is_some() {
        by_runs
    } else if let Some(error) = pending_unread {
        Some(format!("the pending uploads could not be read ({error})"))
    } else if pinned.unresolved {
        Some("a run in this process is planning".to_string())
    } else {
        None
    };
    let manual = manual(&project.root, &named_files(rows));
    let paused = paused_nodes(envs).await;
    let listed = own
        .results
        .as_ref()
        .map(OwnResults::list)
        .unwrap_or_default();
    let recorded: HashSet<String> = own
        .recorded
        .iter()
        .cloned()
        .chain(listed.recorded)
        .chain(pending)
        .collect();
    // The same, as files: a file this command read may be one no row of this machine names (a
    // server ledger hit fetched from the store).
    let mut paths = HashSet::new();
    for env in envs {
        for r in &recorded {
            if let Some(file) = local_file(project, env, r, false).0 {
                paths.insert(project.key(&file));
                paths.insert(file);
            }
        }
    }
    // An asset pinned with `barca pin` is read as its pinned materialization until unpinned,
    // and nothing recomputes it: that result is never evicted.
    let mut user_pins = HashSet::new();
    for env in envs {
        if let Ok(pins) = barca_db::db::get_pins(&env.db_path).await {
            user_pins.extend(pins.into_iter().map(|p| p.run_hash));
        }
    }
    let protect = Protections {
        paths,
        recorded,
        run_hashes: own
            .run_hashes
            .iter()
            .chain(&listed.run_hashes)
            .chain(&pinned.run_hashes)
            .chain(&user_pins)
            .cloned()
            .collect(),
        nodes: pinned.nodes.iter().chain(&own.nodes).cloned().collect(),
        manual_known: manual.is_some() && paused.is_some(),
        manual: manual
            .unwrap_or_default()
            .into_iter()
            .chain(paused.unwrap_or_default())
            .chain(own.manual.iter().cloned())
            .collect(),
        max_tier: match (&restricted, pending_failed) {
            (_, true) => Some(Tier::Leftovers),
            (Some(_), false) => Some(Tier::Superseded),
            (None, false) => None,
        },
        keep_staging: !elsewhere.is_empty(),
        keep_unreferenced: !elsewhere.is_empty()
            || pinned.others
            || pinned.unresolved
            || pending_failed,
        keep_unpacked: !elsewhere.is_empty() || pinned.others || pinned.unresolved,
    };
    (protect, restricted)
}

// ─── Evicting ───────────────────────────────────────────────────────────────

/// What deleting a plan did.
#[derive(Default)]
struct Done {
    evicted: Vec<Eviction>,
    failed: Vec<(PathBuf, String)>,
}

fn remove(path: &Path) -> std::io::Result<()> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let removed = if meta.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    match removed {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Delete the plan's entries in order, then record the evicted rows. Stops at `deadline`; skips
/// what `held` says a run now holds.
async fn delete(
    plan: Plan,
    envs: &[EnvDb],
    deadline: Option<Instant>,
    held: impl Fn(&Eviction) -> bool,
) -> Done {
    let mut done = Done::default();
    for eviction in plan.evictions {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            break;
        }
        if held(&eviction) {
            continue;
        }
        match remove(&eviction.path) {
            Ok(()) => {
                for extra in &eviction.with {
                    let _ = remove(extra);
                }
                done.evicted.push(eviction);
            }
            Err(e) => done.failed.push((eviction.path.clone(), e.to_string())),
        }
    }
    let mut by_env: HashMap<&str, Vec<&str>> = HashMap::new();
    for (env, recorded) in done.evicted.iter().flat_map(|e| &e.rows) {
        by_env.entry(env).or_default().push(recorded);
    }
    for env in envs {
        if let Some(paths) = by_env.get(env.env.as_str()) {
            // Each chunk under its own hold of the lock: an eviction of 100k files marked them
            // all in one, and a run waited for it. The files are gone already, so marks cut
            // short by a crash are what a crash before the first one left.
            for chunk in paths.chunks(EVICTION_MARKS) {
                mark_evicted(&env.db_path, chunk).await;
            }
        }
    }
    done
}

/// Evictions recorded under one hold of the lock ([`mark_evicted`]).
const EVICTION_MARKS: usize = 1000;

async fn mark_evicted(db_path: &str, paths: &[&str]) {
    let _g = barca_db::db::db_guard().await;
    let Ok((_db, conn)) = barca_db::db::open_conn(db_path).await else {
        return;
    };
    let _ = barca_db::db::with_tx(&conn, "BEGIN IMMEDIATE", "eviction marks", async {
        for path in paths {
            barca_db::db::materializations::mark_evicted(&conn, path)
                .await
                .map_err(|e| BarcaError::Db(format!("failed to mark an eviction: {e}")))?;
        }
        // With a store: an evicted result has no local copy, packed or not. Its range in the
        // pack is dead from here, and a later fetch from the store puts a file back.
        barca_db::db::mirror_packs::remove(&conn, paths)
            .await
            .map_err(|e| BarcaError::Db(format!("failed to mark an eviction: {e}")))?;
        Ok(())
    })
    .await;
}

/// Files and bytes per tier.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TierTotals {
    pub files: usize,
    pub bytes: u64,
}

fn per_tier<'a>(evictions: impl IntoIterator<Item = &'a Eviction>) -> BTreeMap<Tier, TierTotals> {
    let mut out = BTreeMap::new();
    for e in evictions {
        let t: &mut TierTotals = out.entry(e.tier).or_default();
        t.files += 1;
        t.bytes += e.bytes;
    }
    out
}

/// `290 superseded results, 22 local copies held by the store`.
fn tier_words(totals: &BTreeMap<Tier, TierTotals>) -> String {
    totals
        .iter()
        .map(|(tier, t)| format!("{} {}", t.files, tier.words()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn warn_failed(failed: &[(PathBuf, String)]) {
    if let Some((path, error)) = failed.first() {
        let more = match failed.len() - 1 {
            0 => String::new(),
            n => format!(" (and {n} more)"),
        };
        barca_model::errln!(
            "[barca] warning: could not evict {}: {error}{more}; skipped",
            path.display()
        );
    }
}

static WORKING_SET_WARNED: AtomicBool = AtomicBool::new(false);

/// Once per process: what may be evicted was not enough to get under the limit.
fn warn_working_set(after: u64, limit: u64) {
    if after > limit && !WORKING_SET_WARNED.swap(true, Ordering::Relaxed) {
        barca_model::errln!(
            "[barca] warning: cache working set {} is larger than max_size {}; results will be \
             recomputed often",
            size::human(after),
            size::human(limit)
        );
    }
}

static LAST_MEASURED: Mutex<Option<(u64, u64)>> = Mutex::new(None);

fn remember(size: u64, limit: u64) {
    *LAST_MEASURED.lock().unwrap_or_else(|p| p.into_inner()) = Some((size, limit));
}

/// The size and limit the last check in this process measured (`GET /health`).
pub fn last_measured() -> Option<(u64, u64)> {
    *LAST_MEASURED.lock().unwrap_or_else(|p| p.into_inner())
}

pub(crate) fn target_of(limit: u64) -> u64 {
    limit / 100 * LOW_WATERMARK_PERCENT + limit % 100 * LOW_WATERMARK_PERCENT / 100
}

// ─── Entry points ───────────────────────────────────────────────────────────

/// The check after a command (and on `serve`'s minute checkpoint, with no `own`): over the
/// limit, evict down to [`LOW_WATERMARK_PERCENT`] of it, for at most a few seconds. Never fails
/// the command: a problem is one warning on stderr. Returns the `cache` report when
/// `.barca/` was over the limit.
pub async fn after_command(
    cfg: &ResolvedConfig,
    own: &Own,
    pin: Option<&Pin>,
    manual: ManualNodes,
) -> Option<CacheReport> {
    if !own.wrote_nothing {
        RUNS_FINISHED.fetch_add(1, Ordering::Relaxed);
    }
    check_after(cfg, own, pin, manual).await
}

async fn check_after(
    cfg: &ResolvedConfig,
    own: &Own,
    pin: Option<&Pin>,
    manual: ManualNodes,
) -> Option<CacheReport> {
    if cfg.cache_max_size == MaxSize::Off {
        pack_after(cfg, own, pin).await;
        return None;
    }
    let started = Instant::now();
    let checked = off_the_event_loop(check(manual, Limits::of(cfg), own, pin)).await;
    let held = most_rows_held();
    pack_after(cfg, own, pin).await;
    if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
        barca_model::errln!(
            "[trace] cache size check {:.1}ms (most rows held {held})",
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
    match checked {
        Ok(report) => report,
        Err(e) => {
            barca_model::errln!("[barca] warning: cache size check failed: {e}");
            None
        }
    }
}

/// After a command that wrote results (and on `serve`'s checkpoint): count the small loose
/// results recorded since the last look, and pack the assets that passed
/// [`packs::LOOSE_BEFORE_PASS`], for at most [`AFTER_COMMAND_BUDGET`]. Never fails the command.
async fn pack_after(cfg: &ResolvedConfig, own: &Own, pin: Option<&Pin>) {
    if !cfg.cache_pack_small || own.wrote_nothing {
        return;
    }
    let Ok(project) = Project::here() else {
        return;
    };
    if !project.barca.is_dir() {
        return;
    }
    // The command's own environment, from the configuration it already resolved.
    let env = EnvDb {
        db_path: project
            .root
            .join(barca_model::layout::env_local_paths(&cfg.env).db_path)
            .display()
            .to_string(),
        env: cfg.env.clone(),
        layout: store_layout(&project, cfg),
        packing: Packing::No,
    };
    let env = EnvDb {
        packing: packing(cfg, env.layout.is_some()),
        ..env
    };
    if env.packing == Packing::No {
        return;
    }
    let started = Instant::now();
    most_rows_held();
    let packed = off_the_event_loop(packs::pack_due(&project, &env, pin.map(|p| p.id))).await;
    if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
        barca_model::errln!(
            "[trace] pack pass {:.1}ms (most rows held {})",
            started.elapsed().as_secs_f64() * 1000.0,
            most_rows_held()
        );
    }
    match packed {
        Ok(report) if report.packed_results > 0 => barca_model::errln!(
            "[barca] packed {} small result{} ({}) into {} pack file{}",
            report.packed_results,
            if report.packed_results == 1 { "" } else { "s" },
            size::human(report.packed_bytes),
            report.packs_written,
            if report.packs_written == 1 { "" } else { "s" },
        ),
        Ok(_) => {}
        Err(e) => barca_model::errln!("[barca] warning: packing small results failed: {e}"),
    }
}

/// `fut`, on a thread of its own under a multi-threaded runtime (`barca serve`'s): a survey walks
/// every file of `.barca/` and looks at the file of every row, minutes of blocking calls over
/// hundreds of thousands of artifacts, which on one of the server's two event-loop threads held
/// up its requests and its runs. A single-threaded runtime (a CLI command) has nothing else to
/// run meanwhile and polls it as it is.
async fn off_the_event_loop<F: std::future::Future>(fut: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(fut))
        }
        _ => fut.await,
    }
}

/// Whether this process is a `barca serve`: its trims never wait on a lock or run a `VACUUM`
/// ([`barca_db::metadata_size::trim_as`]). A CLI command keeps its own: it may wait for the lock,
/// and compacts when no run is alive.
static SERVING: AtomicBool = AtomicBool::new(false);

/// Mark this process as a running `barca serve`.
pub fn serving() {
    SERVING.store(true, Ordering::Relaxed);
}

/// A pass that freed nothing is not repeated at once: the first wait is this, and each further
/// one doubles, up to [`TRIM_BACKOFF_MAX`].
const TRIM_BACKOFF_FIRST: Duration = Duration::from_secs(60);
const TRIM_BACKOFF_MAX: Duration = Duration::from_secs(30 * 60);
/// Runs finished in this process since a pass that found `nothing_eligible` after which the next
/// is worth its time: they may have pushed older runs out of the retention window.
const RUNS_UNTIL_RETRY: u64 = 200;

/// The wait after `streak` passes in a row that freed nothing: 1, 2, 4, 8, 16, 30 minutes.
fn trim_backoff(streak: u32) -> Duration {
    TRIM_BACKOFF_FIRST
        .saturating_mul(1u32 << streak.saturating_sub(1).min(10))
        .min(TRIM_BACKOFF_MAX)
}

/// Runs this process finished that wrote something ([`Own::wrote_nothing`] false), and its
/// value at each database's last pass. In memory: a restart starts both at zero.
static RUNS_FINISHED: AtomicU64 = AtomicU64::new(0);
static RUNS_AT_PASS: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);

fn runs_since_pass(db_path: &str) -> u64 {
    let at = RUNS_AT_PASS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .and_then(|m| m.get(db_path).copied())
        .unwrap_or(0);
    RUNS_FINISHED.load(Ordering::Relaxed).saturating_sub(at)
}

fn note_pass(db_path: &str) {
    RUNS_AT_PASS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get_or_insert_with(HashMap::new)
        .insert(db_path.to_string(), RUNS_FINISHED.load(Ordering::Relaxed));
}

/// Whether a check skips trimming for now. Reads no database and takes no lock: the file sizes
/// (`size_now`: the file and its log), the clock and a count of runs kept in memory are all it
/// looks at. It skips while the backoff of a pass that freed nothing has not ended, unless the
/// file and its log grew by a tenth, or (for `nothing_eligible` and `live_run`) `runs_since` runs
/// finished. A process that is not a server ignores a `vacuum_deferred` backoff.
fn skip_trim(memory: &TrimMemory, size_now: u64, now: u64, runs_since: u64, serving: bool) -> bool {
    let reason = trim_reason(&memory.outcome, memory.allowance_bytes);
    // A server's `vacuum_deferred` is a wait for `barca gc`; a CLI command compacts, so it is
    // not held back by it.
    if !serving && reason == Some("vacuum_deferred") {
        return false;
    }
    memory.streak > 0
        && now < memory.retry_at
        && size_now <= memory.base_bytes / 10 * 11
        && !(matches!(reason, Some("nothing_eligible" | "live_run"))
            && runs_since >= RUNS_UNTIL_RETRY)
}

/// The file and its write-ahead log, in bytes.
fn db_and_log_bytes(db_path: &str) -> u64 {
    let bytes = |path: &str| std::fs::metadata(path).map_or(0, |m| m.len());
    bytes(db_path) + bytes(&format!("{db_path}-wal"))
}

/// Keep each metadata DB within its share of `limit` ([`barca_db::metadata_size`]). A pass that
/// freed nothing says why ([`MetadataTrim::reason`]) and is not repeated for a minute, then two,
/// up to half an hour ([`trim_backoff`]), until the file and its log grow by a tenth, enough runs
/// finish after a `nothing_eligible` or `live_run` ([`skip_trim`]), or `barca gc` runs (`time` is `None`: it
/// always trims). Never fails a command. True when one ran out of `time` while it was still
/// removing things. One waiting for a moment with no run alive does not count: that can last,
/// and artifacts cannot go unbounded meanwhile.
async fn trim_metadata(
    project: &Project,
    envs: &[EnvDb],
    allowance: u64,
    time: Option<Duration>,
    serving: bool,
    watch: &barca_db::metadata_size::Watch,
) -> bool {
    let mut under_way = false;
    for env in envs {
        let size = std::fs::metadata(&env.db_path).map_or(0, |m| m.len());
        if size <= allowance {
            continue;
        }
        let memory = read_state(project).and_then(|s| s.metadata_trim.get(&env.db_path).cloned());
        if time.is_some()
            && memory.as_ref().is_some_and(|memory| {
                skip_trim(
                    memory,
                    db_and_log_bytes(&env.db_path),
                    now_secs(),
                    runs_since_pass(&env.db_path),
                    serving,
                )
            })
        {
            continue;
        }
        let online = time.is_some() && serving;
        match barca_db::metadata_size::trim_as(&env.db_path, allowance, time, online, watch).await {
            Ok(Some(done)) => {
                under_way |= done.out_of_time && done.removed();
                // A pass that was stopped says nothing about what is left to clear.
                let reason = if done.stopped {
                    None
                } else {
                    trim_reason(&done, allowance)
                };
                let before = memory.as_ref().map_or(0, |m| m.streak);
                let streak = if done.busy {
                    // A lock that was not free says nothing about the store: try again in a
                    // minute, without lengthening the wait.
                    before.max(1)
                } else if done.progressed() || reason.is_none() {
                    0
                } else {
                    before.saturating_add(1)
                };
                let wait = if done.busy {
                    TRIM_BACKOFF_FIRST
                } else if streak > 0 {
                    trim_backoff(streak)
                } else {
                    Duration::ZERO
                };
                if done.removed()
                    || done.after_bytes < done.before_bytes
                    || reason.is_some()
                    || done.stopped
                {
                    barca_model::errln!(
                        "[barca] metadata {} over its {} share of the limit: now {}; cleared \
                         {} component records and {} run reports, removed {} old results and \
                         {} old runs{}",
                        size::human(done.before_bytes),
                        size::human(allowance),
                        size::human(done.after_bytes),
                        done.components,
                        done.outcomes,
                        done.rows,
                        done.runs,
                        match (done.stopped, done.vacuum_no_space) {
                            (true, _) => "; stopped on request, the next `barca gc` goes on \
                                          from here"
                                .to_string(),
                            (false, Some((needed, available))) => format!(
                                "; the file was not rewritten: that needs about {} of free \
                                 space and the filesystem has {}",
                                size::human(needed),
                                size::human(available)
                            ),
                            (false, None) => String::new(),
                        } + &reason
                            .map(|r| format!(
                                "; still over: {}{}",
                                trim_reason_words(r),
                                if streak > 0 {
                                    format!(
                                        "; next attempt in {} min unless it grows",
                                        wait.as_secs() / 60
                                    )
                                } else {
                                    String::new()
                                }
                            ))
                            .unwrap_or_default()
                    );
                }
                note_pass(&env.db_path);
                // Read again: the pass took a while, and a survey may have written the file.
                let mut state = read_state(project).unwrap_or_default();
                state.metadata_trim.insert(
                    env.db_path.clone(),
                    TrimMemory {
                        env: env.env.clone(),
                        at: now_secs(),
                        allowance_bytes: allowance,
                        streak,
                        retry_at: now_secs() + wait.as_secs(),
                        base_bytes: db_and_log_bytes(&env.db_path),
                        outcome: done,
                    },
                );
                write_state(project, &state);
            }
            Ok(None) => {}
            Err(e) => {
                // Not an error of the command, and not one to repeat at every command: remember
                // it as a pass that needs `barca gc`, with a backoff like any other.
                let before = memory.as_ref().map_or(0, |m| m.streak);
                let streak = before.saturating_add(1);
                barca_model::errln!(
                    "[barca] warning: could not trim {}: {e}; next attempt in {} min (`barca gc` migrates an older database)",
                    env.db_path,
                    trim_backoff(streak).as_secs() / 60
                );
                let mut state = read_state(project).unwrap_or_default();
                state.metadata_trim.insert(
                    env.db_path.clone(),
                    TrimMemory {
                        env: env.env.clone(),
                        at: now_secs(),
                        allowance_bytes: allowance,
                        streak,
                        retry_at: now_secs() + trim_backoff(streak).as_secs(),
                        base_bytes: db_and_log_bytes(&env.db_path),
                        outcome: barca_db::metadata_size::Trimmed {
                            before_bytes: size,
                            after_bytes: size,
                            used_before_bytes: size,
                            used_after_bytes: size,
                            needs_gc: true,
                            ..Default::default()
                        },
                    },
                );
                write_state(project, &state);
            }
        }
    }
    under_way
}

/// What the metadata DBs hold past their share of `limit`. Eviction leaves this out of what it
/// must free: the DB is [`trim_metadata`]'s to shrink, and deleting artifacts cannot do it, so
/// counting it would delete artifacts that fit (a 41 GB file against a 13 GB limit evicts them
/// all). Artifacts stay within the limit less the DB's share either way.
fn metadata_excess(envs: &[EnvDb], allowance: u64) -> u64 {
    // Under this a database is little more than its schema, which no trim can remove.
    const SMALL: u64 = 1 << 20;
    let allowance = allowance.max(SMALL);
    envs.iter()
        .map(|env| {
            let bytes = |path: &str| std::fs::metadata(path).map_or(0, |m| m.len());
            (bytes(&env.db_path) + bytes(&format!("{}-wal", env.db_path))).saturating_sub(allowance)
        })
        .sum()
}

/// `serve`'s minute checkpoint: [`after_command`] with nothing of its own to protect.
pub async fn checkpoint(cfg: &ResolvedConfig, manual: ManualNodes) -> Option<CacheReport> {
    check_after(cfg, &Own::default(), None, manual).await
}

async fn check(
    manual: ManualNodes,
    limits: Limits,
    own: &Own,
    pin: Option<&Pin>,
) -> Result<Option<CacheReport>, BarcaError> {
    check_in(&Project::here()?, manual, limits, own, pin).await
}

/// The `.barca/` directories this process is surveying now ([`check_in`]).
static SURVEYING: std::sync::Mutex<Option<HashSet<PathBuf>>> = std::sync::Mutex::new(None);

/// A survey of one `.barca/` under way, until dropped.
struct Surveying(PathBuf);

impl Surveying {
    /// `None` when this process surveys `barca` already.
    fn start(barca: &Path) -> Option<Self> {
        let mut surveying = SURVEYING.lock().unwrap();
        surveying
            .get_or_insert_with(HashSet::new)
            .insert(barca.to_path_buf())
            .then(|| Self(barca.to_path_buf()))
    }
}

impl Drop for Surveying {
    fn drop(&mut self) {
        if let Some(surveying) = SURVEYING.lock().unwrap().as_mut() {
            surveying.remove(&self.0);
        }
    }
}

async fn check_in(
    project: &Project,
    manual: ManualNodes,
    limits: impl Into<Limits>,
    own: &Own,
    pin: Option<&Pin>,
) -> Result<Option<CacheReport>, BarcaError> {
    if !project.barca.is_dir() {
        return Ok(None);
    }
    let limits = limits.into();
    let Some(limit) = limits.max_size.resolve(&project.barca) else {
        return Ok(None);
    };
    let allowance = limits.metadata_allowance(&project.barca, Some(limit));
    let envs = envs(project);
    let serving = SERVING.load(Ordering::Relaxed);
    // A server's runs are all in this process: the pass asks what they hold before each batch
    // that deletes history, and goes on beside them (#1082).
    let watch = barca_db::metadata_size::Watch {
        held: serving.then(|| {
            let root = project.root.clone();
            barca_db::metadata_size::HeldBy(std::sync::Arc::new(move || {
                let pinned = pinned_except(&root, None);
                barca_db::metadata_size::Held {
                    run_ids: pinned.run_ids,
                    run_hashes: pinned.run_hashes,
                    unresolved: pinned.unresolved,
                }
            }))
        }),
        ..Default::default()
    };
    if trim_metadata(
        project,
        &envs,
        allowance,
        Some(AFTER_COMMAND_BUDGET),
        serving,
        &watch,
    )
    .await
    {
        // The file is about to shrink: evicting against its size now would delete artifacts
        // that fit.
        return Ok(None);
    }
    let state = read_state(project);
    let fresh = state
        .as_ref()
        .is_some_and(|s| now_secs().saturating_sub(s.surveyed_at) < SURVEY_EVERY.as_secs());
    if let (true, Some(state)) = (fresh, &state) {
        if own.wrote_nothing
            && state.accounting_version == 1
            && state.checked_limit == limit
            && state.checked_size > 0
            && state.checked_size <= limit
        {
            remember(
                state
                    .measurement
                    .map_or(state.checked_size, |m| m.size_bytes),
                limit,
            );
            return Ok(None);
        }
        let measured = estimate(project, &envs, state).await?;
        let size = measured
            .budget_bytes()
            .saturating_sub(metadata_excess(&envs, allowance));
        remember(measured.size_bytes, limit);
        if size <= limit {
            checked(project, size, limit);
            return Ok(None);
        }
        // Size alone cannot prove eviction is still blocked: an older reader may have
        // finished, a pin may have been removed, or an upload completed (#1054).
        // Revisit the entire backlog on every over-target checkpoint.
    }
    // One survey at a time in this process: a run that ends while `serve` surveys would walk
    // the same files again, and wait for it before it returns. The survey under way records
    // what this one would.
    let Some(_surveying) = Surveying::start(&project.barca) else {
        return Ok(None);
    };
    // What the limit is compared with: everything but the backups and what the metadata DBs
    // hold past their share.
    let budget = |total: u64, backup_bytes: u64| {
        total
            .saturating_sub(backup_bytes)
            .saturating_sub(metadata_excess(&envs, allowance))
    };
    let mut under = 0;
    let surveyed = survey_when(project, &envs, |measured| {
        under = budget(measured.total, measured.backup_bytes);
        under > limit
    })
    .await?;
    let survey = match surveyed {
        // Under the limit: nothing is evicted, so nothing is planned.
        Surveyed::Measured(measured) => {
            prune_empty_dirs(&measured.empty_dirs);
            remember(measured.total, limit);
            checked(project, under, limit);
            return Ok(None);
        }
        Surveyed::Full(survey) => survey,
    };
    prune_empty_dirs(&survey.empty_dirs);
    let backup_bytes = survey.held.get(&Held::Backups).copied().unwrap_or(0);
    let budget_bytes = budget(survey.total, backup_bytes);
    remember(survey.total, limit);
    if budget_bytes <= limit {
        checked(project, budget_bytes, limit);
        return Ok(None);
    }
    let pinned = pinned_except(&project.root, pin.map(|p| p.id));
    let (protect, restricted) =
        protections(project, manual, &envs, &survey.rows, own, &pinned).await;
    let plan = plan::plan(
        budget_bytes,
        &survey.rows,
        &survey.leftovers,
        &protect,
        Goal::DownTo {
            target: target_of(limit),
        },
    );
    let mut pressure = GcPressure::planned(
        &plan,
        survey.total.saturating_sub(backup_bytes),
        restricted.clone(),
    );
    let short = plan.short;
    let evictable = plan.evictions.len();
    let own_pin = pin.map(|p| p.id);
    let done = delete(
        plan,
        &envs,
        Some(Instant::now() + AFTER_COMMAND_BUDGET),
        |e| pinned_except(&project.root, own_pin).holds(e),
    )
    .await;
    warn_failed(&done.failed);
    // The packed results among them only had their rows marked, which frees nothing: this
    // pass is over the limit, so their packs are written again without them now (and deleted
    // when nothing live is left), then the other packs that are mostly dead, within the same
    // budget. Beside a run elsewhere only dead packs are deleted. A pack whose turn did not
    // come within the budget keeps its dead results until `barca gc` or until half of it is.
    let mut reclaimed = GcPacks::default();
    let named = packs::named_packs(&survey.rows);
    if !named.is_empty() {
        let pass = packs::Pass {
            project,
            own_pin,
            settle: packs::SETTLE,
            deadline: packs::within(AFTER_COMMAND_BUDGET),
            duplicated: Default::default(),
        };
        let touched = packs::packs_of_evictions(&done.evicted);
        let rest = named.difference(&touched).cloned().collect();
        for (packs, under_pressure) in [(&touched, true), (&rest, false)] {
            let rewrite = packs::Rewrite::when(restricted.is_some(), under_pressure);
            if let Err(e) = packs::reclaim(&pass, &envs, packs, rewrite, &mut reclaimed).await {
                barca_model::errln!("[barca] warning: could not reclaim evicted packs: {e}");
            }
        }
    }
    let evicted_bytes: u64 = done.evicted.iter().map(|e| e.bytes).sum();
    // What left the disk, not what was marked.
    let size_after = survey
        .total
        .saturating_sub(packs::loose_bytes(&done.evicted) + reclaimed.reclaimed_bytes);
    pressure.finish(done.evicted.len(), evicted_bytes, Some(limit));
    report_pressure(&pressure);
    remember(size_after, limit);
    if !done.evicted.is_empty() {
        barca_model::errln!(
            "[barca] cache {} over its {} limit; evicted {} file{} ({}): {}",
            size::human(budget_bytes),
            size::human(limit),
            done.evicted.len(),
            if done.evicted.len() == 1 { "" } else { "s" },
            size::human(evicted_bytes),
            tier_words(&per_tier(&done.evicted))
        );
    }
    if short && restricted.is_none() && done.evicted.len() == evictable {
        if protect.manual_known {
            warn_working_set(size_after.saturating_sub(backup_bytes), limit);
        }
        if let Some(mut state) = read_state(project) {
            state.short_at = now_secs();
            state.short_size = size_after.saturating_sub(backup_bytes);
            state.measurement = Some(Measurement {
                size_bytes: size_after,
                backup_bytes,
            });
            write_state(project, &state);
        }
    }
    record_measurement(
        project,
        Measurement {
            size_bytes: size_after,
            backup_bytes,
        },
    );
    Ok(Some(CacheReport {
        size_bytes: size_after,
        limit_bytes: limit,
        evicted_files: done.evicted.len(),
        evicted_bytes,
    }))
}

/// One GC pass's measured pressure. These are observations, not reservations or a disk cap.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct GcPressure {
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub measured_at: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub budget_bytes: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub protected_bytes: u64,
    /// Disjoint protection categories; includes metadata, unowned files and grace periods.
    #[cfg_attr(feature = "ts", ts(type = "Record<string, number>"))]
    pub protected_by_reason: BTreeMap<String, u64>,
    /// Eligible at planning time, less bytes removed. Rechecked before a later deletion.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub evictable_bytes: u64,
    /// Selected but not removed (time budget, a new reader, or a deletion failure).
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub pending_bytes: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub overshoot_bytes: u64,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub target_shortfall_bytes: u64,
    pub evicted_files: usize,
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub evicted_bytes: u64,
    pub restricted: Option<String>,
}

impl GcPressure {
    fn planned(plan: &Plan, budget: u64, restricted: Option<String>) -> Self {
        let protected_bytes = budget.saturating_sub(plan.eligible_bytes);
        let mut protected_by_reason = plan.protected.clone();
        let extra = protected_bytes.saturating_sub(protected_by_reason.values().sum());
        if extra > 0 {
            *protected_by_reason
                .entry("metadata_unowned_or_grace".into())
                .or_default() += extra;
        }
        Self {
            measured_at: now_secs(),
            budget_bytes: budget,
            protected_bytes,
            protected_by_reason,
            evictable_bytes: plan.eligible_bytes,
            pending_bytes: plan.bytes(),
            restricted,
            ..Default::default()
        }
    }

    fn finish(&mut self, files: usize, bytes: u64, limit: Option<u64>) {
        self.evicted_files = files;
        self.evicted_bytes = bytes;
        self.budget_bytes = self.budget_bytes.saturating_sub(bytes);
        self.evictable_bytes = self.evictable_bytes.saturating_sub(bytes);
        self.pending_bytes = self.pending_bytes.saturating_sub(bytes);
        self.overshoot_bytes = limit.map_or(0, |l| self.budget_bytes.saturating_sub(l));
        self.target_shortfall_bytes =
            limit.map_or(0, |l| self.budget_bytes.saturating_sub(target_of(l)));
    }
}

static LAST_PRESSURE: Mutex<Option<GcPressure>> = Mutex::new(None);

/// Last completed eviction pass, for monitoring through `GET /health`.
pub fn last_pressure() -> Option<GcPressure> {
    LAST_PRESSURE
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
}

fn report_pressure(pressure: &GcPressure) {
    *LAST_PRESSURE.lock().unwrap_or_else(|p| p.into_inner()) = Some(pressure.clone());
    if pressure.overshoot_bytes > 0 {
        barca_model::errln!(
            "[barca] warning: cache remains {} over max_size: {} protected, {} eligible, {} pending this pass; protected bytes by reason: {}; max_size is an eviction target, not a disk cap",
            size::human(pressure.overshoot_bytes),
            size::human(pressure.protected_bytes),
            size::human(pressure.evictable_bytes),
            size::human(pressure.pending_bytes),
            pressure
                .protected_by_reason
                .iter()
                .map(|(reason, bytes)| format!("{reason}={}", size::human(*bytes)))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
}

/// What `barca gc` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct GcOptions {
    /// `--max-size`: a one-off limit in place of the configured one.
    pub max_size: Option<MaxSize>,
    pub dry_run: bool,
    /// `--env`: evict only this environment's results (leftovers are shared).
    pub env: Option<String>,
    /// Say on stderr how far the metadata pass is (#750, #754).
    pub progress: bool,
    /// Set (by Ctrl-C) to stop the metadata pass between two batches: what it cleared is
    /// kept, nothing is evicted, and the command ends as cancelled.
    pub stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    /// Say what each metadata DB is made of ([`GcResult::metadata`]): `barca gc --json` on
    /// this machine. It reads every page of each database once.
    pub metadata_tables: bool,
}

/// One entry of `barca gc`'s list.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcEntry {
    pub tier: String,
    pub path: String,
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
}

/// Files and bytes of one tier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcTier {
    /// `leftovers`, `superseded`, `store_held` or `current`.
    pub tier: String,
    pub files: usize,
    pub bytes: u64,
}

/// What holds part of the space left under `.barca/` after `barca gc`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcHeld {
    /// `results`, `unreferenced`, `metadata`, `db_copies`, `backups` or `other`.
    pub what: String,
    pub bytes: u64,
    /// Whether eviction may ever free it (`false` for the databases and backups).
    pub evictable: bool,
}

/// What an eviction frees, in [`Held`] terms.
fn held_of(e: &Eviction) -> Held {
    match e.leftover {
        Some(LeftoverKind::Unreferenced) => Held::Unreferenced,
        Some(_) => Held::Other,
        None => Held::Results,
    }
}

/// `held` after `evicted`, largest first.
fn held_after(mut held: BTreeMap<Held, u64>, evicted: &[Eviction]) -> Vec<GcHeld> {
    for e in evicted {
        if let Some(bytes) = held.get_mut(&held_of(e)) {
            *bytes = bytes.saturating_sub(e.bytes);
        }
    }
    let mut out: Vec<(Held, u64)> = held.into_iter().filter(|(_, b)| *b > 0).collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    out.into_iter()
        .map(|(what, bytes)| GcHeld {
            what: what.code().to_string(),
            bytes,
            evictable: what.evictable(),
        })
        .collect()
}

/// A file `barca gc` could not delete.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcFailure {
    pub path: String,
    pub error: String,
}

/// The result of `barca gc` (or what `--dry-run` predicts it would do).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcResult {
    pub dry_run: bool,
    /// Bytes under `.barca/` before.
    pub size_bytes: u64,
    /// Bytes subject to the cache quota; excludes recognized metadata backups.
    pub budget_before_bytes: u64,
    pub budget_after_bytes: u64,
    pub backup_bytes: u64,
    /// The limit (`null` when off: then only leftovers and superseded results are evicted).
    pub limit_bytes: Option<u64>,
    /// What eviction aims for: [`LOW_WATERMARK_PERCENT`] of the limit (`null` when off).
    pub target_bytes: Option<u64>,
    /// Bytes under `.barca/` after.
    pub after_bytes: u64,
    pub evicted_files: usize,
    pub evicted_bytes: u64,
    /// Files and bytes per tier evicted, in eviction order.
    pub tiers: Vec<GcTier>,
    /// Why only tiers 1 and 2 were considered (another run in progress), or `null`.
    pub restricted: Option<String>,
    /// Every entry, in eviction order.
    pub evicted: Vec<GcEntry>,
    /// Entries that could not be deleted (skipped).
    pub failed: Vec<GcFailure>,
    /// What holds the space left (`after_bytes`), largest first.
    pub held: Vec<GcHeld>,
    /// Protected bytes, overshoot and progress of this pass (predicted for a dry run).
    #[serde(default)]
    pub pressure: GcPressure,
    /// What the pack pass did: small results moved into pack files, and packs deleted or
    /// written again ([`packs`]).
    #[serde(default)]
    pub packs: GcPacks,
    /// What each environment's metadata DB is made of after the pass, when it was asked
    /// ([`GcOptions::metadata_tables`]); empty otherwise.
    #[serde(default)]
    pub metadata: Vec<GcMetadata>,
}

/// What one environment's metadata DB is made of (`metadata` of `barca gc --json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcMetadata {
    pub env: String,
    /// The database, relative to the project.
    pub path: String,
    /// The share of the limit the database may use: past it, `barca gc` and the check after
    /// a run clear history down to it (`[cache] metadata_max_size`).
    pub allowance_bytes: u64,
    /// The file, its log, and the pages of the file that hold nothing (only the `VACUUM` of
    /// `barca gc` gives them back).
    pub file_bytes: u64,
    pub wal_bytes: u64,
    pub free_bytes: u64,
    /// Every table, largest first: the bytes of its rows, of its indexes, and its row count.
    pub tables: Vec<barca_db::metadata_size::TableBytes>,
    /// How to make it smaller, in words.
    pub prune: String,
}

/// The sentence of [`GcMetadata::prune`].
const PRUNE: &str = "`barca gc` keeps the database within its share ([cache] \
                     metadata_max_size, by default a tenth of [cache] max_size and at most 1 GiB): \
                     past it, it clears the component records of superseded results and old run \
                     reports, then removes old results whose file is gone and old runs with their \
                     logs, and gives the freed pages back. `barca gc --max-size <size>` does it \
                     once against a smaller limit. See `barca docs disk`, \"The metadata database\".";

/// What each of `envs`' databases is made of. One that cannot be read is left out, with a
/// warning: the pass itself has succeeded.
async fn metadata_tables(project: &Project, envs: &[EnvDb], allowance: u64) -> Vec<GcMetadata> {
    let mut out = Vec::new();
    for env in envs {
        if !Path::new(&env.db_path).exists() {
            continue;
        }
        match barca_db::metadata_size::breakdown(&env.db_path).await {
            Ok(found) => out.push(GcMetadata {
                env: env.env.clone(),
                path: project_relative(project, Path::new(&env.db_path)),
                allowance_bytes: allowance,
                file_bytes: found.file_bytes,
                wal_bytes: found.wal_bytes,
                free_bytes: found.free_bytes,
                tables: found.tables,
                prune: PRUNE.to_string(),
            }),
            Err(e) => barca_model::errln!(
                "[barca] warning: gc: could not read what {} is made of: {e}",
                env.db_path
            ),
        }
    }
    out
}

/// `barca gc`: evict now, to [`LOW_WATERMARK_PERCENT`] of the limit, or with the limit off
/// every leftover and superseded result. A metadata DB that cannot be read is an error.
pub async fn gc(
    cfg: &ResolvedConfig,
    opts: &GcOptions,
    manual: ManualNodes,
) -> Result<GcResult, BarcaError> {
    gc_in(&Project::here()?, manual, Limits::of(cfg), opts).await
}

async fn gc_in(
    project: &Project,
    manual: ManualNodes,
    configured: impl Into<Limits>,
    opts: &GcOptions,
) -> Result<GcResult, BarcaError> {
    let configured = configured.into();
    let max_size = opts.max_size.unwrap_or(configured.max_size);
    let limit = max_size.resolve(&project.barca);
    let allowance = configured.metadata_allowance(&project.barca, limit);
    if matches!(max_size, MaxSize::Percent(_)) && limit.is_none() {
        return Err(BarcaError::Other(format!(
            "cannot read the size of the filesystem {} is on, so a limit of {} cannot be \
             resolved; give one in bytes (--max-size 20GB)",
            project.barca.display(),
            max_size.describe()
        )));
    }
    let mut envs = envs(project);
    if let Some(only) = &opts.env {
        envs.retain(|e| &e.env == only);
    }
    if !opts.dry_run {
        let watch = barca_db::metadata_size::Watch {
            progress: opts.progress,
            stop: opts.stop.clone(),
            held: None,
        };
        trim_metadata(project, &envs, allowance, None, false, &watch).await;
        // Ctrl-C during the metadata pass: what it cleared is kept, nothing is evicted, and
        // the next `barca gc` goes on from there.
        if opts
            .stop
            .as_ref()
            .is_some_and(|stop| stop.load(std::sync::atomic::Ordering::Relaxed))
        {
            return Err(BarcaError::Cancelled);
        }
    }
    // With a store: forget the packed local copies nothing reads any more (their results were
    // recorded again with other bytes, or their rows are gone), so that their packs are seen
    // as what they are below; and those whose pack is not on this machine (a database
    // restored from a backup another machine took), so that their results are packed again
    // once they have been fetched.
    if !opts.dry_run {
        for env in envs.iter().filter(|e| e.packing == Packing::Mirror) {
            let root = env.mirror_root();
            let pruned = with_db(&env.db_path, async |conn| {
                let failed = |e| BarcaError::Db(format!("failed to read {}: {e}", env.db_path));
                use barca_db::db::mirror_packs;
                mirror_packs::prune(conn).await.map_err(failed)?;
                for pack in mirror_packs::packs(conn, &root).await.map_err(failed)? {
                    if !Path::new(&pack).is_file() {
                        mirror_packs::remove_of_pack(conn, &root, &pack)
                            .await
                            .map_err(failed)?;
                    }
                }
                Ok(())
            })
            .await;
            if let Err(e) = pruned {
                barca_model::errln!("[barca] warning: {e}");
            }
        }
    }
    let mut packed = GcPacks::default();
    let empty = || Survey {
        total: 0,
        rows: Vec::new(),
        leftovers: Vec::new(),
        held: BTreeMap::new(),
        empty_dirs: Vec::new(),
    };
    let mut survey = if project.barca.is_dir() {
        survey(project, &envs).await?
    } else {
        empty()
    };
    let pass = packs::Pass {
        project,
        own_pin: None,
        settle: Duration::ZERO,
        deadline: None,
        duplicated: packs::duplicated(&survey.rows),
    };
    // With something to evict for space, evicting comes first: a pack is written before the
    // files it replaces are deleted, so packing needs space before it gives any back. With
    // nothing to, pack first and measure again, so that what is planned and reported is what
    // is there.
    let over = |survey: &Survey| {
        let backups = survey.held.get(&Held::Backups).copied().unwrap_or(0);
        // `barca gc` evicts down to the target, also from under the limit.
        limit.is_some_and(|limit| {
            survey
                .total
                .saturating_sub(backups)
                .saturating_sub(metadata_excess(&envs, allowance))
                > target_of(limit)
        })
    };
    let under_pressure = over(&survey);
    let pack = async |packed: &mut GcPacks, dry_run: bool| {
        let started = Instant::now();
        // Never the reason `barca gc` evicts nothing: an error is a warning and `skipped`.
        if let Err(e) =
            packs::pack_everything(&pass, &envs, configured.pack_small, dry_run, packed).await
        {
            barca_model::errln!(
                "[barca] warning: could not pack small results: {e}; left as files"
            );
            packed.skipped.get_or_insert(e.to_string());
        }
        if std::env::var_os("BARCA_TRACE_TIMING").is_some() {
            barca_model::errln!(
                "[trace] pack pass {:.1}ms",
                started.elapsed().as_secs_f64() * 1000.0
            );
        }
    };
    if project.barca.is_dir() && (opts.dry_run || !under_pressure) {
        pack(&mut packed, opts.dry_run).await;
        if !opts.dry_run && packed.packed_results > 0 {
            survey = self::survey(project, &envs).await?;
        }
    }
    if !opts.dry_run {
        prune_empty_dirs(&survey.empty_dirs);
    }
    let pinned = pinned_except(&project.root, None);
    let backup_bytes = survey.held.get(&Held::Backups).copied().unwrap_or(0);
    let budget_before_bytes = survey.total.saturating_sub(backup_bytes);
    let (mut protect, restricted) = protections(
        project,
        manual,
        &envs,
        &survey.rows,
        &Own::default(),
        &pinned,
    )
    .await;
    let goal = match limit {
        Some(limit) => Goal::DownTo {
            target: target_of(limit),
        },
        None => {
            protect.max_tier = Some(Tier::Superseded);
            Goal::Everything
        }
    };
    let plan = plan::plan(
        budget_before_bytes.saturating_sub(metadata_excess(&envs, allowance)),
        &survey.rows,
        &survey.leftovers,
        &protect,
        goal,
    );
    let mut pressure = GcPressure::planned(&plan, budget_before_bytes, restricted.clone());
    let (evicted, failed) = if opts.dry_run {
        (plan.evictions, Vec::new())
    } else {
        let done = delete(plan, &envs, None, |e| {
            pinned_except(&project.root, None).holds(e)
        })
        .await;
        // Evicting a packed result only marked its row: delete the packs nothing live names
        // now, and write again those with dead results in them (any, when this pass evicts
        // for space; mostly dead ones otherwise). Moving a live result waits while another run
        // is in progress.
        if let Err(e) = packs::reclaim(
            &pass,
            &envs,
            &packs::named_packs(&survey.rows),
            packs::Rewrite::when(restricted.is_some(), under_pressure),
            &mut packed,
        )
        .await
        {
            barca_model::errln!("[barca] warning: could not reclaim evicted packs: {e}");
        }
        (done.evicted, done.failed)
    };
    let evicted_bytes: u64 = evicted.iter().map(|e| e.bytes).sum();
    // What left the disk: the files that were deleted, and what the packs gave back. A packed
    // result that was only marked evicted is in `evicted_bytes` and not in this.
    let mut freed_bytes = if opts.dry_run {
        evicted_bytes
    } else {
        packs::loose_bytes(&evicted) + packed.reclaimed_bytes
    };
    let mut total_after = survey.total.saturating_sub(freed_bytes);
    if !opts.dry_run && under_pressure && project.barca.is_dir() {
        let before = packed.packed_results;
        pack(&mut packed, false).await;
        if packed.packed_results > before {
            // Packing changed what is on disk after it was measured: measure again.
            let walked = walk(project, true);
            total_after = walked.other + walked.artifacts;
            freed_bytes = survey.total.saturating_sub(total_after);
        }
    }
    pressure.finish(evicted.len(), evicted_bytes, limit);
    if !opts.dry_run {
        report_pressure(&pressure);
    }
    let held = held_after(survey.held, &evicted);
    if let Some(limit) = limit {
        remember(total_after, limit);
    }
    if !opts.dry_run {
        record_measurement(
            project,
            Measurement {
                size_bytes: total_after,
                backup_bytes,
            },
        );
    }
    let metadata = if opts.metadata_tables {
        metadata_tables(project, &envs, allowance).await
    } else {
        Vec::new()
    };
    Ok(GcResult {
        dry_run: opts.dry_run,
        size_bytes: survey.total,
        budget_before_bytes,
        budget_after_bytes: budget_before_bytes.saturating_sub(freed_bytes),
        backup_bytes,
        limit_bytes: limit,
        target_bytes: limit.map(target_of),
        after_bytes: total_after,
        evicted_files: evicted.len(),
        evicted_bytes,
        tiers: per_tier(&evicted)
            .into_iter()
            .map(|(tier, totals)| GcTier {
                tier: tier.code().to_string(),
                files: totals.files,
                bytes: totals.bytes,
            })
            .collect(),
        restricted,
        evicted: evicted
            .iter()
            .map(|e| GcEntry {
                tier: e.tier.code().to_string(),
                path: project_relative(project, &e.path),
                bytes: e.bytes,
                node: e.node.clone(),
            })
            .collect(),
        failed: failed
            .into_iter()
            .map(|(path, error)| GcFailure {
                path: project_relative(project, &path),
                error,
            })
            .collect(),
        held,
        pressure,
        packs: packed,
        metadata,
    })
}

fn project_relative(project: &Project, path: &Path) -> String {
    path.strip_prefix(&project.root)
        .unwrap_or(path)
        .display()
        .to_string()
}

/// Bytes under `dir` (an artifact directory), for `barca state reset` to say what stays.
pub fn bytes_under(dir: &Path) -> u64 {
    du(dir).0
}

/// Size, limit and free space, for `barca doctor`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Usage {
    pub size_bytes: u64,
    pub budget_bytes: u64,
    pub backup_bytes: u64,
    pub limit_bytes: Option<u64>,
    /// The configured limit as written (`10% of the filesystem`, `20 GB`, `off`).
    pub max_size: String,
    /// Where it came from: `BARCA_CACHE_MAX_SIZE`, `[cache] max_size` or `default`.
    pub source: String,
    pub filesystem_bytes: Option<u64>,
    pub available_bytes: Option<u64>,
}

/// Measure `.barca/` with a full walk (no eviction).
pub fn usage(cfg: &ResolvedConfig) -> Result<Usage, BarcaError> {
    let project = Project::here()?;
    let walked = walk(&project, true);
    let fs = size::filesystem(&project.barca);
    let size_bytes = walked.other + walked.artifacts;
    let backup_bytes = walked.outside.get(&Held::Backups).copied().unwrap_or(0);
    Ok(Usage {
        size_bytes,
        budget_bytes: size_bytes.saturating_sub(backup_bytes),
        backup_bytes,
        limit_bytes: cfg.cache_max_size.resolve(&project.barca),
        max_size: cfg.cache_max_size.describe(),
        source: cfg.cache_max_size_source.to_string(),
        filesystem_bytes: fs.map(|f| f.total),
        available_bytes: fs.map(|f| f.available),
    })
}

#[cfg(test)]
mod tests;
