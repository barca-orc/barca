//! Which stored result each step and partition key of a run resolved to, computed or taken
//! from the cache (#1387): `barca history RUN_ID --keys`.
//!
//! A run records no row for a cache hit. It records the metadata generation it opened at
//! and, once for all the runs that resolved alike, its nodes, which keys each had and the
//! keys that resolved to something other than their step's newest result then
//! (`barca_db::db::resolutions`). This joins that record to `materializations` a page of
//! step ids at a time and hands each line to the caller as it is found, so the lines of a run
//! are never all held. The run's record is: its set, decoded, and the keys of one node at a
//! time. Measured at 100,000 keys of one node, the command peaks at about 60 MiB for a warm
//! run and about 100 MiB for a run whose every key resolved to an older result.
//!
//! The rule: a run hash, artifact, content hash or computing run on a line is the one the run
//! used, or the line says it is not known.
//!
//! - `computed`, `failed`, `skipped`: the run wrote the row. Always exact.
//! - `cached`: the row the run read. Exact for a recorded run (one that succeeded, on barca
//!   0.64.0 or later, not against a server's ledger).
//! - `unknown`: the run had the key, and which result it resolved to cannot be told any
//!   more (`barca_db::db::resolutions::How::Removed`). No row is given.
//! - a run that recorded nothing lists what it computed only ([`RunLine::recorded`] false).
//! - which keys a node had is the node's keys as the run recorded them ([`NodeLine::keys`]
//!   `recorded`), or the keys the run decided, when it decided a selection (`listed`). A run
//!   that could not tell which keys a node had recorded how many (`counted`): the keys are
//!   then those with a result up to the run, counted before any is written, and when the two
//!   numbers differ every key line of the node says so ([`KeyLine::exact`] false), because a
//!   key that had left the node's partitions before the run is among them with its last
//!   result.

use barca_db::db::resolutions::{How, PAGE, Pages, Resolved};
use barca_model::BarcaError;
use barca_model::resolutions::{Set, key_of, step_id};
use serde::Serialize;

/// The first line: the run, and whether it recorded what its cached keys resolved to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunLine {
    pub run_id: String,
    pub status: String,
    /// False: the lines that follow are the steps the run computed, and no more.
    pub recorded: bool,
    /// Why not, when `recorded` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
}

/// One step or partition key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KeyLine {
    /// The step id, as `barca.materializations` has it (`p.py:daily[d1]`).
    pub node_id: String,
    /// The node, without the key.
    pub node: String,
    pub partition: Option<String>,
    /// `computed`, `cached`, `failed`, `skipped` or `unknown`.
    pub status: String,
    pub run_hash: Option<String>,
    pub artifact: Option<String>,
    pub format: Option<String>,
    pub size_bytes: Option<i64>,
    pub content_hash: Option<String>,
    /// The run that computed the result: this run for `computed`, an earlier one for `cached`.
    pub computed_by: Option<String>,
    /// When (RFC 3339, UTC).
    pub computed_at: Option<String>,
    /// False: the key is one of a node whose keys the run only counted, and another number
    /// of keys is listed, so this one may not have been a key of the run at all.
    pub exact: bool,
}

/// After a node's keys: what was listed of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeLine {
    pub node: String,
    pub partitioned: bool,
    /// How its keys are known: `single` (not partitioned), `recorded` (the run recorded
    /// which keys the node had), `listed` (the run recorded the keys it decided: a
    /// selection) or `counted` (the run recorded only how many).
    pub keys: &'static str,
    /// The keys the run had, as it counted them.
    pub expected: u64,
    /// The key lines written: the sum of the five counts below.
    pub listed: u64,
    pub computed: u64,
    pub cached: u64,
    pub skipped: u64,
    pub failed: u64,
    pub unknown: u64,
    /// Every key the run had is listed with the result it resolved to, and nothing else is.
    pub exact: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Line {
    Run(RunLine),
    Key(KeyLine),
    Node(NodeLine),
}

fn key_line(base: &str, partitioned: bool, exact: bool, resolved: Resolved) -> KeyLine {
    let status = match (resolved.how, resolved.status.as_deref()) {
        (How::Removed, _) => "unknown",
        (How::Cached, _) => barca_model::step_status::StepStatus::Cached.as_str(),
        (How::Own, Some("success")) => "computed",
        (How::Own, Some("failed")) => "failed",
        (How::Own, Some("skipped")) => "skipped",
        (How::Own, _) => "unknown",
    };
    KeyLine {
        partition: partitioned.then(|| key_of(base, &resolved.id).to_owned()),
        node: base.to_owned(),
        node_id: resolved.id,
        status: status.to_owned(),
        run_hash: resolved.run_hash.filter(|hash| !hash.is_empty()),
        artifact: resolved.artifact,
        format: resolved.format,
        size_bytes: resolved.size_bytes,
        content_hash: resolved.content_hash,
        computed_by: resolved.run_id,
        computed_at: resolved
            .created_at
            .map(|at| barca_model::time::sql_datetime_rfc3339(&at)),
        exact,
    }
}

/// Whether `--node NAME` names the node `base`: its id, or its function's name.
fn names(wanted: &str, base: &str) -> bool {
    base == wanted || base.rsplit(':').next() == Some(wanted)
}

/// One node's tally as its keys go by.
struct Tally<'a> {
    base: &'a str,
    partitioned: bool,
    /// What [`KeyLine::exact`] is for this node's keys.
    exact: bool,
    line: NodeLine,
}

impl<'a> Tally<'a> {
    fn new(base: &'a str, keys: &'static str, expected: u64) -> Self {
        let partitioned = keys != "single";
        Self {
            base,
            partitioned,
            exact: true,
            line: NodeLine {
                node: base.to_owned(),
                partitioned,
                keys,
                expected,
                listed: 0,
                computed: 0,
                cached: 0,
                skipped: 0,
                failed: 0,
                unknown: 0,
                exact: false,
            },
        }
    }

    /// The lines of `ids`, which the run had: one of them that resolved to nothing (it has
    /// no result from before the run and none of the run's) is not known.
    fn had(&mut self, ids: &[String], page: Vec<Resolved>, emit: &mut impl FnMut(Line)) {
        let mut found = page.into_iter().peekable();
        for id in ids {
            let resolved = match found.next_if(|resolved| resolved.id == *id) {
                Some(resolved) => resolved,
                None => Resolved::unknown(id.clone()),
            };
            self.key(resolved, emit);
        }
    }

    fn key(&mut self, resolved: Resolved, emit: &mut impl FnMut(Line)) {
        let line = key_line(self.base, self.partitioned, self.exact, resolved);
        let cached = barca_model::step_status::StepStatus::Cached.as_str();
        *match line.status.as_str() {
            "computed" => &mut self.line.computed,
            "skipped" => &mut self.line.skipped,
            "failed" => &mut self.line.failed,
            status if status == cached => &mut self.line.cached,
            _ => &mut self.line.unknown,
        } += 1;
        self.line.listed += 1;
        emit(Line::Key(line));
    }

    fn end(mut self, emit: &mut impl FnMut(Line)) {
        self.line.exact = self.line.listed == self.line.expected && self.line.unknown == 0;
        emit(Line::Node(self.line));
    }
}

/// Hand `emit` the lines of run `run_id`: the run, then each node's keys followed by the
/// node's line, in node and key order. `node` narrows it to one node (its id or its
/// function's name).
pub async fn visit(
    db_path: &str,
    run_id: &str,
    node: Option<&str>,
    emit: impl FnMut(Line),
) -> Result<(), BarcaError> {
    if !visit_recorded(db_path, run_id, node, emit).await? {
        return Err(BarcaError::Usage(format!(
            "run '{run_id}' was not found; use barca history --json to find a run id"
        )));
    }
    Ok(())
}

/// [`visit`] for a `run_id` that may be no run's: `false`, and nothing handed to `emit`, when
/// no run has it (`barca.resolutions` asks this of the strings of a query).
pub async fn visit_recorded(
    db_path: &str,
    run_id: &str,
    node: Option<&str>,
    mut emit: impl FnMut(Line),
) -> Result<bool, BarcaError> {
    let Some(mut pages) = Pages::open(db_path, run_id).await? else {
        return Ok(false);
    };
    // The body is not kept beside what is decoded from it.
    let set =
        match pages.run.set.take() {
            Some(body) => Some(Set::decode(&body).map_err(|e| {
                BarcaError::Db(format!("the resolutions run {run_id} recorded: {e}"))
            })?),
            None => None,
        };
    let Some(set) = set else {
        emit(Line::Run(RunLine {
            run_id: run_id.to_owned(),
            status: pages.run.status.clone(),
            recorded: false,
            reason: Some(
                if matches!(pages.run.status.as_str(), "success" | "skipped") {
                    "not_recorded"
                } else {
                    "run_not_successful"
                },
            ),
        }));
        // What the run wrote, and no more. Which nodes it had is not known, so a `node` that
        // names none of these steps is not an error: the run may have taken it from the
        // cache.
        let mut after: Option<String> = None;
        loop {
            let ids = pages.written(after.as_deref()).await?;
            let Some(last) = ids.last().cloned() else {
                break;
            };
            for resolved in pages.resolve(&ids, |_| None).await? {
                let base = barca_model::model::StepId::parse(&resolved.id)
                    .base_id()
                    .to_owned();
                if node.is_some_and(|wanted| !names(wanted, &base)) {
                    continue;
                }
                let partitioned = resolved.id.len() > base.len();
                emit(Line::Key(key_line(&base, partitioned, true, resolved)));
            }
            after = Some(last);
        }
        return Ok(true);
    };
    if let Some(wanted) = node
        && !set.nodes.keys().any(|base| names(wanted, base))
    {
        return Err(BarcaError::Usage(format!(
            "run '{run_id}' had no node '{wanted}'; barca history {run_id} --keys lists its nodes"
        )));
    }
    emit(Line::Run(RunLine {
        run_id: run_id.to_owned(),
        status: pages.run.status.clone(),
        recorded: true,
        reason: None,
    }));
    // Unpartitioned nodes are read together, a page of them at a time.
    let mut single: Vec<&str> = Vec::new();
    let flush =
        async |single: &mut Vec<&str>, emit: &mut dyn FnMut(Line)| -> Result<(), BarcaError> {
            if single.is_empty() {
                return Ok(());
            }
            let ids: Vec<String> = single.iter().map(|base| (*base).to_owned()).collect();
            let mut found = pages
                .resolve(&ids, |id| {
                    set.nodes.get(id).and_then(|n| n.selected.get("").cloned())
                })
                .await?
                .into_iter()
                .peekable();
            for (base, id) in single.drain(..).zip(&ids) {
                let mut tally = Tally::new(base, "single", 1);
                let mut emit = |line| emit(line);
                let page: Vec<Resolved> = found
                    .next_if(|resolved| resolved.id == *id)
                    .into_iter()
                    .collect();
                tally.had(std::slice::from_ref(id), page, &mut emit);
                tally.end(&mut emit);
            }
            Ok(())
        };
    for (base, entry) in &set.nodes {
        if node.is_some_and(|wanted| !names(wanted, base)) {
            continue;
        }
        if entry.listed.is_none() && entry.keys.is_none() {
            single.push(base);
            if single.len() == PAGE {
                flush(&mut single, &mut emit).await?;
            }
            continue;
        }
        flush(&mut single, &mut emit).await?;
        let selected =
            |id: &str| -> Option<String> { entry.selected.get(key_of(base, id)).cloned() };
        // The keys the run had: those of its selection, or the node's as it recorded them.
        let stored = match (&entry.listed, &entry.members) {
            (None, Some(name)) => pages.key_set(name).await?,
            _ => None,
        };
        let had = entry.listed.as_deref().or(stored.as_deref());
        match had {
            Some(keys) => {
                let mut tally = Tally::new(
                    base,
                    if entry.listed.is_some() {
                        "listed"
                    } else {
                        "recorded"
                    },
                    entry.keys.unwrap_or(keys.len() as u64),
                );
                for keys in keys.chunks(PAGE) {
                    let ids: Vec<String> =
                        keys.iter().map(|key| step_id(base, key, true)).collect();
                    tally.had(&ids, pages.resolve(&ids, selected).await?, &mut emit);
                }
                tally.end(&mut emit);
            }
            // Only a count: every key with a result up to the run, counted before any is
            // written, so that each line can say whether the node's keys are known.
            None => {
                let mut tally = Tally::new(base, "counted", entry.keys.unwrap_or(0));
                let mut listed = 0u64;
                let mut after: Option<String> = None;
                loop {
                    let ids = pages.keys_of(base, after.as_deref()).await?;
                    let Some(last) = ids.last().cloned() else {
                        break;
                    };
                    listed += pages.resolve(&ids, selected).await?.len() as u64;
                    after = Some(last);
                }
                tally.exact = listed == tally.line.expected;
                let mut after: Option<String> = None;
                loop {
                    let ids = pages.keys_of(base, after.as_deref()).await?;
                    let Some(last) = ids.last().cloned() else {
                        break;
                    };
                    for resolved in pages.resolve(&ids, selected).await? {
                        tally.key(resolved, &mut emit);
                    }
                    after = Some(last);
                }
                tally.end(&mut emit);
            }
        }
    }
    flush(&mut single, &mut emit).await?;
    Ok(true)
}
