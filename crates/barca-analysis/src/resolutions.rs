//! Which stored result each step and partition key of a run resolved to, computed or taken
//! from the cache (#1387): `barca history RUN_ID --keys` and `barca.resolutions`.
//!
//! A run records no row for a cache hit. It records the metadata generation it opened at
//! and, once for all the runs that resolved alike, its nodes and the keys that resolved to
//! something other than their step's newest result then (`barca_db::db::resolutions`). This
//! joins that record to `materializations` a page of step ids at a time and hands each line
//! to the caller as it is found, so the keys of a run are never all held.
//!
//! What it says, and when it is exact:
//!
//! - `computed`, `failed`, `skipped`: the run wrote the row. Always exact.
//! - `cached`: the row the run read. Exact for a recorded run (one that succeeded, on barca
//!   0.64 or later, not against a server's ledger).
//! - `unknown`: the run read a result from the cache, and the metadata trim has since deleted
//!   a result of that step, so the row left is not known to be the one. No row is given.
//! - a run that recorded nothing lists what it computed only ([`RunLine::recorded`] false).
//! - which keys a node had is the keys the run decided, when it decided a selection
//!   ([`NodeLine::keys`] `listed`), and otherwise every key with a result up to the run,
//!   checked against the number the run counted ([`NodeLine::exact`]): a key that had left
//!   the node's partitions before the run still has its old result, and is listed with it.

use barca_db::db::resolutions::{How, PAGE, Pages, Resolved};
use barca_model::BarcaError;
use barca_model::resolutions::{Node, Set, key_of, step_id};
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
}

/// After a node's keys: what was listed of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeLine {
    pub node: String,
    pub partitioned: bool,
    /// How its keys are known: `single` (not partitioned), `listed` (the run recorded each)
    /// or `counted` (the run recorded how many).
    pub keys: &'static str,
    /// The keys the run had, as it counted or listed them.
    pub expected: u64,
    pub listed: u64,
    pub computed: u64,
    pub cached: u64,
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

fn key_line(base: &str, partitioned: bool, resolved: Resolved) -> KeyLine {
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
    line: NodeLine,
}

impl<'a> Tally<'a> {
    fn new(base: &'a str, node: &Node) -> Self {
        let (keys, expected) = match (&node.listed, node.keys) {
            (Some(listed), _) => ("listed", listed.len() as u64),
            (None, Some(keys)) => ("counted", keys),
            (None, None) => ("single", 1),
        };
        let partitioned = keys != "single";
        Self {
            base,
            partitioned,
            line: NodeLine {
                node: base.to_owned(),
                partitioned,
                keys,
                expected,
                listed: 0,
                computed: 0,
                cached: 0,
                unknown: 0,
                exact: false,
            },
        }
    }

    fn page(&mut self, page: Vec<Resolved>, emit: &mut impl FnMut(Line)) {
        for resolved in page {
            match resolved.how {
                How::Cached => self.line.cached += 1,
                How::Removed => self.line.unknown += 1,
                How::Own => self.line.computed += 1,
            }
            let line = key_line(self.base, self.partitioned, resolved);
            self.line.listed += 1;
            emit(Line::Key(line));
        }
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
    mut emit: impl FnMut(Line),
) -> Result<(), BarcaError> {
    let Some(pages) = Pages::open(db_path, run_id).await? else {
        return Err(BarcaError::Usage(format!(
            "run '{run_id}' was not found; use barca history --json to find a run id"
        )));
    };
    let set =
        match &pages.run.set {
            Some(body) => Some(Set::decode(body).map_err(|e| {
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
        // What the run wrote, and no more.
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
                emit(Line::Key(key_line(&base, partitioned, resolved)));
            }
            after = Some(last);
        }
        return Ok(());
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
    let mut single: Vec<(&str, &Node)> = Vec::new();
    let flush = async |single: &mut Vec<(&str, &Node)>,
                       emit: &mut dyn FnMut(Line)|
           -> Result<(), BarcaError> {
        if single.is_empty() {
            return Ok(());
        }
        let ids: Vec<String> = single.iter().map(|(base, _)| (*base).to_owned()).collect();
        let mut found = pages
            .resolve(&ids, |id| {
                set.nodes.get(id).and_then(|n| n.selected.get("").cloned())
            })
            .await?
            .into_iter()
            .peekable();
        for (base, node) in single.drain(..) {
            let mut tally = Tally::new(base, node);
            let mut emit = |line| emit(line);
            if found.peek().is_some_and(|resolved| resolved.id == base) {
                tally.page(vec![found.next().expect("peeked")], &mut emit);
            }
            tally.end(&mut emit);
        }
        Ok(())
    };
    for (base, entry) in &set.nodes {
        if node.is_some_and(|wanted| !names(wanted, base)) {
            continue;
        }
        if entry.listed.is_none() && entry.keys.is_none() {
            single.push((base, entry));
            if single.len() == PAGE {
                flush(&mut single, &mut emit).await?;
            }
            continue;
        }
        flush(&mut single, &mut emit).await?;
        let selected =
            |id: &str| -> Option<String> { entry.selected.get(key_of(base, id)).cloned() };
        let mut tally = Tally::new(base, entry);
        match &entry.listed {
            Some(keys) => {
                for keys in keys.chunks(PAGE) {
                    let ids: Vec<String> =
                        keys.iter().map(|key| step_id(base, key, true)).collect();
                    tally.page(pages.resolve(&ids, selected).await?, &mut emit);
                }
            }
            None => {
                let mut after: Option<String> = None;
                loop {
                    let ids = pages.keys_of(base, after.as_deref()).await?;
                    let Some(last) = ids.last().cloned() else {
                        break;
                    };
                    tally.page(pages.resolve(&ids, selected).await?, &mut emit);
                    after = Some(last);
                }
            }
        }
        tally.end(&mut emit);
    }
    flush(&mut single, &mut emit).await?;
    Ok(())
}
