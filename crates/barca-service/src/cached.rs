//! Read the latest completed results, independently of execution and publication.
use crate::{
    BarcaError,
    config::ResolvedConfig,
    model::{PartitionKey, PartitionSpec, PartitionValue},
};
use barca_db::db;
use barca_model::process::Until;
pub use barca_model::step_result::OutputRef;
use barca_store::transfer::{ArtifactLayout, TransferClient};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Store,
    Local,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    #[serde(default)]
    pub targets: Vec<String>,
    #[serde(default)]
    pub files: Vec<String>,
    pub tier: Tier,
    pub partition: Option<String>,
    #[serde(default)]
    pub values: bool,
    pub url_expires: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Answer {
    pub outcomes: Vec<Value>,
    /// Ordinary-get presentation counts; never part of the cached-only wire contract.
    #[serde(skip)]
    pub summaries: BTreeMap<String, usize>,
    #[serde(skip)]
    pub phases: usize,
    #[serde(skip)]
    pub lines: Vec<(crate::lines::LineWhen, String)>,
    #[serde(skip)]
    pub cache: Option<crate::results::CacheReport>,
    pub final_output: Option<Value>,
    pub path_scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<crate::envelope::ErrorEnvelope>,
}
impl Answer {
    pub fn check(&self) -> Result<(), BarcaError> {
        if self.outcomes.iter().any(|o| o["status"] == "miss") {
            Err(BarcaError::CacheMiss(self.outcomes.clone()))
        } else {
            Ok(())
        }
    }
}

/// The artifact identity selected by either latest-success or ordinary cache lookup.
struct SelectedArtifact {
    run_hash: String,
    output: OutputRef,
}

/// Literal domains can include never-run keys. Unknown domains use recorded keys, unless
/// the caller explicitly supplies their coordinates. No expression is evaluated here.
fn keys(
    dims: &HashMap<String, PartitionSpec>,
    selection: Option<&crate::selection::PartitionSelection>,
    recorded: impl Iterator<Item = PartitionKey>,
) -> Result<Vec<PartitionKey>, BarcaError> {
    if let Some(s) = selection
        && let Some(dim) = s.dimensions.keys().find(|d| !dims.contains_key(*d))
    {
        return Err(BarcaError::Usage(format!(
            "--partition: target has no dimension '{dim}'"
        )));
    }
    if let Some(exact) = selection.and_then(|s| s.exact_keys())
        && exact
            .first()
            .is_some_and(|k| dims.keys().all(|d| k.contains_key(d)))
    {
        return Ok(exact.iter().cloned().map(PartitionKey::from).collect());
    }
    if dims.is_empty() {
        return Ok(vec![PartitionKey::empty()]);
    }
    let known: Vec<_> = recorded.collect();
    let mut domains = HashMap::new();
    for (dim, spec) in dims {
        let values = match selection.and_then(|s| s.dimensions.get(dim)) {
            Some(v) => v.iter().cloned().collect(),
            None => match spec {
                PartitionSpec::Static { values } => values
                    .iter()
                    .map(|v| match v {
                        PartitionValue::Str(s) => s.clone(),
                        PartitionValue::Int(n) => n.to_string(),
                    })
                    .collect(),
                _ => known
                    .iter()
                    .filter_map(|k| k.get(dim).cloned())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            },
        };
        domains.insert(dim.clone(), values);
    }
    let mut out: Vec<_> = crate::planner::expand_partition_combos(&domains)
        .into_iter()
        .map(PartitionKey::from_iter)
        .filter(|k| selection.is_none_or(|s| s.matches(k)))
        .collect();
    // Unknown dimensions must not invent combinations not recorded unless explicitly selected.
    out.retain(|k| {
        dims.iter().all(|(d, spec)| {
            matches!(spec, PartitionSpec::Static { .. })
                || selection.is_some_and(|s| s.dimensions.contains_key(d))
                || known.iter().any(|v| v == k)
        })
    });
    if out.is_empty()
        && dims
            .values()
            .any(|s| !matches!(s, PartitionSpec::Static { .. }))
    {
        return Err(BarcaError::Usage("cached-only cannot discover this target's keys without executing code; select explicit coordinates with --partition".into()));
    }
    out.sort_by_key(PartitionKey::suffix);
    Ok(out)
}

pub async fn get(cfg: &ResolvedConfig, python: &Path, req: &Request) -> Result<Answer, BarcaError> {
    Ok(read(
        cfg,
        python,
        req,
        false,
        &[],
        &crate::freshness::RunRules::status(),
    )
    .await?
    .expect("latest read always answers")
    .0)
}

/// Ordinary get may reuse only a plan that needs no execution, under request rules.
/// None means admission must perform the ordinary get, including its error handling.
pub async fn fresh(
    cfg: &ResolvedConfig,
    python: &Path,
    req: &Request,
    batch: &[String],
    rules: &crate::freshness::RunRules,
) -> Result<Option<(Answer, crate::results::ExplainResult)>, BarcaError> {
    read(cfg, python, req, true, batch, rules).await
}

/// One read, in order: check the request, load the files, predict what a run would do, pick
/// the keys and their recorded artifacts ([`select`]), read each from this machine or the
/// store ([`Reader::read_key`]) and shape the answer. `fresh_only` is the ordinary get's
/// shortcut: it answers `None` wherever the prediction cannot prove every key cached.
async fn read(
    cfg: &ResolvedConfig,
    python: &Path,
    req: &Request,
    fresh_only: bool,
    batch: &[String],
    rules: &crate::freshness::RunRules,
) -> Result<Option<(Answer, crate::results::ExplainResult)>, BarcaError> {
    check_signing(req)?;
    let protection = barca_store::gc::pin_at("cached-read", &cfg.project_root);
    let mut cfg = cfg.clone();
    cfg.ledger = None;
    let active = crate::submitted::read_active(&cfg)?;
    let dag = if active.is_empty() {
        crate::load::build_static_dag(&req.files).await?
    } else {
        crate::submitted::load(&cfg, &req.files, &active, python, Until::done())
            .await?
            .dag
    };
    if fresh_only {
        crate::batch::BatchOverride::parse(batch)
            .map_err(BarcaError::Usage)?
            .check(&dag)
            .map_err(BarcaError::Usage)?;
    }
    let mut targets = named_targets(&dag, req)?;
    let selection = req
        .partition
        .as_deref()
        .map(crate::selection::PartitionSelection::parse)
        .transpose()
        .map_err(BarcaError::Usage)?;
    // The fresh shortcut cannot prove a dynamic target (the prediction check below
    // rejects it too). Reject before expanding its recorded domain: admission must
    // not allocate one predicted step per key merely to return None.
    if fresh_only
        && targets.iter().any(|(_, id)| {
            dag.get_node(id)
                .is_some_and(|node| has_unknown_domain(&node.decl.partitions))
        })
    {
        return Ok(None);
    }
    let read = crate::db::read_metadata(&cfg, false).await?;
    let prediction = predict(&dag, read.cfg(), req, fresh_only, selection.as_ref(), rules).await?;
    if fresh_only && !prediction.proves_all_cached(&dag) {
        return Ok(None);
    }
    if fresh_only && req.targets.is_empty() {
        let Some(target) = returned_target(&dag, &cfg, selection.as_ref()) else {
            return Ok(None);
        };
        targets = vec![target];
    }
    let pending = barca_db::pending_uploads::list(&read.cfg().db_path).await?;
    let cache = if Path::new(&read.cfg().db_path).exists() {
        Some(db::CacheReader::for_config(read.cfg()).await?)
    } else {
        None
    };
    let selected = select(
        &dag,
        targets,
        selection.as_ref(),
        cache.as_ref(),
        fresh_only,
        &prediction,
    )
    .await?;
    if fresh_only && selected.is_empty() {
        return Ok(None);
    }
    let summaries = if fresh_only && req.partition.is_none() {
        summarized_targets(&selected)
    } else {
        BTreeMap::new()
    };
    protection.nodes(selected.iter().map(|key| key.node.clone()));
    protection.run_hashes(
        selected
            .iter()
            .filter_map(|key| key.row.as_ref().map(|r| &r.run_hash)),
    );
    drop(read);
    let local_root = std::fs::canonicalize(&cfg.local_artifact_dir)
        .unwrap_or(std::env::current_dir()?.join(&cfg.local_artifact_dir));
    let layout = ArtifactLayout::new(&local_root, &cfg.artifact_root);
    let mut answer = Answer {
        outcomes: vec![],
        summaries,
        phases: prediction.phases,
        lines: lines(req, &dag, &prediction.explained),
        cache: None,
        final_output: None,
        path_scope: "local".into(),
        error: None,
    };
    // With a store: where `barca gc` packed this machine's copies (`[cache] pack_small`),
    // read for each key as it is answered.
    let packed = tokio::sync::Mutex::new(barca_store::mirror_packs::Index::new(&local_root));
    let reader = Reader {
        cfg: &cfg,
        python,
        req,
        local_root: &local_root,
        layout: &layout,
        pending: &pending,
        packed: &packed,
        cache: cache.as_ref(),
    };
    let mut values: BTreeMap<String, Vec<(Option<String>, Value)>> = BTreeMap::new();
    let mut reads = Vec::new();
    let mut selected = selected.into_iter();
    loop {
        // Artifact metadata and retained inodes are traversed independently of the report
        // limit. Explicit selections can return every key without unbounded I/O fan-out.
        let page: Vec<_> = selected.by_ref().take(128).collect();
        if page.is_empty() {
            break;
        }
        let mut rows = if fresh_only {
            let Some(rows) = proven_rows(cache.as_ref(), &page, &prediction.expected_hashes).await
            else {
                return Ok(None);
            };
            rows
        } else {
            BTreeMap::new()
        };
        protection.run_hashes(rows.values().map(|r| &r.run_hash));
        for mut key in page {
            if fresh_only {
                let display = key.key.display_id(&key.node);
                key.row = rows.remove(&display);
                key.fresh = key
                    .row
                    .as_ref()
                    .is_some_and(|r| prediction.expected_hashes.get(&display) == Some(&r.run_hash));
                if !key.fresh {
                    return Ok(None);
                }
            }
            let summarized = answer.summaries.contains_key(&key.name);
            // A summarized target shows one of its keys; the others are read and counted.
            let shown = summarized && values.contains_key(&key.name);
            match reader.read_key(&key, summarized, shown).await? {
                KeyRead::Miss(outcome) => answer.outcomes.push(outcome),
                KeyRead::Counted { stored } => reads.push(stored),
                KeyRead::Hit {
                    stored,
                    partition,
                    value,
                    outcome,
                } => {
                    reads.push(stored);
                    values.entry(key.name).or_default().push((partition, value));
                    answer.outcomes.push(outcome);
                }
            }
        }
        db::materializations::touch_read(&cfg.db_path, &reads).await;
        reads.clear();
    }
    answer.final_output = final_output(values, &answer.summaries);
    if let Err(error) = answer.check() {
        answer.error = Some(crate::envelope::ErrorEnvelope::from_barca(
            error,
            &crate::envelope::Context {
                command: "get",
                files: req.files.clone(),
            },
        ));
    }
    if fresh_only && answer.error.is_some() {
        return Ok(None);
    }
    if fresh_only {
        let own = barca_store::gc::Own {
            nodes: prediction
                .explained
                .steps
                .iter()
                .map(|s| s.id.clone())
                .collect(),
            run_hashes: prediction.expected_hashes.into_values().collect(),
            recorded: answer
                .outcomes
                .iter()
                .filter_map(|o| o["path"].as_str().map(str::to_owned))
                .collect(),
            wrote_nothing: false,
            ..Default::default()
        };
        answer.cache = barca_store::gc::after_command(
            &cfg,
            &own,
            Some(&protection),
            crate::submitted::retained_nodes::<true>,
        )
        .await;
    }
    Ok(Some((answer, prediction.explained)))
}

// ─── the request and its targets ────────────────────────────────────────────

/// What a request may ask of signed URLs.
fn check_signing(req: &Request) -> Result<(), BarcaError> {
    if req.tier == Tier::Local && req.url_expires.is_some() {
        return Err(BarcaError::Usage(
            "--cached-only=local cannot sign URLs (signing contacts the store)".into(),
        ));
    }
    if req.url_expires.is_some_and(|s| s == 0 || s > 604800) {
        return Err(BarcaError::Usage(
            "URL lifetime must be between 1 and 604800 seconds".into(),
        ));
    }
    Ok(())
}

/// The targets the request names as `(name, node id)`, or every node that is not a task.
fn named_targets(
    dag: &crate::dag::Dag,
    req: &Request,
) -> Result<Vec<(String, String)>, BarcaError> {
    let mut targets = crate::targets::resolve_targets(dag, &req.targets, "get")?;
    if targets.is_empty() {
        targets = dag
            .topo_order()
            .into_iter()
            .filter(|id| !crate::targets::is_task(dag, id))
            .map(|id| (id.to_string(), id.to_string()))
            .collect();
    }
    Ok(targets)
}

/// A dimension whose keys only running code can list.
fn has_unknown_domain(dims: &HashMap<String, PartitionSpec>) -> bool {
    dims.values()
        .any(|spec| !matches!(spec, PartitionSpec::Static { .. }))
}

/// What an ordinary get with no target returns: the plan's last step.
fn returned_target(
    dag: &crate::dag::Dag,
    cfg: &ResolvedConfig,
    selection: Option<&crate::selection::PartitionSelection>,
) -> Option<(String, String)> {
    let plan = crate::targets::plan_for_targets(
        dag,
        &[],
        &crate::planner::ResourceConfig {
            pool_size: crate::sizing::sizing_for(cfg, None).pool_size,
            concurrency_groups: HashMap::new(),
        },
        "get",
        selection,
    );
    let last = crate::planner::returned_step(&plan)?;
    let id = last.step_id.base_id().to_string();
    Some((id.clone(), id))
}

// ─── the prediction ─────────────────────────────────────────────────────────

/// What a run of the request would do, predicted without running anything.
struct Prediction {
    explained: crate::results::ExplainResult,
    /// The keys of each expanded node, and those of them a run would compute.
    members: BTreeMap<String, BTreeSet<String>>,
    will_run: BTreeMap<String, BTreeSet<String>>,
    /// The run hash each step would have.
    expected_hashes: HashMap<String, String>,
    phases: usize,
}

impl Prediction {
    /// Every predicted step is cached and has a literal domain: the fresh shortcut may answer.
    fn proves_all_cached(&self, dag: &crate::dag::Dag) -> bool {
        !(self.explained.steps.is_empty()
            || self.explained.steps.iter().any(|step| {
                step.action.as_deref() != Some(crate::step_status::StepStatus::Cached.as_str())
                    || dag.get_node(&step.id).is_none_or(|node| {
                        // A hit proves the asset is fresh, not that the destination
                        // holds it. Admission must run the publication check.
                        !node.decl.sinks.is_empty() || has_unknown_domain(&node.decl.partitions)
                    })
            }))
    }

    /// Whether the recorded result of `display` (the key `key` of node `id`) is what a run
    /// would reuse.
    fn is_fresh(&self, id: &str, key: &PartitionKey, display: &str) -> bool {
        if key.is_empty() {
            self.explained
                .steps
                .iter()
                .find(|s| s.id == id)
                .is_some_and(|s| {
                    s.action.as_deref() == Some(crate::step_status::StepStatus::Cached.as_str())
                })
        } else {
            self.members.get(id).is_some_and(|m| m.contains(display))
                && !self.will_run.get(id).is_some_and(|m| m.contains(display))
        }
    }
}

/// Predict the request. Prediction is static and has no ledger attached. Sensors' live values
/// are unknown.
async fn predict(
    dag: &crate::dag::Dag,
    cfg: &ResolvedConfig,
    req: &Request,
    fresh_only: bool,
    selection: Option<&crate::selection::PartitionSelection>,
    rules: &crate::freshness::RunRules,
) -> Result<Prediction, BarcaError> {
    let mut expected_hashes = HashMap::new();
    let mut phases = 0;
    let (mut explained, members, will_run, _) = barca_decide::predict::explain_dag_with_hashes(
        dag,
        cfg,
        &req.targets,
        crate::cache::CachePolicy::CacheAware,
        if fresh_only { "get" } else { "status" },
        if fresh_only { selection } else { None },
        rules,
        &req.files,
        Some(&mut expected_hashes),
        Some(&mut phases),
    )
    .await?;
    // A memory estimate is the dry run's (#1152): an answer served from cache reports none.
    for step in &mut explained.steps {
        step.memory = None;
    }
    Ok(Prediction {
        explained,
        members,
        will_run,
        expected_hashes,
        phases,
    })
}

// ─── the keys and their recorded artifacts ──────────────────────────────────

/// One key of one target, and the artifact recorded for it, if any.
struct Selected {
    /// The target as the request named it, and its node.
    name: String,
    node: String,
    key: PartitionKey,
    /// The recorded result is what a run would reuse.
    fresh: bool,
    row: Option<SelectedArtifact>,
}

/// Every key the request selects of each target, with its latest success. The fresh shortcut
/// reads no latest success here: [`proven_rows`] looks its artifacts up by expected run hash.
async fn select(
    dag: &crate::dag::Dag,
    targets: Vec<(String, String)>,
    selection: Option<&crate::selection::PartitionSelection>,
    cache: Option<&db::CacheReader>,
    fresh_only: bool,
    prediction: &Prediction,
) -> Result<Vec<Selected>, BarcaError> {
    let mut selected = Vec::new();
    for (name, id) in targets {
        let rows = match cache {
            Some(c) if !fresh_only => db::materializations::cached_successes(c, &id).await?,
            Some(_) => BTreeMap::new(),
            None => BTreeMap::new(),
        };
        let node = dag.get_node(&id).expect("resolved node");
        for key in keys(
            &node.decl.partitions,
            selection,
            rows.keys().map(|id| crate::StepId::parse(id).partition),
        )? {
            let display = key.display_id(&id);
            let hash_matches = rows
                .get(&display)
                .is_some_and(|row| prediction.expected_hashes.get(&display) == Some(&row.run_hash));
            let fresh = hash_matches && prediction.is_fresh(&id, &key, &display);
            selected.push(Selected {
                name: name.clone(),
                node: id.clone(),
                key,
                fresh,
                row: rows.get(&display).map(|r| SelectedArtifact {
                    run_hash: r.run_hash.clone(),
                    output: r.output.clone(),
                }),
            });
        }
    }
    Ok(selected)
}

/// The targets an ordinary get summarizes instead of listing: more keys than it lists.
fn summarized_targets(selected: &[Selected]) -> BTreeMap<String, usize> {
    let mut summaries = BTreeMap::new();
    for key in selected {
        if !key.key.is_empty() {
            *summaries.entry(key.name.clone()).or_insert(0) += 1;
        }
    }
    summaries.retain(|_, count| *count > crate::results::LISTED_KEYS);
    summaries
}

/// The fresh shortcut's artifacts for one page of keys, by the run hash each is expected to
/// have. `None` when a key has no expected hash or the cache cannot answer.
async fn proven_rows(
    cache: Option<&db::CacheReader>,
    page: &[Selected],
    expected_hashes: &HashMap<String, String>,
) -> Option<BTreeMap<String, SelectedArtifact>> {
    let ids: Vec<_> = page
        .iter()
        .map(|key| key.key.display_id(&key.node))
        .collect();
    let cache = cache?;
    let pairs: Vec<_> = ids
        .iter()
        .filter_map(|id| {
            expected_hashes
                .get(id)
                .map(|hash| (id.as_str(), hash.as_str()))
        })
        .collect();
    if pairs.len() != ids.len() {
        return None;
    }
    let outputs = cache.lookup_many(&pairs).await?;
    Some(
        pairs
            .into_iter()
            .zip(outputs)
            .filter_map(|((id, hash), output)| {
                output.map(|output| {
                    (
                        id.to_owned(),
                        SelectedArtifact {
                            run_hash: hash.to_owned(),
                            output,
                        },
                    )
                })
            })
            .collect::<BTreeMap<_, _>>(),
    )
}

// ─── the answer ─────────────────────────────────────────────────────────────

/// The lines an ordinary get prints with the answer: the tasks it skipped, the warnings and,
/// for `--agent`, a line per cached step.
fn lines(
    req: &Request,
    dag: &crate::dag::Dag,
    explained: &crate::results::ExplainResult,
) -> Vec<(crate::lines::LineWhen, String)> {
    use crate::lines::LineWhen::{Agent, Always};
    let skipped = req
        .targets
        .is_empty()
        .then(|| crate::targets::skipped_tasks_note(dag, &req.files))
        .flatten();
    skipped
        .into_iter()
        .map(|line| (Always, line))
        .chain(
            barca_compile::warnings::messages(&explained.warnings)
                .into_iter()
                .map(|line| (Always, format!("[barca] warning: {line}"))),
        )
        .chain(
            explained
                .steps
                .iter()
                .map(|s| (Agent, crate::execution::cached_step_line(dag, &s.id))),
        )
        .collect()
}

/// The value the command returns: one target's value, or a map of them by name. A partitioned
/// target is a map by key, or a count when it is summarized.
fn final_output(
    values: BTreeMap<String, Vec<(Option<String>, Value)>>,
    summaries: &BTreeMap<String, usize>,
) -> Option<Value> {
    let outputs: BTreeMap<String, Value> = values
        .into_iter()
        .map(|(name, items)| {
            let v = if let Some(count) = summaries.get(&name) {
                crate::report::pointer_output(
                    None,
                    None,
                    Some(&crate::results::KeySummary {
                        keys: *count,
                        computed: 0,
                        listed: vec![],
                    }),
                )
                .unwrap()
            } else if items.iter().any(|(k, _)| k.is_some()) {
                let entries: BTreeMap<_, _> = items
                    .into_iter()
                    .map(|(k, v)| (k.unwrap_or_default(), v))
                    .collect();
                json!(entries)
            } else {
                items
                    .into_iter()
                    .next()
                    .map(|(_, v)| v)
                    .unwrap_or(Value::Null)
            };
            (name, v)
        })
        .collect();
    if outputs.len() == 1 {
        outputs.into_values().next()
    } else {
        Some(json!(outputs))
    }
}

// ─── reading one key's artifact ─────────────────────────────────────────────

/// What reading the keys shares: the environment the artifacts are in.
struct Reader<'a> {
    cfg: &'a ResolvedConfig,
    python: &'a Path,
    req: &'a Request,
    /// This machine's artifact directory, resolved.
    local_root: &'a Path,
    layout: &'a ArtifactLayout,
    /// Uploads not finished yet: the store does not have these.
    pending: &'a [barca_db::pending_uploads::PendingUpload],
    /// With a store, the packed local copies of this machine, and the connection their
    /// places are read through.
    packed: &'a tokio::sync::Mutex<barca_store::mirror_packs::Index>,
    cache: Option<&'a db::CacheReader>,
}

/// How one key was answered.
enum KeyRead {
    /// Its outcome, `"status": "miss"`.
    Miss(Value),
    /// Read and verified, but its summarized target already shows a key.
    Counted { stored: String },
    Hit {
        stored: String,
        partition: Option<String>,
        value: Value,
        outcome: Value,
    },
}

/// What became of an artifact that is recorded but not on this machine.
enum Recovered {
    /// The store had it; it is on this machine now.
    Fetched,
    /// A miss, with its reason.
    Miss(&'static str),
}

impl Reader<'_> {
    /// Answer one key: find its artifact on this machine (fetching it from the store when it
    /// was evicted here), retain and verify the bytes, read the value or its metadata, and
    /// leave a reference the caller can open after this command ends.
    async fn read_key(
        &self,
        key: &Selected,
        summarized: bool,
        shown: bool,
    ) -> Result<KeyRead, BarcaError> {
        let node = &key.node;
        let partition = (!key.key.is_empty()).then(|| key.key.suffix());
        let miss = |reason: &str| {
            KeyRead::Miss(
                json!({"node":node,"partition":partition,"status":"miss","reason":reason}),
            )
        };
        let Some(row) = &key.row else {
            return Ok(miss("never_run"));
        };
        let stored = row.output.path.clone();
        if crate::artifact_format::format_of(&stored) != row.output.format {
            return Err(BarcaError::Other(format!(
                "cached artifact corruption: invalid format for {node}"
            )));
        }
        let absolute = self.local_file(&stored)?;
        // With a store, this machine's copy may be packed (`barca_store::mirror_packs`): it is
        // read from its pack when the pack holds the recorded bytes, and fetched from the
        // store as a file like any other copy that is not here.
        let place = match self.cache {
            Some(cache) if self.cfg.remote_artifacts() => {
                let mut packed = self.packed.lock().await;
                packed.prepare(cache.conn(), &[stored.as_str()]).await;
                packed.place(&stored, row.output.content_hash.as_deref())
            }
            _ => None,
        };
        let absolute = match place {
            Some(place) => PathBuf::from(place),
            None => absolute,
        };
        let mut source = "disk";
        // A packed result (`barca_model::packs`) is a range of its pack, which holds it or
        // does not: only a file is fetched.
        let packed = absolute.to_str().is_some_and(barca_model::packs::is_packed);
        let present = if packed {
            absolute.to_str().is_some_and(barca_model::packs::is_file)
        } else {
            is_present(&absolute)?
        };
        if !present {
            match self.recover(node, &stored, row).await? {
                Recovered::Fetched => source = "store",
                Recovered::Miss(reason) => return Ok(miss(reason)),
            }
        }
        let Some((_snapshot, path)) = self.snapshot(&absolute)? else {
            return Ok(miss("evicted"));
        };
        verify(&path, row, node)?;
        let mut output = row.output.clone();
        output.path = path.to_string_lossy().into_owned();
        let read_value = if self.req.values && !summarized {
            Some(crate::values::read_cached_value(self.python, self.cfg, &output).await?)
        } else {
            None
        };
        // Active reads stay in process-owned staging, protected regardless of duration.
        // Only the finished reference enters the ordinary cache's finite grace period.
        if shown {
            return Ok(KeyRead::Counted { stored });
        }
        let (reference, reference_path) = self.reference(&path)?;
        output.path = reference_path.to_string_lossy().into_owned();
        let mut value = read_value.unwrap_or_else(|| crate::report::artifact_metadata(&output));
        if let Some(expires) = self.req.url_expires {
            value = self.signed(&stored, &absolute, &output, expires).await?;
        }
        let _ = reference.keep();
        let mut outcome = json!({"node":node,"partition":partition,"status":"hit","run_hash":row.run_hash,
            "format":output.format,"size_bytes":output.size_bytes,"path":output.path,"fresh":key.fresh,"source":source});
        if let Some(url) = value.get("_barca_artifact").and_then(|v| v.get("url")) {
            outcome["url"] = url.clone();
        }
        Ok(KeyRead::Hit {
            stored,
            partition,
            value,
            outcome,
        })
    }

    /// Where the recorded artifact is on this machine. A path outside this environment's
    /// artifact directory is an error.
    fn local_file(&self, stored: &str) -> Result<PathBuf, BarcaError> {
        let local = if self.cfg.remote_artifacts() {
            self.layout.local_for(stored).or_else(|| {
                Path::new(stored)
                    .starts_with(self.local_root)
                    .then(|| PathBuf::from(stored))
            })
        } else {
            Some(PathBuf::from(stored))
        }
        .ok_or_else(|| {
            BarcaError::Other(format!(
                "cached artifact is outside this environment: {stored}"
            ))
        })?;
        let absolute = if local.is_absolute() {
            local
        } else {
            std::env::current_dir()?.join(local)
        };
        if !barca_model::config::local_artifact(
            &absolute.to_string_lossy(),
            &self.cfg.local_artifact_dir,
        ) {
            return Err(BarcaError::Other(format!(
                "cached artifact is outside this environment: {}",
                absolute.display()
            )));
        }
        Ok(absolute)
    }

    /// An artifact that is not on this machine: fetch it from the store when the store has
    /// it and the request allows it (`Tier::Store`).
    async fn recover(
        &self,
        node: &str,
        stored: &String,
        row: &SelectedArtifact,
    ) -> Result<Recovered, BarcaError> {
        if !(self.cfg.remote_artifacts()
            && self.layout.local_for(stored).is_some()
            && !self.pending.iter().any(|p| p.store_path == *stored))
        {
            return Ok(Recovered::Miss("evicted"));
        }
        if self.req.tier == Tier::Local {
            return Ok(Recovered::Miss("not_fetched"));
        }
        let mut transfer = TransferClient::deferred(
            self.python,
            self.cfg,
            &format!(
                "cached-{}-{}",
                std::process::id(),
                chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
            ),
        )?;
        let path = transfer.fetch(node, stored, row.output.content_hash.as_deref());
        let report = transfer
            .await_fetches(&path.into_iter().collect::<Vec<_>>())
            .await;
        transfer.shutdown().await;
        if !report.mismatched.is_empty() {
            return Err(BarcaError::Other(format!(
                "cached artifact corruption: hash mismatch for {node}"
            )));
        }
        if let Some(f) = report.failures.first() {
            if !f.missing {
                return Err(BarcaError::Other(format!(
                    "cached artifact store read failed: {}",
                    f.message
                )));
            }
            return Ok(Recovered::Miss("evicted"));
        }
        db::materializations::touch_read(&self.cfg.db_path, std::slice::from_ref(stored)).await;
        Ok(Recovered::Fetched)
    }

    /// Hard-link the completed inode before checking or reading. Atomic replacement and
    /// GC can now remove the original name without changing the bytes this call reads.
    /// `None`: the file went away first. The directory is removed when the guard drops.
    fn snapshot(
        &self,
        absolute: &Path,
    ) -> Result<Option<(tempfile::TempDir, PathBuf)>, BarcaError> {
        let staging = self
            .cfg
            .project_root
            .join(".barca/staging")
            .join(std::process::id().to_string());
        std::fs::create_dir_all(&staging)?;
        let snapshot = tempfile::Builder::new()
            .prefix("cached-")
            .tempdir_in(&staging)?;
        // A packed result's bytes are in its pack: the pack is what must be inside this
        // environment, and the range is copied out of it (a pack is never changed, and a result
        // in one is small) into a file whose name is not a range of a pack.
        let range = absolute.to_str().and_then(barca_model::packs::packed);
        let path = snapshot.path().join(match &range {
            Some(r) => format!("{}+{}{}", r.offset, r.length, r.ext).into(),
            None => absolute
                .file_name()
                .ok_or_else(|| BarcaError::Other("invalid artifact path".into()))?
                .to_os_string(),
        });
        let holder = range.map_or(absolute, |r| Path::new(r.pack));
        if let Ok(real) = holder.canonicalize()
            && !real.starts_with(self.local_root)
        {
            return Err(BarcaError::Other(
                "cached artifact resolves outside this environment".into(),
            ));
        }
        let retained = match range {
            Some(range) => range.read().and_then(|bytes| std::fs::write(&path, bytes)),
            None => retain_inode(absolute, &path),
        };
        match retained {
            Ok(()) => Ok(Some((snapshot, path))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The reference the answer names: the retained inode under `.barca/sql-cache`, where it
    /// outlives this command for the cache's grace period. Removed unless the caller keeps it.
    fn reference(&self, path: &Path) -> Result<(tempfile::TempDir, PathBuf), BarcaError> {
        let references = self.cfg.project_root.join(".barca/sql-cache");
        std::fs::create_dir_all(&references)?;
        let reference = tempfile::Builder::new()
            .prefix("cached-")
            .tempdir_in(&references)?;
        let reference_path = reference
            .path()
            .join(path.file_name().expect("artifact file name"));
        std::fs::write(
            format!("{}.version", reference_path.display()),
            b"cached-read",
        )?;
        retain_inode(path, &reference_path)?;
        Ok((reference, reference_path))
    }

    /// The artifact's pointer with a signed URL to its object in the store.
    async fn signed(
        &self,
        stored: &str,
        absolute: &Path,
        output: &OutputRef,
        expires: u64,
    ) -> Result<Value, BarcaError> {
        let signed = crate::values::sign_urls(
            self.python,
            self.cfg,
            &[crate::values::SignRequest {
                uri: stored.to_owned(),
                filename: absolute.file_name().unwrap().to_string_lossy().into_owned(),
            }],
            expires,
        )
        .await
        .remove(0)
        .map_err(|e| BarcaError::Other(format!("cached artifact signing failed: {}", e.message)))?;
        Ok(
            json!({"_barca_artifact":{"path":output.path,"format":output.format,"size_bytes":output.size_bytes,"url":signed.url,"url_expires_at":signed.expires_at}}),
        )
    }
}

/// Whether the artifact's file is on this machine. Anything there that is not a regular file
/// is an error.
fn is_present(absolute: &Path) -> Result<bool, BarcaError> {
    match std::fs::metadata(absolute) {
        Ok(m) if m.is_file() => Ok(true),
        Ok(_) => Err(BarcaError::Other(
            "cached artifact is not a regular file".into(),
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// The retained bytes are the recorded ones: a regular file of the recorded size and hash.
fn verify(path: &Path, row: &SelectedArtifact, node: &str) -> Result<(), BarcaError> {
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.len() != row.output.size_bytes {
        return Err(BarcaError::Other(format!(
            "cached artifact corruption: invalid type or size for {node}"
        )));
    }
    if let Some(hash) = &row.output.content_hash
        && crate::hash::file_sha256(path)? != *hash
    {
        return Err(BarcaError::Other(format!(
            "cached artifact corruption: hash mismatch for {node}"
        )));
    }
    Ok(())
}

/// Retain the completed inode cheaply where possible. Across mounts, copy from one open
/// handle into private staging; replacement/unlink of the source name cannot switch bytes.
fn retain_inode(source: &Path, dest: &Path) -> std::io::Result<()> {
    match std::fs::hard_link(source, dest) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::CrossesDevices => {
            let mut input = std::fs::File::open(source)?;
            if !input.metadata()?.is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "artifact is not a regular file",
                ));
            }
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(dest)?;
            std::io::copy(&mut input, &mut output)?;
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_explicit_coordinates_do_not_expand_a_cross_product() {
        let exact: Vec<_> = (0..1000).map(|i| json!({"a":i,"b":i})).collect();
        let selection =
            crate::selection::PartitionSelection::parse(&json!(exact).to_string()).unwrap();
        let dims = ["a", "b"]
            .into_iter()
            .map(|d| {
                (
                    d.into(),
                    PartitionSpec::Dynamic {
                        source_text: "must_not_execute()".into(),
                    },
                )
            })
            .collect();
        let selected = keys(&dims, Some(&selection), std::iter::empty()).unwrap();
        assert_eq!(selected.len(), 1000);
        assert!(selected.iter().all(|k| k["a"] == k["b"]));
    }
}
