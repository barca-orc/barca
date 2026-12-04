//! Why a run executed what it did (#925): as each phase of a run is decided, every step that is
//! not a cache hit gets the reason the engine has for it, and the run keeps one aggregate of
//! them (`barca_model::run_explain::PlanReasons`): by `(category, subject)`, how many nodes and
//! steps. It is recorded on the run's row while the run goes and with its outcome, so
//! `GET /runs/{run_id}` and `barca history RUN_ID` say why a run is a full rebuild.
//!
//! The reasons come from the decision itself (a task, a sensor, a refresh, a missing artifact)
//! or, for a step with no cache hit, from its history ([`barca_db::db::step_histories`]): no
//! success ever (never run, or new keys of a partitioned node), the last attempt at this run
//! hash failed, or what changed since the last success, the same component diff
//! `barca status` and `--dry-run` make ([`crate::changes`]). Only steps that are not cache hits
//! are looked up, so a run served from cache pays nothing.

use crate::cache::{DecideState, RunReason};
use barca_model::dag::Dag;
use barca_model::run_explain::{EXAMINED_KEYS_PER_NODE, ReasonCategory};
use std::collections::{BTreeMap, HashMap};

pub use crate::plan_tally::PlanTally;
pub(crate) use crate::plan_tally::Reason;

/// The reason a decision gives by itself, or `None` when the step simply had no cache hit
/// ([`RunReason::NotMaterialized`]) and its history says why.
pub fn of_run_reason(base: &str, reason: &RunReason) -> Option<Reason> {
    Some(match reason {
        RunReason::Task => (ReasonCategory::Task, None),
        RunReason::Sensor => (ReasonCategory::Sensor, None),
        RunReason::Refresh => (ReasonCategory::Refresh, Some(base.to_string())),
        RunReason::RefreshCascade { root } => (ReasonCategory::RefreshCascade, Some(root.clone())),
        RunReason::RefreshAll => (ReasonCategory::RefreshAll, None),
        RunReason::ArtifactMissing => (ReasonCategory::ArtifactMissing, None),
        RunReason::Evicted => (ReasonCategory::Evicted, None),
        RunReason::NotMaterialized => return None,
    })
}

/// The steps of one phase with no cache hit, whose history says why.
#[derive(Default)]
pub struct Missed {
    /// Unpartitioned steps (display ids).
    pub steps: Vec<String>,
    /// Partitioned steps: the base id, its keys that run (display ids), and whether some of
    /// its keys were cache hits.
    pub keys: Vec<(String, Vec<String>, bool)>,
}

impl Missed {
    pub(crate) fn is_empty(&self) -> bool {
        self.steps.is_empty() && self.keys.is_empty()
    }
}

/// Look up why each of `missed` had no cache hit, and add it to the run's tally.
pub async fn explain(
    cache: &crate::cache::CacheReader,
    dag: &Dag,
    state: &mut DecideState,
    missed: Missed,
) {
    if missed.is_empty() {
        return;
    }
    let started = std::time::Instant::now();
    explain_missed(cache, dag, state, missed).await;
    state.plan_tally.lookup += started.elapsed();
}

async fn explain_missed(
    cache: &crate::cache::CacheReader,
    dag: &Dag,
    state: &mut DecideState,
    missed: Missed,
) {
    let not_examined = [(ReasonCategory::NotExamined, None)];
    // A server's ledger answered the lookups: this machine's history is not the one to ask.
    if cache.ledger().is_some() {
        for id in &missed.steps {
            state
                .plan_tally
                .add(barca_model::StepId::parse(id).base_id(), &not_examined, 1);
        }
        for (base, keys, _) in &missed.keys {
            state.plan_tally.add(base, &not_examined, keys.len() as u64);
        }
        return;
    }
    let mut ids: Vec<&str> = missed.steps.iter().map(String::as_str).collect();
    for (_, keys, _) in &missed.keys {
        ids.extend(keys.iter().take(EXAMINED_KEYS_PER_NODE).map(String::as_str));
    }
    let histories = barca_db::db::step_histories(cache, &ids).await;
    let mut explainer = Explainer {
        cache,
        dag,
        state,
        definitions: HashMap::new(),
    };
    let mut add: Vec<(String, Vec<Reason>, u64)> = Vec::new();
    for id in &missed.steps {
        let reasons = explainer.reasons(id, histories.get(id), false).await;
        add.push((
            barca_model::StepId::parse(id).base_id().to_string(),
            reasons,
            1,
        ));
    }
    for (base, keys, any_cached) in &missed.keys {
        let examined = &keys[..keys.len().min(EXAMINED_KEYS_PER_NODE)];
        let succeeded = *any_cached
            || examined
                .iter()
                .any(|k| histories.get(k).is_some_and(|h| h.last_success.is_some()))
            || barca_db::db::any_key_succeeded(cache, base).await;
        // Keys with the same reasons are added together.
        let mut groups: BTreeMap<Vec<Reason>, u64> = BTreeMap::new();
        for (i, key) in examined.iter().enumerate() {
            if i % 1024 == 1023 {
                tokio::task::yield_now().await;
            }
            let reasons = explainer.reasons(key, histories.get(key), succeeded).await;
            *groups.entry(reasons).or_default() += 1;
        }
        let rest = keys.len() - examined.len();
        if rest > 0 {
            *groups.entry(not_examined.to_vec()).or_default() += rest as u64;
        }
        for (reasons, n) in groups {
            add.push((base.clone(), reasons, n));
        }
    }
    for (base, reasons, n) in add {
        state.plan_tally.add(&base, &reasons, n);
    }
}

struct Explainer<'a> {
    cache: &'a crate::cache::CacheReader,
    dag: &'a Dag,
    state: &'a DecideState,
    /// A recorded definition hash -> what differs between it and the current definition of
    /// the node (`None`: its digests are not recorded), per node.
    definitions: HashMap<(String, String), Option<Vec<String>>>,
}

impl Explainer<'_> {
    /// Why `id` had no cache hit. `node_succeeded`: for a key, whether another key of its node
    /// has a success (then a key without one is new, not never run).
    async fn reasons(
        &mut self,
        id: &str,
        history: Option<&barca_db::db::StepHistory>,
        node_succeeded: bool,
    ) -> Vec<Reason> {
        let partitioned = id.contains('[');
        let never = || {
            vec![if partitioned && node_succeeded {
                (ReasonCategory::NewKeys, None)
            } else {
                (ReasonCategory::NeverRun, None)
            }]
        };
        let Some(history) = history else {
            return never();
        };
        let current_hash = self.state.run_hashes().get(id).map(String::as_str);
        if history.latest_status == "failed" && current_hash == Some(&history.latest_run_hash) {
            return vec![(ReasonCategory::Failed, None)];
        }
        let Some(success) = &history.last_success else {
            return never();
        };
        // Recorded at this run hash and still no hit: its artifact cannot be read.
        if current_hash == Some(success.run_hash.as_str()) {
            return vec![(ReasonCategory::ArtifactMissing, None)];
        }
        let changed = match &success.components {
            Some(recorded) => self.changed(id, recorded).await,
            None => None,
        };
        match changed {
            Some(changed) if !changed.is_empty() => changed
                .into_iter()
                .map(|c| (ReasonCategory::of_component(&c), Some(c)))
                .collect(),
            _ => vec![(ReasonCategory::Changed, None)],
        }
    }

    /// What differs between the components `recorded` and `id`'s now: the definition's diffed
    /// once per recorded definition, the step's own each time.
    async fn changed(&mut self, id: &str, recorded: &str) -> Option<Vec<String>> {
        let base = barca_model::StepId::parse(id).base_id().to_string();
        let node = self.dag.get_node(&base)?;
        let mut own: BTreeMap<String, String> = serde_json::from_str(recorded).ok()?;
        let Some(definition) = own.remove(crate::changes::DEFINITION_KEY) else {
            // Recorded before 0.37.1: everything in the row.
            let current = crate::changes::step_components(self.dag, self.state, id)?;
            return crate::changes::diff(recorded, &current);
        };
        let mut changed = Vec::new();
        if definition != node.fingerprint.definition_hash {
            let key = (base, definition);
            if !self.definitions.contains_key(&key) {
                let diff = barca_db::db::definition_components(self.cache, &key.1)
                    .await
                    .map(|old| {
                        let current: BTreeMap<String, String> =
                            node.fingerprint.components.iter().cloned().collect();
                        crate::changes::diff(&old, &current).unwrap_or_default()
                    });
                self.definitions.insert(key.clone(), diff);
            }
            changed.extend(self.definitions[&key].clone()?);
        }
        let current = crate::changes::own_components(self.dag, self.state, id)?;
        let own = serde_json::to_string(&own).ok()?;
        changed.extend(crate::changes::diff(&own, &current).unwrap_or_default());
        changed.sort_by_key(|key| (crate::changes::rank(key), key.clone()));
        changed.dedup();
        Some(changed)
    }
}
