//! Measured-cost estimation and adaptive batch sizing.
//!
//! Barca never introspects task cost at plan time (static analysis only), so
//! the dispatcher *measures* it instead: workers self-time every task, the
//! coordinator folds observations into an EWMA per node, and the estimate
//! drives how many tasks a worker leases per pull (`K`).
//!
//! Every batch-sizing decision trades between exactly two goals:
//! 1. **Keep all workers fed** — enough batches that nobody idles → small `K`.
//! 2. **Amortize per-pull coordination cost** — comm negligible vs. work → large `K`.
//!
//! The one irreducible heuristic is the cold-start default (a never-run node's
//! cost genuinely isn't known yet). It is deliberately high (30s): over-estimating
//! cost yields `K = 1` and mild extra comm overhead (cheap error), while
//! under-estimating over-batches secretly-heavy tasks onto one worker and
//! tail-blocks the run (catastrophic error). The first completed tasks decay
//! the estimate, so the cold price is paid once per node — and persisting the
//! EWMA across runs (see `db::cost_estimates_for`) means once *ever*.

use std::collections::HashMap;

/// Cold-start estimate for a never-run node, in seconds. Calibrated to
/// ~30s-partition data processing; deliberately safe (see module docs).
pub(crate) const COLD_START_SECONDS: f64 = 30.0;

/// Fixed per-pull coordination cost, in seconds. Covers the UDS round-trip +
/// JSON framing for one batch assignment. The queue carries artifact
/// references (not payloads), so this is genuinely fixed — which is what makes
/// batching able to amortize it. Overridable via `BARCA_COMM_COST_SECONDS`.
pub(crate) const DEFAULT_COMM_COST_SECONDS: f64 = 0.005;

/// Target ratio of comm cost to work per batch: 1%, not 0.1%. Going from
/// 50%→5% comm is a 10× win; 5%→0.1% recovers ~5% more throughput but demands
/// 10× bigger batches, which costs 10× worse load balance and tail latency.
pub(crate) const TARGET_COMM_RATIO: f64 = 0.01;

/// Batches each worker should see over a run — enough for balance and
/// natural work-stealing (a fast worker just pulls again sooner).
pub(crate) const CHUNKS_PER_WORKER: usize = 3;

/// A workload whose *total* estimated cost is below this is trivial: comm
/// amortization wins outright and parallelism is moot.
const TRIVIAL_TOTAL_SECONDS: f64 = 1.0;

/// EWMA weight for observations that raise the estimate. "It got slower" is
/// urgent — shrink K now to stop over-batching.
const ALPHA_RISE: f64 = 0.5;

/// EWMA weight for observations that lower the estimate. "It got faster" is
/// good news — confirm it over a few observations before trusting it.
const ALPHA_FALL: f64 = 0.25;

/// An estimate may drop at most this factor per observation (fall slow).
const FLOOR_FACTOR: f64 = 0.7;

/// What a memory estimate keeps of itself per observation of a lower peak (#1152). A higher
/// peak replaces the estimate at once; a lower one lowers it by at most a tenth, so one small
/// run does not erase a known peak, and a peak that is not seen again halves in about seven
/// observations instead of being kept for ever as the high-water mark is.
pub(crate) const MEMORY_DECAY: f64 = 0.9;

pub use barca_model::node_estimate::NodeEstimate;

/// Measured-cost model: per-node estimates with a three-tier prior, updated
/// on every task completion, driving the batch-pull size `K`.
///
/// Wall time (not CPU time) drives `K`: batch sizing exists to keep workers
/// *occupied*, and a worker blocked on I/O is exactly as occupied as one
/// burning CPU. CPU time rides along as history; the peak RSS feeds the memory estimate
/// ([`CostModel::memory_estimate`]) that a memory budget admits steps by (#1152).
pub struct CostModel {
    /// Exact node id (including partition suffix) → estimate.
    per_node: HashMap<String, NodeEstimate>,
    /// Base node id → estimate over all its partitions. Lets an unseen
    /// partition key inherit the typical cost of its siblings.
    per_base: HashMap<String, NodeEstimate>,
    comm_cost_seconds: f64,
    /// Nodes observed this run: the only estimates that can differ from what was seeded.
    observed: std::collections::HashSet<String>,
    observed_bases: std::collections::HashSet<String>,
}

impl CostModel {
    pub fn new() -> Self {
        let comm_cost_seconds = std::env::var("BARCA_COMM_COST_SECONDS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .unwrap_or(DEFAULT_COMM_COST_SECONDS);
        Self {
            per_node: HashMap::new(),
            per_base: HashMap::new(),
            comm_cost_seconds,
            observed: Default::default(),
            observed_bases: Default::default(),
        }
    }

    /// Seed the model from persisted estimates (run start). Base-tier
    /// estimates are rebuilt as the median of the seeded node estimates so a
    /// new partition inherits sibling history immediately.
    pub fn seed(&mut self, persisted: impl IntoIterator<Item = (String, NodeEstimate)>) {
        let mut by_base: HashMap<String, Vec<NodeEstimate>> = HashMap::new();
        let mut explicit_bases = std::collections::HashSet::new();
        for (node_id, est) in persisted {
            let base = barca_model::StepId::parse(&node_id).base_id().to_string();
            if node_id == base {
                explicit_bases.insert(base.clone());
                self.per_base.insert(base.clone(), est);
            }
            by_base.entry(base).or_default().push(est);
            self.per_node.insert(node_id, est);
        }
        for (base, ests) in by_base {
            if explicit_bases.contains(&base) {
                continue;
            }
            let mut vals: Vec<f64> = ests.iter().map(|e| e.estimate_seconds).collect();
            vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let median = vals[vals.len() / 2];
            // Memory: the largest of the keys' estimates, not their median. A key's memory
            // prior is a reservation, and the cautious error is to reserve too much.
            let memory = ests.iter().max_by_key(|e| e.memory_bytes);
            self.per_base.insert(
                base,
                NodeEstimate {
                    estimate_seconds: median,
                    samples: vals.len() as u64,
                    memory_bytes: memory.map_or(0, |e| e.memory_bytes),
                    memory_samples: ests.iter().map(|e| e.memory_samples).sum(),
                    ..NodeEstimate::default()
                },
            );
        }
    }

    /// Exact history is loaded only for keys that are about to execute.
    pub fn seed_exact(&mut self, persisted: impl IntoIterator<Item = (String, NodeEstimate)>) {
        self.per_node.extend(persisted);
    }

    /// Three-tier prior: exact-node history → node-level (sibling-partition)
    /// history → cold-start default.
    pub(crate) fn estimate(&self, node_id: &str) -> f64 {
        if let Some(e) = self.per_node.get(node_id) {
            return e.estimate_seconds;
        }
        let base = barca_model::StepId::parse(node_id).base_id().to_string();
        if let Some(e) = self.per_base.get(&base) {
            return e.estimate_seconds;
        }
        COLD_START_SECONDS
    }

    /// The memory `node_id` is expected to take (#1152): its own recorded peaks, else those
    /// of its node's other partition keys. `None` when no peak of either is known: such a
    /// step reserves nothing against a memory budget.
    pub fn memory_estimate(
        &self,
        node_id: &str,
    ) -> Option<barca_model::node_estimate::MemoryEstimate> {
        use barca_model::node_estimate::MemorySource;
        if let Some(m) = self
            .per_node
            .get(node_id)
            .and_then(|e| e.memory(MemorySource::Node))
        {
            return Some(m);
        }
        let step = barca_model::StepId::parse(node_id);
        let base = step.base_id();
        let source = if base == node_id {
            MemorySource::Node
        } else {
            MemorySource::Siblings
        };
        self.per_base.get(base).and_then(|e| e.memory(source))
    }

    /// [`Self::memory_estimate`] in bytes, 0 when there is none.
    #[cfg(test)]
    pub(crate) fn memory_bytes(&self, node_id: &str) -> u64 {
        self.memory_estimate(node_id).map_or(0, |m| m.bytes)
    }

    /// Fold one completed task's measurements into the running estimates.
    /// Called on every completion, so `K` for the *next* pull already reflects
    /// this task — the first wave of a cold run is the probe. `rss_bytes` is the step's own
    /// peak, `None` (or 0) where it is not known.
    pub fn observe(
        &mut self,
        node_id: &str,
        wall_seconds: f64,
        cpu_seconds: f64,
        rss_bytes: Option<u64>,
    ) {
        let wall = wall_seconds.max(0.0);
        let base = barca_model::StepId::parse(node_id).base_id().to_string();
        self.observed.insert(node_id.to_string());
        self.observed_bases.insert(base.clone());
        Self::fold(
            self.per_node.entry(node_id.to_string()),
            wall,
            cpu_seconds,
            rss_bytes,
        );
        Self::fold(self.per_base.entry(base), wall, cpu_seconds, rss_bytes);
    }

    fn fold(
        entry: std::collections::hash_map::Entry<'_, String, NodeEstimate>,
        wall: f64,
        cpu: f64,
        rss: Option<u64>,
    ) {
        let peak = rss.filter(|&b| b > 0);
        entry
            .and_modify(|e| {
                let prev = e.estimate_seconds;
                let new = if wall > prev {
                    // Rise fast: over-batching is the catastrophic error.
                    ALPHA_RISE * wall + (1.0 - ALPHA_RISE) * prev
                } else {
                    // Fall slow: confirm speedups before shrinking, and never
                    // drop more than (1 - FLOOR_FACTOR) per observation.
                    (ALPHA_FALL * wall + (1.0 - ALPHA_FALL) * prev).max(prev * FLOOR_FACTOR)
                };
                e.estimate_seconds = new;
                e.cpu_seconds = cpu;
                if let Some(peak) = peak {
                    e.max_rss_bytes = e.max_rss_bytes.max(peak);
                    e.memory_bytes = fold_memory(e.memory_bytes, e.memory_samples, peak);
                    e.memory_samples += 1;
                }
                e.samples += 1;
            })
            .or_insert(NodeEstimate {
                estimate_seconds: wall,
                cpu_seconds: cpu,
                max_rss_bytes: peak.unwrap_or(0),
                samples: 1,
                memory_bytes: peak.unwrap_or(0),
                memory_samples: u64::from(peak.is_some()),
            });
    }

    #[cfg(test)]
    /// How many tasks a worker should lease in one pull.
    ///
    /// ```text
    /// floor   = ceil(comm_cost / (per_task_cost × target_ratio))   # goal 2: amortize comm
    /// ceiling = max(1, remaining / (workers × chunks_per_worker))  # goal 1: keep workers fed
    /// K       = clamp(floor, ceiling)
    /// ```
    ///
    /// `remaining_tasks` is the *pull-eligible* pool (ready items) — work
    /// blocked on upstreams can't be pulled this wave and must not let one
    /// worker drain the whole ready queue.
    ///
    /// When the goals conflict (`floor > ceiling`), total workload breaks the
    /// tie: a trivial workload collapses toward sequential (comm-amortized);
    /// a large one favors the ceiling (balance beats shaving comm).
    ///
    /// A heavy node (≥ ~0.5s/task at the default comm cost) computes
    /// `floor = 1`, so heavy work is pulled one-at-a-time, fully parallel —
    /// the batching machinery stays dormant and only wakes for light nodes.
    pub(crate) fn batch_size(
        &self,
        node_id: &str,
        remaining_tasks: usize,
        workers: usize,
    ) -> usize {
        self.batch_size_with_backlog(node_id, remaining_tasks, 0, workers)
    }

    /// [`Self::batch_size`], with `backlog` more tasks of the run beside the ready ones: those
    /// waiting (on upstreams, or later in their stream) and those already dispatched. They
    /// count toward whether the workload is trivial, never toward the ceiling: 16 ready heads
    /// of streams 31 steps long are not a trivial 16 steps to pack into two pulls, which left
    /// most of the pool idle while each pull ran its steps in turn (#560), and neither are the
    /// last 19 ready steps of 500 (#1253).
    pub(crate) fn batch_size_with_backlog(
        &self,
        node_id: &str,
        remaining_tasks: usize,
        backlog: usize,
        workers: usize,
    ) -> usize {
        if remaining_tasks == 0 {
            return 0;
        }
        let per_task = self.estimate(node_id).max(1e-6);
        let workers = workers.max(1);

        let floor = (self.comm_cost_seconds / (per_task * TARGET_COMM_RATIO)).ceil() as usize;
        let floor = floor.max(1);
        let ceiling = (remaining_tasks / (workers * CHUNKS_PER_WORKER)).max(1);

        let k = if floor <= ceiling {
            floor
        } else {
            let total_cost = per_task * (remaining_tasks + backlog) as f64;
            if total_cost < TRIVIAL_TOTAL_SECONDS {
                // Trivial workload: parallelism is moot — collapse to ~2 pulls.
                remaining_tasks.div_ceil(2)
            } else {
                ceiling
            }
        };
        k.min(remaining_tasks)
    }

    /// Hand finished partition-key observations to the recorder. In-flight keys retain
    /// exact priors for retries; aggregate sibling priors remain available for new keys.
    /// A later recompute seeds its exact history from storage before admission.
    pub fn take_finished(
        &mut self,
        ids: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Vec<(String, NodeEstimate)> {
        let mut out = Vec::new();
        for id in ids {
            let id = id.as_ref();
            if barca_model::StepId::parse(id).partition.is_empty() {
                continue;
            }
            let changed = self.observed.remove(id);
            if let Some((id, estimate)) = self.per_node.remove_entry(id)
                && changed
            {
                out.push((id, estimate));
            }
        }
        out
    }

    /// Keep exact histories on disk, with one aggregate prior per changed logical node.
    pub fn persistence_snapshot(&self) -> impl Iterator<Item = (&String, &NodeEstimate)> {
        self.snapshot()
            .filter(|(id, _)| !self.observed_bases.contains(*id))
            .chain(self.base_snapshot())
    }

    /// Persist one scheduling prior per logical node, independent of partition count.
    pub(crate) fn base_snapshot(&self) -> impl Iterator<Item = (&String, &NodeEstimate)> {
        self.per_base
            .iter()
            .filter(|(base, _)| self.observed_bases.contains(*base))
    }

    /// Snapshot the exact-node estimates this run changed, for run-end persistence. A seeded
    /// estimate no step updated is already in the database as it is: writing it again was one
    /// upsert per node on every run, cached ones included (#560).
    pub fn snapshot(&self) -> impl Iterator<Item = (&String, &NodeEstimate)> {
        self.per_node
            .iter()
            .filter(|(node_id, _)| self.observed.contains(*node_id))
    }
}

/// The memory estimate after a peak of `peak` bytes is observed: the peak when it is higher
/// (or the first known), else the estimate lowered by at most [`MEMORY_DECAY`].
pub(crate) fn fold_memory(estimate: u64, samples: u64, peak: u64) -> u64 {
    if samples == 0 || peak >= estimate {
        return peak;
    }
    let decayed = (estimate as f64 * MEMORY_DECAY) as u64;
    decayed.max(peak)
}

impl Default for CostModel {
    fn default() -> Self {
        Self::new()
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn model() -> CostModel {
        CostModel {
            per_node: HashMap::new(),
            per_base: HashMap::new(),
            comm_cost_seconds: DEFAULT_COMM_COST_SECONDS,
            observed: Default::default(),
            observed_bases: Default::default(),
        }
    }

    #[test]
    fn finished_exact_estimates_leave_the_model_but_keep_sibling_priors() {
        let mut m = model();
        m.observe("f.py:p[k=a]", 2.0, 1.0, Some(900));
        m.observe("f.py:p[k=b]", 1.0, 0.5, Some(800));
        let prior = m.memory_estimate("f.py:p[k=new]").unwrap();
        let finished = m.take_finished(["f.py:p[k=a]"]);
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].0, "f.py:p[k=a]");
        assert_eq!(finished[0].1.memory_bytes, 900);
        assert!(!m.per_node.contains_key("f.py:p[k=a]"));
        assert!(m.per_node.contains_key("f.py:p[k=b]"));
        assert_eq!(m.memory_estimate("f.py:p[k=new]").unwrap(), prior);
        assert_eq!(m.snapshot().count(), 1);
        // A later recovery restores exact history before admitting the key again.
        m.seed_exact(finished);
        assert_eq!(m.memory_estimate("f.py:p[k=a]").unwrap().bytes, 900);
    }

    #[test]
    fn cold_node_uses_default() {
        let m = model();
        assert_eq!(m.estimate("f.py:never_run"), COLD_START_SECONDS);
    }

    #[test]
    fn cold_default_forces_k_of_one() {
        // The probe wave: heavy default → K = 1, fully parallel, no over-batch risk.
        let m = model();
        assert_eq!(m.batch_size("f.py:never_run", 500, 8), 1);
    }

    #[test]
    fn observation_creates_exact_estimate() {
        let mut m = model();
        m.observe("f.py:fetch[t=A]", 0.2, 0.15, Some(1024));
        assert!((m.estimate("f.py:fetch[t=A]") - 0.2).abs() < 1e-9);
    }

    #[test]
    fn unseen_partition_inherits_sibling_cost() {
        // The node-tier prior: a new ticker inherits the typical cost of its
        // siblings instead of paying the 30s cold default.
        let mut m = model();
        m.observe("f.py:fetch[t=A]", 0.2, 0.1, None);
        m.observe("f.py:fetch[t=B]", 0.3, 0.1, None);
        let est = m.estimate("f.py:fetch[t=C]");
        assert!(est < 1.0, "sibling prior should apply, got {est}");
    }

    #[test]
    fn estimate_rises_fast() {
        let mut m = model();
        m.observe("f.py:a", 1.0, 1.0, None);
        m.observe("f.py:a", 10.0, 10.0, None);
        // ALPHA_RISE = 0.5 → 0.5*10 + 0.5*1 = 5.5
        assert!((m.estimate("f.py:a") - 5.5).abs() < 1e-9);
    }

    #[test]
    fn estimate_falls_slow() {
        let mut m = model();
        m.observe("f.py:a", 10.0, 10.0, None);
        m.observe("f.py:a", 0.01, 0.01, None);
        // EWMA would give 0.25*0.01 + 0.75*10 = 7.5, floor allows ≥ 7.0.
        let est = m.estimate("f.py:a");
        assert!(est >= 10.0 * FLOOR_FACTOR - 1e-9, "dropped too fast: {est}");
        // Repeated fast observations keep decaying it.
        for _ in 0..30 {
            m.observe("f.py:a", 0.01, 0.01, None);
        }
        assert!(m.estimate("f.py:a") < 0.1);
    }

    #[test]
    fn heavy_tasks_pull_one_at_a_time() {
        let mut m = model();
        m.observe("f.py:heavy", 30.0, 29.0, None);
        // comm is ~0.002% of one task's work — batching stays dormant.
        assert_eq!(m.batch_size("f.py:heavy", 100, 8), 1);
    }

    #[test]
    fn tiny_tasks_batch_up_to_balance_ceiling() {
        let mut m = model();
        // 1ms tasks: floor = ceil(0.005 / (0.001 * 0.01)) = 500.
        for _ in 0..40 {
            m.observe("f.py:tiny", 0.001, 0.001, None);
        }
        // Large workload (5000 × 1ms = 5s total, not trivial): favor the
        // ceiling = 5000 / (8 × 3) = 208.
        let k = m.batch_size("f.py:tiny", 5000, 8);
        assert_eq!(k, 5000 / (8 * CHUNKS_PER_WORKER));
    }

    #[test]
    fn trivial_workload_collapses_to_sequential() {
        let mut m = model();
        for _ in 0..40 {
            m.observe("f.py:tiny", 0.001, 0.001, None);
        }
        // 100 × 1ms = 0.1s total → trivial → ~2 pulls drain it.
        let k = m.batch_size("f.py:tiny", 100, 8);
        assert_eq!(k, 50);
    }

    #[test]
    fn moderate_tasks_amortize_comm_at_floor() {
        let mut m = model();
        // 100ms tasks: floor = ceil(0.005 / (0.1 * 0.01)) = 5.
        for _ in 0..40 {
            m.observe("f.py:mid", 0.1, 0.1, None);
        }
        let k = m.batch_size("f.py:mid", 1000, 8);
        assert_eq!(k, 5);
    }

    #[test]
    fn k_never_exceeds_remaining() {
        let mut m = model();
        for _ in 0..40 {
            m.observe("f.py:tiny", 0.001, 0.001, None);
        }
        assert_eq!(m.batch_size("f.py:tiny", 3, 8), 2); // trivial → div_ceil(3,2)
        assert_eq!(m.batch_size("f.py:tiny", 0, 8), 0);
    }

    #[test]
    fn seed_rebuilds_base_tier_from_median() {
        let mut m = model();
        let est = |s: f64| NodeEstimate {
            estimate_seconds: s,
            cpu_seconds: 0.0,
            max_rss_bytes: 0,
            samples: 5,
            ..NodeEstimate::default()
        };
        m.seed(vec![
            ("f.py:fetch[t=A]".to_string(), est(0.1)),
            ("f.py:fetch[t=B]".to_string(), est(0.2)),
            ("f.py:fetch[t=C]".to_string(), est(9.0)),
        ]);
        // Seen partition: exact tier.
        assert!((m.estimate("f.py:fetch[t=A]") - 0.1).abs() < 1e-9);
        // Unseen partition: median of siblings (0.2), robust to the outlier.
        assert!((m.estimate("f.py:fetch[t=D]") - 0.2).abs() < 1e-9);
    }

    #[test]
    fn probe_then_size_loop_converges_within_run() {
        // Simulates the first run of a light node: cold default → K=1 probe →
        // adaptively batched from pull two.
        let mut m = model();
        assert_eq!(m.batch_size("f.py:light", 1000, 8), 1);
        m.observe("f.py:light", 0.002, 0.002, None);
        let k_after_probe = m.batch_size("f.py:light", 992, 8);
        assert!(
            k_after_probe > 1,
            "estimate should decay after probe, got K={k_after_probe}"
        );
    }

    /// #560: ready heads of long streams are not a trivial workload.
    #[test]
    fn work_waiting_behind_the_ready_steps_is_not_trivial() {
        let mut m = model();
        m.observe("f.py:a", 0.05, 0.05, None);
        // 16 ready steps of 50 ms: 0.8 s in all, trivial, packed into two pulls.
        assert_eq!(m.batch_size("f.py:a", 16, 16), 8);
        // The same 16 at the heads of streams holding 484 more: one at a time.
        assert_eq!(m.batch_size_with_backlog("f.py:a", 16, 484, 16), 1);
    }

    #[test]
    fn rss_high_water_mark_is_kept() {
        let mut m = model();
        m.observe("f.py:a", 1.0, 1.0, Some(500));
        m.observe("f.py:a", 1.0, 1.0, Some(100));
        let (_, e) = m.snapshot().next().unwrap();
        assert_eq!(e.max_rss_bytes, 500);
        assert_eq!(e.samples, 2);
    }

    /// #560: a seeded estimate that no step of the run updated is not written back.
    #[test]
    fn the_snapshot_holds_only_what_this_run_observed() {
        let mut m = model();
        let seeded = NodeEstimate {
            estimate_seconds: 1.0,
            cpu_seconds: 1.0,
            max_rss_bytes: 0,
            samples: 3,
            ..NodeEstimate::default()
        };
        m.seed([
            ("f.py:a".to_string(), seeded),
            ("f.py:b".to_string(), seeded),
        ]);
        assert_eq!(m.snapshot().count(), 0);
        m.observe("f.py:b", 2.0, 2.0, None);
        let ids: Vec<&String> = m.snapshot().map(|(id, _)| id).collect();
        assert_eq!(ids, ["f.py:b"]);
    }
    #[test]
    fn base_priors_are_bounded_by_logical_nodes_and_keep_their_history() {
        let mut m = model();
        for i in 0..1000 {
            m.observe(&format!("p.py:a[k={i}]"), 0.1, 0.05, Some(100));
        }
        let persisted: Vec<_> = m.base_snapshot().map(|(k, v)| (k.clone(), *v)).collect();
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted[0].0, "p.py:a");
        assert_eq!(persisted[0].1.samples, 1000);
        let mut warm = model();
        warm.seed(persisted);
        assert!((warm.estimate("p.py:a[k=new]") - 0.1).abs() < 1e-9);
        warm.observe("p.py:a[k=new]", 0.2, 0.1, Some(100));
        assert_eq!(warm.base_snapshot().next().unwrap().1.samples, 1001);
    }

    // Memory estimates (#1152).

    #[test]
    fn a_node_with_no_known_peak_has_no_memory_estimate() {
        let mut m = model();
        assert_eq!(m.memory_estimate("f.py:a"), None);
        // A step whose peak is not known (macOS, a step under an earlier step's peak) is
        // no observation of memory.
        m.observe("f.py:a", 1.0, 1.0, None);
        m.observe("f.py:a", 1.0, 1.0, Some(0));
        assert_eq!(m.memory_estimate("f.py:a"), None);
        assert_eq!(m.memory_bytes("f.py:a"), 0);
    }

    #[test]
    fn the_memory_estimate_rises_at_once_and_falls_slowly() {
        use barca_model::node_estimate::{MemoryEstimate, MemorySource};
        let mut m = model();
        m.observe("f.py:a", 1.0, 1.0, Some(1000));
        assert_eq!(
            m.memory_estimate("f.py:a"),
            Some(MemoryEstimate {
                bytes: 1000,
                observations: 1,
                source: MemorySource::Node
            })
        );
        // One small run lowers it by a tenth, not to the small peak.
        m.observe("f.py:a", 1.0, 1.0, Some(100));
        assert_eq!(m.memory_bytes("f.py:a"), 900);
        // A higher peak replaces it at once.
        m.observe("f.py:a", 1.0, 1.0, Some(5000));
        assert_eq!(m.memory_bytes("f.py:a"), 5000);
        // A peak that is not seen again fades: the high-water mark does not.
        for _ in 0..40 {
            m.observe("f.py:a", 1.0, 1.0, Some(100));
        }
        assert_eq!(m.memory_bytes("f.py:a"), 100);
        let (_, e) = m.snapshot().next().unwrap();
        assert_eq!(e.max_rss_bytes, 5000);
        assert_eq!(e.memory_samples, 43);
        // Never below the lower peaks themselves.
        assert_eq!(fold_memory(1000, 4, 950), 950);
        assert_eq!(fold_memory(1000, 4, 10), 900);
        assert_eq!(fold_memory(0, 0, 10), 10);
    }

    #[test]
    fn an_unseen_key_takes_its_siblings_memory_and_says_so() {
        use barca_model::node_estimate::MemorySource;
        let mut m = model();
        m.observe("f.py:p[k=a]", 1.0, 1.0, Some(400));
        m.observe("f.py:p[k=b]", 1.0, 1.0, Some(800));
        let own = m.memory_estimate("f.py:p[k=a]").unwrap();
        assert_eq!((own.bytes, own.source), (400, MemorySource::Node));
        let new = m.memory_estimate("f.py:p[k=c]").unwrap();
        assert_eq!(new.source, MemorySource::Siblings);
        assert_eq!(new.bytes, 800);
        assert_eq!(new.observations, 2);
    }

    #[test]
    fn seeded_memory_survives_and_the_sibling_prior_is_the_largest_key() {
        let mut m = model();
        let est = |bytes: u64| NodeEstimate {
            estimate_seconds: 1.0,
            samples: 3,
            memory_bytes: bytes,
            memory_samples: 3,
            ..NodeEstimate::default()
        };
        m.seed([
            ("f.py:p[k=a]".to_string(), est(100)),
            ("f.py:p[k=b]".to_string(), est(900)),
            ("f.py:p[k=c]".to_string(), est(300)),
        ]);
        assert_eq!(m.memory_bytes("f.py:p[k=a]"), 100);
        assert_eq!(m.memory_bytes("f.py:p[k=new]"), 900);
        assert_eq!(m.memory_estimate("f.py:p[k=new]").unwrap().observations, 9);
    }
}
