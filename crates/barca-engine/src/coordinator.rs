//! Execution coordinator with global ready queue.
//!
//! Pure logic layer — no I/O, no processes, no sockets. Tracks items, dependencies,
//! and parallel groups. Workers are stateless — the I/O layer asks for the next
//! ready item and reports completions.
//!
//! The coordinator schedules work it does not read (#1205). What it asks of an item's work is
//! the [`Schedulable`] trait: its weight, its retry budget and its backoff. The queue, the
//! dependency edges and gates, retries, the failure cascade, `parallel()` groups, batched
//! calls and tags are written against that alone (`impl<W: Schedulable> Coordinator<W>`), so
//! the compiler refuses a scheduling decision that reads a function, a file, a frame type, a
//! sink or a sensor's output. Those are barca's own work, [`ItemSpec`], which the coordinator
//! carries: the loop reads it to build what a runtime is handed (`io_loop::work_of`), and the
//! only code here that names it is what makes items of a plan ([`Coordinator::load_phase`],
//! [`Coordinator::sensor_previous`], in `impl Coordinator<ItemSpec>`).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

mod calls;
pub use calls::DeferredCalls;
mod groups;
mod load;
mod outcomes;

// ─── ID types ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ItemId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GroupId(pub u64);

/// One node (base id) of one [`Coordinator::load_phase`]: the unit a run waits for. A run
/// loads work while earlier work is still going (#1192) and is told, tag by tag, when every
/// item of a node is terminal ([`Coordinator::take_closed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Tag(pub u32);

// ─── Dependency ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepKind {
    Data,
    Ordering,
}

#[derive(Debug, Clone)]
pub struct Dep {
    pub upstream: ItemId,
    pub kind: DepKind,
}

// ─── Item specification ───────────────────────────────────────────────────────

/// What every item of one plan step shares: its content (unread here) and its limits. Built once per
/// step and held by each of its items behind an `Arc` ([`ItemSpec::node`]), so a step of
/// 50,000 partition keys keeps one copy of it rather than 50,000 (#655).
#[derive(Debug, Clone)]
pub struct NodeSpec {
    /// What the step does, as the plan carries it: a runtime name and its payload. The
    /// scheduler reads nothing in it; the loop reads the name to pick the runtime, which is
    /// handed the payload.
    pub invoke: std::sync::Arc<barca_model::ir::Invocation>,
    pub timeout_seconds: u32,
    pub retries: u32,
    /// How much of the pool's capacity this item takes while it runs (`weight=`, #436).
    /// `parallel()` branches and partition keys carry their node's.
    pub weight: u32,
    pub retry_backoff_seconds: f64,
    pub serializer: Option<String>,
    /// Sink outputs from stacked `@sink(...)` decorators.
    pub sinks: Vec<barca_model::model::SinkDecl>,
    pub kind: String,
    /// The step's output is read by a `partitions_from(...)` for keys: the worker checks it is
    /// a list or a dict it can write as JSON (`barca_model::keyed`).
    pub partition_source: bool,
    /// The dict `partitions_from` sources whose value for its key a partition item receives
    /// (`barca_model::keyed`): (param, the source's JSON artifact, the dimension). The item's
    /// key picks the value at dispatch ([`ItemSpec::by_partition`]).
    pub keyed_sources: Vec<(String, String, String)>,
}

impl NodeSpec {
    pub(crate) fn from_step(step: &barca_compile::planner::StreamStep) -> Self {
        Self {
            invoke: step.invoke.clone(),
            timeout_seconds: step.timeout_seconds,
            retries: step.retries,
            weight: uncounted_sensor(step).map_or(step.weight, |()| 0),
            retry_backoff_seconds: step.retry_backoff_seconds,
            serializer: step.serializer.as_ref().map(|s| s.to_string()),
            sinks: step.sinks.clone(),
            kind: format!("{:?}", step.kind).to_lowercase(),
            partition_source: step.keyed.is_source,
            keyed_sources: step
                .keyed
                .direct()
                .filter_map(|ks| Some((ks.param.clone()?, ks.path.clone(), ks.dim.clone())))
                .collect(),
        }
    }
}

/// One item's work: its step's shared [`NodeSpec`] (reached through `Deref`, so
/// `spec.weight` reads the node's) and what is this item's own.
#[derive(Debug, Clone)]
pub struct ItemSpec {
    pub node: std::sync::Arc<NodeSpec>,
    pub direct_args: Vec<serde_json::Value>,
    pub direct_kwargs: HashMap<String, serde_json::Value>,
    pub dag_inputs: HashMap<String, String>,
    /// Content-addressing run hash for this item's artifact (None → legacy
    /// node-id-keyed layout, e.g. parallel() children).
    pub run_hash: Option<String>,
    /// Original step.inputs mapping: param_name → upstream_node_id.
    /// Used at dispatch time to resolve in-phase upstream artifacts.
    pub upstream_inputs: HashMap<String, String>,
    /// Fan-in (`collect()`) params resolved cross-phase: param_name → every
    /// partition artifact of the upstream base id, sorted by key for
    /// determinism (mirrors `dispatch::build_provided_inputs`). Kept separate
    /// from `dag_inputs` (which is one artifact path per param) because a
    /// collected param resolves to a *list* of artifacts.
    pub collected_inputs: HashMap<String, std::sync::Arc<Vec<barca_compile::dispatch::OutputRef>>>,
    /// A dict `partitions_from` source's value for this key (`barca_model::keyed`): param ->
    /// (the source's JSON artifact, the key). The worker reads the value from the artifact.
    pub keyed_inputs: HashMap<String, (String, String)>,
    /// A sensor's last output (boxed: only a sensor's item has one).
    pub previous_sensor: Option<Box<barca_compile::dispatch::OutputRef>>,
    /// A partition key of a plan step: its partition values are passed as keyword arguments
    /// and its node's [`NodeSpec::keyed_sources`] give it their value for its key, both made
    /// from its step id when it is dispatched rather than kept for every key (#655).
    pub by_partition: bool,
}

impl std::ops::Deref for ItemSpec {
    type Target = NodeSpec;

    fn deref(&self) -> &NodeSpec {
        &self.node
    }
}

impl ItemSpec {
    /// An item of `node` with nothing of its own yet.
    pub(crate) fn of(node: std::sync::Arc<NodeSpec>) -> Self {
        Self {
            node,
            direct_args: Vec::new(),
            direct_kwargs: HashMap::new(),
            dag_inputs: HashMap::new(),
            run_hash: None,
            upstream_inputs: HashMap::new(),
            collected_inputs: HashMap::new(),
            keyed_inputs: HashMap::new(),
            previous_sensor: None,
            by_partition: false,
        }
    }

    /// The node's fields to change for this item alone (a `parallel()` branch's weight, a
    /// test's): a copy of them when other items share them.
    pub(crate) fn node_mut(&mut self) -> &mut NodeSpec {
        std::sync::Arc::make_mut(&mut self.node)
    }

    pub(crate) fn from_step(step: &barca_compile::planner::StreamStep) -> Self {
        Self {
            run_hash: step.run_hashes.get(&step.step_id.display()).cloned(),
            upstream_inputs: step.inputs.clone(),
            ..Self::of(std::sync::Arc::new(NodeSpec::from_step(step)))
        }
    }
}

// ─── What the scheduler reads ─────────────────────────────────────────────────

/// What the coordinator reads of an item's work, and all it reads: how much capacity the item
/// takes and how often it is tried. Everything that schedules is written against this alone
/// (`impl<W: Schedulable> Coordinator<W>`), so it schedules any work that can answer it. What
/// a worker is sent to run the item is the work's own: for barca's steps, [`ItemSpec`].
pub trait Schedulable {
    /// How much of the capacity the item takes while it runs. 0 is not counted.
    fn weight(&self) -> u32;
    /// The item runs with `weight` instead (a `parallel()` branch takes its caller's).
    fn set_weight(&mut self, weight: u32);
    /// Total attempts on failure (1: no retry).
    fn retries(&self) -> u32;
    /// Base backoff in seconds between attempts; the delay is this times the attempt number.
    fn retry_backoff_seconds(&self) -> f64;
    /// An item this one depends on, loaded before it and named `upstream` (its display id),
    /// is done and left `artifact`. The coordinator only says so, and only to an item that
    /// depends on an item of an earlier load, which may be forgotten before this one is
    /// dispatched (#1192); what the work keeps of it is its own. Nothing by default.
    fn input_done(&mut self, upstream: &str, artifact: &str) {
        let _ = (upstream, artifact);
    }
    /// The identity under which the item's result may be shared between the runs of one host:
    /// two items of the same step id and the same identity compute the same thing, so a run
    /// waits for another's instead of computing it again (#654). Whoever makes the work
    /// provides it. `None` by default: the work is this run's alone.
    fn shared_as(&self) -> Option<&str> {
        None
    }
}

impl Schedulable for ItemSpec {
    #[inline]
    fn weight(&self) -> u32 {
        self.node.weight
    }
    fn set_weight(&mut self, weight: u32) {
        self.node_mut().weight = weight;
    }
    #[inline]
    fn retries(&self) -> u32 {
        self.node.retries
    }
    #[inline]
    fn retry_backoff_seconds(&self) -> f64 {
        self.node.retry_backoff_seconds
    }
    /// Each parameter that reads `upstream` and has no artifact yet takes this one.
    fn input_done(&mut self, upstream: &str, artifact: &str) {
        let params: Vec<String> = self
            .upstream_inputs
            .iter()
            .filter(|(param, up)| {
                up.as_str() == upstream
                    && !self.collected_inputs.contains_key(*param)
                    && self.dag_inputs.get(*param).is_none_or(String::is_empty)
            })
            .map(|(param, _)| param.clone())
            .collect();
        for param in params {
            self.dag_inputs.insert(param, artifact.to_string());
        }
    }
    /// An asset's result is addressed by its run hash, which names everything that goes into
    /// it. A task and a sensor run for their effect, each time; a step without a run hash has
    /// no identity to share.
    fn shared_as(&self) -> Option<&str> {
        (self.node.kind == "asset")
            .then_some(self.run_hash.as_deref())
            .flatten()
    }
}

// ─── Capacity ─────────────────────────────────────────────────────────────────

/// A sensor that declares no `weight=` above 1 is a poll, not a load: it does not count against
/// the capacity, so `capacity = 1` does not make a run poll its sensors one at a time (#1160).
/// Its item weighs 0. A sensor with `weight=2` or more counts as any step does.
fn uncounted_sensor(step: &barca_compile::planner::StreamStep) -> Option<()> {
    (step.kind == barca_model::NodeKind::Sensor && step.weight <= 1).then_some(())
}

/// The weight an item counts for under `capacity`: its `weight=`, at least 1, and at most the
/// capacity. A step heavier than the capacity counts as the whole of it, so it starts only when
/// nothing else is running and then runs alone, rather than never (#436). 0 for a sensor that
/// is not counted ([`uncounted_sensor`]).
///
/// Written as one `min`, which is the whole rule (0 stays 0, anything else is already at least
/// 1). Not as `if weight == 0 { return 0 }` followed by `weight.clamp(1, ..)`: rustc 1.95 to
/// 1.100.1 (LLVM 22.1.2 to 23.1.5) compile that at `opt-level` 2, 3, "s" and "z" into a function
/// declared never to return 0, and a caller that compares the result with 0 is then compiled
/// as if the comparison were false, in every profile but `dev` (#1359).
pub(crate) fn effective_weight(weight: u32, capacity: u32) -> u32 {
    weight.min(capacity.max(1))
}

/// Whether an item of `weight` may start while steps whose weights total `running` are running.
pub fn fits(running: u32, weight: u32, capacity: u32) -> bool {
    running + effective_weight(weight, capacity) <= capacity.max(1)
}

/// Whether a step whose memory estimate is `need` bytes may start under a memory budget of
/// `budget` while running steps hold estimates of `active` and steps stopped in `parallel()`
/// hold `parked` (#1152).
///
/// A step counts for at most the whole budget, so one larger than the budget starts when no
/// running step holds memory and then runs alone among the steps that have an estimate,
/// rather than never. A step with no estimate (`need == 0`) always fits. And a step is never
/// held back while no running step holds memory: memory held only by steps waiting for their
/// `parallel()` branches comes back only when those branches run, so waiting for it would
/// wait for ever.
pub fn memory_fits(active: u64, parked: u64, need: u64, budget: u64) -> bool {
    let need = need.min(budget);
    need == 0 || active == 0 || active.saturating_add(parked).saturating_add(need) <= budget
}

// ─── Failure handling ─────────────────────────────────────────────────────────

/// What `on_item_failed` decided. `RetryAfter` items are parked in
/// `waiting_retry` — the caller owns the timer and must call `requeue()`
/// once the backoff elapses.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum FailureAction {
    /// Re-queued immediately (no backoff configured).
    RetryNow,
    /// Parked for backoff; schedule `requeue(item_id)` after this delay.
    RetryAfter(std::time::Duration),
    /// Retry budget exhausted — permanently failed, dependents cascaded.
    Failed,
}

// ─── Item ─────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Item<W = ItemSpec> {
    pub id: ItemId,
    pub step_id: barca_model::StepId,
    /// The item's work: [`Schedulable`] to the coordinator, opaque otherwise.
    pub spec: W,
    pub attempts: u32,
    /// Attempts allowed beyond `spec.retries`: one, once, for an attempt that failed because
    /// its worker's process was unusable ([`Coordinator::grant_fresh_retry`]).
    pub fresh_retries: u32,
    pub group: Option<GroupId>,
    pub deps: Vec<Dep>,
    /// The node of one load this item belongs to ([`Coordinator::take_closed`]): every key of
    /// a step loaded together, and the `parallel()` branches they start.
    pub tag: Tag,
}

// ─── Parallel group ───────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct ParallelGroup {
    pub parent: ItemId,
    pub items: Vec<ItemId>,
    pub completed_count: usize,
    /// The directory this group's branches write their results to: one per group, inside a
    /// directory of the run, so that a caller reads only what its own branches wrote (#332).
    /// `None` leaves branch results where they were before, named after the branch alone.
    pub result_dir: Option<std::path::PathBuf>,
}

// ─── Ready queue ──────────────────────────────────────────────────────────────

/// The global ready queue: FIFO order plus a membership set, so taking an item out (a
/// skipped dependent, an abandoned branch) costs O(1) instead of a scan of the queue (#461).
/// A removed item leaves a stale entry in `order`, dropped when it reaches the front.
#[derive(Debug, Default)]
struct ReadyQueue {
    order: VecDeque<ItemId>,
    /// The items actually queued. `order` holds each of them once, plus stale entries.
    queued: HashSet<ItemId>,
    /// Queue elements touched (pushed, popped, looked up or removed), so a test can hold the
    /// cost of skipping many failed keys to linear (#461).
    #[cfg(test)]
    ops: usize,
}

impl ReadyQueue {
    fn touch(&mut self) {
        #[cfg(test)]
        {
            self.ops += 1;
        }
    }

    /// Queue `id` at the back. An item already queued keeps its place.
    fn push_back(&mut self, id: ItemId) {
        self.touch();
        if self.queued.insert(id) {
            self.order.push_back(id);
        }
    }

    /// Queue `id` at the front. An item already queued keeps its place.
    fn push_front(&mut self, id: ItemId) {
        self.touch();
        if self.queued.insert(id) {
            self.order.push_front(id);
        }
    }

    /// The first queued item, dropping stale entries of removed items on the way.
    fn pop_front(&mut self) -> Option<ItemId> {
        loop {
            self.touch();
            let id = self.order.pop_front()?;
            if self.queued.remove(&id) {
                return Some(id);
            }
        }
    }

    fn contains(&mut self, id: ItemId) -> bool {
        self.touch();
        self.queued.contains(&id)
    }

    /// Take `id` out of the queue if it is there.
    fn remove(&mut self, id: ItemId) {
        self.touch();
        self.queued.remove(&id);
    }

    fn len(&self) -> usize {
        self.queued.len()
    }

    /// The queued items in pop order. An item removed and queued again has a stale entry
    /// ahead of its live one; `pop_front` takes it at the first, so this yields it there.
    fn iter(&self) -> impl Iterator<Item = ItemId> + '_ {
        let mut seen = HashSet::new();
        self.order
            .iter()
            .copied()
            .filter(move |id| self.queued.contains(id) && seen.insert(*id))
    }
}

// ─── Coordinator ──────────────────────────────────────────────────────────────

/// The scheduler, over any work `W` it can ask a weight and a retry budget of
/// ([`Schedulable`]). barca's own, [`ItemSpec`], is the default.
pub struct Coordinator<W = ItemSpec> {
    /// All items. Boxed: the table's buckets, of which a grown table has up to twice as many
    /// as items, then hold a pointer each rather than a whole item (#655).
    items: HashMap<ItemId, Box<Item<W>>>,
    /// Reverse dep graph: item → items that depend on it.
    dependents: HashMap<ItemId, Vec<ItemId>>,
    /// Items waiting for deps: item → set of unsatisfied upstream ids.
    pending: HashMap<ItemId, HashSet<ItemId>>,
    /// Global ready queue — items ready to execute, not yet assigned.
    ready: ReadyQueue,
    /// Items currently being executed (by some worker — we don't track which).
    executing: HashSet<ItemId>,
    /// Completed items.
    done: HashSet<ItemId>,
    /// Permanently failed items.
    failed: HashMap<ItemId, String>,
    /// When each failed item's first attempt started (wall clock), kept across retries.
    first_attempt_at: HashMap<ItemId, std::time::SystemTime>,
    /// For a permanently failed item: when its first attempt started and the wall time from
    /// then to the permanent failure, retries and backoff included.
    failure_clocks: HashMap<ItemId, (std::time::SystemTime, std::time::Duration)>,
    /// For a permanently failed item whose worker said so: where its last attempt failed.
    failure_phases: HashMap<ItemId, crate::runtime::ErrorPhase>,
    /// Skipped items (upstream data dep failed).
    skipped: HashSet<ItemId>,
    explicit_skips: HashMap<ItemId, (String, f64)>,
    worker_failures: HashMap<ItemId, String>,
    /// Items parked for retry backoff — not ready until requeue() is called.
    waiting_retry: HashSet<ItemId>,
    /// Output artifacts from completed items, as the worker reported them. Typed, not a JSON
    /// value: a phase holds one per key until it ends, and a JSON object of the same fields
    /// costs several times the memory in allocations of its own (#655).
    outputs: HashMap<ItemId, Box<crate::runtime::ArtifactRef>>,
    /// Parallel groups.
    groups: HashMap<GroupId, ParallelGroup>,
    /// Ordering gates, by gate id: how many member items are not yet terminal (done, failed or
    /// skipped). A gate stands for "every partition of the previous step in this stream", so a
    /// step of K partitions after another of K costs K + K edges instead of K × K (#345). Gate
    /// ids come from the item id space but are never items; an item waits on a gate through an
    /// [`DepKind::Ordering`] dep, and the gate releases its waiters when it reaches zero.
    gates: HashMap<ItemId, usize>,
    /// Member item → the gates it counts toward.
    member_gates: HashMap<ItemId, Vec<ItemId>>,
    /// Item id of the latest recorded output for each display id, so dispatch resolves an
    /// in-phase upstream in one lookup instead of scanning every output (#345).
    output_by_display: HashMap<String, ItemId>,
    /// Batched calls (RFC-0013): the call each item belongs to, and each call's state.
    call_of: HashMap<ItemId, usize>,
    calls: slab::Slab<Call>,
    /// The attempts of calls in which a key failed (#1181), in the order they ended, and how
    /// many of them the I/O loop has printed.
    call_attempts: Vec<CallAttempt>,
    call_attempts_told: usize,
    /// The batched nodes (base ids) that declare `extra_keys="drop"` (#668).
    drop_extra: HashSet<String>,
    /// The nodes (base ids) that declare `sort_by=` (#1184, #1294), and its columns.
    sort_by: HashMap<String, Vec<String>>,
    /// Calls assigned before the phase is loaded: display id -> call index.
    call_assign: HashMap<String, (usize, usize)>,
    /// The nodes (base ids) that declare `batch=`: their function takes a list of keys, so
    /// every key of one that is loaded is in a call, whether or not one was assigned to it.
    batched: HashSet<String>,
    /// For each batched node (base id), the parameters it reads key for key from an upstream
    /// partitioned on its own dimensions ([`Self::read_by_key`]).
    by_key: HashMap<String, Vec<String>>,
    /// The calls made at load for keys of a batched node that were assigned none, as (the
    /// call's id, the key's display id): the planner's calls are the rule, these the gap.
    unassigned: Vec<(String, String)>,
    /// The number the next such call's id is made from.
    next_unassigned: u64,
    /// Assigned calls whose missing members must be settled after the current load.
    unsettled_calls: Vec<usize>,
    /// Groups of keys whose calls are formed as the run goes ([`Self::defer_calls`]), the
    /// place of each of their keys before it is loaded (display id) and after (item), how
    /// many groups earlier loads settled, and the calls formed and not yet taken.
    deferred: Vec<calls::Deferred>,
    deferred_assign: HashMap<String, (usize, usize)>,
    /// Declared members whose preparation may arrive in later loads.
    deferred_later: HashMap<String, (usize, usize)>,
    deferred_of: HashMap<ItemId, (usize, usize)>,
    deferred_settled: usize,
    formed: Vec<(String, Vec<String>)>,
    /// The items of each tag, and how many of them are not terminal yet.
    tag_items: HashMap<Tag, Vec<ItemId>>,
    tag_open: HashMap<Tag, usize>,
    /// Tags whose items are all terminal, not yet taken by [`Self::take_closed`].
    closed: Vec<Tag>,
    /// Selected nodes whose individual terminal keys wake the run for cache preparation.
    settled_watch: HashSet<String>,
    settled_keys: Vec<ItemId>,
    /// The tags made since [`Self::take_closed`] last looked: one of them may have been given
    /// no item, and only these are looked at, never every open tag (#1237).
    unchecked: Vec<Tag>,
    /// Tags looked at by the calls a run makes for every node that ends
    /// ([`Self::take_closed`], [`Self::open_tags`]): [`Self::tag_work`].
    tag_work: u64,
    /// The tags made since [`Self::take_loaded`] was last called, with their node.
    loaded: Vec<(Tag, String)>,
    /// The item of each display id that is loaded and not released: a later load resolves
    /// its inputs against the items of earlier ones, so a key waits for the same key of an
    /// input that is still running, not for the whole of it (#1192).
    by_display: HashMap<String, ItemId>,
    /// Items that depend on an item of an earlier load. Such an input's artifact is written
    /// into the item when the input ends: the earlier load may be released before the item
    /// is dispatched.
    foreign: HashSet<ItemId>,
    /// ID generators.
    next_item_id: u64,
    next_group_id: u64,
    next_tag: u32,
}

/// One call of a batched node's function (RFC-0013): keys that are leased to one worker
/// together and computed by one call. The call is released to the ready queue once every key
/// of it is ready (or will never run); a retry releases the keys that failed together.
#[derive(Debug, Default)]
struct Call {
    /// The call's id, unique in the run (`batch` on its keys' materializations).
    id: String,
    /// Items still mapped to this call, including members held by other loads.
    attached: usize,
    /// Its keys, in key order.
    members: Vec<Option<ItemId>>,
    /// How many members are not yet ready (nor terminal).
    unreleased: usize,
    /// Members counted off `unreleased`.
    counted: HashSet<ItemId>,
    /// Ready members waiting for the rest.
    held: Vec<ItemId>,
    /// Members leased and not yet reported.
    outstanding: usize,
    /// Members that failed an attempt and will be tried again, released together once the
    /// attempt is over and no backoff is pending.
    retry: Vec<ItemId>,
    /// When the attempt in flight began: the dispatch of its first key.
    started: Option<std::time::Instant>,
    /// How many keys the attempt in flight was dispatched with.
    attempt_keys: usize,
    /// How many of them failed, and the first line of the first failure.
    attempt_failed: usize,
    attempt_error: Option<String>,
}

/// One attempt of a batched call in which at least one key failed (#1181): what a run says
/// when it tries a call's keys again in smaller calls, and the time of a call that wrote
/// nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct CallAttempt {
    /// The node's base id.
    pub node: String,
    /// The call's id.
    pub call: String,
    /// The keys the attempt ran with, and how many of them failed.
    pub keys: usize,
    pub failed: usize,
    /// How many of the failed keys are tried again, in how many calls of at most how many
    /// keys. All zero for a failure that is final.
    pub again: usize,
    pub next_calls: usize,
    pub next_size: usize,
    /// From the dispatch of the attempt's first key to the report of its last.
    pub seconds: f64,
    /// The first line of the first failure reported.
    pub error: String,
}

impl CallAttempt {
    /// Whether the attempt wrote no key.
    pub fn abandoned(&self) -> bool {
        self.failed >= self.keys
    }

    /// The line a run prints when the failed keys run again. `None` for a final failure:
    /// the step's own failure line says it.
    pub fn line(&self) -> Option<String> {
        if self.again == 0 {
            return None;
        }
        let keys = |n: usize| if n == 1 { "key" } else { "keys" };
        let what = if self.abandoned() {
            format!("call of {} {} failed", self.keys, keys(self.keys))
        } else {
            format!(
                "{} of a call's {} {} failed",
                self.failed,
                self.keys,
                keys(self.keys)
            )
        };
        let next = if self.next_calls == 1 {
            format!("1 call of {}", self.next_size)
        } else {
            format!("{} calls of at most {}", self.next_calls, self.next_size)
        };
        Some(format!(
            "[barca] batch:{} {what} after {:.1}s ({}); {} {} run again in {next}",
            self.node,
            self.seconds,
            self.error,
            self.again,
            keys(self.again),
        ))
    }
}

impl<W: Schedulable> Default for Coordinator<W> {
    fn default() -> Self {
        Self::new()
    }
}

/// barca's steps: what the coordinator does that reads the step itself.
impl Coordinator<ItemSpec> {
    /// Give each sensor item its last output, by display id.
    pub fn sensor_previous(
        &mut self,
        previous: &HashMap<String, barca_compile::dispatch::OutputRef>,
    ) {
        for item in self.items.values_mut() {
            if item.spec.kind == "sensor" {
                item.spec.previous_sensor =
                    previous.get(&item.step_id.display()).cloned().map(Box::new);
            }
        }
    }
}

impl<W: Schedulable> Coordinator<W> {
    // ─── Construction ──────────────────────────────────────────────────────

    pub fn new() -> Self {
        Self {
            items: HashMap::new(),
            dependents: HashMap::new(),
            pending: HashMap::new(),
            ready: ReadyQueue::default(),
            executing: HashSet::new(),
            done: HashSet::new(),
            failed: HashMap::new(),
            first_attempt_at: HashMap::new(),
            failure_clocks: HashMap::new(),
            failure_phases: HashMap::new(),
            skipped: HashSet::new(),
            explicit_skips: HashMap::new(),
            worker_failures: HashMap::new(),
            waiting_retry: HashSet::new(),
            outputs: HashMap::new(),
            groups: HashMap::new(),
            gates: HashMap::new(),
            member_gates: HashMap::new(),
            output_by_display: HashMap::new(),
            call_of: HashMap::new(),
            calls: slab::Slab::new(),
            call_attempts: Vec::new(),
            call_attempts_told: 0,
            drop_extra: HashSet::new(),
            sort_by: HashMap::new(),
            call_assign: HashMap::new(),
            batched: HashSet::new(),
            by_key: HashMap::new(),
            unassigned: Vec::new(),
            next_unassigned: 0,
            unsettled_calls: Vec::new(),
            deferred: Vec::new(),
            deferred_assign: HashMap::new(),
            deferred_later: HashMap::new(),
            deferred_of: HashMap::new(),
            deferred_settled: 0,
            formed: Vec::new(),
            tag_items: HashMap::new(),
            tag_open: HashMap::new(),
            closed: Vec::new(),
            settled_watch: HashSet::new(),
            settled_keys: Vec::new(),
            unchecked: Vec::new(),
            tag_work: 0,
            loaded: Vec::new(),
            by_display: HashMap::new(),
            foreign: HashSet::new(),
            next_item_id: 0,
            next_group_id: 0,
            next_tag: 0,
        }
    }

    /// `id` can run: queued now, or held until the rest of its call can run too.
    fn mark_ready(&mut self, id: ItemId) {
        // A key whose call is not formed yet waits for the keys before it.
        if self.resolve_deferred(id, true) {
            return;
        }
        let Some(&c) = self.call_of.get(&id) else {
            self.ready.push_back(id);
            return;
        };
        let call = &mut self.calls[c];
        if call.counted.insert(id) {
            call.held.push(id);
            call.unreleased = call.unreleased.saturating_sub(1);
            if call.unreleased == 0 {
                self.release_call(c);
            }
        } else {
            self.ready.push_back(id);
        }
    }

    /// Pop the next ready item. Returns None if nothing is ready.
    /// `attempts` counts dispatches, so it is incremented here.
    pub(crate) fn next_ready(&mut self) -> Option<ItemId> {
        let id = self.ready.pop_front()?;
        self.executing.insert(id);
        if let Some(&c) = self.call_of.get(&id) {
            let call = &mut self.calls[c];
            if call.outstanding == 0 {
                call.started = Some(std::time::Instant::now());
                call.attempt_keys = 0;
                call.attempt_failed = 0;
                call.attempt_error = None;
            }
            call.outstanding += 1;
            call.attempt_keys += 1;
        }
        if let Some(item) = self.items.get_mut(&id) {
            item.attempts += 1;
        }
        Some(id)
    }

    /// Move an item parked by a `RetryAfter` decision back to the ready queue.
    pub fn requeue(&mut self, item_id: ItemId) {
        if self.waiting_retry.remove(&item_id) {
            match self.call_of.get(&item_id) {
                Some(&c) => self.release_retries(c),
                None => self.ready.push_back(item_id),
            }
        }
    }

    /// Return a leased-but-never-started item to the front of the ready queue.
    ///
    /// Batch pulls lease several items per worker; when the worker dies (or is
    /// killed after a step error) only the in-flight item failed — the
    /// unstarted remainder goes back for another worker, and the dispatch that
    /// never happened doesn't consume retry budget.
    pub(crate) fn return_leased(&mut self, item_id: ItemId) {
        if self.executing.remove(&item_id) {
            if let Some(item) = self.items.get_mut(&item_id) {
                item.attempts = item.attempts.saturating_sub(1);
            }
            if let Some(&c) = self.call_of.get(&item_id) {
                let call = &mut self.calls[c];
                call.outstanding = call.outstanding.saturating_sub(1);
                call.attempt_keys = call.attempt_keys.saturating_sub(1);
            }
            self.ready.push_front(item_id);
        }
    }

    /// Whether the item at the head of the ready queue may start while steps whose weights
    /// total `running` are running (`fits`). `false` when nothing is ready.
    ///
    /// Only the head is ever considered: an item that does not fit holds back the items queued
    /// behind it, light ones included, until enough of what is running finishes. Letting
    /// lighter items past it would keep the capacity filled with them and a heavy step could
    /// wait for the rest of the run (#436).
    pub(crate) fn head_fits(&self, running: u32, capacity: u32) -> bool {
        self.ready
            .iter()
            .next()
            .is_some_and(|id| fits(running, self.items[&id].spec.weight(), capacity))
    }

    /// The items a lease starting at the head of the ready queue may take together when it is
    /// the head of a batched call: the call's ready keys, in queue order. Just the head
    /// otherwise. Empty when nothing is ready.
    pub(crate) fn head_call(&self) -> Vec<ItemId> {
        let mut ready = self.ready.iter();
        let Some(head) = ready.next() else {
            return Vec::new();
        };
        if self.call_id(head).is_none() {
            return vec![head];
        }
        std::iter::once(head)
            .chain(ready.take_while(|&id| self.same_call(head, id)))
            .collect()
    }

    /// The batched nodes of this phase that leave out what a call returns for keys outside it
    /// (`extra_keys="drop"`, #668), by base id.
    pub fn drop_extra_keys(&mut self, nodes: HashSet<String>) {
        self.drop_extra.extend(nodes);
    }

    /// Whether `id`'s node declares `extra_keys="drop"`.
    pub(crate) fn drops_extra_keys(&self, id: ItemId) -> bool {
        self.drop_extra.contains(self.items[&id].step_id.base_id())
    }

    /// The parameters each batched node of this phase (base id) reads key for key: its inputs
    /// from an upstream partitioned on the same dimensions. A call passes such an input as a
    /// dict of key to value whatever its keys read, so that the shape does not depend on
    /// which keys a call holds: a key the upstream does not have is there with the list of
    /// every key's value (#1386).
    pub fn read_by_key(&mut self, nodes: HashMap<String, Vec<String>>) {
        self.by_key.extend(nodes);
    }

    /// The parameters `id`'s node reads key for key ([`Self::read_by_key`]).
    pub(crate) fn reads_by_key(&self, id: ItemId) -> &[String] {
        self.by_key
            .get(self.items[&id].step_id.base_id())
            .map_or(&[], Vec::as_slice)
    }

    /// The nodes of this phase that declare the columns a returned table's rows are sorted
    /// by (`sort_by=`: each key of a batched call #1184, a step's one table #1294), by base id.
    pub fn sort_by(&mut self, nodes: HashMap<String, Vec<String>>) {
        self.sort_by.extend(nodes);
    }

    /// The `sort_by=` columns of `id`'s node, if it declares any.
    pub(crate) fn sorted_by(&self, id: ItemId) -> Option<&[String]> {
        self.sort_by
            .get(self.items[&id].step_id.base_id())
            .map(Vec::as_slice)
    }

    /// The ready items in the order `next_ready` hands them out, left in the queue.
    pub(crate) fn ready_items(&self) -> impl Iterator<Item = ItemId> + '_ {
        self.ready.iter()
    }

    /// How many items are ready to be assigned.
    pub(crate) fn ready_count(&self) -> usize {
        self.ready.len()
    }

    /// How many items still have work ahead of them (ready now or blocked on
    /// upstreams). Note: batch sizing uses `ready_count` (the pull-eligible
    /// pool), not this — blocked items mustn't inflate a batch.
    pub(crate) fn remaining_count(&self) -> usize {
        self.ready.len() + self.pending.len() + self.waiting_retry.len()
    }

    /// How many items are not terminal: ready, leased, or waiting for anything.
    pub(crate) fn unfinished_count(&self) -> usize {
        self.items
            .len()
            .saturating_sub(self.done.len() + self.failed.len() + self.skipped.len())
    }

    /// Whether an item waits for its retry timer: the loop will be told to requeue it.
    pub(crate) fn awaits_retry(&self) -> bool {
        !self.waiting_retry.is_empty()
    }

    // ─── Event handlers ───────────────────────────────────────────────────

    /// Returns true when all items are in a terminal state.
    pub(crate) fn is_finished(&self) -> bool {
        // The three sets hold only items, so while their sizes add up to fewer than the items
        // some item is not terminal. This keeps the check, made once per event, from scanning
        // every item until the run is nearly over (#345).
        if self.done.len() + self.failed.len() + self.skipped.len() < self.items.len() {
            return false;
        }
        self.items.keys().all(|id| {
            self.done.contains(id) || self.failed.contains_key(id) || self.skipped.contains(id)
        })
    }

    // ─── Tags: what a run waits for ───────────────────────────────────────

    /// A new tag for the items of `node` in the load being made.
    pub(super) fn open_tag(&mut self, node: &str) -> Tag {
        let tag = Tag(self.next_tag);
        self.next_tag += 1;
        self.tag_open.insert(tag, 0);
        self.tag_items.insert(tag, Vec::new());
        self.unchecked.push(tag);
        self.loaded.push((tag, node.to_string()));
        tag
    }

    /// Count a new item under its tag.
    pub(super) fn tag_item(&mut self, tag: Tag, id: ItemId) {
        self.tag_items.entry(tag).or_default().push(id);
        *self.tag_open.entry(tag).or_default() += 1;
    }

    /// `id` has just become terminal (done, failed for good, or skipped): its tag closes when
    /// it was the last of its items.
    pub(super) fn terminal(&mut self, id: ItemId) {
        let Some(tag) = self.items.get(&id).map(|item| item.tag) else {
            return;
        };
        let item = &self.items[&id];
        if item.group.is_none() && self.settled_watch.contains(item.step_id.base_id()) {
            self.settled_keys.push(id);
        }
        if let Some(open) = self.tag_open.get_mut(&tag) {
            *open = open.saturating_sub(1);
            if *open == 0 {
                self.tag_open.remove(&tag);
                self.closed.push(tag);
            }
        }
    }

    /// Subscribe to terminal keys of these nodes. Without a subscription the run keeps its
    /// node-level wakeups and stores no per-key notification queue.
    pub fn watch_settled(&mut self, nodes: impl IntoIterator<Item = String>) {
        self.settled_watch.extend(nodes);
    }

    pub fn has_settled(&self) -> bool {
        !self.settled_keys.is_empty()
    }

    /// Keys that became terminal since the last read. Their items remain held by their load.
    pub fn take_settled(&mut self) -> Vec<ItemId> {
        std::mem::take(&mut self.settled_keys)
    }

    /// The tags made by the loads since this was last called, each with its node's base id.
    pub fn take_loaded(&mut self) -> Vec<(Tag, String)> {
        std::mem::take(&mut self.loaded)
    }

    /// Whether a tag closed that [`Self::take_closed`] has not handed out.
    pub fn has_closed(&self) -> bool {
        !self.closed.is_empty()
    }

    /// The tags whose items all became terminal since this was last called, in the order
    /// they closed. A tag with no item (every key of its node was left out) closes at once.
    pub fn take_closed(&mut self) -> Vec<Tag> {
        // A tag gets its items in the load that made it, and one that has items closes in
        // `terminal`. So the only tags to find here are those made since the last call, which
        // keeps this off the open tags: it is called once for every node that ends.
        for tag in std::mem::take(&mut self.unchecked) {
            self.tag_work += 1;
            if self.tag_open.get(&tag) == Some(&0) {
                self.tag_open.remove(&tag);
                self.closed.push(tag);
            }
        }
        std::mem::take(&mut self.closed)
    }

    /// How many tags [`Self::take_closed`] and [`Self::open_tags`] have looked at. A run
    /// reads its nodes as they end, so this stays near the number of nodes loaded; it grew
    /// with their square while each call walked the open tags (#1237). The run reports it
    /// (`BARCA_TRACE_TIMING`, `run_loop_work`) and `scripts/perf-gate.py` holds it.
    pub fn tag_work(&self) -> u64 {
        self.tag_work
    }

    /// Loaded items, including finished items waiting for their window to be read.
    pub fn held_items(&self) -> usize {
        self.items.len()
    }

    /// Whether a tag is open: something loaded is not over.
    pub fn has_open(&self) -> bool {
        !self.tag_open.is_empty()
    }

    /// The tags that have not closed: what a run that ends early (cancelled, a pool that
    /// failed) still reads the finished items of.
    ///
    /// It walks every open tag: for the end of a run, not for each node that ends (#1237).
    pub fn open_tags(&mut self) -> Vec<Tag> {
        self.tag_work += self.tag_open.len() as u64;
        let mut tags: Vec<Tag> = self.tag_open.keys().copied().collect();
        tags.sort();
        tags
    }

    /// The items of `tag`, in the order they were loaded (`parallel()` branches after).
    pub fn items_of(&self, tag: Tag) -> &[ItemId] {
        self.tag_items.get(&tag).map_or(&[], Vec::as_slice)
    }

    /// Forget the items of `tags`, all terminal and read: a run keeps one coordinator, and
    /// what it holds of a load goes when the load is over, as a phase's coordinator used to
    /// (#655). An item of a later load that reads one of these was given its artifact when
    /// that one ended ([`Self::hand_over`]), so nothing left refers to them.
    pub fn release(&mut self, tags: &[Tag]) {
        for tag in tags {
            self.tag_open.remove(tag);
            for id in self.tag_items.remove(tag).unwrap_or_default() {
                if !self.is_terminal(id) {
                    continue;
                }
                let Some(item) = self.items.remove(&id) else {
                    continue;
                };
                let display = item.step_id.display();
                if self.output_by_display.get(&display) == Some(&id) {
                    self.output_by_display.remove(&display);
                }
                if self.by_display.get(&display) == Some(&id) {
                    self.by_display.remove(&display);
                }
                self.foreign.remove(&id);
                for dep in &item.deps {
                    self.gates.remove(&dep.upstream);
                    self.dependents.remove(&dep.upstream);
                }
                if let Some(group) = item.group {
                    self.groups.remove(&group);
                }
                self.dependents.remove(&id);
                self.done.remove(&id);
                self.failed.remove(&id);
                self.skipped.remove(&id);
                self.outputs.remove(&id);
                self.first_attempt_at.remove(&id);
                self.failure_clocks.remove(&id);
                self.failure_phases.remove(&id);
                self.explicit_skips.remove(&id);
                self.worker_failures.remove(&id);
                self.member_gates.remove(&id);
                self.deferred_of.remove(&id);
                if let Some(call) = self.call_of.remove(&id) {
                    self.detach_call_member(call);
                }
            }
        }
    }

    /// Whether the step `display` is loaded and not released: an item loaded now that reads
    /// it waits for it, or takes what it left ([`Self::load_phase`]).
    pub fn holds(&self, display: &str) -> bool {
        self.by_display.contains_key(display)
    }

    /// The recorded output of `id`, if it finished.
    pub fn output(&self, id: ItemId) -> Option<&crate::runtime::ArtifactRef> {
        self.outputs.get(&id).map(|artifact| &**artifact)
    }

    /// Why `id` failed for good, if it did.
    pub fn failure(&self, id: ItemId) -> Option<&str> {
        self.failed.get(&id).map(String::as_str)
    }

    /// Whether `id` was skipped: an input of it failed, or its task said to skip it.
    pub fn was_skipped(&self, id: ItemId) -> bool {
        self.skipped.contains(&id)
    }

    /// Return a reference to an item.
    pub fn item(&self, id: ItemId) -> &Item<W> {
        &self.items[&id]
    }

    /// Return a reference to a parallel group.
    pub fn group(&self, id: GroupId) -> &ParallelGroup {
        &self.groups[&id]
    }

    #[cfg(test)]
    pub(crate) fn pending_count(&self) -> usize {
        self.pending.len()
    }

    #[cfg(test)]
    pub(crate) fn done_count(&self) -> usize {
        self.done.len()
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;

#[cfg(test)]
mod schedulable_tests;

/// A recorded output at `path`, for tests.
#[cfg(test)]
pub(crate) fn tests_artifact(path: &str) -> Box<crate::runtime::ArtifactRef> {
    serde_json::from_value(serde_json::json!({"path": path, "format": "json", "size_bytes": 0}))
        .expect("an artifact")
}
