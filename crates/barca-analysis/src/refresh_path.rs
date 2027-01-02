//! A node's refresh path (`specs/behavior/health.md`, "Refresh path"; #961): the schedule
//! whose tick brings it up to date, when that schedule next fires, and how many of its ticks
//! already had the node as a target and did not leave it fresh. `None` when no tick ever
//! will: nothing scheduled reaches the node as a target, or the node is paused or pinned.
//!
//! Two layers:
//!
//! - [`Paths`] is static: which schedules reach each node as a target. It is the scheduler's
//!   own walk ([`barca_decide::freshness::tick_reach`]), computed once per loaded graph and kept
//!   (seconds on a graph of thousands of nodes and dozens of schedules), never per poll.
//! - [`PathSchedule`] is each schedule as of one instant: its next tick, whether it is paused
//!   and whether a scheduler fires it. It moves with the clock, so it is built per answer
//!   from where the schedule stands ([`crate::schedule_standing::standing`]).
//!
//! [`path_schedule`] joins them for one node and is what the cause and the estimated times
//! (#962, #963) read; [`refresh_path`] adds the missed ticks and is the field every surface
//! carries.

use crate::schedule_standing::Standing;
pub use crate::views::RefreshPath;
use crate::views::ScheduleStatus;
pub use crate::views::{CoveredSchedule, PauseCover, PauseRelation};
use barca_decide::freshness::{Reach, tick_reach};
use barca_decide::schedule::{Zone, next_fire};
use barca_model::dag::Dag;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

/// What a table says of a node with no refresh path.
pub const NO_REFRESH_PATH: &str = "no refresh path";

/// For each node, the schedules whose ticks have it as a target: the static half of a
/// refresh path. It depends on the graph alone; compute it once per loaded graph.
#[derive(Clone, Debug, Default)]
pub struct Paths {
    targets: HashMap<String, Vec<String>>,
    /// Nodes declared `freshness=Manual`: refreshed by request only.
    manual: HashSet<String>,
}

impl Paths {
    /// The scheduler's own walk over `dag` ([`tick_reach`], from every node with a
    /// `Schedule`): a node keeps the schedules that reach it
    /// as [`Reach::Target`]. One reached only as an input, or not at all, has none.
    pub fn of(dag: &Dag) -> Self {
        let scheduled: Vec<&str> = dag
            .topo_order()
            .into_iter()
            .filter(|id| {
                dag.get_node(id).is_some_and(|n| {
                    matches!(n.decl.freshness, barca_model::Freshness::Schedule(_))
                })
            })
            .collect();
        let manual: HashSet<String> = dag
            .topo_order()
            .into_iter()
            .filter(|id| {
                dag.get_node(id)
                    .is_some_and(|n| matches!(n.decl.freshness, barca_model::Freshness::Manual))
            })
            .map(str::to_string)
            .collect();
        if scheduled.is_empty() {
            return Self {
                targets: HashMap::new(),
                manual,
            };
        }
        let targets = tick_reach(dag, scheduled)
            .into_iter()
            .filter_map(|(node, reached)| {
                let by: Vec<String> = reached
                    .into_iter()
                    .filter(|(_, how)| *how == Reach::Target)
                    .map(|(schedule, _)| schedule)
                    .collect();
                (!by.is_empty()).then_some((node, by))
            })
            .collect();
        Self { targets, manual }
    }

    /// Whether `node` is declared `freshness=Manual`: no tick computes it, someone runs it.
    pub fn is_manual(&self, node: &str) -> bool {
        self.manual.contains(node)
    }

    /// The schedules whose ticks have `node` as a target, sorted by id; empty when none does.
    pub fn schedules(&self, node: &str) -> &[String] {
        self.targets.get(node).map_or(&[], Vec::as_slice)
    }
}

/// What a pause of `target` would cover ([`PauseCover`]): the nodes [`barca_store::pauses::scope`]
/// resolves it to, what is below them when `downstream`, and every schedule whose tick
/// reaches one of those nodes ([`tick_reach`], as a target or as an input).
pub fn pause_cover(
    dag: &Dag,
    target: &str,
    downstream: bool,
) -> Result<PauseCover, barca_model::BarcaError> {
    let targets = if target == "*" {
        dag.topo_order().into_iter().map(str::to_owned).collect()
    } else {
        barca_store::pauses::scope(dag, target, false)?
    };
    let named: HashSet<&str> = targets.iter().map(String::as_str).collect();
    let below: Vec<String> = if downstream {
        barca_store::pauses::below(dag, &targets)
            .into_iter()
            .filter(|id| !named.contains(id.as_str()))
            .collect()
    } else {
        Vec::new()
    };
    let scheduled: Vec<&str> = dag
        .topo_order()
        .into_iter()
        .filter(|id| {
            dag.get_node(id)
                .is_some_and(|n| matches!(n.decl.freshness, barca_model::Freshness::Schedule(_)))
        })
        .collect();
    let reach = tick_reach(dag, scheduled);
    let mut found: std::collections::BTreeMap<String, PauseRelation> = Default::default();
    let mut note = |schedule: &str, relation: PauseRelation| {
        found
            .entry(schedule.to_string())
            .and_modify(|had| *had = (*had).min(relation))
            .or_insert(relation);
    };
    for id in &targets {
        for (schedule, how) in reach.get(id).map_or(&[][..], Vec::as_slice) {
            note(
                schedule,
                match how {
                    _ if schedule == id => PauseRelation::Itself,
                    Reach::Target => PauseRelation::Target,
                    Reach::Input => PauseRelation::Input,
                },
            );
        }
    }
    for id in &below {
        for (schedule, _) in reach.get(id).map_or(&[][..], Vec::as_slice) {
            note(schedule, PauseRelation::Downstream);
        }
    }
    let schedules = found
        .into_iter()
        .map(|(id, relation)| CoveredSchedule { id, relation })
        .collect();
    Ok(PauseCover {
        targets,
        downstream: below,
        schedules,
    })
}

/// One schedule as of one instant: the runtime half of a refresh path.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PathSchedule {
    /// When it next fires, unix seconds: its next slot, or the first slot after a timed pause
    /// ends. `None` for a pause until resumed and when it is not `live`.
    pub next_tick: Option<i64>,
    pub paused: bool,
    /// A running scheduler fires it: the scheduler published it and does not hold it as
    /// `failing`.
    pub live: bool,
    /// Held after `max_failures` failed ticks: its ticks are skipped.
    pub failing: bool,
    /// Where it stands ([`crate::schedule_standing::standing`]): last tick, typical queue
    /// wait, lateness. `None` for a schedule nothing reported.
    pub standing: Option<Standing>,
    /// The first slot no scheduler has decided, when one has passed
    /// ([`crate::liveness::Seen::unserved_since`]). Read only where the schedule is not live.
    pub unserved_since: Option<i64>,
    /// For a schedule no scheduler fires: the last sign of the one that did
    /// ([`crate::liveness::Seen::off_since`]); `None` when none ever did.
    pub off_since: Option<i64>,
    /// Its one word ([`crate::schedule_standing::ScheduleState`]).
    pub state: crate::schedule_standing::ScheduleState,
}

/// A schedule nothing reported (absent from [`PathEvidence::schedules`]): not firing.
static NOT_FIRING: PathSchedule = PathSchedule {
    next_tick: None,
    paused: false,
    live: false,
    failing: false,
    standing: None,
    unserved_since: None,
    off_since: None,
    state: crate::schedule_standing::ScheduleState::OnTime,
};

impl PathSchedule {
    /// From where `job`'s schedule stands and its `schedule` block, as the surface answering
    /// reports them (`block.live` is the scheduler's own word), with cron evaluated in `zone`.
    pub fn of(
        job: &barca_decide::schedule::ScheduledJob,
        zone: &Zone,
        standing: &Standing,
        block: &ScheduleStatus,
    ) -> Self {
        let live = block.live && !block.failing;
        let next_tick = if !live {
            None
        } else if block.paused {
            block
                .paused_until
                .as_deref()
                .and_then(barca_model::time::parse_rfc3339)
                .and_then(|until| chrono::DateTime::from_timestamp(until, 0))
                .and_then(|until| next_fire(&job.cron, zone, until))
                .map(|slot| slot.timestamp())
        } else {
            standing.next_fire
        };
        Self {
            next_tick,
            paused: block.paused,
            live,
            failing: block.failing,
            standing: Some(standing.clone()),
            unserved_since: None,
            off_since: None,
            state: block.state,
        }
    }

    /// With what the records say of the scheduler that fires it ([`crate::liveness::observe`]),
    /// for a process that runs none: the slot nothing served and since when nothing fires it.
    pub fn seen(mut self, seen: &crate::liveness::Seen) -> Self {
        if !seen.live {
            self.unserved_since = seen.unserved_since;
            self.off_since = seen.off_since;
        }
        self
    }

    /// No scheduler fires it, and that (not a pause, not a hold after `max_failures`) is why
    /// no tick comes.
    pub fn off(&self) -> bool {
        !self.live && !self.paused && !self.failing
    }

    /// A slot of it has passed that no scheduler served, and none fires it: what it refreshes
    /// is no longer kept fresh ([`crate::health::decide`], row 6a).
    pub fn unserved(&self) -> bool {
        self.off() && self.unserved_since.is_some()
    }
}

/// Every schedule as of one instant, by scheduled node id.
pub type PathSchedules = HashMap<String, PathSchedule>;

/// What a refresh path is read from, beside the tick record.
#[derive(Clone, Copy)]
pub struct PathEvidence<'a> {
    /// The static reach of the graph ([`Paths::of`]).
    pub paths: &'a Paths,
    /// Each schedule now ([`PathSchedule::of`]). A schedule absent here is not firing.
    pub schedules: &'a PathSchedules,
    /// Paused nodes (`barca pause`): a tick skips one, so it has no path.
    pub paused: &'a HashSet<String>,
    /// Pinned assets (`barca pin`): a tick reads one as its pinned result, so it has no path.
    pub pinned: &'a HashSet<String>,
}

impl PathEvidence<'static> {
    /// No schedule reaches anything: every node's path is `None`.
    pub fn none() -> Self {
        static PATHS: LazyLock<Paths> = LazyLock::new(Paths::default);
        static SCHEDULES: LazyLock<PathSchedules> = LazyLock::new(PathSchedules::default);
        static NODES: LazyLock<HashSet<String>> = LazyLock::new(HashSet::new);
        Self {
            paths: &PATHS,
            schedules: &SCHEDULES,
            paused: &NODES,
            pinned: &NODES,
        }
    }
}

/// The schedule of `node`'s refresh path, with its state now: of the schedules whose ticks
/// have the node as a target, the one that fires earliest next (one with no next tick last,
/// ties by id). `None` when no tick has it as a target, and for a paused or pinned node,
/// which a tick leaves as it is.
///
/// This is the entry point for what is derived from a path: `next_tick` is when a tick next
/// evaluates the node, and `standing` carries the schedule's last tick and typical queue wait.
pub fn path_schedule<'a>(
    node: &str,
    evidence: PathEvidence<'a>,
) -> Option<(&'a str, &'a PathSchedule)> {
    if evidence.paused.contains(node) || evidence.pinned.contains(node) {
        return None;
    }
    evidence
        .paths
        .schedules(node)
        .iter()
        .map(|id| {
            (
                id.as_str(),
                evidence.schedules.get(id).unwrap_or(&NOT_FIRING),
            )
        })
        .min_by_key(|(id, schedule)| (schedule.next_tick.is_none(), schedule.next_tick, *id))
}

/// How many of `misses` (a node's finished ticks that did not leave it fresh, as
/// `(schedule, when the run ended)`, back to the last tick that did:
/// [`barca_db::db::LatestTicks::misses`]) count for `node`: those of a schedule of its path that
/// ended after `last_success` (unix seconds), its newest successful result, and not before
/// the latest recovery above it. Once an input recovers, earlier ticks that could not
/// compute the node cease to count. Later healthy polls do not clear genuine misses.
pub fn missed_ticks(
    node: &str,
    paths: &Paths,
    misses: &[(String, f64)],
    last_success: Option<i64>,
    recovered_above: Option<i64>,
) -> u32 {
    let schedules = paths.schedules(node);
    misses
        .iter()
        .filter(|(schedule, ended)| {
            schedules.contains(schedule)
                && last_success.is_none_or(|at| *ended > at as f64)
                // Results are recorded to the second: one in the second the run ended is
                // the run's own.
                && recovered_above.is_none_or(|at| ended.floor() >= at as f64)
        })
        .count() as u32
}

/// `node`'s [`RefreshPath`]: [`path_schedule`] with the ticks that missed it (`missed`,
/// [`missed_ticks`]; pass 0 for a fresh node).
pub fn refresh_path(node: &str, missed: u32, evidence: PathEvidence<'_>) -> Option<RefreshPath> {
    let (schedule, state) = path_schedule(node, evidence)?;
    Some(RefreshPath {
        schedule: schedule.to_string(),
        next_tick: state.next_tick.and_then(barca_model::time::rfc3339_secs),
        paused: state.paused,
        live: state.live,
        state: state.state,
        missed_ticks: missed,
    })
}

/// What a scheduler running in the answering process says of one schedule it fires: its own
/// count of failed ticks and why it skipped the last due one. A host without a scheduler
/// (`barca status`, a read-only server) has none, and the records are read instead.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Firing {
    pub failures: u32,
    pub max_failures: u32,
    /// Why the last due tick was skipped (`in_flight`, `paused`).
    pub skip_reason: Option<String>,
}

/// What every schedule of a graph is read from, as of `now`: plain data, filled by the host
/// answering. `barca status` reads all of it from the metadata database; a server fills it
/// from its read cache, its pauses and its scheduler. Where the hosts differ, they differ
/// here and nowhere else.
#[derive(Clone, Copy)]
pub struct ScheduleInputs<'a> {
    /// The scheduled nodes ([`barca_decide::schedule::jobs_from_dag`]).
    pub jobs: &'a [barca_decide::schedule::ScheduledJob],
    /// The zone cron is evaluated in: the one the firing scheduler uses.
    pub zone: &'a Zone,
    pub now: chrono::DateTime<chrono::Utc>,
    /// Each schedule's recorded ticks ([`crate::schedule_standing::recorded`]).
    pub ticks: &'a HashMap<String, crate::schedule_standing::Ticks>,
    /// Each schedule's recorded failed ticks: read for a schedule absent from `firing`.
    pub failures: &'a HashMap<String, barca_db::db::ScheduleFailures>,
    /// The paused schedules; one whose `until` has passed is over.
    pub pauses: &'a HashMap<String, barca_db::db::SchedulePause>,
    /// The schedules a scheduler in this process fires; empty where none runs.
    pub firing: &'a HashMap<String, Firing>,
    /// What the records say of a scheduler elsewhere ([`crate::liveness::observe`]); the
    /// default where this process runs the scheduler.
    pub observed: &'a crate::liveness::Observed,
}

/// One schedule as every surface reports it: where it stands, its `schedule` block and what
/// a refresh path through it reads.
#[derive(Clone, Debug)]
pub struct ScheduleView {
    pub standing: Standing,
    pub block: ScheduleStatus,
    pub path: PathSchedule,
}

/// Every schedule of `inputs`, by scheduled node id: the one walk from a schedule's pause,
/// failed ticks and recorded ticks to its standing ([`crate::schedule_standing::standing`]),
/// its `schedule` block and its refresh-path state. A schedule is `live` when a scheduler
/// here fires it or the records show one firing it; paused, or held after `max_failures`
/// failed ticks, no tick is expected of it.
pub fn schedule_views(inputs: ScheduleInputs<'_>) -> HashMap<String, ScheduleView> {
    let ScheduleInputs { zone, now, .. } = inputs;
    inputs
        .jobs
        .iter()
        .map(|job| {
            let pause = inputs
                .pauses
                .get(&job.id)
                .filter(|p| p.until.is_none_or(|until| until > now.timestamp()));
            let firing = inputs.firing.get(&job.id);
            let failed = match firing {
                Some(firing) => (firing.failures, firing.max_failures),
                None => (
                    inputs.failures.get(&job.id).map_or(0, |f| f.failures),
                    job.max_failures,
                ),
            };
            let standing = crate::schedule_standing::standing(
                &job.cron,
                zone,
                now,
                pause.is_some() || failed.0 >= failed.1,
                inputs.ticks.get(&job.id),
            );
            let mut block = ScheduleStatus::of(job, standing.clone(), failed, pause);
            block.skip_reason = firing.and_then(|f| f.skip_reason.clone());
            let seen = inputs
                .observed
                .schedules
                .get(&job.id)
                .copied()
                .unwrap_or_default();
            block.live = firing.is_some() || seen.live;
            let path = PathSchedule::of(job, zone, &standing, &block).seen(&seen);
            (
                job.id.clone(),
                ScheduleView {
                    standing,
                    block,
                    path,
                },
            )
        })
        .collect()
}

/// [`schedule_views`] as a refresh path reads them ([`PathEvidence::schedules`]).
pub fn path_schedules(views: &HashMap<String, ScheduleView>) -> PathSchedules {
    views
        .iter()
        .map(|(id, view)| (id.clone(), view.path.clone()))
        .collect()
}

#[cfg(test)]
mod tests;
