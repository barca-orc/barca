//! A capacity shared by every run of one `barca serve` (`[server] capacity`,
//! `barca serve --capacity`, #628).
//!
//! Each run admits its steps against its own capacity (`[execution] capacity`, #436): the
//! `weight=` of the steps it runs at once add up to at most that. With a shared capacity a
//! step is also admitted against one budget that every run of the server draws from, so two
//! runs that start together cannot overload the machine between them, and a light run still
//! proceeds beside a heavy one while the heavy steps take what the light ones leave.
//!
//! The runs keep their own worker pools (a pool shared between runs is a standing non-goal):
//! this is a ledger of weights in the server's process that the run coordinators ask before
//! they lease a step to a worker, not a pool.
//!
//! Admission goes by a line, with the head reserved:
//!
//! - A run asks for the step at the head of its own ready queue, and only once that step fits
//!   its own capacity.
//! - When nobody is waiting and the step fits what is left, it is admitted at once.
//! - Otherwise the run waits in line (one place per run, for its head step). Only the run at
//!   the front of the line can be admitted, when its step fits; nobody behind it is admitted
//!   first, even a lighter step that would fit. So a heavy step is never overtaken by a stream
//!   of light ones: the capacity that frees up is kept for it until it fits.
//! - A step heavier than the whole capacity counts as all of it (it runs alone on the server,
//!   with a warning at planning, as it runs alone within a run).
//!
//! Which run is at the front depends on the [`Admission`] order (`[server] admission`, #1003):
//!
//! - [`Admission::RequestedFirst`] (the default): a requested run's step (`POST /runs`, the web
//!   UI, a `--server` client, an agent) goes ahead of a scheduled run's ([`Origin`]). Runs of
//!   one origin go in the order they first asked, so an earlier request is finished before a
//!   later one starts taking turns with it, and the same among scheduled runs. A scheduled step
//!   that has waited `max_wait` (`[server] scheduled_max_wait_seconds`) goes first, so a stream
//!   of requests cannot starve the schedules. Nothing running is preempted: a requested step
//!   still waits for the steps that hold the capacity when it asks.
//! - [`Admission::FirstCome`]: the oldest ticket is at the front, whatever its run.
//!
//! Under either order the step of a run asked to queue first ([`Origin::First`], `queue:
//! "first"`, #1434) is ahead of every other ticket, a scheduled one that has waited `max_wait`
//! or is owed its share included; several such runs go in the order they first asked. Its
//! step may also be admitted up to `first_headroom` above the capacity (`[server]
//! first_headroom`, 0 by default), so it need not wait for a step that is running. No other
//! step may use that headroom: while the weight in use is above the capacity, every other
//! ticket waits.
//!
//! The capacity is a ledger: it starts nothing and wakes nobody by itself. A run that is refused
//! asks again when [`SharedCapacity::subscribe`] says weight came back or the line moved. A
//! scheduled step reaching `max_wait` changes the order with none of that happening, so a
//! refusal also names the next moment one does ([`Admit::Refused`]), and the run asks again
//! then: otherwise the step now at the front could wait beside capacity that is free (#1152).
//! That moment is right for the line and the weights as they were when the run asked, so
//! whatever moves it tells the runs that wait as well ([`SharedCapacity::moved`]): a
//! step admitted at its first ask, or one that takes its weight back after `parallel()`, changes
//! how fast each kind of work uses its share, and a run that joins the line can start the tally.
//!
//! A run gives back the weight of a step that ended and asks for its next step in one call
//! ([`SharedCapacity::release_and_try_acquire`]), so no other run can take the weight in between:
//! a requested run keeps its place from one step to the next.
//!
//! Nothing waits on itself, so there is no deadlock: what is admitted is running (or about to
//! be leased to a worker that is starting), and running steps finish (or fail, or the run is
//! cancelled), giving their weight back. A run that ends gives back everything it held and
//! leaves the line ([`SharedCapacity::leave`]).
//!
//! With a memory budget (`[server] memory_budget`, #1152) a step is admitted only when its
//! memory estimate also fits what is left of the budget ([`barca_engine::coordinator::memory_fits`]):
//! the same line, the same wake-ups, a second sum beside the weights. An estimate counts for at
//! most the whole budget, a step with no estimate for nothing, and memory held only by steps
//! stopped in `parallel()` (`parked`) never holds a step back: it comes back only once their
//! branches run.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use crate::run_host::{Admit, Load};

use serde::{Deserialize, Serialize};

/// Where a run came from, as far as the line is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// Someone asked for it: `POST /runs`, the web UI, a `--server` client, an agent.
    Requested,
    /// A cron tick of the server.
    Scheduled,
    /// Someone asked for it and for the front of the queue (`queue: "first"`, #1434): its
    /// steps are ahead of every other waiting step and may use the headroom. In the share
    /// tallies it counts as requested.
    First,
}

impl Origin {
    pub fn of(triggered_by: crate::outcome::TriggeredBy) -> Self {
        match triggered_by {
            crate::outcome::TriggeredBy::Schedule => Origin::Scheduled,
            _ => Origin::Requested,
        }
    }
}

/// How the line orders the runs that wait (`[server] admission`, #1003).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// First come, first served: the oldest ticket is at the front, whatever its run.
    FirstCome,
    /// Requested runs first, each origin in the order its runs first asked; a scheduled ticket
    /// that has waited `max_wait` goes ahead of them.
    RequestedFirst { max_wait: Duration },
}

impl Admission {
    /// `[server] admission`'s value.
    pub fn as_str(self) -> &'static str {
        match self {
            Admission::FirstCome => "first_come",
            Admission::RequestedFirst { .. } => "requested_first",
        }
    }

    /// The bound on a scheduled step's wait, in seconds; `None` under first come, first served.
    pub fn max_wait_seconds(self) -> Option<u64> {
        match self {
            Admission::FirstCome => None,
            Admission::RequestedFirst { max_wait } => Some(max_wait.as_secs()),
        }
    }
}

impl Default for Admission {
    fn default() -> Self {
        crate::config::ServerAdmission::default().into()
    }
}

impl From<crate::config::ServerAdmission> for Admission {
    fn from(setting: crate::config::ServerAdmission) -> Self {
        match setting {
            crate::config::ServerAdmission::FirstCome => Admission::FirstCome,
            crate::config::ServerAdmission::RequestedFirst { max_wait_secs } => {
                Admission::RequestedFirst {
                    max_wait: Duration::from_secs(max_wait_secs),
                }
            }
        }
    }
}

/// The capacity every run of one server shares.
#[derive(Debug)]
pub struct SharedCapacity {
    total: u32,
    source: &'static str,
    admission: Admission,
    /// Of the capacity's time, what scheduled runs get at least while requested and scheduled
    /// steps both wait for it (`[server] scheduled_share`, #1105). 0 gives them none.
    scheduled_share: f64,
    /// The weight the steps of [`Origin::First`] runs may take above `total` (`[server]
    /// first_headroom`, #1434). 0: none.
    first_headroom: u32,
    /// The memory the estimates of the steps admitted may add up to (`[server] memory_budget`,
    /// #1152). `None`: memory is not counted.
    memory_budget: Option<(u64, &'static str)>,
    inner: Mutex<Inner>,
    /// Bumped whenever weight is given back, the line moves, or the moment its order next
    /// changes by time alone does: the runs waiting try again.
    changed: tokio::sync::watch::Sender<u64>,
}

#[derive(Debug, Default)]
struct Inner {
    in_use: u32,
    /// The memory estimates of the steps admitted, all runs together, and of them what steps
    /// stopped in `parallel()` hold (#1152). 0 without a memory budget.
    memory_in_use: u64,
    memory_parked: u64,
    /// What each run holds, by run id.
    held: BTreeMap<String, Load>,
    /// The runs waiting for their head step, in the order they asked.
    line: VecDeque<Ticket>,
    /// The order in which runs first asked, by run id: runs of one origin go in this order.
    order: BTreeMap<String, u64>,
    next_order: u64,
    /// Where each run that asked came from.
    origin: BTreeMap<String, Origin>,
    /// The weight in use by origin: requested, scheduled.
    in_use_by: [u32; 2],
    /// The capacity time (weight times seconds) each origin has held since requested and
    /// scheduled work began to compete, up to `accrued_at`. Both are 0 while they do not.
    used: [f64; 2],
    accrued_at: Option<Instant>,
}

/// How long after the share's answer changes a waiting run asks again
/// ([`SharedCapacity::share_change`]).
const SHARE_CHANGE_MARGIN: Duration = Duration::from_millis(1);

fn slot(origin: Origin) -> usize {
    match origin {
        Origin::Requested | Origin::First => 0,
        Origin::Scheduled => 1,
    }
}

impl Inner {
    /// Whether requested and scheduled work both hold or wait for the capacity.
    fn competing(&self) -> bool {
        [Origin::Requested, Origin::Scheduled].into_iter().all(|o| {
            self.in_use_by[slot(o)] > 0 || self.line.iter().any(|t| slot(t.origin) == slot(o))
        })
    }

    /// The capacity time each origin has held while competing, as of `now`.
    fn used_at(&self, now: Instant) -> [f64; 2] {
        if !self.competing() {
            return [0.0; 2];
        }
        let since = self
            .accrued_at
            .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64());
        [
            self.used[0] + f64::from(self.in_use_by[0]) * since,
            self.used[1] + f64::from(self.in_use_by[1]) * since,
        ]
    }

    /// Bring `used` up to `now`, before anything that changes who holds or waits. Time spent
    /// while only one kind of work was there counts for nothing, and ends the tally.
    fn accrue(&mut self, now: Instant) {
        self.used = self.used_at(now);
        self.accrued_at = Some(now);
    }

    fn origin_of(&self, run_id: &str) -> Origin {
        self.origin
            .get(run_id)
            .copied()
            .unwrap_or(Origin::Requested)
    }
}

#[derive(Debug, Clone)]
struct Ticket {
    run_id: String,
    node: String,
    weight: u32,
    /// The step's memory estimate, at most the budget (0 without one, or without an estimate).
    memory: u64,
    origin: Origin,
    since: Instant,
}

/// What `GET /health` and `GET /queue` show of the shared capacity.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct CapacitySnapshot {
    /// The capacity (`[server] capacity`, `--capacity`).
    pub total: u32,
    /// Where it came from: `--capacity` or `[server] capacity`.
    pub source: String,
    /// The order of the line (`[server] admission`): `requested_first` or `first_come`.
    pub admission: String,
    /// Under `requested_first`, how long a scheduled step waits at most before it goes ahead of
    /// requested ones (`[server] scheduled_max_wait_seconds`); `null` under `first_come`.
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub scheduled_max_wait_seconds: Option<u64>,
    /// The weight the steps running now (or being leased) take, all runs together. It can
    /// exceed `total` by up to `first_headroom`, and after a `parallel()` step resumes.
    pub in_use: u32,
    /// The weight the steps of runs queued first may take above `total` (`[server]
    /// first_headroom`, #1434); 0 when they may take none. Experimental.
    #[serde(default)]
    pub first_headroom: u32,
    /// The memory budget every run shares (`[server] memory_budget`), in bytes (#1152). The
    /// memory fields are absent without one: the view is what it was before memory counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional, as = "Option<f64>"))]
    pub memory_budget: Option<u64>,
    /// Where `memory_budget` came from: `BARCA_SERVER_MEMORY_BUDGET` or `[server]
    /// memory_budget`; absent without a budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional))]
    pub memory_budget_source: Option<String>,
    /// The memory estimates of the steps running now (or being leased), all runs together, in
    /// bytes: estimates from recorded peaks, not what the steps use now. Absent without a budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional, as = "Option<f64>"))]
    pub memory_in_use: Option<u64>,
    /// The weight each run holds, by run id (runs holding nothing are left out).
    pub runs: Vec<HeldWeight>,
    /// The steps waiting for weight to come free, in the order they are admitted.
    pub waiting: Vec<WaitingStep>,
    /// Under `requested_first`, the share of the capacity's time scheduled runs get at least
    /// while requested and scheduled steps both wait (`[server] scheduled_share`); `null` when
    /// they get none.
    #[serde(default)]
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub scheduled_share: Option<f64>,
    /// The share scheduled runs have had since requested and scheduled work began to compete;
    /// `null` while they do not.
    #[serde(default)]
    #[cfg_attr(feature = "ts", ts(type = "number | null"))]
    pub scheduled_share_used: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct HeldWeight {
    pub run_id: String,
    pub weight: u32,
    /// The memory estimates of the run's steps, in bytes; absent without a memory budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(optional, as = "Option<f64>"))]
    pub memory_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct WaitingStep {
    pub run_id: String,
    /// The step's node id (with its partition key, when it has one).
    pub node: String,
    /// The weight it waits for: its `weight=`, at most the capacity.
    pub weight: u32,
    pub waiting_seconds: f64,
    /// Whether its run was requested or scheduled: under `requested_first`, a requested run's
    /// step goes ahead of a scheduled run's that has not waited `scheduled_max_wait_seconds`.
    /// `first` for a run asked to queue first: its step is ahead of every other.
    pub origin: Origin,
    /// Under a memory budget, the step's memory estimate in bytes (at most the budget), `null`
    /// when the step has none (#1152); absent without a budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts", ts(type = "number | null", optional))]
    pub memory_bytes: Option<u64>,
    /// Why it waits now: `weight` (its weight does not fit what is left of the capacity),
    /// `memory` (its weight fits, its memory estimate does not fit what is left of the memory
    /// budget) or `turn` (it fits, and waits for a step ahead of it in the line).
    #[serde(default = "CapacityWait::default_turn")]
    pub waiting_for: CapacityWait,
}

/// Why a step waits for the shared capacity ([`WaitingStep::waiting_for`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
#[serde(rename_all = "snake_case")]
pub enum CapacityWait {
    Weight,
    Memory,
    Turn,
}

impl CapacityWait {
    fn default_turn() -> Self {
        CapacityWait::Turn
    }
}

impl SharedCapacity {
    /// A capacity of `total` (at least 1), set by `source`, ordered by the default
    /// [`Admission`].
    pub fn new(total: usize, source: &'static str) -> Self {
        Self::with_admission(total, source, Admission::default())
    }

    /// A capacity of `total` whose line is ordered by `admission`.
    pub fn with_admission(total: usize, source: &'static str, admission: Admission) -> Self {
        let (changed, _) = tokio::sync::watch::channel(0);
        Self {
            total: u32::try_from(total.max(1)).unwrap_or(u32::MAX),
            source,
            admission,
            scheduled_share: 0.0,
            first_headroom: 0,
            memory_budget: None,
            inner: Mutex::new(Inner::default()),
            changed,
        }
    }

    /// Give scheduled runs at least `permille` thousandths of the capacity's time while
    /// requested and scheduled steps both wait for it (#1105). Only under
    /// [`Admission::RequestedFirst`].
    pub fn with_scheduled_share(mut self, permille: u16) -> Self {
        self.scheduled_share = f64::from(permille.min(1000)) / 1000.0;
        self
    }

    /// Let the steps of runs queued first ([`Origin::First`]) take up to `weight` above the
    /// capacity (`[server] first_headroom`, #1434).
    pub fn with_first_headroom(mut self, weight: u32) -> Self {
        self.first_headroom = weight;
        self
    }

    /// The weight the steps of a run of `origin` may add up to with everything else in use:
    /// the capacity, and the headroom above it for a run queued first.
    fn limit(&self, origin: Origin) -> u32 {
        match origin {
            Origin::First => self.total.saturating_add(self.first_headroom),
            Origin::Requested | Origin::Scheduled => self.total,
        }
    }

    /// Whether scheduled work is behind its share at `now`: requested and scheduled work
    /// compete, some capacity time was used since they began to, and less than the share of
    /// it by scheduled steps.
    fn scheduled_is_owed(&self, inner: &Inner, now: Instant) -> bool {
        if self.scheduled_share <= 0.0 {
            return false;
        }
        let [requested, scheduled] = inner.used_at(now);
        let total = requested + scheduled;
        total > 0.0 && scheduled < self.scheduled_share * total
    }

    /// Count the memory estimates of the steps admitted against `bytes`, set by `source`
    /// (`[server] memory_budget`, #1152).
    pub fn with_memory_budget(mut self, bytes: u64, source: &'static str) -> Self {
        self.memory_budget = Some((bytes.max(1), source));
        self
    }

    /// The memory budget, in bytes, when there is one.
    pub fn memory_budget(&self) -> Option<u64> {
        self.memory_budget.map(|(bytes, _)| bytes)
    }

    /// What a step whose memory estimate is `bytes` counts for: at most the whole budget, 0
    /// without one.
    pub(crate) fn memory_of(&self, bytes: u64) -> u64 {
        self.memory_budget().map_or(0, |budget| bytes.min(budget))
    }

    /// Whether `memory` (already [`Self::memory_of`]) fits what is left of the memory budget
    /// ([`barca_engine::coordinator::memory_fits`]); always without one.
    fn memory_fits(&self, inner: &Inner, memory: u64) -> bool {
        self.memory_budget().is_none_or(|budget| {
            barca_engine::coordinator::memory_fits(
                inner.memory_in_use.saturating_sub(inner.memory_parked),
                inner.memory_parked,
                memory,
                budget,
            )
        })
    }

    /// Why `t` waits ([`CapacityWait`]).
    fn waiting_for(&self, inner: &Inner, t: &Ticket) -> CapacityWait {
        if inner.in_use.saturating_add(t.weight) > self.limit(t.origin) {
            CapacityWait::Weight
        } else if !self.memory_fits(inner, t.memory) {
            CapacityWait::Memory
        } else {
            CapacityWait::Turn
        }
    }

    pub fn admission(&self) -> Admission {
        self.admission
    }

    /// Where `line[at]` stands: the smallest key is at the front.
    fn rank(&self, inner: &Inner, at: usize, now: Instant) -> (u8, u64, usize) {
        let t = &inner.line[at];
        let order = inner.order.get(&t.run_id).copied().unwrap_or(u64::MAX);
        match (self.admission, t.origin) {
            // Ahead of everything under either order, in the order the runs first asked.
            (_, Origin::First) => (0, order, at),
            (Admission::FirstCome, _) => (1, 0, at),
            (Admission::RequestedFirst { max_wait }, Origin::Scheduled)
                if now.saturating_duration_since(t.since) >= max_wait
                    || self.scheduled_is_owed(inner, now) =>
            {
                (1, order, at)
            }
            (_, Origin::Requested) => (2, order, at),
            (_, Origin::Scheduled) => (3, order, at),
        }
    }

    /// The earliest moment after `now` at which the order of the line changes with nothing
    /// happening: the nearest `since + max_wait` a scheduled ticket has yet to reach. `None`
    /// when no ticket has one ahead of it, and always under first come, first served.
    ///
    /// [`Self::rank`] puts a ticket first from that moment on (`>=`), so a run that asks at it
    /// is ranked by the new order.
    fn next_change(&self, inner: &Inner, now: Instant) -> Option<Instant> {
        let Admission::RequestedFirst { max_wait } = self.admission else {
            return None;
        };
        let limit = inner
            .line
            .iter()
            .filter(|t| t.origin == Origin::Scheduled)
            .filter(|t| now.saturating_duration_since(t.since) < max_wait)
            // A limit too far off to be a moment on the clock is never reached.
            .filter_map(|t| t.since.checked_add(max_wait))
            .min();
        match (limit, self.share_change(inner, now)) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// The moment after `now` at which scheduled work starts or stops being behind its share
    /// ([`Self::scheduled_is_owed`]) with nothing happening, which moves a waiting scheduled
    /// ticket to or from the front. The tallies grow at the rate of the weight each origin
    /// holds, so there is at most one such moment until something is taken or released.
    /// `None` when no scheduled ticket waits, no share is set, or the answer never changes.
    fn share_change(&self, inner: &Inner, now: Instant) -> Option<Instant> {
        if self.scheduled_share <= 0.0
            || !inner.competing()
            || !inner.line.iter().any(|t| t.origin == Origin::Scheduled)
        {
            return None;
        }
        let accrued_at = inner.accrued_at?;
        let [requested, scheduled] = inner.used;
        let [r, s] = inner.in_use_by.map(f64::from);
        // Scheduled work is owed while `owed + rate * t > 0`, `t` seconds after `accrued_at`,
        // once any time has been used at all.
        let owed = self.scheduled_share * (requested + scheduled) - scheduled;
        let rate = self.scheduled_share * (r + s) - s;
        let after = if requested + scheduled <= 0.0 {
            // Nothing used yet: the answer is "no" now and follows the rate from the first
            // moment something is.
            (rate > 0.0).then_some(0.0)?
        } else if rate == 0.0 {
            return None;
        } else {
            -owed / rate
        };
        if !after.is_finite() || after < 0.0 {
            return None;
        }
        // A moment past the crossing, so that whoever asks then sees the new answer.
        let at = accrued_at
            .checked_add(Duration::try_from_secs_f64(after).ok()?)?
            .checked_add(SHARE_CHANGE_MARGIN)?;
        (at > now).then_some(at)
    }

    /// The ticket at the front of the line: the only one that can be admitted.
    fn front(&self, inner: &Inner, now: Instant) -> Option<usize> {
        (0..inner.line.len()).min_by_key(|&at| self.rank(inner, at, now))
    }

    pub fn total(&self) -> u32 {
        self.total
    }

    pub fn source(&self) -> &'static str {
        self.source
    }

    /// What a step of `weight` counts for: at least 1, at most the whole capacity. A sensor
    /// that is not counted (#1160) has weight 0 and takes nothing.
    pub(crate) fn weight_of(&self, weight: u32) -> u32 {
        // One `min` (`total` is at least 1), not a test for 0 and then `clamp(1, ..)`: that is
        // the shape rustc 1.95 to 1.100.1 compile into a function declared never to return 0
        // (`barca_engine::coordinator::effective_weight`, #1359), and `admit` tests this
        // result for 0. It was compiled correctly here, where the upper bound is a field and
        // not a `max(1)`; the one `min` does not depend on that.
        weight.min(self.total)
    }

    /// A receiver that sees every change after which a waiting run may be admitted.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn notify(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Whether a run other than `run_id` waits in the line and the moment its order next
    /// changes by time alone ([`Self::next_change`]) is no longer `before`, what it was at
    /// `now` before the caller changed who holds or waits. Such a run was refused with the old
    /// moment and has to ask again to learn the new one (#1152).
    fn moved(&self, inner: &Inner, run_id: &str, before: Option<Instant>, now: Instant) -> bool {
        inner.line.iter().any(|t| t.run_id != run_id) && self.next_change(inner, now) != before
    }

    /// Ask for `weight` (already [`Self::weight_of`]) for `run_id`'s head step `node`, as a
    /// requested run: see [`Self::try_acquire_as`].
    pub fn try_acquire(&self, run_id: &str, node: &str, weight: u32) -> bool {
        self.try_acquire_as(run_id, node, weight, Origin::Requested)
    }

    /// Ask for `weight` for `run_id`'s head step `node`. The run takes (or keeps) its ticket in
    /// line; it is admitted (true) when its ticket is at the front ([`Admission`]) and the
    /// weight fits what is left, and then holds the weight until [`Self::release`]. Otherwise
    /// false. This is the verdict alone: a run that waits asks through
    /// [`Self::release_and_try_acquire`], whose refusal says when to ask again.
    pub fn try_acquire_as(&self, run_id: &str, node: &str, weight: u32, origin: Origin) -> bool {
        self.release_and_try_acquire(run_id, Load::default(), node, Load::weight(weight), origin)
            .admitted()
    }

    /// Give back `release` of what `run_id` holds and ask for its next head step, in one step:
    /// no other run is admitted to the weight in between, so the ordering of the line decides
    /// who gets it ([`Self::try_acquire_as`]).
    ///
    /// Refused, the run asks again when [`Self::subscribe`] says something changed, and at
    /// [`Admit::Refused`]'s `ask_again` when it names a moment ([`Self::next_change`]).
    pub fn release_and_try_acquire(
        &self,
        run_id: &str,
        release: Load,
        node: &str,
        want: Load,
        origin: Origin,
    ) -> Admit {
        self.release_and_try_acquire_load_at(run_id, release, node, want, origin, Instant::now())
    }

    #[cfg(test)]
    fn release_and_try_acquire_at(
        &self,
        run_id: &str,
        release: u32,
        node: &str,
        weight: u32,
        origin: Origin,
        now: Instant,
    ) -> Admit {
        self.release_and_try_acquire_load_at(
            run_id,
            Load::weight(release),
            node,
            Load::weight(weight),
            origin,
            now,
        )
    }

    fn release_and_try_acquire_load_at(
        &self,
        run_id: &str,
        release: Load,
        node: &str,
        want: Load,
        origin: Origin,
        now: Instant,
    ) -> Admit {
        let weight = self.weight_of(want.weight);
        let memory = self.memory_of(want.memory);
        let mut inner = self.inner.lock().unwrap();
        let inner = &mut *inner;
        inner.accrue(now);
        let next_change = self.next_change(inner, now);
        inner.origin.insert(run_id.to_string(), origin);
        let released = Self::give_back(inner, run_id, release);
        // A step that takes nothing does not wait in the line: it is admitted at once, and
        // the run's place is not held by it.
        if weight == 0 && memory == 0 {
            let was_in_line = match inner.line.iter().position(|t| t.run_id == run_id) {
                Some(at) => {
                    inner.line.remove(at);
                    true
                }
                None => false,
            };
            if released || was_in_line {
                self.notify();
            }
            return Admit::Admitted;
        }
        if !inner.order.contains_key(run_id) {
            inner.order.insert(run_id.to_string(), inner.next_order);
            inner.next_order += 1;
        }
        let was_in_line = match inner.line.iter().position(|t| t.run_id == run_id) {
            Some(at) => {
                let ticket = &mut inner.line[at];
                ticket.node = node.to_string();
                ticket.weight = weight;
                ticket.memory = memory;
                ticket.origin = origin;
                true
            }
            None => {
                inner.line.push_back(Ticket {
                    run_id: run_id.to_string(),
                    node: node.to_string(),
                    weight,
                    memory,
                    origin,
                    since: now,
                });
                false
            }
        };
        let front = self
            .front(inner, now)
            .expect("the ticket was just put in line");
        let admitted = inner.line[front].run_id == run_id
            && inner.in_use.saturating_add(weight) <= self.limit(origin)
            && self.memory_fits(inner, memory);
        if admitted {
            inner.line.remove(front);
            Self::take(
                inner,
                run_id,
                Load {
                    weight,
                    memory,
                    parked: 0,
                },
            );
        }
        // Weight came back that this run did not take, or the line moved: the next in line may
        // fit what is left. Or neither, and the order of the line now changes at another
        // moment than the runs waiting were told (a step admitted at its first ask changes how
        // fast its kind of work uses its share; a run that joins can start the tally).
        if released || (admitted && was_in_line) || self.moved(inner, run_id, next_change, now) {
            self.notify();
        }
        if admitted {
            Admit::Admitted
        } else {
            Admit::Refused {
                ask_again: self.next_change(inner, now),
            }
        }
    }

    /// Add `load` to what `run_id` holds, whether or not it fits.
    fn take(inner: &mut Inner, run_id: &str, load: Load) {
        inner.in_use += load.weight;
        let by = slot(inner.origin_of(run_id));
        inner.in_use_by[by] += load.weight;
        inner.memory_in_use += load.memory;
        inner.memory_parked += load.parked;
        let held = inner.held.entry(run_id.to_string()).or_default();
        *held = held.plus(load);
    }

    /// Take `load` off what `run_id` holds (no more than it holds). True when anything was
    /// given back.
    fn give_back(inner: &mut Inner, run_id: &str, load: Load) -> bool {
        if load.is_zero() {
            return false;
        }
        let held = inner.held.get(run_id).copied().unwrap_or_default();
        // What of `load` the run holds, part by part.
        let load = held.beyond(held.beyond(load));
        inner.in_use = inner.in_use.saturating_sub(load.weight);
        let by = slot(inner.origin_of(run_id));
        inner.in_use_by[by] = inner.in_use_by[by].saturating_sub(load.weight);
        inner.memory_in_use = inner.memory_in_use.saturating_sub(load.memory);
        inner.memory_parked = inner.memory_parked.saturating_sub(load.parked);
        let left = held.beyond(load);
        if left.is_zero() {
            inner.held.remove(run_id);
        } else {
            inner.held.insert(run_id.to_string(), left);
        }
        !load.is_zero()
    }

    /// Take `run_id` out of the line: its head step no longer waits for this capacity (it does
    /// not fit the run's own, or the run has nothing ready).
    pub(crate) fn withdraw(&self, run_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.accrue(Instant::now());
        let before = inner.line.len();
        inner.line.retain(|t| t.run_id != run_id);
        let moved = inner.line.len() != before;
        drop(inner);
        if moved {
            self.notify();
        }
    }

    /// Give back `weight` of what `run_id` holds.
    pub fn release(&self, run_id: &str, weight: u32) {
        self.release_load(run_id, Load::weight(weight));
    }

    /// Give back `load` of what `run_id` holds.
    pub fn release_load(&self, run_id: &str, load: Load) {
        if load.is_zero() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        inner.accrue(Instant::now());
        Self::give_back(&mut inner, run_id, load);
        drop(inner);
        self.notify();
    }

    /// Take `weight` for `run_id` whether or not it fits: see [`Self::force_load`].
    pub fn force(&self, run_id: &str, weight: u32) {
        self.force_load(run_id, Load::weight(weight));
    }

    /// Take `load` for `run_id` whether or not it fits: a step resumed after its `parallel()`
    /// branches, which had its weight while it waited. They gave back at least as much a
    /// moment before, so this goes over the capacity only when another run was admitted in
    /// between, and only until that step or this one ends. Also how a step stopped in
    /// `parallel()` parks its memory (`load.parked`): what running steps hold falls, which can
    /// let the step at the front in, so the waiting runs are told. They are told too when the
    /// weight taken moves the moment the order of the line next changes ([`Self::moved`]).
    pub fn force_load(&self, run_id: &str, load: Load) {
        self.force_load_at(run_id, load, Instant::now());
    }

    fn force_load_at(&self, run_id: &str, load: Load, now: Instant) {
        if load.is_zero() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        inner.accrue(now);
        let next_change = self.next_change(&inner, now);
        Self::take(&mut inner, run_id, load);
        // The weight taken changes how fast its kind of work uses its share: the order of the
        // line may change at another moment than the runs waiting were told.
        let moved = self.moved(&inner, "", next_change, now);
        drop(inner);
        if load.parked > 0 || moved {
            self.notify();
        }
    }

    /// `run_id` ended: give back all it holds and leave the line.
    pub fn leave(&self, run_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.accrue(Instant::now());
        let held = inner.held.get(run_id).copied().unwrap_or_default();
        Self::give_back(&mut inner, run_id, held);
        inner.line.retain(|t| t.run_id != run_id);
        inner.order.remove(run_id);
        inner.origin.remove(run_id);
        drop(inner);
        self.notify();
    }

    /// The weight in use, by whom, and the steps waiting.
    pub fn snapshot(&self) -> CapacitySnapshot {
        let inner = self.inner.lock().unwrap();
        let now = Instant::now();
        let mut at: Vec<usize> = (0..inner.line.len()).collect();
        at.sort_by_key(|&i| self.rank(&inner, i, now));
        let [requested, scheduled] = inner.used_at(now);
        let share_used = (requested + scheduled > 0.0)
            .then(|| ((scheduled / (requested + scheduled)) * 1000.0).round() / 1000.0);
        CapacitySnapshot {
            scheduled_share: (self.scheduled_share > 0.0
                && matches!(self.admission, Admission::RequestedFirst { .. }))
            .then_some(self.scheduled_share),
            scheduled_share_used: share_used,
            total: self.total,
            source: self.source.to_string(),
            admission: self.admission.as_str().to_string(),
            scheduled_max_wait_seconds: self.admission.max_wait_seconds(),
            in_use: inner.in_use,
            first_headroom: self.first_headroom,
            memory_budget: self.memory_budget(),
            memory_budget_source: self.memory_budget.map(|(_, source)| source.to_string()),
            memory_in_use: self.memory_budget.map(|_| inner.memory_in_use),
            runs: inner
                .held
                .iter()
                .filter(|(_, held)| held.weight > 0 || held.memory > 0)
                .map(|(run_id, held)| HeldWeight {
                    run_id: run_id.clone(),
                    weight: held.weight,
                    memory_bytes: self.memory_budget.map(|_| held.memory),
                })
                .collect(),
            waiting: at
                .into_iter()
                .map(|i| &inner.line[i])
                .map(|t| WaitingStep {
                    run_id: t.run_id.clone(),
                    node: t.node.clone(),
                    weight: t.weight,
                    waiting_seconds: (now.saturating_duration_since(t.since).as_secs_f64() * 10.0)
                        .round()
                        / 10.0,
                    origin: t.origin,
                    memory_bytes: (self.memory_budget.is_some() && t.memory > 0)
                        .then_some(t.memory),
                    waiting_for: self.waiting_for(&inner, t),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod stall_tests;
#[cfg(test)]
mod tests;
