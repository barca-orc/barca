//! Why a node is not fresh and what explains it (`specs/behavior/health.md`, "Cause" and
//! "Root"; #963, #973): the `cause` and `root` of every row of one status result, and its
//! `gap_seconds`.
//!
//! [`attribute`] is called by [`crate::health::classify`], once per status result, over rows
//! that already carry their health, refresh path and times. It reads no database: one pass
//! over the rows in dependency order, so a node finds what is above it already answered.
//!
//! The cause is the first matching row of the spec's table, in this order: `failing`,
//! `undecided`, `catching_up` (a running run computes it), `overdue`, `queued`,
//! `no_refresh_path`, `catching_up` (the next tick will).
//!
//! The root is the upstream fact that explains the node. Attribution walks up from the node
//! through inputs that are not fresh and stops at the first node whose own evidence explains
//! it: a failure, changed code, a changed environment variable, an input or a sensor whose
//! result is newer than what the node read. A node with a cause the walk does not explain
//! (nothing refreshes it, its schedule's ticks wait for a run slot) is rooted at the schedule
//! or at the point where one would have to be added; so is an undecided node no tick will
//! reach, which only a run decides.

use crate::estimates::{Evidence, PlannedRun};
use crate::refresh_path::{PathEvidence, PathSchedule};
use crate::views::{Cause, DataSignal, Health, HealthReason, NodeStatus, Root, RootKind};
use std::collections::HashMap;

/// The instant `gap_seconds` is read at: the start of `now`'s minute (unix seconds), so an
/// answer does not change with every second of the clock and a poll that finds nothing
/// changed within a minute answers the same body.
pub fn gap_instant(now: i64) -> i64 {
    now - now.rem_euclid(60)
}

/// `gap_seconds` of a classified row as of `at` ([`gap_instant`]): how long it has been out
/// of date plus how long until it is expected fresh; 0 for a fresh or undecided node.
pub fn gap_seconds(node: &NodeStatus, at: i64) -> i64 {
    if node.health.is_fresh() || node.health == Health::Undecided {
        return 0;
    }
    crate::estimates::behind_seconds(node, at) + crate::estimates::ahead_seconds(node, at)
}

/// Whether a tick of the schedule is waiting for a run slot now, or its ticks typically wait
/// longer than they are apart (queue-bound): the run queue, not the schedule, is behind.
fn waits_for_slot(schedule: &PathSchedule) -> bool {
    schedule
        .standing
        .as_ref()
        .is_some_and(|st| st.queue_bound || st.last_status.as_deref() == Some("pending"))
}

/// Whether `run` computes `node` when it is out of date: a tick's run computes its
/// schedule's targets (`has_path`: not a paused or pinned node, which a tick leaves as it
/// is), another run its targets and what is above them.
fn computes(run: &PlannedRun, node: &str, has_path: bool, evidence: PathEvidence<'_>) -> bool {
    match (&run.schedule, &run.nodes) {
        (Some(schedule), _) => {
            has_path && evidence.paths.schedules(node).iter().any(|s| s == schedule)
        }
        (None, Some(planned)) => planned.contains(node),
        (None, None) => true,
    }
}

/// What the rows before a node answered, by row.
struct Above<'a> {
    at: HashMap<&'a str, usize>,
    /// The change (or the top of the chain) the walk found for each not-fresh row.
    origin: Vec<Option<(RootKind, &'a str)>>,
    cause: Vec<Option<Cause>>,
    root: Vec<Option<Root>>,
    has_path: Vec<bool>,
    /// For a row that is not fresh: the paused node (by row) that holds it, itself or the
    /// nearest above it through inputs that are not fresh. A tick reads a paused node as it
    /// is, so no tick leaves the row fresh until that node is resumed.
    held: Vec<Option<usize>>,
}

/// The node a changed component of a run hash names (`input ID`, `sensor ID`): its row.
/// A partition key (`ID[k=v]`) names its node.
fn named<'a>(component: &str, above: &Above<'a>) -> Option<usize> {
    let id = component.split_once(' ')?.1;
    let id = id.split('[').next().unwrap_or(id);
    above.at.get(id).copied()
}

/// What an input (by row) says of a node that is out of date against it: the input's own
/// origin when it is not fresh itself (the change is further up), else the input: a sensor
/// whose observation changed, or a result newer than what the node read.
fn through<'a>(
    input: usize,
    nodes: &'a [NodeStatus],
    above: &Above<'a>,
) -> Option<(RootKind, &'a str)> {
    let up = &nodes[input];
    if !up.health.is_fresh() {
        return above.origin[input].filter(|(kind, _)| *kind != RootKind::Failure);
    }
    Some((
        if up.kind == "sensor" {
            RootKind::SensorValue
        } else {
            RootKind::Input
        },
        up.id.as_str(),
    ))
}

/// The upstream fact the walk finds for `node` (a row that is not fresh): its own evidence
/// first, then what its inputs that are not fresh found, then the node itself as the top of
/// its chain.
fn origin<'a>(
    node: &'a NodeStatus,
    nodes: &'a [NodeStatus],
    above: &Above<'a>,
) -> (RootKind, &'a str) {
    let id = node.id.as_str();
    // A failure: the node's own, or the failing node that blocks it.
    if let Some(root) = node.root.as_ref().filter(|r| r.kind == RootKind::Failure) {
        return (RootKind::Failure, root.node.as_str());
    }
    // What changed in its run hash since its last successful result: its own definition
    // first, then a declared variable, then what it reads.
    let changed = node.cache.changed.as_deref().unwrap_or(&[]);
    let part = |c: &'a String| c.split(' ').next().unwrap_or(c);
    // What it reads: an input, a sensor, a source value, and an upstream node's function
    // named as a helper (`inputs={"orders": orders}` references it).
    let is_input = |c: &'a String| match part(c) {
        "input" | "sensor" | "value" => true,
        "helper" => named(c, above).is_some(),
        _ => false,
    };
    if changed.iter().any(|c| !is_input(c) && part(c) != "env") {
        return (RootKind::Code, id);
    }
    if changed.iter().any(|c| part(c) == "env") {
        return (RootKind::Env, id);
    }
    for component in changed.iter().filter(|c| is_input(c)) {
        match named(component, above) {
            Some(input) => {
                if let Some(found) = through(input, nodes, above) {
                    return found;
                }
            }
            // A source value, or an input outside the scope: the change is on the node.
            None => return (RootKind::Input, id),
        }
    }
    // A result recorded before its components were (no `changed`): the cause alone.
    let causes = node.cache.change_causes.as_deref().unwrap_or(&[]);
    let has = |cause: &str| causes.iter().any(|c| c == cause);
    if changed.is_empty() {
        if has("code_changed") {
            return (RootKind::Code, id);
        }
        if has("env_changed") {
            return (RootKind::Env, id);
        }
        if has("inputs_changed") {
            return (RootKind::Input, id);
        }
    }
    // Older than an input's newest result (`behind_input`).
    for signal in &node.signals {
        if let DataSignal::BehindInput { input, .. } = signal
            && let Some(found) = above
                .at
                .get(input.as_str())
                .and_then(|input| through(*input, nodes, above))
        {
            return found;
        }
    }
    // Out of date because of what is above it: the first input, in dependency order, that
    // is not fresh and explained.
    let inherited = node
        .inputs
        .iter()
        .filter_map(|input| above.at.get(input.as_str()).copied())
        .filter(|input| !nodes[*input].health.is_fresh())
        .filter_map(|input| {
            above.origin[input]
                .filter(|(kind, _)| *kind != RootKind::Failure)
                .map(|found| (input, found))
        })
        .min_by_key(|(input, _)| *input);
    if let Some((_, found)) = inherited {
        return found;
    }
    // The top of its chain: nothing on it or above it says more.
    let kind = match (node.health, node.health_reason) {
        (Health::Undecided, _) => RootKind::Undecided,
        (Health::NeverRun, _) | (_, HealthReason::Partial) => RootKind::NeverRun,
        (_, HealthReason::ScheduleLate) => RootKind::SchedulerOff,
        _ => RootKind::Input,
    };
    (kind, id)
}

/// The `cause` and `root` of every row of `nodes`, which [`crate::health::classify`] has
/// given their health, failure root, refresh path and times: one status result, in
/// dependency order. `(None, None)` exactly for a fresh row.
pub fn attribute(
    nodes: &[NodeStatus],
    evidence: Evidence<'_>,
) -> Vec<(Option<Cause>, Option<Root>)> {
    if nodes.iter().all(|n| n.health.is_fresh()) {
        return vec![(None, None); nodes.len()];
    }
    let mut above = Above {
        at: nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.id.as_str(), i))
            .collect(),
        origin: vec![None; nodes.len()],
        cause: vec![None; nodes.len()],
        root: vec![None; nodes.len()],
        has_path: vec![false; nodes.len()],
        held: vec![None; nodes.len()],
    };
    for (i, node) in nodes.iter().enumerate() {
        let path = crate::refresh_path::path_schedule(&node.id, evidence.path);
        above.has_path[i] = path.is_some();
        if node.health.is_fresh() {
            continue;
        }
        let found = origin(node, nodes, &above);
        above.origin[i] = Some(found);
        // What holds it: a paused node that is not fresh, itself or above it.
        let holder = if evidence.path.paused.contains(&node.id) {
            Some(i)
        } else {
            node.inputs
                .iter()
                .filter_map(|input| above.at.get(input.as_str()).copied())
                .filter(|input| !nodes[*input].health.is_fresh())
                .filter_map(|input| above.held[input])
                .min()
        };
        above.held[i] = holder;
        // A run that leaves it fresh: one that computes it and, where a paused node holds
        // it, computes that node too, which only a run someone asked for does.
        let plans = |running: bool| {
            evidence.timing.runs.iter().find(|r| {
                r.running == running
                    && computes(r, &node.id, path.is_some(), evidence.path)
                    && holder.is_none_or(|holder| {
                        r.schedule.is_none() && computes(r, &nodes[holder].id, false, evidence.path)
                    })
            })
        };
        let failure = node.root.as_ref().filter(|r| r.kind == RootKind::Failure);
        let waiting = plans(false);
        // A tick of its refresh path will come.
        let reached = path.is_some_and(|(_, s)| s.next_tick.is_some());
        // That tick waits, or typically waits, for a run slot.
        let slot_wait = path.is_some_and(|(_, s)| s.next_tick.is_some() && waits_for_slot(s));
        // The schedule whose queue explains the node: its path's, or a waiting tick's, when
        // its ticks wait for a run slot longer than they are apart (queue-bound). A tick
        // that only waits now is a moment, not an explanation: the node keeps the change
        // that made it out of date as its root.
        let bound = |id: &str| {
            evidence
                .path
                .schedules
                .get(id)
                .and_then(|s| s.standing.as_ref())
                .is_some_and(|st| st.queue_bound)
        };
        let queue = path
            .filter(|(id, s)| s.next_tick.is_some() && bound(id))
            .map(|(id, _)| id)
            .or(waiting
                .and_then(|r| r.schedule.as_deref())
                .filter(|id| bound(id)));
        let cause = if failure.is_some() || path.is_some_and(|(_, s)| s.failing) {
            Cause::Failing
        } else if node.health == Health::Undecided {
            Cause::Undecided
        } else if plans(true).is_some() {
            Cause::CatchingUp
        } else if path.is_some_and(|(_, s)| s.off()) || (holder.is_some() && waiting.is_none()) {
            Cause::NoRefreshPath
        } else if node
            .refresh_path
            .as_ref()
            .is_some_and(|p| p.missed_ticks >= 1)
        {
            Cause::Overdue
        } else if waiting.is_some() || slot_wait {
            Cause::Queued
        } else if !reached {
            Cause::NoRefreshPath
        } else {
            Cause::CatchingUp
        };
        // What a node no tick will reach hangs on: its path's schedule when that is paused;
        // the scheduler, one root for every schedule nothing fires; a paused node itself;
        // else the topmost node of the chain that nothing refreshes.
        let unreached = || match path {
            Some((schedule, state)) if state.paused => Root::of(RootKind::SchedulePaused, schedule),
            Some(_) => Root::scheduler_off(),
            None if evidence.path.paused.contains(&node.id) => {
                Root::of(RootKind::SchedulePaused, &node.id)
            }
            None => node
                .inputs
                .iter()
                .filter_map(|input| above.at.get(input.as_str()).copied())
                .filter(|input| {
                    !above.has_path[*input]
                        && above.root[*input].as_ref().is_some_and(|root| {
                            matches!(root.kind, RootKind::NoSchedule | RootKind::SchedulePaused)
                        })
                })
                .min()
                .and_then(|input| above.root[input].clone())
                .unwrap_or_else(|| Root::of(RootKind::NoSchedule, &node.id)),
        };
        let root = match cause {
            Cause::Failing => match (failure, path) {
                (Some(root), _) => root.clone(),
                (None, Some((schedule, _))) => Root::failure(schedule),
                (None, None) => Root::failure(&node.id),
            },
            Cause::Queued if queue.is_some() => {
                Root::of(RootKind::Queue, queue.unwrap_or(&node.id))
            }
            Cause::NoRefreshPath => match holder {
                Some(holder) => Root::of(RootKind::SchedulePaused, &nodes[holder].id),
                None => unreached(),
            },
            // Only a run decides it. Where no tick will come, what holds it is that, not
            // the change above it: waiting clears nothing.
            Cause::Undecided if !reached => unreached(),
            // A late schedule, or a target of one nothing serves: the scheduler, when none
            // fires it. A schedule that is late under a running scheduler (its runs outlast
            // its interval) is behind its own slots: the scheduled node is the fact.
            _ if found.0 == RootKind::SchedulerOff => {
                let schedule = evidence.path.schedules.get(found.1).or_else(|| {
                    crate::refresh_path::path_schedule(found.1, evidence.path).map(|(_, s)| s)
                });
                match schedule.is_none_or(PathSchedule::off) {
                    true => Root::scheduler_off(),
                    false => Root::of(RootKind::Input, found.1),
                }
            }
            _ => Root::of(found.0, found.1),
        };
        above.cause[i] = Some(cause);
        above.root[i] = Some(root);
    }
    above.cause.into_iter().zip(above.root).collect()
}

#[cfg(test)]
mod tests;
