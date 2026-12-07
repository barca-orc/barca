//! Batched calls (RFC-0013): which items share one worker call, and when a call's items are
//! settled or released for retry.

use super::*;

/// The calls of one batched node that are formed as the run goes ([`Coordinator::defer_calls`]):
/// selected keys in key order, cut into calls of `size` once it is known which run. A
/// single-load group includes the keys decided to run; a group across loads also includes
/// undecided members, explicitly omitted later when cached or blocked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredCalls {
    /// How many keys a call holds (`batch=N`, `max_size=N`); the last call holds the rest.
    pub size: usize,
    /// The number the first call's id is made from (`b<n>`); each later call takes the next.
    pub first_id: u64,
    /// The display ids of the keys, in key order.
    pub members: Vec<String>,
}

/// Where one key of a [`Deferred`] group stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Slot {
    /// Its inputs are not over (or it is not loaded yet).
    Waiting,
    /// It can run: it takes the next place in a call.
    Ready(ItemId),
    /// It will never run (cached, blocked, or absent from a single load): it takes no place.
    Off,
}

/// One [`DeferredCalls`] in progress. A call is formed from the keys in front of `cursor`
/// only: every key before it is known to run or not, so the call holds what it would have
/// held had the calls been cut after every key's inputs were over.
#[derive(Debug)]
pub(super) struct Deferred {
    size: usize,
    next_id: u64,
    slots: VecDeque<Slot>,
    total: usize,
    /// The first key not yet known to run or not.
    cursor: usize,
    /// The keys before `cursor` that run and are in no call yet: fewer than `size`.
    pending: Vec<ItemId>,
}

impl<W: Schedulable> Coordinator<W> {
    /// Before [`Self::load_phase`]: the calls of these keys are not known yet. Each group is
    /// cut into calls of its `size` in key order over the keys that run, which is known for
    /// a key only when its inputs are over: an input that failed leaves the key out and
    /// moves every later key up. So a call is formed, and its keys queued together, as soon
    /// as every key up to its last one is ready or will never run, not when the last key of
    /// the group is (#1192). The calls are those a grouping made after every input was over
    /// would have given. They are listed by [`Self::take_formed_calls`].
    pub fn defer_calls(&mut self, groups: Vec<DeferredCalls>) {
        for group in groups {
            let index = self.begin_deferred_calls(group.size, group.first_id, group.members.len());
            self.register_members(index, group.members, false);
        }
    }

    /// Reserve call numbers for a count-cut domain. Only admitted members occupy slots.
    pub fn begin_deferred_calls(&mut self, size: usize, first_id: u64, total: usize) -> usize {
        let index = self.deferred.len();
        self.deferred.push(Deferred {
            size: size.max(1),
            next_id: first_id,
            slots: VecDeque::new(),
            total,
            cursor: 0,
            pending: Vec::new(),
        });
        index
    }

    /// Append the next preparation fragment in declared key order, before its cache decisions.
    pub fn append_deferred_members(&mut self, group: usize, members: Vec<String>) {
        self.register_members(group, members, true);
    }

    fn register_members(&mut self, index: usize, members: Vec<String>, across_loads: bool) {
        let group = &mut self.deferred[index];
        let start = group.cursor + group.slots.len();
        assert!(members.len() <= group.total - start);
        let pending = if across_loads {
            &mut self.deferred_later
        } else {
            &mut self.deferred_assign
        };
        for (offset, member) in members.into_iter().enumerate() {
            group.slots.push_back(Slot::Waiting);
            assert!(pending.insert(member, (index, start + offset)).is_none());
        }
    }

    /// A prepared member that was cached or blocked takes no place in the count cut.
    pub fn omit_deferred_member(&mut self, display: &str) {
        if let Some((group, position)) = self.deferred_later.remove(display) {
            let group_state = &mut self.deferred[group];
            group_state.slots[position - group_state.cursor] = Slot::Off;
            self.advance_deferred(group);
        }
    }

    /// The calls formed for [`Self::defer_calls`] groups since this was last called: (the
    /// call's id, the display ids of its keys in key order), in the order they were formed.
    pub fn take_formed_calls(&mut self) -> Vec<(String, Vec<String>)> {
        std::mem::take(&mut self.formed)
    }

    /// `id`, a key of a deferred group in no call yet, can run (`ready`) or never will.
    /// Returns false for any other item.
    pub(super) fn resolve_deferred(&mut self, id: ItemId, ready: bool) -> bool {
        if self.call_of.contains_key(&id) {
            return false;
        }
        let Some(&(d, position)) = self.deferred_of.get(&id) else {
            return false;
        };
        let group = &mut self.deferred[d];
        if let Some(slot) = position
            .checked_sub(group.cursor)
            .and_then(|at| group.slots.get_mut(at))
            && *slot == Slot::Waiting
        {
            *slot = if ready { Slot::Ready(id) } else { Slot::Off };
            self.advance_deferred(d);
        }
        true
    }

    /// Form every call of group `d` whose keys are all known now.
    fn advance_deferred(&mut self, d: usize) {
        loop {
            let group = &mut self.deferred[d];
            while group.pending.len() < group.size {
                match group.slots.front().copied() {
                    None | Some(Slot::Waiting) => break,
                    Some(Slot::Ready(id)) => group.pending.push(id),
                    Some(Slot::Off) => {}
                }
                group.slots.pop_front();
                group.cursor += 1;
            }
            let over = group.cursor == group.total;
            if group.pending.is_empty() || (group.pending.len() < group.size && !over) {
                if over {
                    // Nothing is read of it again.
                    group.slots = VecDeque::new();
                }
                return;
            }
            let members = std::mem::take(&mut group.pending);
            let id = format!("b{}", group.next_id);
            group.next_id += 1;
            self.formed.push((
                id.clone(),
                members
                    .iter()
                    .filter_map(|m| self.items.get(m))
                    .map(|item| item.step_id.display())
                    .collect(),
            ));
            let index = self.calls.insert(Call {
                id,
                attached: members.len(),
                members: members.iter().copied().map(Some).collect(),
                counted: members.iter().copied().collect(),
                ..Default::default()
            });
            for m in members {
                self.call_of.insert(m, index);
                self.ready.push_back(m);
            }
        }
    }

    /// After loading: a key of a deferred group that was not loaded takes no place.
    fn settle_deferred(&mut self) {
        let first = std::mem::replace(&mut self.deferred_settled, self.deferred.len());
        // Loading removes assigned members. Only this load's missing members are left;
        // domains spanning future loads live separately and are never rescanned here.
        for (_, (group, position)) in std::mem::take(&mut self.deferred_assign) {
            let group = &mut self.deferred[group];
            group.slots[position - group.cursor] = Slot::Off;
        }
        for group in first..self.deferred.len() {
            self.advance_deferred(group);
        }
    }

    /// Group the items this phase will load into calls, before [`Self::load_phase`]: each call
    /// is `(its id, the display ids of its keys in key order)`. An item of a call is leased
    /// with the rest of its call, once every one of them is ready.
    pub fn assign_calls(&mut self, calls: Vec<(String, Vec<String>)>) {
        for (id, members) in calls {
            let index = self.calls.insert(Call {
                id,
                unreleased: members.len(),
                members: vec![None; members.len()],
                ..Default::default()
            });
            self.unsettled_calls.push(index);
            for (position, m) in members.into_iter().enumerate() {
                self.call_assign.insert(m, (index, position));
            }
        }
    }

    /// Declare the nodes (base ids) that take a list of keys, before [`Self::load_phase`]. A
    /// key of one that is loaded without a call assigned (by [`Self::assign_calls`]) gets a
    /// call of its own, with the id `u<n>`, `n` counting from `first_id`: the function of a
    /// batched node is never called with a single key (RFC-0013). They are listed by
    /// [`Self::unassigned_calls`].
    pub fn require_calls(&mut self, batched: HashSet<String>, first_id: u64) {
        self.batched.extend(batched);
        self.next_unassigned = first_id;
    }

    /// The calls [`Self::require_calls`] made for keys that were assigned none: (the call's
    /// id, the key's display id), in load order. Empty when the planner assigned every key.
    pub fn unassigned_calls(&self) -> &[(String, String)] {
        &self.unassigned
    }

    /// [`Self::unassigned_calls`], taken: a run that loads more than once reads each load's.
    pub fn take_unassigned_calls(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.unassigned)
    }

    /// Give a key of a batched node that was assigned no call a call of its own (see
    /// [`Self::require_calls`]).
    pub(super) fn call_for_unassigned(&mut self, id: ItemId, step_id: &barca_model::StepId) {
        if step_id.partition.is_empty() || !self.batched.contains(step_id.base_id()) {
            return;
        }
        // Its call is formed when the keys before it are known ([`Self::defer_calls`]).
        if let Some(place) = self
            .deferred_assign
            .remove(&step_id.display())
            .or_else(|| self.deferred_later.remove(&step_id.display()))
        {
            self.deferred_of.insert(id, place);
            return;
        }
        let call = format!("u{}", self.next_unassigned);
        self.next_unassigned += 1;
        self.unassigned.push((call.clone(), step_id.display()));
        let index = self.calls.insert(Call {
            id: call,
            attached: 1,
            unreleased: 1,
            members: vec![Some(id)],
            ..Default::default()
        });
        self.call_of.insert(id, index);
    }

    /// Whether `item`'s function takes a list of keys: it is a key of a call, or of a node
    /// declared batched (see [`Self::require_calls`]).
    pub(crate) fn takes_keys(&self, item: ItemId) -> bool {
        self.call_of.contains_key(&item)
            || self.items.get(&item).is_some_and(|i| {
                !i.step_id.partition.is_empty() && self.batched.contains(i.step_id.base_id())
            })
    }

    /// After loading: a call whose keys were not all loaded waits only for the ones that were.
    pub(super) fn settle_calls(&mut self) {
        // The calls of earlier loads are settled, and may be in flight.
        for c in std::mem::take(&mut self.unsettled_calls) {
            if self.calls[c].attached == 0 {
                self.calls.remove(c);
                continue;
            }
            let loaded = self.calls[c].members.iter().flatten().count();
            let call = &mut self.calls[c];
            let missing = call
                .unreleased
                .saturating_sub(loaded.saturating_sub(call.counted.len()));
            if missing > 0 {
                call.unreleased -= missing;
                if call.unreleased == 0 {
                    self.release_call(c);
                }
            }
        }
        // Its table is read only while loading: give its memory back, not just its keys.
        self.call_assign = HashMap::new();
        self.settle_deferred();
    }

    pub(super) fn detach_call_member(&mut self, c: usize) {
        self.calls[c].attached -= 1;
        if self.calls[c].attached == 0 {
            self.calls.remove(c);
        }
    }

    /// The id of the call `item` belongs to, if it is a key of a batched call.
    pub(crate) fn call_id(&self, item: ItemId) -> Option<&str> {
        self.call_of.get(&item).map(|&c| self.calls[c].id.as_str())
    }

    /// Whether two items are keys of the same call.
    pub(crate) fn same_call(&self, a: ItemId, b: ItemId) -> bool {
        match (self.call_of.get(&a), self.call_of.get(&b)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        }
    }

    /// `id` will never run (its upstream failed): its call does not wait for it.
    pub(super) fn count_off_call(&mut self, id: ItemId) {
        if self.resolve_deferred(id, false) {
            return;
        }
        let Some(&c) = self.call_of.get(&id) else {
            return;
        };
        let call = &mut self.calls[c];
        if call.counted.insert(id) {
            call.unreleased = call.unreleased.saturating_sub(1);
            if call.unreleased == 0 {
                self.release_call(c);
            }
        }
    }

    /// Queue the held keys of call `c` together, in key order.
    pub(super) fn release_call(&mut self, c: usize) {
        let held: HashSet<ItemId> = std::mem::take(&mut self.calls[c].held)
            .into_iter()
            .collect();
        for &m in self.calls[c].members.iter().flatten() {
            if held.contains(&m) {
                self.ready.push_back(m);
            }
        }
    }

    /// A key of a call was reported (or returned unstarted): one fewer outstanding, and the
    /// keys to retry go back together once the attempt is over.
    pub(super) fn call_reported(&mut self, id: ItemId) {
        let Some(&c) = self.call_of.get(&id) else {
            return;
        };
        let call = &mut self.calls[c];
        call.outstanding = call.outstanding.saturating_sub(1);
        if call.outstanding == 0 && call.attempt_failed > 0 {
            self.record_attempt(c);
        }
        self.release_retries(c);
    }

    /// The attempt of call `c` that just ended had failed keys: keep what it was (#1181).
    fn record_attempt(&mut self, c: usize) {
        let call = &mut self.calls[c];
        let failed = std::mem::take(&mut call.attempt_failed);
        let size = call.members.iter().flatten().count();
        let again = call.retry.len();
        // As `release_retries` divides them.
        let (next_calls, next_size) = match (again, size) {
            (0, _) => (0, 0),
            (_, 0 | 1) => (1, again),
            _ => {
                let limit = size.div_ceil(2);
                (again.div_ceil(limit), limit.min(again))
            }
        };
        let node = call
            .members
            .iter()
            .flatten()
            .next()
            .and_then(|m| self.items.get(m))
            .map(|item| item.step_id.base_id().to_string())
            .unwrap_or_default();
        let call = &mut self.calls[c];
        self.call_attempts.push(CallAttempt {
            node,
            call: call.id.clone(),
            keys: call.attempt_keys.max(failed),
            failed,
            again,
            next_calls,
            next_size,
            seconds: call.started.map_or(0.0, |t| t.elapsed().as_secs_f64()),
            error: call.attempt_error.take().unwrap_or_default(),
        });
    }

    /// Every attempt of a batched call in which a key failed, in the order they ended.
    pub fn call_attempts(&self) -> &[CallAttempt] {
        &self.call_attempts
    }

    /// The attempts not yet returned by this: what the I/O loop prints as it goes.
    pub(crate) fn untold_call_attempts(&mut self) -> &[CallAttempt] {
        let from = self.call_attempts_told;
        self.call_attempts_told = self.call_attempts.len();
        &self.call_attempts[from..]
    }

    pub(super) fn release_retries(&mut self, c: usize) {
        let call = &self.calls[c];
        if call.outstanding > 0
            || call.retry.is_empty()
            || call.retry.iter().any(|m| self.waiting_retry.contains(m))
        {
            return;
        }
        let retry = std::mem::take(&mut self.calls[c].retry);
        let size = self.calls[c].members.iter().flatten().count();
        if size > 1 {
            let limit = size.div_ceil(2);
            let parent_id = self.calls[c].id.clone();
            for (part, members) in retry.chunks(limit).enumerate() {
                let index = self.calls.insert(Call {
                    attached: members.len(),
                    id: format!("{parent_id}-retry-{part}"),
                    members: members.iter().copied().map(Some).collect(),
                    ..Default::default()
                });
                for &m in members {
                    self.call_of.insert(m, index);
                    self.detach_call_member(c);
                    self.ready.push_back(m);
                }
            }
        } else {
            for m in retry {
                self.ready.push_back(m);
            }
        }
    }

    // ─── Scheduling ────────────────────────────────────────────────────────
}
