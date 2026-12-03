//! How items end: completion, failure and the cascade that skips dependents, and the outputs
//! recorded for them.

use super::*;

impl Coordinator {
    pub(crate) fn on_item_skipped(&mut self, id: ItemId, reason: String, elapsed: f64) {
        self.executing.remove(&id);
        self.skipped.insert(id);
        self.terminal(id);
        self.explicit_skips.insert(id, (reason, elapsed));
        self.call_reported(id);
        self.cascade_failure(id);
    }

    pub fn explicit_skips(&self) -> &HashMap<ItemId, (String, f64)> {
        &self.explicit_skips
    }

    /// Retain the original cause even if a later attempt succeeds or fails differently.
    pub(crate) fn record_worker_failure(&mut self, item: ItemId, error: &str) {
        if self.worker_failures.len() < barca_model::run_explain::WORKER_FAILURE_LIMIT {
            self.worker_failures
                .entry(item)
                .or_insert_with(|| barca_model::run_explain::bounded_worker_error(error));
        }
    }

    pub fn worker_failures(&self) -> &HashMap<ItemId, String> {
        &self.worker_failures
    }

    /// Mark an item as completed. Unblocks dependents into the ready queue.
    pub(crate) fn on_item_completed(&mut self, item_id: ItemId) {
        self.executing.remove(&item_id);
        self.done.insert(item_id);
        self.terminal(item_id);
        self.call_reported(item_id);
        self.hand_over(item_id);

        // Check if item belongs to a parallel group
        if let Some(group_id) = self.items[&item_id].group {
            let group = self.groups.get_mut(&group_id).unwrap();
            group.completed_count += 1;
        }

        // Unblock dependents
        self.unblock_dependents(item_id);
    }

    /// Give the artifact of `item_id`, which is done, to the items of later loads that read it
    /// (`foreign`): its own load may be released before they are dispatched.
    pub(super) fn hand_over(&mut self, item_id: ItemId) {
        if self.foreign.is_empty() {
            return;
        }
        let Some(path) = self.outputs.get(&item_id).map(|a| a.path.clone()) else {
            return;
        };
        if path.is_empty() {
            return;
        }
        let display = self.items[&item_id].step_id.display();
        let readers: Vec<ItemId> = self
            .dependents
            .get(&item_id)
            .into_iter()
            .flatten()
            .copied()
            .filter(|d| self.foreign.contains(d))
            .collect();
        for reader in readers {
            self.take_input(reader, &display, &path);
        }
    }

    /// Write `path`, the artifact of the item `display`, into `reader` for each parameter that
    /// reads it and has no artifact yet.
    pub(super) fn take_input(&mut self, reader: ItemId, display: &str, path: &str) {
        let Some(item) = self.items.get_mut(&reader) else {
            return;
        };
        let params: Vec<String> = item
            .spec
            .upstream_inputs
            .iter()
            .filter(|(param, up)| {
                up.as_str() == display
                    && !item.spec.collected_inputs.contains_key(*param)
                    && item
                        .spec
                        .dag_inputs
                        .get(*param)
                        .is_none_or(String::is_empty)
            })
            .map(|(param, _)| param.clone())
            .collect();
        for param in params {
            item.spec.dag_inputs.insert(param, path.to_string());
        }
    }

    /// Mark an item as failed after an attempt that ran for `elapsed`. Retries if budget
    /// remains, else cascades. Backoff delay grows linearly: `retry_backoff_seconds * attempts`.
    pub(crate) fn on_item_failed(
        &mut self,
        item_id: ItemId,
        error: String,
        elapsed: std::time::Duration,
    ) -> FailureAction {
        self.on_item_failed_in(item_id, error, elapsed, None)
    }

    /// Allow `item_id` one attempt beyond its `retries`, for an attempt that failed because its
    /// worker's process was unusable (an invalidated duckdb database, #1083) and not because
    /// of the step. Once per item: a step that makes every fresh worker unusable fails for
    /// good on its second such attempt. True when this call granted it.
    pub(crate) fn grant_fresh_retry(&mut self, item_id: ItemId) -> bool {
        match self.items.get_mut(&item_id) {
            Some(item) if item.fresh_retries == 0 => {
                item.fresh_retries = 1;
                true
            }
            _ => false,
        }
    }

    /// [`Coordinator::on_item_failed`] for an attempt whose worker said where it failed.
    pub(crate) fn on_item_failed_in(
        &mut self,
        item_id: ItemId,
        error: String,
        elapsed: std::time::Duration,
        phase: Option<barca_compile::dispatch::ErrorPhase>,
    ) -> FailureAction {
        self.executing.remove(&item_id);

        let now = std::time::SystemTime::now();
        let attempt_start = now.checked_sub(elapsed).unwrap_or(now);
        let first = *self
            .first_attempt_at
            .entry(item_id)
            .or_insert(attempt_start);

        let can_split = self
            .call_of
            .get(&item_id)
            .is_some_and(|&c| self.calls[c].members.iter().flatten().count() > 1);
        if let Some(&c) = self.call_of.get(&item_id) {
            let call = &mut self.calls[c];
            call.attempt_failed += 1;
            if call.attempt_error.is_none() {
                call.attempt_error = Some(error.lines().next().unwrap_or("").trim().to_string());
            }
        }
        let item = self.items.get_mut(&item_id).unwrap();

        if can_split || item.attempts < item.spec.retries + item.fresh_retries {
            let backoff = item.spec.retry_backoff_seconds * item.attempts as f64;
            if let Some(&c) = self.call_of.get(&item_id) {
                // A key of a call: tried again with the call's other failed keys, once every
                // key of this attempt is reported.
                self.calls[c].retry.push(item_id);
                let action = if backoff > 0.0 {
                    self.waiting_retry.insert(item_id);
                    FailureAction::RetryAfter(std::time::Duration::from_secs_f64(backoff))
                } else {
                    FailureAction::RetryNow
                };
                self.call_reported(item_id);
                return action;
            }
            if backoff > 0.0 {
                self.waiting_retry.insert(item_id);
                FailureAction::RetryAfter(std::time::Duration::from_secs_f64(backoff))
            } else {
                self.ready.push_back(item_id);
                FailureAction::RetryNow
            }
        } else {
            self.call_reported(item_id);
            // Permanent failure
            self.failed.insert(item_id, error);
            self.terminal(item_id);
            if let Some(phase) = phase {
                self.failure_phases.insert(item_id, phase);
            }
            self.failure_clocks.insert(
                item_id,
                (first, now.duration_since(first).unwrap_or(elapsed)),
            );

            if let Some(group_id) = self.items[&item_id].group {
                let group = self.groups.get_mut(&group_id).unwrap();
                group.completed_count += 1;
            }

            self.cascade_failure(item_id);
            FailureAction::Failed
        }
    }

    pub fn failed_items(&self) -> Vec<(ItemId, &str)> {
        self.failed
            .iter()
            .map(|(id, msg)| (*id, msg.as_str()))
            .collect()
    }

    /// When a permanently failed item's first attempt started, and the wall time from then
    /// to its permanent failure (retries and backoff included).
    pub fn failure_clock(
        &self,
        item_id: ItemId,
    ) -> Option<(std::time::SystemTime, std::time::Duration)> {
        self.failure_clocks.get(&item_id).copied()
    }

    /// Where a permanently failed item failed, when its worker reported it.
    pub fn failure_phase(&self, item_id: ItemId) -> Option<barca_compile::dispatch::ErrorPhase> {
        self.failure_phases.get(&item_id).copied()
    }

    pub fn skipped_items(&self) -> Vec<ItemId> {
        self.skipped.iter().copied().collect()
    }

    pub(crate) fn is_done(&self, item_id: ItemId) -> bool {
        self.done.contains(&item_id)
    }

    /// Record an output artifact for a completed item.
    pub(crate) fn record_output(
        &mut self,
        item_id: ItemId,
        artifact: Box<barca_proc::protocol::ArtifactRef>,
    ) {
        if let Some(item) = self.items.get(&item_id) {
            self.output_by_display
                .insert(item.step_id.display(), item_id);
        }
        self.outputs.insert(item_id, artifact);
    }

    /// The recorded output of the item whose display id is `display_id`, if any.
    pub(crate) fn output_for_display(
        &self,
        display_id: &str,
    ) -> Option<&barca_proc::protocol::ArtifactRef> {
        self.output_by_display
            .get(display_id)
            .and_then(|id| self.outputs.get(id))
            .map(|artifact| &**artifact)
    }

    /// Return all recorded outputs.
    pub fn outputs(&self) -> &HashMap<ItemId, Box<barca_proc::protocol::ArtifactRef>> {
        &self.outputs
    }

    // ─── Internal helpers ─────────────────────────────────────────────────

    /// Cascade a failure through data-dependency edges.
    pub(super) fn cascade_failure(&mut self, item_id: ItemId) {
        let dependents = self.dependents.get(&item_id).cloned().unwrap_or_default();

        for dep_id in dependents {
            if self.done.contains(&dep_id)
                || self.failed.contains_key(&dep_id)
                || self.skipped.contains(&dep_id)
            {
                continue;
            }

            let dep_kind = self.items[&dep_id]
                .deps
                .iter()
                .find(|d| d.upstream == item_id)
                .map(|d| d.kind);

            match dep_kind {
                Some(DepKind::Data) => {
                    self.skipped.insert(dep_id);
                    self.terminal(dep_id);
                    self.pending.remove(&dep_id);
                    self.ready.remove(dep_id);
                    self.count_off_call(dep_id);
                    self.cascade_failure(dep_id);
                }
                Some(DepKind::Ordering) => {
                    if let Some(unsatisfied) = self.pending.get_mut(&dep_id) {
                        unsatisfied.remove(&item_id);
                        if unsatisfied.is_empty() {
                            self.pending.remove(&dep_id);
                            let should_skip = self.items[&dep_id].deps.iter().any(|d| {
                                d.kind == DepKind::Data
                                    && (self.failed.contains_key(&d.upstream)
                                        || self.skipped.contains(&d.upstream))
                            });
                            if should_skip {
                                self.skipped.insert(dep_id);
                                self.terminal(dep_id);
                                self.count_off_call(dep_id);
                                self.cascade_failure(dep_id);
                            } else {
                                self.mark_ready(dep_id);
                            }
                        }
                    }
                }
                None => {}
            }
        }
        self.settle_gates(item_id);
    }

    /// Unblock dependents after successful completion.
    pub(super) fn unblock_dependents(&mut self, item_id: ItemId) {
        let dependents = self.dependents.get(&item_id).cloned().unwrap_or_default();

        for dep_id in dependents {
            if self.done.contains(&dep_id)
                || self.failed.contains_key(&dep_id)
                || self.skipped.contains(&dep_id)
            {
                continue;
            }

            if let Some(unsatisfied) = self.pending.get_mut(&dep_id) {
                unsatisfied.remove(&item_id);
                if unsatisfied.is_empty() {
                    self.pending.remove(&dep_id);
                    let should_skip = self.items[&dep_id].deps.iter().any(|d| {
                        d.kind == DepKind::Data
                            && (self.failed.contains_key(&d.upstream)
                                || self.skipped.contains(&d.upstream))
                    });
                    if should_skip {
                        self.skipped.insert(dep_id);
                        self.terminal(dep_id);
                        self.count_off_call(dep_id);
                        self.cascade_failure(dep_id);
                    } else {
                        self.mark_ready(dep_id);
                    }
                }
            }
        }
        self.settle_gates(item_id);
    }
}
