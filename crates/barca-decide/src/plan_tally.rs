//! The reasons of a run, counted (#925): one aggregate by `(category, subject)` of how many nodes
//! and steps ran for it. [`crate::plan_reasons`] fills it as each phase is decided; the cache
//! decision's state ([`crate::cache::DecideState`]) carries it, so it sits below both.

use barca_model::run_explain::{MAX_REASONS, PlanReason, PlanReasons, ReasonCategory};
use std::collections::{HashMap, HashSet};

/// One reason: its category and subject.
pub(crate) type Reason = (ReasonCategory, Option<String>);

/// The reasons of a run so far.
#[derive(Default, Clone, Debug)]
pub struct PlanTally {
    entries: HashMap<Reason, Entry>,
    nodes: HashSet<String>,
    steps: u64,
    /// Changed since [`PlanTally::take_changed`] last returned it.
    dirty: bool,
    /// Time spent looking up reasons, for `BARCA_TRACE_TIMING`.
    pub lookup: std::time::Duration,
}

#[derive(Clone, Debug)]
struct Entry {
    nodes: HashSet<String>,
    steps: u64,
    example: String,
}

impl PlanTally {
    /// `steps` steps of node `base`, each executed for every one of `reasons`.
    pub fn add(&mut self, base: &str, reasons: &[Reason], steps: u64) {
        if steps == 0 {
            return;
        }
        self.dirty = true;
        self.steps += steps;
        if !self.nodes.contains(base) {
            self.nodes.insert(base.to_string());
        }
        for reason in reasons {
            let entry = self.entries.entry(reason.clone()).or_insert_with(|| Entry {
                nodes: HashSet::new(),
                steps: 0,
                example: base.to_string(),
            });
            entry.steps += steps;
            if !entry.nodes.contains(base) {
                entry.nodes.insert(base.to_string());
            }
        }
    }

    /// The aggregate, most steps first; `None` before any step was decided to run.
    pub(crate) fn summary(&self) -> Option<PlanReasons> {
        if self.steps == 0 {
            return None;
        }
        let mut reasons: Vec<PlanReason> = self
            .entries
            .iter()
            .map(|((category, subject), e)| PlanReason {
                category: *category,
                subject: subject.clone(),
                nodes: e.nodes.len() as u64,
                steps: e.steps,
                example: e.example.clone(),
            })
            .collect();
        reasons.sort_by(|a, b| {
            b.steps
                .cmp(&a.steps)
                .then(b.nodes.cmp(&a.nodes))
                .then(a.category.cmp(&b.category))
                .then(a.subject.cmp(&b.subject))
        });
        let omitted = reasons.len().saturating_sub(MAX_REASONS) as u64;
        reasons.truncate(MAX_REASONS);
        Some(PlanReasons {
            nodes: self.nodes.len() as u64,
            steps: self.steps,
            reasons,
            omitted,
        })
    }

    /// The aggregate as JSON when it changed since the last call.
    pub fn take_changed(&mut self) -> Option<String> {
        if !std::mem::take(&mut self.dirty) {
            return None;
        }
        self.json()
    }

    /// The aggregate as JSON, `None` before any step was decided to run.
    pub fn json(&self) -> Option<String> {
        serde_json::to_string(&self.summary()?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tally_counts_nodes_once_and_steps_per_reason() {
        let mut t = PlanTally::default();
        let code = (
            ReasonCategory::CodeChanged,
            Some("helper a.py:f".to_string()),
        );
        let input = (
            ReasonCategory::InputsChanged,
            Some("input a.py:x".to_string()),
        );
        t.add("a.py:p", std::slice::from_ref(&code), 1);
        t.add("a.py:q", &[code.clone(), input.clone()], 1);
        t.add("a.py:k", &[(ReasonCategory::NewKeys, None)], 40);
        t.add("a.py:k", &[(ReasonCategory::NewKeys, None)], 2);
        let s = t.summary().unwrap();
        assert_eq!((s.nodes, s.steps, s.omitted), (3, 44, 0));
        assert_eq!(s.reasons[0].category, ReasonCategory::NewKeys);
        assert_eq!((s.reasons[0].nodes, s.reasons[0].steps), (1, 42));
        assert_eq!(s.reasons[1].subject.as_deref(), Some("helper a.py:f"));
        assert_eq!((s.reasons[1].nodes, s.reasons[1].steps), (2, 2));
        assert_eq!(s.reasons[1].example, "a.py:p");
        assert_eq!((s.reasons[2].nodes, s.reasons[2].steps), (1, 1));
    }

    #[test]
    fn the_tally_is_bounded_and_says_what_it_left_out() {
        let mut t = PlanTally::default();
        for i in 0..(MAX_REASONS + 5) {
            t.add(
                &format!("a.py:n{i}"),
                &[(
                    ReasonCategory::InputsChanged,
                    Some(format!("input a.py:u{i}")),
                )],
                (i + 1) as u64,
            );
        }
        let s = t.summary().unwrap();
        assert_eq!(s.reasons.len(), MAX_REASONS);
        assert_eq!(s.omitted, 5);
        // Most steps first: the smallest five are the ones left out.
        assert_eq!(s.reasons[0].steps, (MAX_REASONS + 5) as u64);
        assert_eq!(s.reasons.last().unwrap().steps, 6);
    }

    #[test]
    fn nothing_decided_is_no_summary_and_a_change_is_reported_once() {
        let mut t = PlanTally::default();
        assert!(t.summary().is_none());
        assert!(t.take_changed().is_none());
        t.add("a.py:p", &[(ReasonCategory::Task, None)], 1);
        assert!(t.take_changed().is_some());
        assert!(t.take_changed().is_none());
    }
}
