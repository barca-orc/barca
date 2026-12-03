//! The ids of a run's and a step's Datadog traces: derived from the run id and the step, never
//! stored, so a worker's Python spans, a `BARCA_LOG=json` line and the coordinator's spans
//! agree without a message. The exporter itself is `barca_service::telemetry::datadog`.

use sha2::{Digest, Sha256};

/// A non-zero 63-bit id derived from `parts`, so a run's ids are the same however often
/// it is exported.
pub fn span_id(parts: &[&str]) -> u64 {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    (u64::from_be_bytes(bytes) >> 1).max(1)
}

/// A non-zero 64-bit id derived from `parts`: the upper half of a 128-bit trace id.
fn wide_id(parts: &[&str]) -> u64 {
    (span_id(parts) << 1 | 1).max(1)
}

/// The lower 64 bits of a run's trace id: the `trace_id` of its `barca.run` span, and the
/// `dd.trace_id` of a `BARCA_LOG=json` line with no node.
pub fn trace_id(run_id: &str) -> u64 {
    span_id(&["trace", run_id])
}

/// The upper 64 bits of a run's 128-bit trace id, sent as `_dd.p.tid` (16 hex digits).
pub fn trace_id_high(run_id: &str) -> u64 {
    wide_id(&["trace-high", run_id])
}

/// The id of a run's `barca.run` span.
pub fn run_span_id(run_id: &str) -> u64 {
    span_id(&["run", run_id])
}

/// The lower 64 bits of the trace id of the step `node` (a node id, with its partition key
/// when it has one) in a run: deterministic in the run and the step, so a worker's Python
/// spans, the step's log lines and the coordinator's root span agree without a message.
pub fn step_trace_id(run_id: &str, node: &str) -> u64 {
    span_id(&["step-trace", run_id, node])
}

/// The upper 64 bits of a step's 128-bit trace id.
pub fn step_trace_id_high(run_id: &str, node: &str) -> u64 {
    wide_id(&["step-trace-high", run_id, node])
}

/// The id of the `barca.step` span of `node` in a run: the root of the step's trace.
pub fn step_span_id(run_id: &str, node: &str) -> u64 {
    span_id(&["step", run_id, node])
}

/// The ids of the trace the step `node` (its display id) of a run was sent as, as Datadog's
/// UI writes them: the 128-bit trace id in 32 hex digits (what `https://app.<site>/apm/trace/`
/// takes) and the root `barca.step` span's id in decimal. Derived, never stored: a run's row
/// records only that it was traced (`runs.trace`), so these must stay the ids the run sent.
pub fn step_trace_ref(run_id: &str, node: &str) -> (String, String) {
    (
        format!(
            "{:016x}{:016x}",
            step_trace_id_high(run_id, node),
            step_trace_id(run_id, node)
        ),
        step_span_id(run_id, node).to_string(),
    )
}

/// The trace and span a `BARCA_LOG=json` line belongs to, as `(trace_id, span_id)`: the
/// step's own trace and its root span for a line about `node`; the run's for a line with no
/// node.
pub fn log_ids(run_id: &str, node: Option<&str>) -> (u64, u64) {
    match node {
        Some(node) => (step_trace_id(run_id, node), step_span_id(run_id, node)),
        None => (trace_id(run_id), run_span_id(run_id)),
    }
}

/// How a trace is kept: Datadog's sampling priority and decision maker (`_dd.p.dm`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sampling {
    /// `_sampling_priority_v1`: 2 keeps the trace, -1 drops it after the Agent has counted it
    /// in the trace metrics.
    pub priority: i32,
    /// `_dd.p.dm`: `-4` (kept by the user: every trace) or `-3` (a sampling rule).
    pub decision_maker: &'static str,
    /// `_dd.rule_psr`: the rate the rule applied, when one did.
    pub rate: Option<f64>,
}

/// Every trace kept: a run's, and a step's when no sample rate is set.
pub const KEEP: Sampling = Sampling {
    priority: 2,
    decision_maker: "-4",
    rate: None,
};

/// Datadog's sampling hash (the Knuth factor the tracers and the Agent share).
const KNUTH_FACTOR: u64 = 1_111_111_111_111_111_111;

/// Whether a step's trace is kept under `DD_TRACE_SAMPLE_RATE` = `rate`, decided from its
/// trace id (the lower 64 bits) as Datadog's tracers decide, so the coordinator's `barca.step`
/// and the worker's Python spans make the same choice without a message. No rate keeps it.
pub fn step_sampling(trace_id: u64, rate: Option<f64>) -> Sampling {
    let Some(rate) = rate else {
        return KEEP;
    };
    let keep = if rate >= 1.0 {
        true
    } else if rate <= 0.0 {
        false
    } else {
        trace_id.wrapping_mul(KNUTH_FACTOR) as f64 <= rate * u64::MAX as f64
    };
    Sampling {
        priority: if keep { 2 } else { -1 },
        decision_maker: "-3",
        rate: Some(rate),
    }
}

#[cfg(test)]
mod sampling_tests {
    use super::*;

    #[test]
    fn no_rate_keeps_every_trace_and_a_rate_keeps_about_that_share() {
        assert_eq!(step_sampling(42, None), KEEP);
        assert_eq!(step_sampling(42, Some(1.0)).priority, 2);
        assert_eq!(step_sampling(42, Some(0.0)).priority, -1);
        let kept = (0..10_000)
            .filter(|i| {
                step_sampling(step_trace_id("r", &format!("p.py:a[k={i}]")), Some(0.25)).priority
                    == 2
            })
            .count();
        assert!((2_200..2_800).contains(&kept), "{kept}");
        let rule = step_sampling(7, Some(0.5));
        assert_eq!((rule.decision_maker, rule.rate), ("-3", Some(0.5)));
    }
}
