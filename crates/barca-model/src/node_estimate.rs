//! [`NodeEstimate`], one node's measured cost: what `barca_service::cost` updates on every task
//! completion and the metadata DB keeps between runs (`cost_estimates`), and
//! [`MemoryEstimate`], the memory a step is expected to take, as reports show it (#1152).

use serde::{Deserialize, Serialize};

/// One node's running estimate.
#[derive(Debug, Clone, Copy, Default)]
pub struct NodeEstimate {
    /// Current EWMA of per-task wall cost, seconds.
    pub estimate_seconds: f64,
    /// Last observed CPU seconds (informational; persisted for `barca stats`).
    pub cpu_seconds: f64,
    /// The highest peak RSS ever observed, in bytes (informational: it never falls).
    pub max_rss_bytes: u64,
    /// Observations folded into this estimate (including seeded history).
    pub samples: u64,
    /// The memory estimate, in bytes: a recent peak that rises at once to a higher peak and
    /// falls slowly with lower ones (`barca_engine::cost`, #1152). 0 when no peak of the node
    /// is known.
    pub memory_bytes: u64,
    /// The observations with a known peak folded into `memory_bytes`: on Linux every step,
    /// elsewhere only a step that raised its worker's lifetime peak (`python/barca/_rss.py`).
    pub memory_samples: u64,
}

impl NodeEstimate {
    /// The memory estimate, when a peak of the node is known.
    pub fn memory(&self, source: MemorySource) -> Option<MemoryEstimate> {
        (self.memory_samples > 0 && self.memory_bytes > 0).then_some(MemoryEstimate {
            bytes: self.memory_bytes,
            observations: self.memory_samples,
            source,
        })
    }
}

/// What a step's memory estimate rests on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
#[serde(rename_all = "snake_case")]
pub enum MemorySource {
    /// The peaks recorded for this step (this node, or this partition key).
    Node,
    /// No peak is recorded for this partition key: the peaks of the node's other keys.
    Siblings,
    /// No peak is recorded for the node: `[execution] memory_default`, what such a step
    /// reserves of a memory budget. `observations` is 0.
    Default,
}

/// The memory a step is expected to take while it runs: a recent peak resident memory of its
/// worker (the worker's own baseline included), from the steps of the node that ran before.
/// An estimate, not a measurement of the step to come (#1152).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "ts", derive(ts_rs::TS), ts(export))]
pub struct MemoryEstimate {
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub bytes: u64,
    /// How many recorded peaks it rests on.
    #[cfg_attr(feature = "ts", ts(type = "number"))]
    pub observations: u64,
    pub source: MemorySource,
}
