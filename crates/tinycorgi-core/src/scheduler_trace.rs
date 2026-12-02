//! Versioned snapshots of scheduler decision inputs and outputs for offline replay.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use tinycorgi_protocol::HostConfig;

use crate::scheduler::{ScheduleDecision, SchedulerState};

/// Version of the benchmark trace format. Changes to serialized scheduler inputs require a bump.
pub const SCHEMA_VERSION: u32 = 1;

/// A JSON Lines record from a single daemon instance.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case")]
pub enum TraceRecord {
    /// Header with the effective daemon configuration.
    Header(Box<TraceHeader>),
    /// Decision call with queued work, recorded before daemon dispatch.
    Step(Box<TraceStep>),
    /// Clean end marker. Its absence makes the trace incomplete.
    End {
        /// Number of decision calls recorded.
        steps: usize,
    },
    /// The capture stopped before the daemon finished running.
    Truncated {
        /// Number of decision calls recorded before truncation.
        steps: usize,
    },
}

/// Settings shared by all captured decisions.
#[derive(Debug, Serialize, Deserialize)]
pub struct TraceHeader {
    /// Schema used to serialize the state and decisions.
    pub schema_version: u32,
    /// Host policy supplied to `decide`.
    pub config: HostConfig,
}

/// Inputs and outputs for one call to `decide` made by the daemon.
#[derive(Debug, Serialize, Deserialize)]
pub struct TraceStep {
    /// Daemon monotonic time passed to `decide`, with nanosecond precision.
    pub now: Duration,
    /// Scheduler state immediately before the call.
    pub state: SchedulerState,
    /// Ordered decisions, including assigned lease IDs and wait reasons.
    pub decisions: Vec<ScheduleDecision>,
}
