//! Bounded shadow-probe trace schema and deterministic offline scorer.
//!
//! This module is deliberately separate from [`crate::scheduler_trace`]: the shadow-probe trace
//! has its own schema version, explicit `header -> steps -> footer` lifecycle, bounded input and
//! collection limits, and optional actual outcome records.
//!
//! Scoring is strictly read-only. Each recorded scheduler snapshot is replayed through
//! [`decide`] only to verify the recorded decisions, and [`shadow_backfill_candidates`] is
//! evaluated against the original immutable snapshot. No lease, lock, reservation, or live
//! admission state is created or changed.
//!
//! Shadow probe `Grant` outcomes are hypothetical accounting facts. This scorer never reports
//! them as measured benefit: `measured_benefit` is always `false`, and evidence is classified as
//! [`ShadowEvidenceClass::HypotheticalOnly`], [`ShadowEvidenceClass::IncompleteActualOutcomes`],
//! or [`ShadowEvidenceClass::ActualOutcomesCovered`].

use std::collections::{BTreeMap, BTreeSet};
use std::io::BufRead;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tinycorgi_protocol::{HostConfig, SessionId};

use crate::scheduler::{
    ScheduleDecision, SchedulerState, ShadowBackfillOutcome, decide, shadow_backfill_candidates,
};
use crate::scheduler_trace::{SCHEMA_VERSION as SCHEDULER_TRACE_SCHEMA_VERSION, TraceRecord};

/// Schema version of the dedicated shadow-probe JSONL trace.
pub const SHADOW_TRACE_SCHEMA_VERSION: u32 = 1;
/// Schema version of the JSON score report emitted by this module.
pub const SHADOW_SCORE_REPORT_SCHEMA_VERSION: u32 = 1;

const DEFAULT_MAX_BYTES: u64 = 8 * 1024 * 1024;
const DEFAULT_MAX_LINE_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_MAX_RECORDS: usize = 10_000;
const DEFAULT_MAX_STEPS: usize = 10_000;
const DEFAULT_MAX_SESSIONS: usize = 256;
const DEFAULT_MAX_QUEUED_REQUESTS: usize = 4_096;
const DEFAULT_MAX_RUNNING_LEASES: usize = 1_024;
const DEFAULT_MAX_LOCKS: usize = 4_096;
const DEFAULT_MAX_LOCKS_PER_REQUEST: usize = 64;
const DEFAULT_MAX_CANDIDATES_PER_STEP: usize = 4_096;
const DEFAULT_MAX_DECISIONS_PER_STEP: usize = 8_192;
const DEFAULT_MAX_DISTINCT_REQUESTS: usize = 20_000;
const DEFAULT_MAX_CANDIDATE_OBSERVATIONS: usize = 100_000;
const DEFAULT_MAX_WAIT_REASON_ENTRIES: usize = 1_024;
const DEFAULT_MAX_ACTUAL_OUTCOMES: usize = 10_000;
const DEFAULT_MAX_DESCRIPTION_BYTES: usize = 512;

/// Hard bounds applied to trace input, per-step collections, and accumulated score state.
///
/// Every limit is fail-closed: exceeding a bound returns [`ShadowTraceError::Limit`] instead of
/// truncating a report or returning a partial score. Defaults are sized for small offline traces,
/// not unbounded daemon history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowTraceLimits {
    /// Maximum total bytes read from the trace reader.
    pub max_bytes: u64,
    /// Maximum bytes in one JSONL record line.
    pub max_line_bytes: usize,
    /// Maximum number of JSONL record lines including header and footer.
    pub max_records: usize,
    /// Maximum number of scheduler steps.
    pub max_steps: usize,
    /// Maximum session queues in one recorded state.
    pub max_sessions: usize,
    /// Maximum queued requests in one recorded state.
    pub max_queued_requests: usize,
    /// Maximum running leases in one recorded state.
    pub max_running_leases: usize,
    /// Maximum held locks in one recorded state.
    pub max_locks: usize,
    /// Maximum locks on one queued request.
    pub max_locks_per_request: usize,
    /// Maximum non-head shadow candidates per step.
    pub max_candidates_per_step: usize,
    /// Maximum recorded scheduler decisions per step.
    pub max_decisions_per_step: usize,
    /// Maximum distinct request IDs tracked across the trace.
    pub max_distinct_requests: usize,
    /// Maximum shadow candidate observations accumulated across all steps.
    pub max_candidate_observations: usize,
    /// Maximum distinct wait reason entries retained by the scorer.
    pub max_wait_reason_entries: usize,
    /// Maximum actual outcome records accepted across the trace.
    pub max_actual_outcomes: usize,
    /// Maximum header description length in bytes.
    pub max_description_bytes: usize,
}

impl Default for ShadowTraceLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_BYTES,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            max_records: DEFAULT_MAX_RECORDS,
            max_steps: DEFAULT_MAX_STEPS,
            max_sessions: DEFAULT_MAX_SESSIONS,
            max_queued_requests: DEFAULT_MAX_QUEUED_REQUESTS,
            max_running_leases: DEFAULT_MAX_RUNNING_LEASES,
            max_locks: DEFAULT_MAX_LOCKS,
            max_locks_per_request: DEFAULT_MAX_LOCKS_PER_REQUEST,
            max_candidates_per_step: DEFAULT_MAX_CANDIDATES_PER_STEP,
            max_decisions_per_step: DEFAULT_MAX_DECISIONS_PER_STEP,
            max_distinct_requests: DEFAULT_MAX_DISTINCT_REQUESTS,
            max_candidate_observations: DEFAULT_MAX_CANDIDATE_OBSERVATIONS,
            max_wait_reason_entries: DEFAULT_MAX_WAIT_REASON_ENTRIES,
            max_actual_outcomes: DEFAULT_MAX_ACTUAL_OUTCOMES,
            max_description_bytes: DEFAULT_MAX_DESCRIPTION_BYTES,
        }
    }
}

/// Provenance label declared by a trace. Synthetic and real traces are never conflated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowTraceSource {
    /// Generated or hand-authored synthetic workload trace; not a measured production run.
    Synthetic,
    /// Trace derived from a recorded scheduler run.
    Real,
}

/// Input schema parsed by the scorer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowInputFormat {
    /// Dedicated shadow-probe trace schema in this module.
    ShadowTraceV1,
    /// Existing `scheduler_trace` v1 snapshots replayed read-only without a schema change.
    SchedulerTraceV1,
}

/// Header record of a shadow-probe trace. It must be the first record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowTraceHeader {
    /// Version of the shadow-probe trace schema; must equal [`SHADOW_TRACE_SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Explicit provenance for the trace.
    pub source: ShadowTraceSource,
    /// Host policy used by the recorded scheduler calls.
    pub config: HostConfig,
    /// Optional bounded human description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// One recorded scheduler step with optional actual execution outcomes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowTraceStep {
    /// Zero-based contiguous step index; duplicates or gaps are rejected.
    pub step: usize,
    /// Monotonic virtual timestamp passed to [`decide`] and the shadow probe.
    pub now: Duration,
    /// Scheduler state snapshot immediately before `decide`.
    pub state: SchedulerState,
    /// Decisions recorded for this step; replay must reproduce them exactly.
    pub decisions: Vec<ScheduleDecision>,
    /// Actual execution outcomes observed for previously granted requests.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actual_outcomes: Vec<ShadowActualOutcome>,
}

/// Observed actual outcome of one granted request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowActualOutcome {
    /// Request ID the outcome belongs to.
    pub request_id: u64,
    /// Observed terminal classification.
    pub outcome: ShadowActualOutcomeKind,
}

/// Terminal classification of an observed actual outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowActualOutcomeKind {
    /// Request completed successfully.
    Completed,
    /// Request exited with a failure status.
    Failed,
    /// Request exceeded its deadline.
    TimedOut,
    /// Request was cancelled before completion.
    Cancelled,
}

/// A JSON line in a shadow-probe trace with an explicit lifecycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case")]
pub enum ShadowTraceRecord {
    /// First and only header record.
    Header(Box<ShadowTraceHeader>),
    /// Recorded scheduler step, indexed contiguously from zero in non-decreasing time.
    Step(Box<ShadowTraceStep>),
    /// Clean terminal footer. Must be the last record and match recorded counts.
    End {
        /// Number of recorded steps.
        steps: usize,
        /// Number of recorded actual outcome records.
        actual_outcomes: usize,
    },
    /// Explicit truncated terminal footer. Scores as `INCOMPLETE` with no partial report.
    Truncated {
        /// Number of recorded steps before truncation.
        steps: usize,
        /// Number of recorded actual outcome records before truncation.
        actual_outcomes: usize,
    },
}

/// Deterministic fail-closed trace error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ShadowTraceError {
    /// Input contained no records.
    #[error("shadow trace is empty")]
    Empty,
    /// A configured bound was exceeded.
    #[error("shadow trace limit exceeded: {what}")]
    Limit {
        /// Deterministic description of the exceeded bound.
        what: String,
    },
    /// Underlying reader failed.
    #[error("shadow trace read error: {0}")]
    Io(String),
    /// Line was not valid UTF-8 or JSON.
    #[error("line {line}: invalid JSON: {message}")]
    InvalidJson {
        /// One-based line number.
        line: usize,
        /// Deterministic decoder message.
        message: String,
    },
    /// Lifecycle, version, ordering, or consistency violation.
    #[error("line {line}: {message}")]
    Invalid {
        /// One-based line number.
        line: usize,
        /// Deterministic violation description.
        message: String,
    },
}

/// Overall trace lifecycle status of a score report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowScoreStatus {
    /// Trace reached a validated `end` footer.
    Complete,
    /// Trace explicitly declared truncation; no partial score is emitted.
    Incomplete,
}

/// Strength of evidence behind the accounting numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowEvidenceClass {
    /// No actual outcomes recorded; every shadow grant is hypothetical.
    HypotheticalOnly,
    /// Some actual outcomes recorded, but at least one granted request lacks one.
    IncompleteActualOutcomes,
    /// Every granted request has an actual outcome; counterfactual benefit is still not scored.
    ActualOutcomesCovered,
}

/// Observed fairness classification over recorded actual decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowFairnessClass {
    /// Fewer than two sessions queued work, or no actual grant was observed.
    NotEvaluated,
    /// Every session that queued work received at least one actual grant.
    Balanced,
    /// At least one session queued work, received no actual grant, and another session did.
    Skewed,
}

/// Observed starvation classification at the end of the trace window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowStarvationClass {
    /// No queued requests were observed in any step.
    NotEvaluated,
    /// Every queued request left the queue before the trace ended.
    NotObserved,
    /// Requests remained queued at trace end without a narrowed starvation pattern.
    Inconclusive,
    /// Requests remained queued in a session with no actual grant while another session advanced.
    Risk,
}

/// Counts of recorded, replayed actual scheduler decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowDecisionCounts {
    /// Recorded `Grant` decisions.
    pub grants: usize,
    /// Recorded `UpdateWait` decisions.
    pub waits: usize,
    /// Recorded `Reject` decisions.
    pub rejections: usize,
}

/// Accounting for hypothetical shadow-probe candidate outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowProbeAccounting {
    /// Candidate observations across all steps (a request may repeat across steps).
    pub candidate_observations: usize,
    /// Distinct request IDs observed as shadow candidates.
    pub distinct_candidates: usize,
    /// Hypothetical `Grant` observations. Never counted as actual grants.
    pub grant_observations: usize,
    /// Hypothetical `Wait` observations.
    pub wait_observations: usize,
    /// Distinct request IDs that received at least one hypothetical `Grant`.
    pub distinct_grant_requests: usize,
    /// Distinct request IDs that received at least one hypothetical `Wait`.
    pub distinct_wait_requests: usize,
    /// Sum of workers across hypothetical `Grant` observations; not measured throughput.
    pub hypothetical_grant_workers_total: u64,
    /// Sum of reservations across hypothetical `Grant` observations; not measured memory.
    pub hypothetical_reserved_mb_total: u64,
    /// Counts of hypothetical `Wait` observations grouped by exact reason string.
    pub wait_reasons: BTreeMap<String, usize>,
}

/// Coverage and classification of recorded actual outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowActualOutcomeSummary {
    /// Total actual outcome records.
    pub observed: usize,
    /// Distinct request IDs with an actual outcome record.
    pub distinct_requests: usize,
    /// Distinct request IDs granted during the trace.
    pub granted_requests: usize,
    /// Granted requests that still lack an actual outcome record.
    pub missing_granted_requests: usize,
    /// Outcomes classified as completed.
    pub completed: usize,
    /// Outcomes classified as failed.
    pub failed: usize,
    /// Outcomes classified as timed out.
    pub timed_out: usize,
    /// Outcomes classified as cancelled.
    pub cancelled: usize,
}

/// Per-session accounting for actual and hypothetical outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowSessionSummary {
    /// Session identifier.
    pub session: String,
    /// Distinct requests observed queued for this session.
    pub queued_requests: usize,
    /// Recorded actual grants for this session.
    pub actual_grants: usize,
    /// Recorded actual `UpdateWait` decisions for this session.
    pub actual_waits: usize,
    /// Recorded actual rejections for this session.
    pub actual_rejections: usize,
    /// Hypothetical shadow `Grant` observations for this session.
    pub hypothetical_grant_observations: usize,
    /// Hypothetical shadow `Wait` observations for this session.
    pub hypothetical_wait_observations: usize,
    /// Requests still queued for this session after the final recorded step.
    pub unresolved_at_end: usize,
    /// Longest queue age among unresolved requests for this session at trace end.
    pub max_unresolved_wait_ms: u64,
}

/// Fairness classification and the sessions that support it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowFairness {
    /// Deterministic classification.
    pub classification: ShadowFairnessClass,
    /// Sessions that had at least one queued request during the trace.
    pub queued_sessions: usize,
    /// Sessions that received at least one recorded actual grant.
    pub granted_sessions: usize,
    /// Sessions that queued work but received no recorded actual grant.
    pub skipped_sessions: Vec<String>,
}

/// Starvation classification and observed queue evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowStarvation {
    /// Deterministic classification.
    pub classification: ShadowStarvationClass,
    /// Requests still queued after the final recorded step.
    pub unresolved_requests: usize,
    /// Longest queue age among unresolved requests at trace end.
    pub max_wait_ms: u64,
    /// Unresolved sessions with no actual grant while another session advanced.
    pub starved_sessions: Vec<String>,
}

/// Complete scored trace details. Only present when status is `complete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowTraceSummary {
    /// Number of scored steps.
    pub steps: usize,
    /// Virtual time between first and last step in milliseconds.
    pub virtual_span_ms: u64,
    /// Recorded scheduler decision counts.
    pub recorded_decisions: ShadowDecisionCounts,
    /// Hypothetical shadow-probe accounting.
    pub shadow: ShadowProbeAccounting,
    /// Actual outcome coverage summary.
    pub actual_outcomes: ShadowActualOutcomeSummary,
    /// Fairness classification over actual grants.
    pub fairness: ShadowFairness,
    /// Starvation classification at trace end.
    pub starvation: ShadowStarvation,
    /// Per-session summaries sorted by session ID.
    pub sessions: Vec<ShadowSessionSummary>,
}

/// Deterministic offline shadow-probe score report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowScoreReport {
    /// Version of this report schema.
    pub schema_version: u32,
    /// Input schema that was scored.
    pub input_format: ShadowInputFormat,
    /// Declared or caller-supplied trace provenance.
    pub source: ShadowTraceSource,
    /// Trace lifecycle status.
    pub status: ShadowScoreStatus,
    /// Evidence strength; absent when the trace is incomplete.
    pub evidence: Option<ShadowEvidenceClass>,
    /// Always `false`: hypothetical shadow grants are never measured benefit from one trace.
    pub measured_benefit: bool,
    /// Deterministic reasons, for example `trace truncated after N steps`.
    pub reasons: Vec<String>,
    /// Score summary; absent for incomplete traces so no partial score is fabricated.
    pub trace: Option<ShadowTraceSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TraceLine {
    number: usize,
    text: String,
}

#[derive(Debug, Default)]
struct SessionStats {
    queued_requests: BTreeSet<u64>,
    actual_grants: usize,
    actual_waits: usize,
    actual_rejections: usize,
    hypothetical_grants: usize,
    hypothetical_waits: usize,
}

#[derive(Debug, Default)]
struct Accumulator {
    config: HostConfig,
    limits: ShadowTraceLimits,
    steps: usize,
    first_now: Option<Duration>,
    last_now: Option<Duration>,
    sessions: BTreeMap<SessionId, SessionStats>,
    request_sessions: BTreeMap<u64, SessionId>,
    actual_grants: usize,
    actual_waits: usize,
    actual_rejections: usize,
    granted_requests: BTreeSet<u64>,
    shadow_candidates: usize,
    shadow_grants: usize,
    shadow_waits: usize,
    shadow_candidate_requests: BTreeSet<u64>,
    shadow_grant_requests: BTreeSet<u64>,
    shadow_wait_requests: BTreeSet<u64>,
    shadow_grant_workers: u64,
    shadow_reserved_mb: u64,
    wait_reasons: BTreeMap<String, usize>,
    actual_outcomes: BTreeMap<u64, ShadowActualOutcomeKind>,
    last_post_state: Option<SchedulerState>,
}

impl Accumulator {
    fn new(config: HostConfig, limits: &ShadowTraceLimits) -> Self {
        Self {
            config,
            limits: limits.clone(),
            ..Self::default()
        }
    }

    fn process_step(
        &mut self,
        step_index: usize,
        now: Duration,
        state: &SchedulerState,
        decisions: &[ScheduleDecision],
        actual_outcomes: &[ShadowActualOutcome],
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        self.validate_step_order(step_index, now, line)?;
        self.validate_state_bounds(state, line)?;
        self.scan_queued_requests(state, line)?;
        let post = self.replay_and_account_decisions(now, state, decisions, line)?;
        self.account_shadow_candidates(now, state, line)?;
        self.account_actual_outcomes(actual_outcomes, line)?;
        self.first_now.get_or_insert(now);
        self.last_now = Some(now);
        self.last_post_state = Some(post);
        self.steps = self
            .steps
            .checked_add(1)
            .ok_or_else(|| limit_error("step count overflow"))?;
        if self.steps > self.limits.max_steps {
            return Err(limit_error(format!(
                "steps exceed limit {}",
                self.limits.max_steps
            )));
        }
        Ok(())
    }

    fn validate_step_order(
        &self,
        step_index: usize,
        now: Duration,
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        if step_index != self.steps {
            return Err(invalid(
                line,
                format!("expected step {}, found {step_index}", self.steps),
            ));
        }
        if self.last_now.is_some_and(|last_now| now < last_now) {
            return Err(invalid(line, "timestamp moved backwards"));
        }
        Ok(())
    }

    fn validate_state_bounds(
        &self,
        state: &SchedulerState,
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        if state.session_queues.len() > self.limits.max_sessions {
            return Err(limit_error(format!(
                "line {line}: sessions exceed limit {}",
                self.limits.max_sessions
            )));
        }
        if state.running.len() > self.limits.max_running_leases {
            return Err(limit_error(format!(
                "line {line}: running leases exceed limit {}",
                self.limits.max_running_leases
            )));
        }
        if state.held_locks.len() > self.limits.max_locks {
            return Err(limit_error(format!(
                "line {line}: held locks exceed limit {}",
                self.limits.max_locks
            )));
        }
        for lease in state.running.values() {
            if lease.locks.len() > self.limits.max_locks_per_request {
                return Err(limit_error(format!(
                    "line {line}: lease {} locks exceed limit {}",
                    lease.lease_id, self.limits.max_locks_per_request
                )));
            }
        }
        let mut queued = 0usize;
        let mut candidate_count = 0usize;
        for queue in state.session_queues.values() {
            queued = queued
                .checked_add(queue.len())
                .ok_or_else(|| limit_error(format!("line {line}: queued request overflow")))?;
            if queued > self.limits.max_queued_requests {
                return Err(limit_error(format!(
                    "line {line}: queued requests exceed limit {}",
                    self.limits.max_queued_requests
                )));
            }
            candidate_count = candidate_count.saturating_add(queue.len().saturating_sub(1));
            for request in queue {
                if request.locks.len() > self.limits.max_locks_per_request {
                    return Err(limit_error(format!(
                        "line {line}: request {} locks exceed limit {}",
                        request.request_id, self.limits.max_locks_per_request
                    )));
                }
            }
        }
        if candidate_count > self.limits.max_candidates_per_step {
            return Err(limit_error(format!(
                "line {line}: shadow candidates exceed per-step limit {}",
                self.limits.max_candidates_per_step
            )));
        }
        Ok(())
    }

    fn scan_queued_requests(
        &mut self,
        state: &SchedulerState,
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        let mut seen = BTreeSet::new();
        for (session_id, queue) in &state.session_queues {
            for request in queue {
                if !seen.insert(request.request_id) {
                    return Err(invalid(
                        line,
                        format!("duplicate queued request {}", request.request_id),
                    ));
                }
                match self.request_sessions.get(&request.request_id) {
                    Some(existing) if existing != session_id => {
                        return Err(invalid(
                            line,
                            format!(
                                "request {} changed session from {existing} to {session_id}",
                                request.request_id
                            ),
                        ));
                    }
                    Some(_) => {}
                    None => {
                        if self.request_sessions.len() >= self.limits.max_distinct_requests {
                            return Err(limit_error(format!(
                                "line {line}: distinct requests exceed limit {}",
                                self.limits.max_distinct_requests
                            )));
                        }
                        self.request_sessions
                            .insert(request.request_id, session_id.clone());
                    }
                }
                self.sessions
                    .entry(session_id.clone())
                    .or_default()
                    .queued_requests
                    .insert(request.request_id);
            }
        }
        Ok(())
    }

    fn replay_and_account_decisions(
        &mut self,
        now: Duration,
        state: &SchedulerState,
        decisions: &[ScheduleDecision],
        line: usize,
    ) -> Result<SchedulerState, ShadowTraceError> {
        if decisions.len() > self.limits.max_decisions_per_step {
            return Err(limit_error(format!(
                "line {line}: decisions exceed per-step limit {}",
                self.limits.max_decisions_per_step
            )));
        }
        let mut post = state.clone();
        let recomputed = decide(&mut post, &self.config, now);
        if recomputed.as_slice() != decisions {
            return Err(invalid(
                line,
                format!(
                    "scheduler decisions diverged on step {}: expected {decisions:?}, got {recomputed:?}",
                    self.steps
                ),
            ));
        }
        for decision in decisions {
            match decision {
                ScheduleDecision::Grant {
                    request_id,
                    session_id,
                    ..
                } => {
                    self.validate_decision_session(*request_id, session_id, line)?;
                    self.actual_grants += 1;
                    if self.granted_requests.insert(*request_id)
                        && self.granted_requests.len() > self.limits.max_distinct_requests
                    {
                        return Err(limit_error(format!(
                            "line {line}: granted requests exceed limit {}",
                            self.limits.max_distinct_requests
                        )));
                    }
                    self.sessions
                        .entry(session_id.clone())
                        .or_default()
                        .actual_grants += 1;
                }
                ScheduleDecision::Reject {
                    request_id,
                    session_id,
                    ..
                } => {
                    self.validate_decision_session(*request_id, session_id, line)?;
                    self.actual_rejections += 1;
                    self.sessions
                        .entry(session_id.clone())
                        .or_default()
                        .actual_rejections += 1;
                }
                ScheduleDecision::UpdateWait { request_id, .. } => {
                    self.actual_waits += 1;
                    let Some(session_id) = self.request_sessions.get(request_id).cloned() else {
                        return Err(invalid(
                            line,
                            format!("UpdateWait references unknown request {request_id}"),
                        ));
                    };
                    self.sessions.entry(session_id).or_default().actual_waits += 1;
                }
            }
        }
        Ok(post)
    }

    fn validate_decision_session(
        &self,
        request_id: u64,
        session_id: &SessionId,
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        let Some(expected) = self.request_sessions.get(&request_id) else {
            return Err(invalid(
                line,
                format!("decision references unknown request {request_id}"),
            ));
        };
        if expected != session_id {
            return Err(invalid(
                line,
                format!("request {request_id} changed session from {expected} to {session_id}"),
            ));
        }
        Ok(())
    }

    fn account_shadow_candidates(
        &mut self,
        now: Duration,
        state: &SchedulerState,
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        let candidates = shadow_backfill_candidates(state, &self.config, now);
        if candidates.len() > self.limits.max_candidates_per_step {
            return Err(limit_error(format!(
                "line {line}: shadow candidates exceed per-step limit {}",
                self.limits.max_candidates_per_step
            )));
        }
        for candidate in candidates {
            self.shadow_candidates += 1;
            if self.shadow_candidates > self.limits.max_candidate_observations {
                return Err(limit_error(format!(
                    "line {line}: candidate observations exceed limit {}",
                    self.limits.max_candidate_observations
                )));
            }
            self.shadow_candidate_requests.insert(candidate.request_id);
            let per_session = self.sessions.entry(candidate.session_id).or_default();
            match candidate.outcome {
                ShadowBackfillOutcome::Grant {
                    workers,
                    reservation_mb,
                } => {
                    self.shadow_grants += 1;
                    self.shadow_grant_requests.insert(candidate.request_id);
                    self.shadow_grant_workers = self
                        .shadow_grant_workers
                        .checked_add(u64::from(workers))
                        .ok_or_else(|| {
                            limit_error(format!("line {line}: worker total overflow"))
                        })?;
                    self.shadow_reserved_mb = self
                        .shadow_reserved_mb
                        .checked_add(reservation_mb)
                        .ok_or_else(|| {
                        limit_error(format!("line {line}: reservation total overflow"))
                    })?;
                    per_session.hypothetical_grants += 1;
                }
                ShadowBackfillOutcome::Wait { reason } => {
                    self.shadow_waits += 1;
                    self.shadow_wait_requests.insert(candidate.request_id);
                    per_session.hypothetical_waits += 1;
                    if !self.wait_reasons.contains_key(&reason)
                        && self.wait_reasons.len() >= self.limits.max_wait_reason_entries
                    {
                        return Err(limit_error(format!(
                            "line {line}: wait reason entries exceed limit {}",
                            self.limits.max_wait_reason_entries
                        )));
                    }
                    *self.wait_reasons.entry(reason).or_default() += 1;
                }
            }
        }
        Ok(())
    }

    fn account_actual_outcomes(
        &mut self,
        outcomes: &[ShadowActualOutcome],
        line: usize,
    ) -> Result<(), ShadowTraceError> {
        for outcome in outcomes {
            if !self.granted_requests.contains(&outcome.request_id) {
                return Err(invalid(
                    line,
                    format!(
                        "actual outcome for request {} before it was granted",
                        outcome.request_id
                    ),
                ));
            }
            if self.actual_outcomes.contains_key(&outcome.request_id) {
                return Err(invalid(
                    line,
                    format!(
                        "duplicate actual outcome for request {}",
                        outcome.request_id
                    ),
                ));
            }
            if self.actual_outcomes.len() >= self.limits.max_actual_outcomes {
                return Err(limit_error(format!(
                    "line {line}: actual outcomes exceed limit {}",
                    self.limits.max_actual_outcomes
                )));
            }
            self.actual_outcomes
                .insert(outcome.request_id, outcome.outcome);
        }
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    fn finish(
        self,
        truncated: bool,
        footer_steps: usize,
        footer_actual: usize,
        input_format: ShadowInputFormat,
        source: ShadowTraceSource,
        line: usize,
    ) -> Result<ShadowScoreReport, ShadowTraceError> {
        if footer_steps != self.steps {
            return Err(invalid(
                line,
                format!("footer counts {footer_steps} steps, scored {}", self.steps),
            ));
        }
        if footer_actual != self.actual_outcomes.len() {
            return Err(invalid(
                line,
                format!(
                    "footer counts {footer_actual} actual outcomes, scored {}",
                    self.actual_outcomes.len()
                ),
            ));
        }
        if truncated {
            return Ok(ShadowScoreReport {
                schema_version: SHADOW_SCORE_REPORT_SCHEMA_VERSION,
                input_format,
                source,
                status: ShadowScoreStatus::Incomplete,
                evidence: None,
                measured_benefit: false,
                reasons: vec![format!("trace truncated after {footer_steps} steps")],
                trace: None,
            });
        }
        let missing_granted = self
            .granted_requests
            .iter()
            .filter(|request_id| !self.actual_outcomes.contains_key(request_id))
            .count();
        let evidence = if self.actual_outcomes.is_empty() {
            ShadowEvidenceClass::HypotheticalOnly
        } else if missing_granted == 0 {
            ShadowEvidenceClass::ActualOutcomesCovered
        } else {
            ShadowEvidenceClass::IncompleteActualOutcomes
        };
        let (fairness, starvation, sessions) = self.classify_sessions();
        let span_ms = match (self.first_now, self.last_now) {
            (Some(first), Some(last)) => {
                u64::try_from(last.saturating_sub(first).as_millis()).unwrap_or(u64::MAX)
            }
            _ => 0,
        };
        let actual_outcomes = self.actual_outcome_summary(missing_granted);
        let summary = ShadowTraceSummary {
            steps: self.steps,
            virtual_span_ms: span_ms,
            recorded_decisions: ShadowDecisionCounts {
                grants: self.actual_grants,
                waits: self.actual_waits,
                rejections: self.actual_rejections,
            },
            shadow: ShadowProbeAccounting {
                candidate_observations: self.shadow_candidates,
                distinct_candidates: self.shadow_candidate_requests.len(),
                grant_observations: self.shadow_grants,
                wait_observations: self.shadow_waits,
                distinct_grant_requests: self.shadow_grant_requests.len(),
                distinct_wait_requests: self.shadow_wait_requests.len(),
                hypothetical_grant_workers_total: self.shadow_grant_workers,
                hypothetical_reserved_mb_total: self.shadow_reserved_mb,
                wait_reasons: self.wait_reasons,
            },
            actual_outcomes,
            fairness,
            starvation,
            sessions,
        };
        Ok(ShadowScoreReport {
            schema_version: SHADOW_SCORE_REPORT_SCHEMA_VERSION,
            input_format,
            source,
            status: ShadowScoreStatus::Complete,
            evidence: Some(evidence),
            measured_benefit: false,
            reasons: Vec::new(),
            trace: Some(summary),
        })
    }

    fn actual_outcome_summary(
        &self,
        missing_granted_requests: usize,
    ) -> ShadowActualOutcomeSummary {
        let count = |kind: ShadowActualOutcomeKind| {
            self.actual_outcomes
                .values()
                .filter(|&&outcome| outcome == kind)
                .count()
        };
        ShadowActualOutcomeSummary {
            observed: self.actual_outcomes.len(),
            distinct_requests: self.actual_outcomes.len(),
            granted_requests: self.granted_requests.len(),
            missing_granted_requests,
            completed: count(ShadowActualOutcomeKind::Completed),
            failed: count(ShadowActualOutcomeKind::Failed),
            timed_out: count(ShadowActualOutcomeKind::TimedOut),
            cancelled: count(ShadowActualOutcomeKind::Cancelled),
        }
    }

    #[allow(clippy::too_many_lines)]
    fn classify_sessions(&self) -> (ShadowFairness, ShadowStarvation, Vec<ShadowSessionSummary>) {
        let queued_sessions: Vec<&SessionId> = self
            .sessions
            .iter()
            .filter(|(_, stats)| !stats.queued_requests.is_empty())
            .map(|(session_id, _)| session_id)
            .collect();
        let granted_sessions = self
            .sessions
            .values()
            .filter(|stats| stats.actual_grants > 0)
            .count();
        let skipped_sessions: Vec<String> = queued_sessions
            .iter()
            .filter(|session_id| {
                self.sessions
                    .get(**session_id)
                    .is_none_or(|stats| stats.actual_grants == 0)
            })
            .map(|session_id| session_id.as_str().to_owned())
            .collect();
        let fairness_class = if queued_sessions.len() < 2 || granted_sessions == 0 {
            ShadowFairnessClass::NotEvaluated
        } else if skipped_sessions.is_empty() {
            ShadowFairnessClass::Balanced
        } else {
            ShadowFairnessClass::Skewed
        };

        let mut unresolved_by_session: BTreeMap<SessionId, (usize, u64)> = BTreeMap::new();
        let mut unresolved_requests = 0usize;
        let mut max_wait_ms = 0u64;
        if let (Some(post), Some(last_now)) = (&self.last_post_state, self.last_now) {
            for (session_id, queue) in &post.session_queues {
                for request in queue {
                    unresolved_requests += 1;
                    let wait_ms =
                        u64::try_from(last_now.saturating_sub(request.enqueued_at).as_millis())
                            .unwrap_or(u64::MAX);
                    max_wait_ms = max_wait_ms.max(wait_ms);
                    let entry = unresolved_by_session
                        .entry(session_id.clone())
                        .or_insert((0, 0));
                    entry.0 += 1;
                    entry.1 = entry.1.max(wait_ms);
                }
            }
        }
        let any_granted = granted_sessions > 0;
        let starved_sessions: Vec<String> = unresolved_by_session
            .keys()
            .filter(|session_id| {
                self.sessions
                    .get(*session_id)
                    .is_none_or(|stats| stats.actual_grants == 0)
            })
            .map(|session_id| session_id.as_str().to_owned())
            .collect();
        let starvation_class = if queued_sessions.is_empty() {
            ShadowStarvationClass::NotEvaluated
        } else if unresolved_requests == 0 {
            ShadowStarvationClass::NotObserved
        } else if any_granted && !starved_sessions.is_empty() {
            ShadowStarvationClass::Risk
        } else {
            ShadowStarvationClass::Inconclusive
        };

        let sessions = self
            .sessions
            .iter()
            .map(|(session_id, stats)| {
                let (unresolved_at_end, max_unresolved_wait_ms) = unresolved_by_session
                    .get(session_id)
                    .copied()
                    .unwrap_or((0, 0));
                ShadowSessionSummary {
                    session: session_id.as_str().to_owned(),
                    queued_requests: stats.queued_requests.len(),
                    actual_grants: stats.actual_grants,
                    actual_waits: stats.actual_waits,
                    actual_rejections: stats.actual_rejections,
                    hypothetical_grant_observations: stats.hypothetical_grants,
                    hypothetical_wait_observations: stats.hypothetical_waits,
                    unresolved_at_end,
                    max_unresolved_wait_ms,
                }
            })
            .collect();
        (
            ShadowFairness {
                classification: fairness_class,
                queued_sessions: queued_sessions.len(),
                granted_sessions,
                skipped_sessions,
            },
            ShadowStarvation {
                classification: starvation_class,
                unresolved_requests,
                max_wait_ms,
                starved_sessions: if starvation_class == ShadowStarvationClass::Risk {
                    starved_sessions
                } else {
                    Vec::new()
                },
            },
            sessions,
        )
    }
}

fn limit_error(what: impl Into<String>) -> ShadowTraceError {
    ShadowTraceError::Limit { what: what.into() }
}

fn invalid(line: usize, message: impl Into<String>) -> ShadowTraceError {
    ShadowTraceError::Invalid {
        line,
        message: message.into(),
    }
}

fn invalid_json(line: usize, message: impl Into<String>) -> ShadowTraceError {
    ShadowTraceError::InvalidJson {
        line,
        message: message.into(),
    }
}

fn read_bounded_lines(
    input: impl BufRead,
    limits: &ShadowTraceLimits,
) -> Result<Vec<TraceLine>, ShadowTraceError> {
    let mut reader = input.take(limits.max_bytes.saturating_add(1));
    let mut raw = Vec::new();
    let mut lines = Vec::new();
    let mut total = 0u64;
    let mut number = 0usize;
    loop {
        raw.clear();
        let read = reader
            .read_until(b'\n', &mut raw)
            .map_err(|error| ShadowTraceError::Io(error.to_string()))?;
        if read == 0 {
            break;
        }
        number += 1;
        total = total.saturating_add(u64::try_from(read).unwrap_or(u64::MAX));
        if total > limits.max_bytes {
            return Err(limit_error(format!(
                "trace exceeds byte limit {}",
                limits.max_bytes
            )));
        }
        if lines.len() >= limits.max_records {
            return Err(limit_error(format!(
                "records exceed limit {}",
                limits.max_records
            )));
        }
        let text = std::str::from_utf8(&raw)
            .map_err(|error| invalid_json(number, format!("invalid UTF-8: {error}")))?;
        let trimmed = text.trim_end_matches(['\r', '\n']);
        if trimmed.len() > limits.max_line_bytes {
            return Err(limit_error(format!(
                "line {number}: exceeds line byte limit {}",
                limits.max_line_bytes
            )));
        }
        if trimmed.is_empty() {
            return Err(invalid_json(number, "empty line"));
        }
        lines.push(TraceLine {
            number,
            text: trimmed.to_owned(),
        });
    }
    Ok(lines)
}

fn decode_shadow_record(line: &TraceLine) -> Result<ShadowTraceRecord, ShadowTraceError> {
    serde_json::from_str(&line.text).map_err(|error| invalid_json(line.number, error.to_string()))
}

fn decode_scheduler_record(line: &TraceLine) -> Result<TraceRecord, ShadowTraceError> {
    serde_json::from_str(&line.text).map_err(|error| invalid_json(line.number, error.to_string()))
}

fn validate_shadow_header(
    header: &ShadowTraceHeader,
    line: usize,
    limits: &ShadowTraceLimits,
) -> Result<(), ShadowTraceError> {
    if header.schema_version != SHADOW_TRACE_SCHEMA_VERSION {
        return Err(invalid(
            line,
            format!(
                "unsupported shadow trace schema version {}; expected {SHADOW_TRACE_SCHEMA_VERSION}",
                header.schema_version
            ),
        ));
    }
    header
        .config
        .validate()
        .map_err(|error| invalid(line, format!("invalid scheduler configuration: {error}")))?;
    if let Some(description) = &header.description
        && description.len() > limits.max_description_bytes
    {
        return Err(limit_error(format!(
            "line {line}: header description exceeds limit {} bytes",
            limits.max_description_bytes
        )));
    }
    Ok(())
}

/// Scores a dedicated shadow-probe trace with default bounds.
///
/// # Errors
///
/// Returns a deterministic [`ShadowTraceError`] for malformed input, unsupported versions,
/// lifecycle violations, replayed decision divergence, or exceeded bounds. Explicit `truncated`
/// footers return `Ok` with [`ShadowScoreStatus::Incomplete`] and no partial trace summary.
pub fn score_shadow_trace(input: impl BufRead) -> Result<ShadowScoreReport, ShadowTraceError> {
    let limits = ShadowTraceLimits::default();
    score_shadow_trace_with_limits(input, &limits)
}

/// Scores a dedicated shadow-probe trace with caller-supplied bounds.
///
/// # Errors
///
/// Same fail-closed behavior as [`score_shadow_trace`], using `limits` for every bound.
pub fn score_shadow_trace_with_limits(
    input: impl BufRead,
    limits: &ShadowTraceLimits,
) -> Result<ShadowScoreReport, ShadowTraceError> {
    let lines = read_bounded_lines(input, limits)?;
    let Some(first) = lines.first() else {
        return Err(ShadowTraceError::Empty);
    };
    let ShadowTraceRecord::Header(header) = decode_shadow_record(first)? else {
        return Err(invalid(
            first.number,
            "first record must be a shadow trace header",
        ));
    };
    validate_shadow_header(&header, first.number, limits)?;
    let source = header.source;
    let mut accumulator = Accumulator::new(header.config.clone(), limits);
    let mut footer: Option<(bool, usize, usize, usize)> = None;
    for line in lines.iter().skip(1) {
        if footer.is_some() {
            return Err(invalid(
                line.number,
                "record after terminal shadow trace footer",
            ));
        }
        match decode_shadow_record(line)? {
            ShadowTraceRecord::Header(_) => {
                return Err(invalid(line.number, "duplicate shadow trace header"));
            }
            ShadowTraceRecord::Step(step) => accumulator.process_step(
                step.step,
                step.now,
                &step.state,
                &step.decisions,
                &step.actual_outcomes,
                line.number,
            )?,
            ShadowTraceRecord::End {
                steps,
                actual_outcomes,
            } => footer = Some((false, steps, actual_outcomes, line.number)),
            ShadowTraceRecord::Truncated {
                steps,
                actual_outcomes,
            } => footer = Some((true, steps, actual_outcomes, line.number)),
        }
    }
    let Some((truncated, steps, actual_outcomes, line)) = footer else {
        let last = lines.last().map_or(1, |line| line.number);
        return Err(invalid(
            last,
            "shadow trace is incomplete: missing terminal footer",
        ));
    };
    accumulator.finish(
        truncated,
        steps,
        actual_outcomes,
        ShadowInputFormat::ShadowTraceV1,
        source,
        line,
    )
}

/// Replays an existing `scheduler_trace` v1 file read-only and scores shadow-probe hypotheticals.
///
/// The legacy schema has no provenance field, so `source` must be supplied by the caller. It has
/// no actual outcome records, so a complete legacy trace always reports `hypothetical_only` with
/// `measured_benefit = false`.
///
/// # Errors
///
/// Returns a deterministic [`ShadowTraceError`] for malformed input, unsupported versions,
/// missing end markers, replayed decision divergence, or exceeded bounds. An explicit `truncated`
/// footer returns `Ok` with [`ShadowScoreStatus::Incomplete`] and no partial trace summary.
pub fn score_scheduler_trace(
    input: impl BufRead,
    source: ShadowTraceSource,
) -> Result<ShadowScoreReport, ShadowTraceError> {
    let limits = ShadowTraceLimits::default();
    score_scheduler_trace_with_limits(input, source, &limits)
}

/// Replays an existing `scheduler_trace` v1 file read-only with caller-supplied bounds.
///
/// # Errors
///
/// Same fail-closed behavior as [`score_scheduler_trace`], using `limits` for every bound.
pub fn score_scheduler_trace_with_limits(
    input: impl BufRead,
    source: ShadowTraceSource,
    limits: &ShadowTraceLimits,
) -> Result<ShadowScoreReport, ShadowTraceError> {
    let lines = read_bounded_lines(input, limits)?;
    let Some(first) = lines.first() else {
        return Err(ShadowTraceError::Empty);
    };
    let TraceRecord::Header(header) = decode_scheduler_record(first)? else {
        return Err(invalid(first.number, "first record must be a trace header"));
    };
    if header.schema_version != SCHEDULER_TRACE_SCHEMA_VERSION {
        return Err(invalid(
            first.number,
            format!(
                "unsupported scheduler trace schema version {}; expected {SCHEDULER_TRACE_SCHEMA_VERSION}",
                header.schema_version
            ),
        ));
    }
    header.config.validate().map_err(|error| {
        invalid(
            first.number,
            format!("invalid scheduler configuration: {error}"),
        )
    })?;
    let mut accumulator = Accumulator::new(header.config.clone(), limits);
    let mut footer: Option<(bool, usize, usize)> = None;
    for line in lines.iter().skip(1) {
        if footer.is_some() {
            return Err(invalid(
                line.number,
                "trace contains records after its footer",
            ));
        }
        match decode_scheduler_record(line)? {
            TraceRecord::Header(_) => {
                return Err(invalid(line.number, "unexpected header on trace line"));
            }
            TraceRecord::Step(step) => accumulator.process_step(
                accumulator.steps,
                step.now,
                &step.state,
                &step.decisions,
                &[],
                line.number,
            )?,
            TraceRecord::End { steps } => footer = Some((false, steps, line.number)),
            TraceRecord::Truncated { steps } => footer = Some((true, steps, line.number)),
        }
    }
    let Some((truncated, steps, line)) = footer else {
        return Err(invalid(
            lines.last().map_or(1, |line| line.number),
            "scheduler trace is incomplete: missing end marker",
        ));
    };
    accumulator.finish(
        truncated,
        steps,
        0,
        ShadowInputFormat::SchedulerTraceV1,
        source,
        line,
    )
}

#[cfg(test)]
mod tests;
