//! Aging-priority fairness ranking and heavy-request drain coordination.
//!
//! These helpers are pure and deterministic like the rest of the scheduler: they only read
//! scheduler snapshots and mutate the drain target in response to caller-supplied timestamps.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use tinycorgi_protocol::SessionId;

use super::{QueuedRequest, SchedulerState};

pub(super) const AGING_POINTS_PER_SEC: f64 = 2.0;
pub(super) const SESSION_MEMORY_PENALTY_PER_MB: f64 = 0.005;
pub(super) const DRAIN_BYPASS_TINY_MAX_MB: u64 = 256;
/// Drain bypass grants at most this many workers, matching the one-worker reservation checked.
pub(super) const DRAIN_BYPASS_MAX_WORKERS: u32 = 1;

impl SchedulerState {
    pub(super) fn session_active_mb(&self) -> HashMap<SessionId, u64> {
        let mut totals: HashMap<SessionId, u64> = HashMap::new();
        for lease in self.running.values() {
            *totals.entry(lease.session_id.clone()).or_default() +=
                lease.reservation_mb.max(lease.usage_mb);
        }
        totals
    }

    /// Returns `true` when `req` must wait for the active heavy drain target.
    ///
    /// Invariant: the tiny-bypass reservation is checked at `DRAIN_BYPASS_MAX_WORKERS` and
    /// `evaluate_candidate` caps a bypassed grant at that same worker count. An explicit request
    /// for more workers cannot bypass the drain and is never silently reduced.
    pub(super) fn blocks_for_drain(&self, req: &QueuedRequest) -> bool {
        let Some(target_id) = self.drain_target else {
            return false;
        };
        let Some(target) = self
            .session_queues
            .values()
            .filter_map(VecDeque::front)
            .find(|r| r.request_id == target_id)
        else {
            return false;
        };
        if req.request_id == target_id {
            return false;
        }
        let bypass_workers = req
            .explicit_workers
            .unwrap_or(DRAIN_BYPASS_MAX_WORKERS)
            .max(1);
        let est_bypass = req.memory_model.estimate_mb(bypass_workers);
        let shares_lock = req.locks.iter().any(|l| target.locks.contains(l));
        bypass_workers > DRAIN_BYPASS_MAX_WORKERS
            || est_bypass > DRAIN_BYPASS_TINY_MAX_MB
            || shares_lock
    }
}

pub(super) fn clear_stale_drain_target(state: &mut SchedulerState) {
    if let Some(target_id) = state.drain_target {
        let still_head = state
            .session_queues
            .values()
            .filter_map(VecDeque::front)
            .any(|r| r.request_id == target_id);
        if !still_head {
            state.drain_target = None;
        }
    }
}

pub(super) fn ranked_session_heads(state: &SchedulerState, now: Duration) -> Vec<(u64, SessionId)> {
    let session_mb = state.session_active_mb();
    let mut candidates: Vec<(f64, Duration, u64, SessionId)> = state
        .session_queues
        .iter()
        .filter_map(|(sid, q)| q.front().map(|req| (sid, req)))
        .map(|(sid, req)| {
            let waited_sec = now.saturating_sub(req.enqueued_at).as_secs_f64();
            let active_mb = session_mb.get(sid).copied().unwrap_or(0) as f64;
            let score = req.priority.base_score() + AGING_POINTS_PER_SEC * waited_sec
                - SESSION_MEMORY_PENALTY_PER_MB * active_mb;
            (score, req.enqueued_at, req.request_id, sid.clone())
        })
        .collect();

    candidates.sort_by(|a, b| {
        b.0.total_cmp(&a.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    candidates
        .into_iter()
        .map(|(_, _, id, sid)| (id, sid))
        .collect()
}

/// Arms the heavy-request drain target once a head has waited past `max_heavy_wait`.
pub(super) fn maybe_start_drain(
    state: &mut SchedulerState,
    req: &QueuedRequest,
    now: Duration,
    max_heavy_wait: Duration,
) {
    if state.drain_target.is_none() && now.saturating_sub(req.enqueued_at) >= max_heavy_wait {
        state.drain_target = Some(req.request_id);
    }
}
