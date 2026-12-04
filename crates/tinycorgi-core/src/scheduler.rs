//! Pure, deterministic resource-aware admission controller and fair scheduler (`INV-02`).
//!
//! All state transitions happen inside [`decide`] using caller-supplied monotonic timestamps and
//! host pressure snapshots—never performing I/O or reading system clocks directly.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tinycorgi_protocol::{
    Fingerprint, HostConfig, IngressOrigin, LeaseId, LockKey, PressureConfig, Priority,
    ReannouncedLease, SessionId,
};

use crate::estimator::MemoryModel;

const WARMUP_PROBE_WINDOW: Duration = Duration::from_secs(15);
const PRESSURE_REOPEN_DEBOUNCE: Duration = Duration::from_secs(4);
const AGING_POINTS_PER_SEC: f64 = 2.0;
const SESSION_MEMORY_PENALTY_PER_MB: f64 = 0.005;
const DRAIN_BYPASS_TINY_MAX_MB: u64 = 256;
const THROTTLED_INTERACTIVE_MAX_MB: u64 = 512;

/// Monotonic snapshot of OS-level memory availability and pressure signals.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HostPressureSample {
    /// Total physical memory on the host (or WSL2 VM) in megabytes.
    pub mem_total_mb: u64,
    /// Available memory reported by the OS (`MemAvailable` / `min(AvailPhys, CommitHeadroom)`).
    pub mem_available_mb: u64,
    /// Logical CPU count on the host.
    pub logical_cores: u32,
    /// Linux PSI `memory.some.avg10` percentage.
    pub psi_memory_some_avg10: Option<f64>,
    /// Linux PSI `memory.full.avg10` percentage.
    pub psi_memory_full_avg10: Option<f64>,
    /// Windows commit percentage (`CommitTotal * 100 / CommitLimit`).
    pub windows_commit_pct: Option<u8>,
    /// macOS `kern.memorystatus_vm_pressure_level` (`1 = Normal`, `2 = Warn`, `4 = Critical`).
    pub mac_pressure_level: Option<u8>,
}

impl HostPressureSample {
    /// Returns `true` when the OS signals critical memory starvation where even degraded runs are unsafe.
    #[must_use]
    pub fn is_critical(self, cfg: &PressureConfig, reserve_mb: u64) -> bool {
        let psi_critical = self
            .psi_memory_full_avg10
            .is_some_and(|v| v >= cfg.linux_psi_memory_full_high * 2.0);
        let win_critical = self.windows_commit_pct.is_some_and(|pct| pct >= 96);
        let mac_critical = self.mac_pressure_level.is_some_and(|lvl| lvl >= 4);
        let mem_critical = self.mem_available_mb < (reserve_mb / 4);
        psi_critical || win_critical || mac_critical || mem_critical
    }

    /// Returns whether this sample reaches any configured host pressure high watermark.
    #[must_use]
    pub fn triggers_high_watermark(self, cfg: &PressureConfig, reserve_mb: u64) -> bool {
        let psi_some = self
            .psi_memory_some_avg10
            .is_some_and(|v| v >= cfg.linux_psi_memory_some_high);
        let psi_full = self
            .psi_memory_full_avg10
            .is_some_and(|v| v >= cfg.linux_psi_memory_full_high);
        let win_high = self
            .windows_commit_pct
            .is_some_and(|pct| pct >= cfg.windows_commit_high_pct);
        let mac_high = self.mac_pressure_level.is_some_and(|lvl| lvl >= 2);
        let mem_low = self.mem_available_mb < reserve_mb;
        psi_some || psi_full || win_high || mac_high || mem_low
    }

    fn satisfies_low_watermark(self, cfg: &PressureConfig, reserve_mb: u64) -> bool {
        let psi_some_ok = self
            .psi_memory_some_avg10
            .is_none_or(|v| v <= cfg.linux_psi_memory_some_low);
        let psi_full_ok = self
            .psi_memory_full_avg10
            .is_none_or(|v| v <= cfg.linux_psi_memory_full_low);
        let win_ok = self
            .windows_commit_pct
            .is_none_or(|pct| pct <= cfg.windows_commit_low_pct);
        let mac_ok = self.mac_pressure_level.is_none_or(|lvl| lvl <= 1);
        let mem_ok = self.mem_available_mb >= reserve_mb.saturating_mul(12) / 10;
        psi_some_ok && psi_full_ok && win_ok && mac_ok && mem_ok
    }
}

/// Hysteresis state of the admission pressure gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum GateState {
    /// Normal operation: all priority classes can compete for admission.
    #[default]
    Open,
    /// Host is under memory pressure: only small interactive jobs (`<= 512 MB`) are admitted.
    Throttled,
}

/// Incoming request tracked in the scheduler queues.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueuedRequest {
    /// Internal monotonic request sequence number.
    pub request_id: u64,
    /// Owning agent or terminal session.
    pub session_id: SessionId,
    /// Normalized workload fingerprint.
    pub fingerprint: Fingerprint,
    /// Scheduling priority.
    pub priority: Priority,
    /// Explicit worker flag specified by caller (`INV-05`), if any.
    pub explicit_workers: Option<u32>,
    /// Maximum allowed worker cap.
    pub max_workers_cap: u32,
    /// Fitted or prior memory model.
    pub memory_model: MemoryModel,
    /// Requested exclusive locks (deduplicated & sorted).
    pub locks: Vec<LockKey>,
    /// Ingress channel (used for bounded agent queue wait).
    pub origin: IngressOrigin,
    /// Clamped deadline in seconds.
    pub deadline_sec: u64,
    /// Monotonic enqueue timestamp.
    pub enqueued_at: Duration,
    /// Latest computed waiting reason.
    pub last_wait_reason: Option<String>,
}

/// Full execution lease lifecycle state machine (`docs/plans/phase-1-core.md` `S1.1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LeaseLifecycleState {
    /// Request received by daemon before queue admission check.
    Requested,
    /// Waiting in per-session queue due to headroom, locks, pressure, or stagger.
    Queued,
    /// Lease granted on control plane; waiting for client `Attached` confirmation.
    Granted,
    /// Client confirmed OS containment handle is live and running.
    Running,
    /// Workload completed with exit status `0`.
    Succeeded,
    /// Workload exited non-zero or terminated due to failure.
    Failed,
    /// Workload exceeded `deadline_sec`.
    TimedOut,
    /// Cancelled by operator/agent/signal.
    Cancelled,
    /// Failed before or during containment setup.
    InfraError,
    /// Missed heartbeat grace window (`> 10s`) or client disappeared unexpectedly.
    Lost,
    /// Lost lease's OS containment handle was forcibly reaped (`0 orphan`).
    Reclaimed,
}

/// Active lease tracked by the scheduler.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunningLease {
    /// Assigned lease ID.
    pub lease_id: LeaseId,
    /// Owning session.
    pub session_id: SessionId,
    /// Fingerprint.
    pub fingerprint: Fingerprint,
    /// Shaped worker count `W*`.
    pub allocated_workers: u32,
    /// Current memory reservation `R_j` in megabytes (monotonically non-decreasing, `INV-04`).
    pub reservation_mb: u64,
    /// Latest observed memory footprint `U_j` in megabytes.
    pub usage_mb: u64,
    /// Whether this run started as a cold-start probe.
    pub is_cold_start: bool,
    /// Exclusive locks held by this lease.
    pub locks: Vec<LockKey>,
    /// Monotonic grant timestamp.
    pub granted_at: Duration,
    /// Monotonic timestamp of latest heartbeat or attachment.
    pub last_heartbeat_at: Duration,
    /// Hard runtime deadline in seconds.
    pub deadline_sec: u64,
    /// Current lifecycle state (`Granted` until `Attached`, then `Running`).
    pub lifecycle: LeaseLifecycleState,
}

/// Mutable in-memory scheduler state driven purely by [`decide`] and state-mutating helpers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulerState {
    /// Latest OS pressure sample.
    pub pressure: HostPressureSample,
    /// Current pressure gate hysteresis state.
    pub gate_state: GateState,
    /// When the pressure sample first dropped below the low watermark while throttled.
    pub below_low_since: Option<Duration>,
    /// Active running leases keyed by [`LeaseId`].
    pub running: BTreeMap<LeaseId, RunningLease>,
    /// Held exclusive locks mapped to owning [`LeaseId`].
    pub held_locks: BTreeMap<LockKey, LeaseId>,
    /// Per-session FIFO request queues preserving ordering within each agent session.
    pub session_queues: BTreeMap<SessionId, VecDeque<QueuedRequest>>,
    /// Timestamp when the most recent heavy job (`P_hat(1) > 25% host RAM`) was granted.
    pub last_heavy_grant_at: Option<Duration>,
    /// Active drain target (`request_id`) preventing small jobs from starving a heavy head.
    pub drain_target: Option<u64>,
    /// Monotonic lease sequence counter.
    next_lease_seq: u64,
    /// Optional caller-supplied epoch namespace preventing `LeaseId` collisions across daemon restarts.
    lease_epoch: u32,
}

/// Pure decision emitted by [`decide`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScheduleDecision {
    /// Grant an execution lease with shaped worker count `workers` and reservation `reservation_mb`.
    Grant {
        /// Request ID promoted from its session queue.
        request_id: u64,
        /// Newly assigned lease ID.
        lease_id: LeaseId,
        /// Owning session ID.
        session_id: SessionId,
        /// Shaped worker count `W*`.
        workers: u32,
        /// Memory reservation `R_k` in megabytes.
        reservation_mb: u64,
        /// Soft cgroup `MemoryHigh` limit (`1.2 * R_k`).
        memory_high_mb: u64,
        /// Hard cgroup `MemoryMax` limit (`1.5 * R_k`).
        memory_max_mb: u64,
        /// CPU weight matching priority.
        cpu_weight: u32,
        /// Hard deadline in seconds.
        deadline_sec: u64,
        /// `true` if granted under bounded-wait emergency `W=1` fallback.
        degraded_mode: bool,
    },
    /// Reject a request that exceeded `agent_max_queue_wait_sec` and could not degrade safely.
    Reject {
        /// Request ID removed from its session queue.
        request_id: u64,
        /// Owning session ID.
        session_id: SessionId,
        /// Human-readable reason.
        reason: String,
        /// Structured hint for the coding agent (`EX_TEMPFAIL 75`).
        agent_hint: String,
    },
    /// Update queue position/reason for a request that remains waiting.
    UpdateWait {
        /// Request ID still queued.
        request_id: u64,
        /// 1-based position among all queued requests.
        position: u32,
        /// Reason why it was not admitted this tick.
        reason: String,
        /// Current available memory headroom `H(t)` in megabytes.
        headroom_mb: u64,
    },
}

impl SchedulerState {
    /// Creates an empty [`SchedulerState`] initialized with the first OS pressure sample.
    #[must_use]
    pub fn new(initial_pressure: HostPressureSample) -> Self {
        Self {
            pressure: initial_pressure,
            gate_state: GateState::Open,
            below_low_since: None,
            running: BTreeMap::new(),
            held_locks: BTreeMap::new(),
            session_queues: BTreeMap::new(),
            last_heavy_grant_at: None,
            drain_target: None,
            next_lease_seq: 1,
            lease_epoch: 0,
        }
    }

    /// Sets an epoch prefix so [`LeaseId`] values do not collide across daemon restarts or parallel daemons.
    pub const fn set_lease_epoch(&mut self, epoch: u32) {
        self.lease_epoch = epoch;
    }

    /// Updates the latest host pressure snapshot and advances the hysteresis pressure gate.
    pub fn update_pressure(&mut self, sample: HostPressureSample, cfg: &HostConfig, now: Duration) {
        self.pressure = sample;
        match self.gate_state {
            GateState::Open => {
                if sample.triggers_high_watermark(&cfg.pressure, cfg.host.memory_reserve_mb) {
                    self.gate_state = GateState::Throttled;
                    self.below_low_since = None;
                }
            }
            GateState::Throttled => {
                if sample.satisfies_low_watermark(&cfg.pressure, cfg.host.memory_reserve_mb) {
                    let since = *self.below_low_since.get_or_insert(now);
                    if now.saturating_sub(since) >= PRESSURE_REOPEN_DEBOUNCE {
                        self.gate_state = GateState::Open;
                        self.below_low_since = None;
                    }
                } else {
                    self.below_low_since = None;
                }
            }
        }
    }

    /// Enqueues a new request in its session's FIFO queue (canonicalizing and sorting lock keys).
    pub fn enqueue(&mut self, mut req: QueuedRequest) {
        req.locks.sort();
        req.locks.dedup();
        self.session_queues
            .entry(req.session_id.clone())
            .or_default()
            .push_back(req);
    }

    /// Transitions a newly granted lease into [`LeaseLifecycleState::Running`] on `Attached`.
    pub fn mark_running(&mut self, lease_id: &LeaseId, now: Duration) -> bool {
        let Some(lease) = self.running.get_mut(lease_id) else {
            return false;
        };
        lease.lifecycle = LeaseLifecycleState::Running;
        lease.last_heartbeat_at = now;
        true
    }

    /// Re-registers an active surviving lease after daemon crash/restart (`ClientMsg::Reannounce`).
    pub fn reannounce_lease(
        &mut self,
        announced: &ReannouncedLease,
        default_deadline_sec: u64,
        now: Duration,
    ) -> Result<(), &'static str> {
        if let Some(existing) = self.running.get_mut(&announced.lease_id) {
            existing.lifecycle = LeaseLifecycleState::Running;
            existing.last_heartbeat_at = now;
            existing.reservation_mb = existing.reservation_mb.max(announced.reservation_mb);
            existing.usage_mb = 0;
            return Ok(());
        }
        for lock in &announced.locks {
            if let Some(holder) = self.held_locks.get(lock)
                && holder != &announced.lease_id
            {
                return Err("exclusive lock already held by another active lease");
            }
        }
        for lock in &announced.locks {
            self.held_locks
                .insert(lock.clone(), announced.lease_id.clone());
        }
        self.running.insert(
            announced.lease_id.clone(),
            RunningLease {
                lease_id: announced.lease_id.clone(),
                session_id: announced.session_id.clone(),
                fingerprint: announced.fingerprint.clone(),
                allocated_workers: announced.allocated_workers.max(1),
                reservation_mb: announced.reservation_mb,
                // Account for all unobserved reservation until the first fresh heartbeat.
                usage_mb: 0,
                is_cold_start: false,
                locks: announced.locks.clone(),
                granted_at: now,
                last_heartbeat_at: now,
                deadline_sec: default_deadline_sec,
                lifecycle: LeaseLifecycleState::Running,
            },
        );
        self.next_lease_seq = self.next_lease_seq.saturating_add(1);
        Ok(())
    }

    /// Marks a lease as [`LeaseLifecycleState::Lost`] (releasing its held locks and reservation)
    /// prior to reclaiming its OS process tree.
    pub fn mark_lost_and_release(&mut self, lease_id: &LeaseId) -> Option<RunningLease> {
        let mut removed = self.release_lease(lease_id)?;
        removed.lifecycle = LeaseLifecycleState::Lost;
        Some(removed)
    }

    /// Records a heartbeat for a running lease, applying the monotonic Upward Ratchet (`INV-04`).
    pub fn record_heartbeat(&mut self, lease_id: &LeaseId, usage_mb: u64, now: Duration) -> bool {
        let Some(lease) = self.running.get_mut(lease_id) else {
            return false;
        };
        lease.usage_mb = usage_mb;
        lease.last_heartbeat_at = now;
        lease.reservation_mb = ratchet_reservation_mb(lease.reservation_mb, usage_mb);
        true
    }

    /// Releases a finished, timed-out, cancelled, or lost lease and frees all its held locks.
    pub fn release_lease(&mut self, lease_id: &LeaseId) -> Option<RunningLease> {
        let removed = self.running.remove(lease_id)?;
        for lock in &removed.locks {
            if self.held_locks.get(lock) == Some(lease_id) {
                self.held_locks.remove(lock);
            }
        }
        Some(removed)
    }

    /// Computes both OS headroom `H_os` and pool headroom `H_pool`, returning `H(t)` (`INV-03`).
    #[must_use]
    pub fn headroom_mb(&self, cfg: &HostConfig) -> u64 {
        self.headroom_with_reserve_mb(cfg, cfg.host.memory_reserve_mb)
    }

    fn headroom_with_reserve_mb(&self, cfg: &HostConfig, reserve_mb: u64) -> u64 {
        let unrealized_sum: u64 = self
            .running
            .values()
            .map(|j| j.reservation_mb.saturating_sub(j.usage_mb))
            .sum();
        let h_os = self
            .pressure
            .mem_available_mb
            .saturating_sub(reserve_mb)
            .saturating_sub(unrealized_sum);

        let pool_cap = self
            .pressure
            .mem_total_mb
            .saturating_mul(u64::from(cfg.host.max_managed_memory_pct))
            / 100;
        let pool_committed: u64 = self
            .running
            .values()
            .map(|j| j.reservation_mb.max(j.usage_mb))
            .sum();
        let h_pool = pool_cap.saturating_sub(pool_committed);

        h_os.min(h_pool)
    }

    /// Total number of queued requests across all sessions.
    #[must_use]
    pub fn queued_len(&self) -> usize {
        self.session_queues.values().map(VecDeque::len).sum()
    }

    fn allocate_lease_id(&mut self) -> LeaseId {
        let seq = self.next_lease_seq;
        self.next_lease_seq = self.next_lease_seq.saturating_add(1);
        let raw = if self.lease_epoch == 0 {
            format!("tc_{seq:08x}")
        } else {
            format!("tc_{:08x}_{seq:06x}", self.lease_epoch)
        };
        LeaseId::try_new(raw).unwrap_or_else(|_| {
            // Unreachable because hex formatting is always valid ASCII alphanumeric + '_'.
            unreachable!("formatted lease id is always valid")
        })
    }

    fn session_active_mb(&self) -> HashMap<SessionId, u64> {
        let mut totals: HashMap<SessionId, u64> = HashMap::new();
        for lease in self.running.values() {
            *totals.entry(lease.session_id.clone()).or_default() +=
                lease.reservation_mb.max(lease.usage_mb);
        }
        totals
    }

    fn has_active_cold_start_probe(&self, now: Duration) -> bool {
        self.running.values().any(|lease| {
            lease.is_cold_start && now.saturating_sub(lease.granted_at) < WARMUP_PROBE_WINDOW
        })
    }

    fn locks_free(&self, locks: &[LockKey]) -> Option<(LockKey, Option<SessionId>)> {
        for lock in locks {
            if let Some(holder_lease) = self.held_locks.get(lock) {
                let holder_session = self.running.get(holder_lease).map(|l| l.session_id.clone());
                return Some((lock.clone(), holder_session));
            }
        }
        None
    }

    fn lock_conflicts_with_drain(&self, req: &QueuedRequest) -> bool {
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
        let est_one = req.memory_model.estimate_mb(1);
        let shares_lock = req.locks.iter().any(|l| target.locks.contains(l));
        est_one > DRAIN_BYPASS_TINY_MAX_MB || shares_lock
    }

    fn remove_session_head(&mut self, session_id: &SessionId) -> Option<QueuedRequest> {
        let queue = self.session_queues.get_mut(session_id)?;
        let popped = queue.pop_front();
        if queue.is_empty() {
            self.session_queues.remove(session_id);
        }
        popped
    }

    fn commit_grant(
        &mut self,
        req: QueuedRequest,
        workers: u32,
        reservation_mb: u64,
        degraded_mode: bool,
        now: Duration,
    ) -> ScheduleDecision {
        let lease_id = self.allocate_lease_id();
        let is_heavy = req.memory_model.estimate_mb(1) > (self.pressure.mem_total_mb / 4);
        if is_heavy {
            self.last_heavy_grant_at = Some(now);
        }
        if self.drain_target == Some(req.request_id) {
            self.drain_target = None;
        }
        for lock in &req.locks {
            self.held_locks.insert(lock.clone(), lease_id.clone());
        }

        let memory_high_mb = (reservation_mb.saturating_mul(120) / 100).max(reservation_mb);
        let memory_max_mb = (reservation_mb.saturating_mul(150) / 100).max(memory_high_mb);
        let cpu_weight = req.priority.linux_cpu_weight();
        let deadline_sec = req.deadline_sec;
        let request_id = req.request_id;
        let session_id = req.session_id.clone();

        self.running.insert(
            lease_id.clone(),
            RunningLease {
                lease_id: lease_id.clone(),
                session_id: req.session_id,
                fingerprint: req.fingerprint,
                allocated_workers: workers,
                reservation_mb,
                usage_mb: 0,
                is_cold_start: req.memory_model.is_cold_start,
                locks: req.locks,
                granted_at: now,
                last_heartbeat_at: now,
                deadline_sec,
                lifecycle: LeaseLifecycleState::Granted,
            },
        );

        ScheduleDecision::Grant {
            request_id,
            lease_id,
            session_id,
            workers,
            reservation_mb,
            memory_high_mb,
            memory_max_mb,
            cpu_weight,
            deadline_sec,
            degraded_mode,
        }
    }
}

/// Keeps a reservation monotonic and raises it to 110% of usage after an overrun.
#[must_use]
pub const fn ratchet_reservation_mb(reservation_mb: u64, usage_mb: u64) -> u64 {
    if usage_mb > reservation_mb {
        usage_mb.saturating_add(usage_mb.div_ceil(10))
    } else {
        reservation_mb
    }
}

/// Pure scheduling step advancing `state` at monotonic time `now` (`INV-02`).
///
/// Evaluates session heads via WFQ + aging, checks drain-for-heavy, enforces atomic locks,
/// probe-slot / stagger / hysteresis gates, selects maximal worker count `W*`, and handles
/// bounded agent queue timeouts.
pub fn decide(
    state: &mut SchedulerState,
    cfg: &HostConfig,
    now: Duration,
) -> Vec<ScheduleDecision> {
    let mut decisions = Vec::new();
    clear_stale_drain_target(state);

    loop {
        let candidates = ranked_session_heads(state, now);
        if candidates.is_empty() {
            break;
        }

        let mut made_progress = false;
        for (req_id, sid) in candidates {
            let Some(req) = state
                .session_queues
                .get(&sid)
                .and_then(VecDeque::front)
                .cloned()
            else {
                continue;
            };
            debug_assert_eq!(req.request_id, req_id);

            match evaluate_candidate(state, cfg, &req, now) {
                CandidateOutcome::Grant {
                    workers,
                    reservation_mb,
                    degraded_mode,
                } => {
                    let popped = state
                        .remove_session_head(&sid)
                        .unwrap_or_else(|| unreachable!("head checked immediately above"));
                    decisions.push(state.commit_grant(
                        popped,
                        workers,
                        reservation_mb,
                        degraded_mode,
                        now,
                    ));
                    made_progress = true;
                    break;
                }
                CandidateOutcome::Wait(reason) => {
                    if let Some(decision) =
                        handle_waiting_candidate(state, cfg, &sid, &req, &reason, now)
                    {
                        decisions.push(decision);
                        made_progress = true;
                        break;
                    }
                }
            }
        }

        if !made_progress {
            break;
        }
    }

    decisions.extend(emit_wait_snapshots(state, cfg));
    decisions
}

fn clear_stale_drain_target(state: &mut SchedulerState) {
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

fn ranked_session_heads(state: &SchedulerState, now: Duration) -> Vec<(u64, SessionId)> {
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

fn handle_waiting_candidate(
    state: &mut SchedulerState,
    cfg: &HostConfig,
    sid: &SessionId,
    req: &QueuedRequest,
    reason: &WaitReason,
    now: Duration,
) -> Option<ScheduleDecision> {
    let max_agent_wait = Duration::from_secs(cfg.policy.agent_max_queue_wait_sec);
    let max_heavy_wait = Duration::from_secs(cfg.policy.max_wait_heavy_sec);

    if state.drain_target.is_none()
        && matches!(reason, WaitReason::InsufficientHeadroom { .. })
        && now.saturating_sub(req.enqueued_at) >= max_heavy_wait
    {
        state.drain_target = Some(req.request_id);
    }

    if req.origin.is_agent_bounded_wait() && now.saturating_sub(req.enqueued_at) >= max_agent_wait {
        if let Some(degraded_mb) = try_emergency_degraded(state, cfg, req, now) {
            let popped = state
                .remove_session_head(sid)
                .unwrap_or_else(|| unreachable!("head checked by caller"));
            return Some(state.commit_grant(popped, 1, degraded_mb, true, now));
        }

        let popped = state
            .remove_session_head(sid)
            .unwrap_or_else(|| unreachable!("head checked by caller"));
        let need_mb = popped
            .memory_model
            .estimate_mb(popped.explicit_workers.unwrap_or(1));
        let avail_mb = state.pressure.mem_available_mb;
        return Some(ScheduleDecision::Reject {
            request_id: popped.request_id,
            session_id: popped.session_id,
            reason: reason.describe(),
            agent_hint: format!(
                "Do NOT modify code. Admission deferred after {}s (need ~{need_mb} MB, OS available {avail_mb} MB; reason: {}). Retry later or use tinycorgi_wait.",
                cfg.policy.agent_max_queue_wait_sec,
                reason.describe()
            ),
        });
    }

    if let Some(front) = state
        .session_queues
        .get_mut(sid)
        .and_then(VecDeque::front_mut)
    {
        front.last_wait_reason = Some(reason.describe());
    }
    None
}

fn emit_wait_snapshots(state: &SchedulerState, cfg: &HostConfig) -> Vec<ScheduleDecision> {
    let headroom_mb = state.headroom_mb(cfg);
    let mut all_waiting: Vec<(Duration, u64, String)> = state
        .session_queues
        .values()
        .flat_map(|q| q.iter())
        .map(|r| {
            (
                r.enqueued_at,
                r.request_id,
                r.last_wait_reason
                    .clone()
                    .unwrap_or_else(|| "queued".to_string()),
            )
        })
        .collect();
    all_waiting.sort_by_key(|(enq, id, _)| (*enq, *id));

    all_waiting
        .into_iter()
        .enumerate()
        .map(
            |(idx, (_, request_id, reason))| ScheduleDecision::UpdateWait {
                request_id,
                position: (idx + 1) as u32,
                reason,
                headroom_mb,
            },
        )
        .collect()
}

#[derive(Debug, Clone)]
enum WaitReason {
    PressureGateThrottled,
    LockHeld {
        lock: LockKey,
        holder_session: Option<SessionId>,
    },
    DrainForHeavyActive {
        target_id: u64,
    },
    ColdStartProbeBusy,
    InteractiveProbeStagger {
        remaining_ms: u64,
        competing_reservation_mb: u64,
    },
    WarmupStagger,
    InsufficientHeadroom {
        needed_mb: u64,
        headroom_mb: u64,
    },
}

impl WaitReason {
    fn describe(&self) -> String {
        match self {
            Self::PressureGateThrottled => "host pressure gate throttled".to_string(),
            Self::LockHeld {
                lock,
                holder_session,
            } => match holder_session {
                Some(s) => format!("lock '{lock}' held by session '{s}'"),
                None => format!("lock '{lock}' held by another lease"),
            },
            Self::DrainForHeavyActive { target_id } => {
                format!("draining for heavy request #{target_id}")
            }
            Self::ColdStartProbeBusy => "cold-start warm-up probe slot busy".to_string(),
            Self::InteractiveProbeStagger {
                remaining_ms,
                competing_reservation_mb,
            } => format!(
                "interactive probe micro-stagger ({remaining_ms} ms left after a \
                 {competing_reservation_mb} MB cold-start lease)"
            ),
            Self::WarmupStagger => "waiting for heavy job warm-up stagger window".to_string(),
            Self::InsufficientHeadroom {
                needed_mb,
                headroom_mb,
            } => {
                format!("insufficient headroom (need {needed_mb} MB, available {headroom_mb} MB)")
            }
        }
    }
}

enum CandidateOutcome {
    Grant {
        workers: u32,
        reservation_mb: u64,
        degraded_mode: bool,
    },
    Wait(WaitReason),
}

fn evaluate_candidate(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
    now: Duration,
) -> CandidateOutcome {
    // Gate 1: Pressure gate with hysteresis.
    let mut pressure_max_w = req.max_workers_cap.max(1);
    if state.gate_state == GateState::Throttled {
        let hard_resource_exhausted = state.pressure.mem_available_mb
            < (cfg.host.memory_reserve_mb / 4)
            || state
                .pressure
                .windows_commit_pct
                .is_some_and(|pct| pct >= 96)
            || state
                .pressure
                .mac_pressure_level
                .is_some_and(|lvl| lvl >= 4);
        let live_scarcity = state.pressure.mem_available_mb < cfg.host.memory_reserve_mb
            || !state.running.is_empty();
        let blocked_by_critical = hard_resource_exhausted
            || (state
                .pressure
                .is_critical(&cfg.pressure, cfg.host.memory_reserve_mb)
                && live_scarcity);
        if blocked_by_critical {
            return CandidateOutcome::Wait(WaitReason::PressureGateThrottled);
        }
        let small_interactive = req.priority == Priority::Interactive
            && req.explicit_workers.is_none_or(|w| w == 1)
            && req.memory_model.estimate_mb(1) <= THROTTLED_INTERACTIVE_MAX_MB;
        // Preserve forward progress (no 0-job deadlock under lagging EMA PSI decay) by allowing
        // at most one serialized W=1 job when nothing else is running and reserve RAM is healthy.
        let idle_serial_progress = state.running.is_empty()
            && state.pressure.mem_available_mb >= cfg.host.memory_reserve_mb;
        if !small_interactive && !idle_serial_progress {
            return CandidateOutcome::Wait(WaitReason::PressureGateThrottled);
        }
        pressure_max_w = 1;
    }

    // Gate 2: Atomic scoped locks.
    if let Some((lock, holder_session)) = state.locks_free(&req.locks) {
        return CandidateOutcome::Wait(WaitReason::LockHeld {
            lock,
            holder_session,
        });
    }

    // Gate 3: Drain-for-Heavy check.
    if state.lock_conflicts_with_drain(req)
        && let Some(target_id) = state.drain_target
    {
        return CandidateOutcome::Wait(WaitReason::DrainForHeavyActive { target_id });
    }

    // Gate 4: Single cold-start probe slot, with an optional host-bounded exception.
    let probe_budget_mb =
        if req.memory_model.is_cold_start && state.has_active_cold_start_probe(now) {
            let Some(budget_mb) = interactive_probe_budget_mb(state, cfg, req) else {
                return CandidateOutcome::Wait(WaitReason::ColdStartProbeBusy);
            };
            // Gate 4b: an opted-in micro-stagger holds the exception, not the normal path.
            if let Some(reason) = interactive_probe_stagger_wait(state, cfg, req, now) {
                return CandidateOutcome::Wait(reason);
            }
            budget_mb
        } else {
            u64::MAX
        };

    // Gate 5: Heavy job warm-up stagger.
    let is_heavy = req.memory_model.estimate_mb(1) > (state.pressure.mem_total_mb / 4);
    let stagger = Duration::from_secs(cfg.policy.stagger_sec);
    if is_heavy
        && let Some(last_heavy) = state.last_heavy_grant_at
        && now.saturating_sub(last_heavy) < stagger
    {
        return CandidateOutcome::Wait(WaitReason::WarmupStagger);
    }

    // Gate 6: Memory headroom + optimal worker shaping (W*).
    let headroom = state.headroom_mb(cfg);
    if let Some(w_exp) = req.explicit_workers {
        let w_eff = w_exp.max(1);
        let needed_mb = req.memory_model.estimate_mb(w_eff);
        if needed_mb <= headroom {
            return grant_within_probe_budget(w_eff, needed_mb, probe_budget_mb);
        }
        return CandidateOutcome::Wait(WaitReason::InsufficientHeadroom {
            needed_mb,
            headroom_mb: headroom,
        });
    }

    let running_workers: u32 = state.running.values().map(|l| l.allocated_workers).sum();
    let w_cpu_cap = state
        .pressure
        .logical_cores
        .saturating_sub(running_workers / 2)
        .min(pressure_max_w)
        .max(1);

    for w in (1..=w_cpu_cap).rev() {
        let needed = req.memory_model.estimate_mb(w);
        if needed <= headroom.min(probe_budget_mb) {
            return grant_within_probe_budget(w, needed, probe_budget_mb);
        }
    }

    let needed_mb = req.memory_model.estimate_mb(1);
    if needed_mb <= headroom {
        return CandidateOutcome::Wait(WaitReason::ColdStartProbeBusy);
    }
    CandidateOutcome::Wait(WaitReason::InsufficientHeadroom {
        needed_mb,
        headroom_mb: headroom,
    })
}

fn grant_within_probe_budget(
    workers: u32,
    reservation_mb: u64,
    probe_budget_mb: u64,
) -> CandidateOutcome {
    if reservation_mb > probe_budget_mb {
        return CandidateOutcome::Wait(WaitReason::ColdStartProbeBusy);
    }
    CandidateOutcome::Grant {
        workers,
        reservation_mb,
        degraded_mode: false,
    }
}

fn interactive_probe_budget_mb(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
) -> Option<u64> {
    let probe = cfg.policy.interactive_probe.as_ref()?;
    if state.gate_state != GateState::Open
        || req.memory_model.is_generic_cold_start
        || !is_interactive_probe_runner(req, &probe.runner)
    {
        return None;
    }
    // Use the lease fingerprint so a reannounced or cleaning-up job still occupies this slot.
    let occupied = state
        .running
        .values()
        .any(|lease| lease.fingerprint.runner == probe.runner);
    (!occupied).then_some(probe.max_reservation_mb)
}

fn is_interactive_probe_runner(req: &QueuedRequest, runner: &str) -> bool {
    req.priority == Priority::Interactive && req.fingerprint.runner == runner
}

/// Reports the remaining micro-stagger window while a recent competing cold-start lease is still
/// inside it; returns `None` when the host opted out or the window has elapsed.
fn interactive_probe_stagger_wait(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
    now: Duration,
) -> Option<WaitReason> {
    let probe = cfg.policy.interactive_probe.as_ref()?;
    let stagger = probe.micro_stagger.as_ref()?;
    if state.gate_state != GateState::Open || !is_interactive_probe_runner(req, &probe.runner) {
        return None;
    }
    let window = Duration::from_millis(stagger.delay_ms);
    let mut earliest: Option<(u64, u64)> = None;
    for lease in state.running.values() {
        if !lease.is_cold_start || lease.reservation_mb < stagger.min_competing_reservation_mb {
            continue;
        }
        let elapsed = now.saturating_sub(lease.granted_at);
        if elapsed >= window {
            continue;
        }
        let remaining_ms =
            u64::try_from(window.saturating_sub(elapsed).as_millis()).unwrap_or(u64::MAX);
        if earliest.is_none_or(|(seen, _)| remaining_ms < seen) {
            earliest = Some((remaining_ms, lease.reservation_mb));
        }
    }
    earliest.map(
        |(remaining_ms, competing_reservation_mb)| WaitReason::InteractiveProbeStagger {
            remaining_ms,
            competing_reservation_mb,
        },
    )
}

fn try_emergency_degraded(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
    now: Duration,
) -> Option<u64> {
    if req.explicit_workers.is_some_and(|workers| workers > 1)
        || state.locks_free(&req.locks).is_some()
        || state
            .pressure
            .is_critical(&cfg.pressure, cfg.host.memory_reserve_mb)
    {
        return None;
    }
    let needed = req.memory_model.estimate_mb(1);
    if req.memory_model.is_cold_start
        && cfg
            .policy
            .interactive_probe
            .as_ref()
            .is_some_and(|probe| is_interactive_probe_runner(req, &probe.runner))
        && state.has_active_cold_start_probe(now)
    {
        if interactive_probe_budget_mb(state, cfg, req).is_none_or(|limit| needed > limit) {
            return None;
        }
        // The stagger is part of the exception's own condition, so bounded-wait degradation
        // cannot shortcut a window that is still running (mirrors the probe budget above).
        if interactive_probe_stagger_wait(state, cfg, req, now).is_some() {
            return None;
        }
    }
    let headroom = state.headroom_with_reserve_mb(cfg, cfg.host.memory_reserve_mb / 2);
    (needed <= headroom).then_some(needed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_pressure(avail_mb: u64) -> HostPressureSample {
        HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: avail_mb,
            logical_cores: 8,
            psi_memory_some_avg10: Some(0.5),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        }
    }

    fn make_req(
        id: u64,
        session: &str,
        runner: &str,
        priority: Priority,
        at_s: u64,
    ) -> QueuedRequest {
        QueuedRequest {
            request_id: id,
            session_id: SessionId::try_new(session).expect("valid session"),
            fingerprint: Fingerprint {
                repo_id: "repo_a".into(),
                runner: runner.into(),
                subcommand: "test".into(),
                normalized_target: "all".into(),
            },
            priority,
            explicit_workers: None,
            max_workers_cap: 8,
            memory_model: MemoryModel {
                base_mb: 500.0,
                per_worker_mb: 500.0,
                is_cold_start: false,
                is_generic_cold_start: false,
                sample_count: 5,
            },
            locks: Vec::new(),
            origin: IngressOrigin::DirectShim,
            deadline_sec: 900,
            enqueued_at: Duration::from_secs(at_s),
            last_wait_reason: None,
        }
    }

    #[test]
    fn wfq_fairness_balances_two_concurrent_agent_sessions() {
        let cfg = HostConfig::default();
        let now = Duration::ZERO;
        let mut state = SchedulerState::new(base_pressure(14_000));
        let mut first = make_req(1, "claude-pid-40-100", "cargo", Priority::Normal, 0);
        first.explicit_workers = Some(1);
        state.enqueue(first);
        assert!(matches!(
            decide(&mut state, &cfg, now)[0],
            ScheduleDecision::Grant { request_id: 1, .. }
        ));

        for (id, session) in [(2, "claude-pid-40-100"), (3, "codex-pid-41-101")] {
            let mut next = make_req(id, session, "cargo", Priority::Normal, 0);
            next.explicit_workers = Some(1);
            state.enqueue(next);
        }
        let grants = decide(&mut state, &cfg, now)
            .into_iter()
            .filter_map(|decision| match decision {
                ScheduleDecision::Grant { request_id, .. } => Some(request_id),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(grants, [3, 2]);
    }

    fn interactive_probe_config(max_reservation_mb: u64) -> HostConfig {
        HostConfig::from_toml_str(&format!(
            "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = {max_reservation_mb}"
        ))
        .expect("interactive probe host policy")
    }

    fn micro_stagger_config(delay_ms: u64, min_competing_reservation_mb: u64) -> HostConfig {
        HostConfig::from_toml_str(&format!(
            "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
             [policy.interactive_probe.micro_stagger]\ndelay_ms = {delay_ms}\n\
             min_competing_reservation_mb = {min_competing_reservation_mb}"
        ))
        .expect("micro-stagger host policy")
    }

    fn cold_request(id: u64, runner: &str, priority: Priority) -> QueuedRequest {
        let mut req = make_req(id, &format!("s{id}"), runner, priority, 0);
        req.explicit_workers = Some(4);
        req.memory_model = MemoryModel::from_history_or_prior(runner, &[], None, 8, 2048);
        req
    }

    #[test]
    fn configured_interactive_probe_bypasses_only_one_cold_start() {
        let cfg = interactive_probe_config(2000);
        let mut state = SchedulerState::new(base_pressure(14_000));
        state.enqueue(cold_request(1, "cargo", Priority::Normal));
        assert!(matches!(
            decide(&mut state, &cfg, Duration::ZERO)[0],
            ScheduleDecision::Grant { .. }
        ));
        state.enqueue(cold_request(2, "pytest", Priority::Interactive));
        state.enqueue(cold_request(3, "pytest", Priority::Interactive));
        state.enqueue(cold_request(4, "cargo", Priority::Interactive));
        let now = Duration::from_secs(1);
        let mut default_state = state.clone();
        assert!(
            decide(&mut default_state, &HostConfig::default(), now)
                .iter()
                .all(|d| matches!(d, ScheduleDecision::UpdateWait { .. }))
        );
        let decisions = decide(&mut state, &cfg, now);
        let grants = decisions
            .iter()
            .filter(|d| matches!(d, ScheduleDecision::Grant { .. }))
            .collect::<Vec<_>>();
        assert!(matches!(
            grants.as_slice(),
            [ScheduleDecision::Grant {
                request_id: 2,
                workers: 4,
                reservation_mb: 1766,
                degraded_mode: false,
                ..
            }]
        ));
    }

    #[test]
    fn interactive_probe_shapes_implicit_workers_to_fit_budget() {
        let cfg = interactive_probe_config(1000);
        let mut state = SchedulerState::new(base_pressure(14_000));
        state.enqueue(cold_request(1, "cargo", Priority::Normal));
        decide(&mut state, &cfg, Duration::ZERO);
        let mut pytest = cold_request(2, "pytest", Priority::Interactive);
        pytest.explicit_workers = Some(2);
        let mut explicit_state = state.clone();
        explicit_state.enqueue(pytest.clone());
        assert!(matches!(
            decide(&mut explicit_state, &cfg, Duration::from_secs(1))[0],
            ScheduleDecision::UpdateWait { .. }
        ));
        pytest.explicit_workers = None;
        state.enqueue(pytest);
        assert!(matches!(
            decide(&mut state, &cfg, Duration::from_secs(1))[0],
            ScheduleDecision::Grant {
                workers: 1,
                reservation_mb: 662,
                ..
            }
        ));
    }

    #[test]
    fn interactive_probe_timeout_cannot_bypass_budget_or_occupied_runner() {
        for (budget, occupied, expect_grant) in [
            (600, false, false),
            (2000, true, false),
            (2000, false, true),
        ] {
            let mut cfg = interactive_probe_config(budget);
            cfg.policy.agent_max_queue_wait_sec = 5;
            let mut state = SchedulerState::new(base_pressure(14_000));
            let mut first = cold_request(
                1,
                if occupied { "pytest" } else { "cargo" },
                Priority::Normal,
            );
            first.explicit_workers = Some(1);
            state.enqueue(first);
            decide(&mut state, &cfg, Duration::ZERO);
            let mut pytest = cold_request(2, "pytest", Priority::Interactive);
            pytest.explicit_workers = Some(1);
            state.enqueue(pytest);
            let live_mb = state.running.values().next().expect("lease").reservation_mb;
            state.pressure.mem_available_mb = cfg.host.memory_reserve_mb + live_mb;
            let decisions = decide(&mut state, &cfg, Duration::from_secs(5));
            if expect_grant {
                assert!(matches!(
                    decisions.as_slice(),
                    [ScheduleDecision::Grant {
                        workers: 1,
                        degraded_mode: true,
                        ..
                    }]
                ));
            } else {
                assert!(matches!(
                    decisions.as_slice(),
                    [ScheduleDecision::Reject { .. }]
                ));
            }
        }
    }

    #[test]
    fn interactive_probe_retains_resource_gates() {
        let cfg = interactive_probe_config(2000);
        let mut state = SchedulerState::new(base_pressure(14_000));
        let mut cargo = cold_request(1, "cargo", Priority::Normal);
        let lock = LockKey::try_new("host:database").expect("lock");
        cargo.locks.push(lock.clone());
        state.enqueue(cargo);
        decide(&mut state, &cfg, Duration::ZERO);

        let cases = [
            (
                interactive_probe_config(1765),
                14_000,
                None,
                GateState::Open,
                "probe slot busy",
            ),
            (cfg.clone(), 6500, None, GateState::Open, "headroom"),
            (cfg.clone(), 14_000, Some(lock), GateState::Open, "lock"),
            (cfg, 14_000, None, GateState::Throttled, "throttled"),
        ];
        for (cfg, available_mb, lock, gate, expected) in cases {
            let mut snapshot = state.clone();
            snapshot.pressure.mem_available_mb = available_mb;
            snapshot.gate_state = gate;
            let mut pytest = cold_request(2, "pytest", Priority::Interactive);
            pytest.locks.extend(lock);
            snapshot.enqueue(pytest);
            let decisions = decide(&mut snapshot, &cfg, Duration::from_secs(1));
            assert!(
                matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { reason, .. }]
                if reason.contains(expected)),
                "expected {expected}, got {decisions:?}"
            );
        }
    }

    #[test]
    fn micro_stagger_holds_the_interactive_exception_until_its_window_closes() {
        let cfg = micro_stagger_config(3000, 512);
        let mut state = SchedulerState::new(base_pressure(14_000));
        state.enqueue(cold_request(1, "cargo", Priority::Normal));
        assert!(matches!(
            decide(&mut state, &cfg, Duration::ZERO)[0],
            ScheduleDecision::Grant { .. }
        ));
        let competing_mb = state
            .running
            .values()
            .next()
            .expect("cargo lease")
            .reservation_mb;
        assert!(
            competing_mb >= 512,
            "the cold cargo probe must meet the registered reservation threshold"
        );
        state.enqueue(cold_request(2, "pytest", Priority::Interactive));

        for elapsed in [Duration::from_millis(1), Duration::from_millis(2_999)] {
            let decisions = decide(&mut state, &cfg, elapsed);
            assert!(
                matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { request_id: 2, reason, .. }]
                    if reason.contains("micro-stagger")),
                "at {elapsed:?} the exception must still wait: {decisions:?}"
            );
        }

        let granted = decide(&mut state, &cfg, Duration::from_millis(3_000));
        assert!(
            matches!(
                granted.as_slice(),
                [ScheduleDecision::Grant {
                    request_id: 2,
                    workers: 4,
                    ..
                }]
            ),
            "after the window the explicit W must be granted unchanged: {granted:?}"
        );
    }

    #[test]
    fn micro_stagger_needs_a_cold_competitor_above_the_registered_reservation() {
        let cfg = micro_stagger_config(3000, 2000);
        // A cold lease below the threshold starts no window.
        let mut small = SchedulerState::new(base_pressure(14_000));
        let mut cargo = cold_request(1, "cargo", Priority::Normal);
        cargo.explicit_workers = Some(1);
        small.enqueue(cargo);
        decide(&mut small, &cfg, Duration::ZERO);
        assert!(
            small
                .running
                .values()
                .next()
                .expect("cargo lease")
                .reservation_mb
                < 2000,
            "the fixture competitor must sit below the threshold"
        );
        small.enqueue(cold_request(2, "pytest", Priority::Interactive));
        assert!(matches!(
            decide(&mut small, &cfg, Duration::from_secs(1))[0],
            ScheduleDecision::Grant { request_id: 2, .. }
        ));

        // A warm (history-backed) lease at the same reservation starts no window either.
        let mut warm = SchedulerState::new(base_pressure(14_000));
        let mut warm_cargo = cold_request(1, "cargo", Priority::Normal);
        warm_cargo.memory_model.is_cold_start = false;
        warm.enqueue(warm_cargo);
        decide(&mut warm, &cfg, Duration::ZERO);
        warm.enqueue(cold_request(2, "pytest", Priority::Interactive));
        assert!(matches!(
            decide(&mut warm, &cfg, Duration::from_secs(1))[0],
            ScheduleDecision::Grant { request_id: 2, .. }
        ));
    }

    #[test]
    fn micro_stagger_does_not_override_locks_headroom_or_pressure() {
        let cfg = micro_stagger_config(1000, 512);
        let mut state = SchedulerState::new(base_pressure(14_000));
        let lock = LockKey::try_new("host:database").expect("lock");
        let mut cargo = cold_request(1, "cargo", Priority::Normal);
        cargo.locks.push(lock.clone());
        state.enqueue(cargo);
        decide(&mut state, &cfg, Duration::ZERO);

        let cases = [
            (14_000, Some(lock), GateState::Open, "lock"),
            (6_500, None, GateState::Open, "insufficient headroom"),
            (14_000, None, GateState::Throttled, "throttled"),
        ];
        for (available_mb, lock, gate, expected) in cases {
            let mut snapshot = state.clone();
            snapshot.pressure.mem_available_mb = available_mb;
            snapshot.gate_state = gate;
            let mut pytest = cold_request(2, "pytest", Priority::Interactive);
            pytest.locks.extend(lock);
            snapshot.enqueue(pytest);
            // The stagger window is already closed at this timestamp, so every gate reports itself.
            let decisions = decide(&mut snapshot, &cfg, Duration::from_secs(1));
            assert!(
                matches!(decisions.as_slice(), [ScheduleDecision::UpdateWait { reason, .. }]
                    if reason.contains(expected)),
                "expected {expected}, got {decisions:?}"
            );
        }
    }

    #[test]
    fn emergency_degradation_cannot_shortcut_a_running_micro_stagger() {
        let mut cfg = micro_stagger_config(5000, 512);
        cfg.policy.agent_max_queue_wait_sec = 10;
        let mut state = SchedulerState::new(base_pressure(14_000));
        // The competing cold-start lease is granted at 6s, so its 5s window is still open at 10s.
        state.enqueue(cold_request(1, "cargo", Priority::Normal));
        assert!(matches!(
            decide(&mut state, &cfg, Duration::from_secs(6))[0],
            ScheduleDecision::Grant { .. }
        ));
        let mut pytest = cold_request(2, "pytest", Priority::Interactive);
        pytest.explicit_workers = Some(1);
        pytest.enqueued_at = Duration::ZERO;
        state.enqueue(pytest.clone());
        let decisions = decide(&mut state, &cfg, Duration::from_secs(10));
        assert!(
            matches!(decisions.as_slice(), [ScheduleDecision::Reject { request_id: 2, reason, .. }]
                if reason.contains("micro-stagger")),
            "bounded-wait degradation must not bypass the stagger: {decisions:?}"
        );

        // Once the window has closed the same emergency conditions degrade normally.
        let competing_state = state;
        assert_eq!(
            try_emergency_degraded(&competing_state, &cfg, &pytest, Duration::from_secs(11)),
            Some(pytest.memory_model.estimate_mb(1))
        );
    }

    #[test]
    fn micro_stagger_config_serializes_only_when_opted_in() {
        let cfg = micro_stagger_config(3000, 512);
        let probe = cfg.policy.interactive_probe.as_ref().expect("probe policy");
        assert_eq!(
            probe.micro_stagger,
            Some(tinycorgi_protocol::config::InteractiveProbeStaggerConfig {
                delay_ms: 3000,
                min_competing_reservation_mb: 512,
            })
        );
        let json = serde_json::to_string(&cfg).expect("serialize micro-stagger config");
        assert_eq!(
            serde_json::from_str::<HostConfig>(&json).expect("deserialize micro-stagger config"),
            cfg
        );
        let control =
            serde_json::to_string(&interactive_probe_config(2000)).expect("serialize probe config");
        assert!(
            !control.contains("micro_stagger"),
            "the control policy must serialize exactly as before: {control}"
        );
        assert!(!json.contains("micro_stagger\":null"));

        for (toml, expected) in [
            (
                "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
                 [policy.interactive_probe.micro_stagger]\ndelay_ms = 0\n\
                 min_competing_reservation_mb = 512",
                "must be >= 1 ms",
            ),
            (
                "[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n\n\
                 [policy.interactive_probe.micro_stagger]\ndelay_ms = 3000\n\
                 min_competing_reservation_mb = 63",
                "must be >= 64 MB",
            ),
            (
                "[policy]\nagent_max_queue_wait_sec = 5\n\n[policy.interactive_probe]\n\
                 runner = 'pytest'\nmax_reservation_mb = 2000\n\n\
                 [policy.interactive_probe.micro_stagger]\ndelay_ms = 5000\n\
                 min_competing_reservation_mb = 512",
                "must stay below policy.agent_max_queue_wait_sec",
            ),
        ] {
            let error = HostConfig::from_toml_str(toml).expect_err("invalid stagger policy");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn headroom_no_double_counting_and_upward_ratchet() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(10_000));
        state.enqueue(make_req(1, "s1", "pytest", Priority::Normal, 0));
        let d = decide(&mut state, &cfg, Duration::from_secs(0));
        let lease_id = match &d[0] {
            ScheduleDecision::Grant {
                lease_id,
                workers,
                reservation_mb,
                ..
            } => {
                // Available 10_000 - reserve 3072 = 6928. W=8 -> 1.15*(500+4000)=5175 <= 6928.
                assert_eq!(*workers, 8);
                assert_eq!(*reservation_mb, 5175);
                lease_id.clone()
            }
            other => panic!("expected grant, got {other:?}"),
        };

        // Simulate OS MemAvailable already reflecting 4000 MB used by the job.
        state.pressure.mem_available_mb = 6000;
        assert!(state.record_heartbeat(&lease_id, 4000, Duration::from_secs(20)));
        // H_os = 6000 - 3072 - (5175 - 4000) = 1753 (not 6000 - 3072 - 5175!).
        // H_pool = 12288 - 5175 = 7113. Min = 1753.
        assert_eq!(state.headroom_mb(&cfg), 1753);

        // Upward ratchet when usage exceeds reservation (INV-04).
        assert!(state.record_heartbeat(&lease_id, 6000, Duration::from_secs(22)));
        assert_eq!(state.running[&lease_id].reservation_mb, 6600);
    }

    #[test]
    fn pressure_gate_hysteresis_requires_4s_debounce() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(10_000));
        let mut high = base_pressure(10_000);
        high.psi_memory_some_avg10 = Some(15.0);
        state.update_pressure(high, &cfg, Duration::from_secs(10));
        assert_eq!(state.gate_state, GateState::Throttled);

        // Drops below low watermark at t=12s -> still throttled until t=16s.
        let low = base_pressure(10_000);
        state.update_pressure(low, &cfg, Duration::from_secs(12));
        assert_eq!(state.gate_state, GateState::Throttled);
        state.update_pressure(low, &cfg, Duration::from_secs(15));
        assert_eq!(state.gate_state, GateState::Throttled);
        state.update_pressure(low, &cfg, Duration::from_secs(16));
        assert_eq!(state.gate_state, GateState::Open);
    }

    #[test]
    fn throttled_gate_serializes_when_idle_and_blocks_under_critical() {
        let cfg = HostConfig::default();
        let mut p = base_pressure(8_000);
        p.psi_memory_full_avg10 = Some(4.0); // >= 3.0 high watermark, < 6.0 critical
        let mut state = SchedulerState::new(p);
        state.update_pressure(p, &cfg, Duration::from_secs(1));
        assert_eq!(state.gate_state, GateState::Throttled);

        // With running empty and host non-critical, first Normal job runs serialized at W=1.
        state.enqueue(make_req(1, "s1", "cargo", Priority::Normal, 1));
        state.enqueue(make_req(2, "s2", "cargo", Priority::Normal, 1));
        let d = decide(&mut state, &cfg, Duration::from_secs(1));
        assert!(matches!(
            d[0],
            ScheduleDecision::Grant {
                request_id: 1,
                workers: 1,
                ..
            }
        ));
        // Second Normal job stays throttled while the serialized job is running.
        assert!(matches!(
            d[1],
            ScheduleDecision::UpdateWait {
                request_id: 2,
                ref reason,
                ..
            } if reason.contains("throttled")
        ));

        // Under critical PSI (>= 2 * 3.0 = 6.0) combined with live RAM scarcity (< reserve_mb),
        // even an idle queue defers admission cleanly.
        state.running.clear();
        p.mem_available_mb = 2048;
        p.psi_memory_full_avg10 = Some(6.5);
        state.update_pressure(p, &cfg, Duration::from_secs(2));
        let d2 = decide(&mut state, &cfg, Duration::from_secs(2));
        assert!(matches!(
            d2[0],
            ScheduleDecision::UpdateWait {
                request_id: 2,
                ref reason,
                ..
            } if reason.contains("throttled")
        ));
    }

    #[test]
    fn bounded_wait_rejects_with_ex_tempfail_when_locked() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(12_000));

        let mut req1 = make_req(1, "s1", "pytest", Priority::Normal, 0);
        req1.locks = vec![LockKey::try_new("host:port:5432").expect("lock")];
        let mut req2 = make_req(2, "s2", "pytest", Priority::Normal, 1);
        req2.locks = vec![LockKey::try_new("host:port:5432").expect("lock")];

        state.enqueue(req1);
        state.enqueue(req2);

        let d0 = decide(&mut state, &cfg, Duration::from_secs(1));
        assert!(matches!(
            d0[0],
            ScheduleDecision::Grant { request_id: 1, .. }
        ));
        assert!(matches!(
            d0[1],
            ScheduleDecision::UpdateWait {
                request_id: 2,
                position: 1,
                ..
            }
        ));

        // At t=61s, req2 waited >= 60s and is lock-blocked -> Rejected with hint.
        let d61 = decide(&mut state, &cfg, Duration::from_secs(61));
        assert!(matches!(
            d61[0],
            ScheduleDecision::Reject { request_id: 2, .. }
        ));
    }

    #[test]
    fn lease_lifecycle_and_reannounce_restore_locks_and_reject_conflicts() {
        let cfg = HostConfig::default();
        let mut state = SchedulerState::new(base_pressure(12_000));
        let lock = LockKey::try_new("repo:build").expect("lock");

        let mut req1 = make_req(1, "s1", "cargo", Priority::Normal, 0);
        let fingerprint = req1.fingerprint.clone();
        req1.locks = vec![lock.clone()];
        state.enqueue(req1);

        let d0 = decide(&mut state, &cfg, Duration::from_secs(0));
        let lease_id = match &d0[0] {
            ScheduleDecision::Grant { lease_id, .. } => lease_id.clone(),
            other => panic!("expected grant, got {other:?}"),
        };
        assert_eq!(
            state.running[&lease_id].lifecycle,
            LeaseLifecycleState::Granted
        );
        assert!(state.mark_running(&lease_id, Duration::from_secs(1)));
        assert_eq!(
            state.running[&lease_id].lifecycle,
            LeaseLifecycleState::Running
        );

        let lost = state.mark_lost_and_release(&lease_id).expect("lost lease");
        assert_eq!(lost.lifecycle, LeaseLifecycleState::Lost);
        assert!(!state.held_locks.contains_key(&lock));
        assert!(!state.running.contains_key(&lease_id));

        // Simulate daemon restart on fresh SchedulerState and client Reannounce.
        let mut restarted = SchedulerState::new(base_pressure(12_000));
        let announced = tinycorgi_protocol::ReannouncedLease {
            lease_id: lease_id.clone(),
            fingerprint,
            session_id: SessionId::try_new("s1").expect("session"),
            reservation_mb: 2048,
            allocated_workers: 4,
            locks: vec![lock.clone()],
            handle: tinycorgi_protocol::ContainmentHandle::ProcessGroup {
                pgid: 4242,
                root_pid: 4242,
                start_time_ticks: 99,
            },
            started_at_unix_s: 1_700_000_000,
            deadline_sec: None,
            retried: false,
        };
        restarted
            .reannounce_lease(
                &announced,
                cfg.policy.default_deadline_sec,
                Duration::from_secs(2),
            )
            .expect("first reannounce succeeds");
        assert_eq!(
            restarted.running[&lease_id].lifecycle,
            LeaseLifecycleState::Running
        );
        assert!(restarted.held_locks.contains_key(&lock));
        assert!(restarted.record_heartbeat(&lease_id, 1024, Duration::from_secs(2)));
        let previous_headroom = restarted.headroom_mb(&cfg);
        let mut grown = announced.clone();
        grown.reservation_mb = 3_000;
        restarted
            .reannounce_lease(
                &grown,
                cfg.policy.default_deadline_sec,
                Duration::from_secs(3),
            )
            .expect("reconnect to the same daemon");
        assert_eq!(restarted.running[&lease_id].reservation_mb, 3_000);
        assert!(restarted.headroom_mb(&cfg) < previous_headroom);
        restarted
            .reannounce_lease(
                &announced,
                cfg.policy.default_deadline_sec,
                Duration::from_secs(3),
            )
            .expect("reconnect after a stale sample");
        assert_eq!(restarted.running[&lease_id].reservation_mb, 3_000);

        // A second reannounce claiming the same lock under another LeaseId is rejected.
        let mut conflicting = announced.clone();
        conflicting.lease_id = LeaseId::try_new("tc_other_lease").expect("other lease");
        assert!(
            restarted
                .reannounce_lease(
                    &conflicting,
                    cfg.policy.default_deadline_sec,
                    Duration::from_secs(2)
                )
                .is_err()
        );

        // New job requesting the same lock must queue while the reannounced lease is live.
        let mut req2 = make_req(2, "s2", "cargo", Priority::Normal, 3);
        req2.locks = vec![lock];
        restarted.enqueue(req2);
        let d2 = decide(&mut restarted, &cfg, Duration::from_secs(3));
        assert!(matches!(
            d2[0],
            ScheduleDecision::UpdateWait {
                request_id: 2,
                position: 1,
                ..
            }
        ));
    }
}
