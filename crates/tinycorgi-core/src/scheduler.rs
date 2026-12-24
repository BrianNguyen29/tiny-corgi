//! Pure, deterministic resource-aware admission controller and fair scheduler (`INV-02`).
//!
//! All state transitions happen inside [`decide`] using caller-supplied monotonic timestamps and
//! host pressure snapshots—never performing I/O or reading system clocks directly.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use serde::de::Deserializer;
use serde::{Deserialize, Serialize};
use tinycorgi_protocol::{
    AdmissionBudget, Fingerprint, HostConfig, IngressOrigin, LeaseId, LockKey, PressureConfig,
    Priority, QueueReasonGroup, ReannouncedLease, SessionId,
};

use crate::estimator::MemoryModel;

use fairness::{clear_stale_drain_target, maybe_start_drain, ranked_session_heads};

mod fairness;

const PRESSURE_REOPEN_DEBOUNCE: Duration = Duration::from_secs(4);
const THROTTLED_INTERACTIVE_MAX_MB: u64 = 512;
/// Maximum non-head backfill grants admitted during one [`decide`] call while a protected head
/// remains queued. Bounds how far one scheduling step can advance later session heads.
const MAX_BACKFILL_GRANTS_PER_DECIDE: u32 = 4;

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
    /// Daemon matched the single argv element against the host's generic probe path.
    #[serde(default)]
    pub generic_probe_match: bool,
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
    /// Recent CPU usage supplied by the actor, absent for stale or unknown samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millicores: Option<u32>,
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
    /// Additional host guard, kept separate from memory evidence for OOM diagnosis.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_hold: Option<String>,
    /// When the pressure sample first dropped below the low watermark while throttled.
    pub below_low_since: Option<Duration>,
    /// Active running leases keyed by [`LeaseId`].
    pub running: BTreeMap<LeaseId, RunningLease>,
    /// Held exclusive locks mapped to owning [`LeaseId`].
    pub held_locks: BTreeMap<LockKey, LeaseId>,
    /// Per-session FIFO request queues preserving ordering within each agent session.
    pub session_queues: BTreeMap<SessionId, VecDeque<QueuedRequest>>,
    /// Typed reason for the latest wait notice, keyed by queued request ID.
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "deserialize_wait_reason_groups"
    )]
    last_wait_reason_groups: BTreeMap<u64, QueueReasonGroup>,
    /// Timestamp when the most recent heavy job (`P_hat(1) > 25% host RAM`) was granted.
    pub last_heavy_grant_at: Option<Duration>,
    /// Active drain target (`request_id`) preventing small jobs from starving a heavy head.
    pub drain_target: Option<u64>,
    /// Monotonic lease sequence counter.
    next_lease_seq: u64,
    /// Optional caller-supplied epoch namespace preventing `LeaseId` collisions across daemon restarts.
    lease_epoch: u32,
}

fn deserialize_wait_reason_groups<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<u64, QueueReasonGroup>, D::Error>
where
    D: Deserializer<'de>,
{
    let encoded = BTreeMap::<String, QueueReasonGroup>::deserialize(deserializer)?;
    encoded
        .into_iter()
        .map(|(request_id, reason)| {
            request_id
                .parse::<u64>()
                .map(|request_id| (request_id, reason))
                .map_err(|error| {
                    serde::de::Error::custom(format!("invalid request ID {request_id}: {error}"))
                })
        })
        .collect()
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
        /// Model forecast in megabytes at the granted worker count, before degraded adjustment.
        #[serde(default)]
        forecast_mb: u64,
        /// Admission memory reservation `R_k` in megabytes.
        reservation_mb: u64,
        /// Configured soft kernel `MemoryHigh` limit in megabytes, when policy sets one.
        #[serde(default)]
        memory_high_mb: Option<u64>,
        /// Configured hard kernel limit (`MemoryMax` / Job Object limit) in megabytes, when set.
        #[serde(default)]
        memory_max_mb: Option<u64>,
        /// CPU weight matching priority.
        cpu_weight: u32,
        /// Hard deadline in seconds.
        deadline_sec: u64,
        /// `true` if granted under bounded-wait emergency `W=1` fallback.
        degraded_mode: bool,
    },
    /// Reject a request that is structurally infeasible or exceeded `agent_max_queue_wait_sec`
    /// and could not degrade safely.
    Reject {
        /// Request ID removed from its session queue.
        request_id: u64,
        /// Owning session ID.
        session_id: SessionId,
        /// Human-readable reason with a stable machine-readable prefix.
        reason: String,
        /// Actionable guidance for the client.
        agent_hint: String,
        /// Structured admission budget for structurally impossible requests; `None` for queue
        /// timeout rejections that keep the legacy timeout contract.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        budget: Option<AdmissionBudget>,
    },
    /// Update queue position/reason for a request that remains waiting.
    UpdateWait {
        /// Request ID still queued.
        request_id: u64,
        /// 1-based position among all queued requests.
        position: u32,
        /// Reason why it was not admitted this tick.
        reason: String,
        /// Typed reason group assigned by the scheduler.
        reason_group: QueueReasonGroup,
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
            host_hold: None,
            below_low_since: None,
            running: BTreeMap::new(),
            held_locks: BTreeMap::new(),
            session_queues: BTreeMap::new(),
            last_wait_reason_groups: BTreeMap::new(),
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

    /// Returns the typed wait group for a queued request, including legacy state fallback.
    #[must_use]
    pub fn wait_reason_group(&self, request_id: u64, reason: &str) -> QueueReasonGroup {
        self.last_wait_reason_groups
            .get(&request_id)
            .copied()
            .unwrap_or_else(|| QueueReasonGroup::classify(reason))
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
                cpu_millicores: None,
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

    fn has_active_cold_start_probe(&self, _now: Duration) -> bool {
        // A probe token belongs to the cold-start lease until that lease completes or is
        // reclaimed. A wall-clock expiry could release the token before a late linker peak.
        self.running.values().any(|lease| lease.is_cold_start)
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

    fn remove_session_head(&mut self, session_id: &SessionId) -> Option<QueuedRequest> {
        let queue = self.session_queues.get_mut(session_id)?;
        let popped = queue.pop_front();
        if let Some(request) = &popped {
            self.last_wait_reason_groups.remove(&request.request_id);
            if self.drain_target == Some(request.request_id) {
                self.drain_target = None;
            }
        }
        if queue.is_empty() {
            self.session_queues.remove(session_id);
        }
        popped
    }

    fn commit_grant(
        &mut self,
        cfg: &HostConfig,
        req: QueuedRequest,
        workers: u32,
        reservation_mb: u64,
        degraded_mode: bool,
        now: Duration,
    ) -> ScheduleDecision {
        let lease_id = self.allocate_lease_id();
        let forecast_mb = req.memory_model.estimate_mb(workers);
        let is_heavy = req.memory_model.estimate_mb(1) > (self.pressure.mem_total_mb / 4);
        if is_heavy {
            self.last_heavy_grant_at = Some(now);
        }
        for lock in &req.locks {
            self.held_locks.insert(lock.clone(), lease_id.clone());
        }

        let memory_high_mb = cfg.host.kernel_memory_high_mb;
        let memory_max_mb = cfg.host.kernel_memory_max_mb;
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
                cpu_millicores: None,
                deadline_sec,
                lifecycle: LeaseLifecycleState::Granted,
            },
        );

        ScheduleDecision::Grant {
            request_id,
            lease_id,
            session_id,
            workers,
            forecast_mb,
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
/// Eliminates structurally impossible session heads before drain selection, then evaluates
/// remaining heads via aging priority, checks drain-for-heavy, enforces atomic locks, probe-slot /
/// stagger / hysteresis gates, selects maximal worker count `W*`, and handles bounded agent
/// queue timeouts.
///
/// # Conservative backfill
///
/// Only session heads are eligible; a session's FIFO order is never bypassed. When the highest
/// ranked session head waits for a request-specific reason (headroom, lock, probe slot, or
/// stagger), it keeps an earmarked memory reservation derived from its requested or currently
/// shaped workers. Later session heads may run only from the surplus that remains after that
/// earmark, only when their locks do not overlap the locks of earlier waiting heads, and only up
/// to [`MAX_BACKFILL_GRANTS_PER_DECIDE`] grants per call. Pressure/host holds and an active
/// heavy-drain target keep their existing gates instead of adding a backfill exception.
///
/// These are operational bounds, not a classical weighted-fair-queueing theorem: waiting time is
/// still governed by the aging priority heuristic, and an implicit-worker protected head reserves
/// its currently shaped reservation rather than an unbounded future request.
#[allow(clippy::too_many_lines)]
pub fn decide(
    state: &mut SchedulerState,
    cfg: &HostConfig,
    now: Duration,
) -> Vec<ScheduleDecision> {
    let mut decisions = Vec::new();
    let mut backfill_grants = 0u32;
    let mut head_earmarks: BTreeMap<u64, u64> = BTreeMap::new();
    clear_stale_drain_target(state);

    loop {
        let candidates = ranked_session_heads(state, now);
        if candidates.is_empty() {
            break;
        }

        let mut made_progress = false;
        let mut protected: Option<ProtectedHead> = None;
        let mut reserved_locks: Vec<(u64, LockKey)> = Vec::new();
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

            if let Some(infeasible) = impossible_request(state, cfg, &req) {
                let popped = state
                    .remove_session_head(&sid)
                    .unwrap_or_else(|| unreachable!("head checked immediately above"));
                decisions.push(reject_impossible(popped, infeasible));
                made_progress = true;
                break;
            }

            if let Some(protection) = &protected {
                if state.locks_free(&req.locks).is_none()
                    && let Some((owner, lock)) = reserved_locks
                        .iter()
                        .find(|(_, reserved)| req.locks.contains(reserved))
                        .map(|(owner, lock)| (*owner, lock.clone()))
                {
                    let reason = WaitReason::BackfillLockConflict {
                        protected_request_id: owner,
                        lock,
                    };
                    if let Some(decision) =
                        handle_waiting_candidate(state, cfg, &sid, &req, &reason, now)
                    {
                        decisions.push(decision);
                        made_progress = true;
                        break;
                    }
                    record_reserved_locks(&mut reserved_locks, &req);
                    continue;
                }
                if backfill_grants >= MAX_BACKFILL_GRANTS_PER_DECIDE {
                    let reason = WaitReason::BackfillLimit {
                        protected_request_id: protection.request_id,
                    };
                    if let Some(decision) =
                        handle_waiting_candidate(state, cfg, &sid, &req, &reason, now)
                    {
                        decisions.push(decision);
                        made_progress = true;
                        break;
                    }
                    record_reserved_locks(&mut reserved_locks, &req);
                    continue;
                }
            }

            let outcome = if let Some(protection) = &protected {
                let surplus_mb = state
                    .headroom_mb(cfg)
                    .saturating_sub(protection.reservation_mb);
                match evaluate_candidate_with_headroom(state, cfg, &req, now, Some(surplus_mb)) {
                    CandidateOutcome::Wait(WaitReason::InsufficientHeadroom {
                        needed_mb, ..
                    }) if needed_mb > surplus_mb => {
                        CandidateOutcome::Wait(WaitReason::BackfillReserved {
                            protected_request_id: protection.request_id,
                            needed_mb,
                            surplus_mb,
                        })
                    }
                    outcome => outcome,
                }
            } else {
                evaluate_candidate(state, cfg, &req, now)
            };

            match outcome {
                CandidateOutcome::Grant {
                    workers,
                    reservation_mb,
                    degraded_mode,
                } => {
                    let popped = state
                        .remove_session_head(&sid)
                        .unwrap_or_else(|| unreachable!("head checked immediately above"));
                    decisions.push(state.commit_grant(
                        cfg,
                        popped,
                        workers,
                        reservation_mb,
                        degraded_mode,
                        now,
                    ));
                    if protected.is_some() {
                        backfill_grants = backfill_grants.saturating_add(1);
                    }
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
                    if protected.is_none()
                        && state.drain_target.is_none()
                        && wait_allows_conservative_backfill(&reason)
                    {
                        let reservation_mb = *head_earmarks
                            .entry(req.request_id)
                            .or_insert_with(|| planned_reservation_mb(state, cfg, &req));
                        protected = Some(ProtectedHead {
                            request_id: req.request_id,
                            reservation_mb,
                        });
                    }
                    if protected.is_some() {
                        record_reserved_locks(&mut reserved_locks, &req);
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

/// Highest-ranked waiting session head whose reservation protects later backfill grants.
struct ProtectedHead {
    request_id: u64,
    reservation_mb: u64,
}

fn record_reserved_locks(reserved: &mut Vec<(u64, LockKey)>, req: &QueuedRequest) {
    for lock in &req.locks {
        if !reserved.iter().any(|(_, existing)| existing == lock) {
            reserved.push((req.request_id, lock.clone()));
        }
    }
}

const fn wait_allows_conservative_backfill(reason: &WaitReason) -> bool {
    matches!(
        reason,
        WaitReason::LockHeld { .. }
            | WaitReason::InsufficientHeadroom { .. }
            | WaitReason::ColdStartProbeBusy
            | WaitReason::InteractiveProbeStagger { .. }
            | WaitReason::WarmupStagger
    )
}

/// Earmarked reservation for a waiting session head. Explicit worker flags keep their verbatim
/// reservation; implicit requests reserve the workers they would currently be shaped to.
fn planned_reservation_mb(state: &SchedulerState, cfg: &HostConfig, req: &QueuedRequest) -> u64 {
    if let Some(workers) = req.explicit_workers {
        return req.memory_model.estimate_mb(workers.max(1));
    }
    let headroom = state.headroom_mb(cfg);
    let mut workers_cap = req
        .max_workers_cap
        .max(1)
        .min(automatic_cpu_cap(state, cfg).max(1));
    if state.gate_state == GateState::Throttled {
        workers_cap = workers_cap.min(1);
    }
    for workers in (1..=workers_cap).rev() {
        let needed = req.memory_model.estimate_mb(workers);
        if needed <= headroom {
            return needed;
        }
    }
    req.memory_model.estimate_mb(1)
}

/// Absolute ceiling at idle. A busy host or another lease can only reduce actual headroom.
fn admission_ceiling(state: &SchedulerState, cfg: &HostConfig, req: &QueuedRequest) -> Option<u64> {
    let total = state.pressure.mem_total_mb;
    if total == 0 || state.pressure.mem_available_mb > total || cfg.host.max_managed_memory_pct == 0
    {
        return None;
    }
    let emergency =
        req.origin.is_agent_bounded_wait() && req.explicit_workers.is_none_or(|w| w <= 1);
    let reserve = if emergency {
        cfg.host.memory_reserve_mb / 2
    } else {
        cfg.host.memory_reserve_mb
    };
    let pool = total.saturating_mul(u64::from(cfg.host.max_managed_memory_pct)) / 100;
    Some(pool.min(total.saturating_sub(reserve)))
}

/// The estimate is monotone. Binary search avoids scanning an untrusted explicit worker limit.
fn lower_worker_limit(model: MemoryModel, requested: u32, ceiling: u64) -> Option<u32> {
    let (mut low, mut high) = (0, requested);
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if model.estimate_mb(mid) <= ceiling {
            low = mid;
        } else {
            high = mid;
        }
    }
    (low > 0).then_some(low)
}

fn impossible_request(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
) -> Option<AdmissionBudget> {
    if state.host_hold.is_some() {
        return None;
    }
    let ceiling_mb = admission_ceiling(state, cfg, req)?;
    let workers = req.explicit_workers.unwrap_or(1).max(1);
    let needed_mb = req.memory_model.estimate_mb(workers);
    (needed_mb > ceiling_mb).then(|| AdmissionBudget {
        needed_mb,
        ceiling_mb,
        suggested_workers: lower_worker_limit(req.memory_model, workers, ceiling_mb),
    })
}

fn reject_impossible(req: QueuedRequest, budget: AdmissionBudget) -> ScheduleDecision {
    let AdmissionBudget {
        needed_mb,
        ceiling_mb,
        suggested_workers,
    } = budget;
    let (limit, agent_hint) = match suggested_workers {
        Some(w) => (w.to_string(), format!("Reduce the runner's explicit parallelism to {w} workers or fewer, or remove the explicit limit to let TinyCorgi choose.")),
        None => ("none".to_owned(), "Even one worker exceeds this budget. Reduce the workload or inspect the host budget with tinycorgi doctor.".to_owned()),
    };
    ScheduleDecision::Reject {
        request_id: req.request_id,
        session_id: req.session_id,
        reason: format!(
            "code=infeasible_memory; needed_mb={needed_mb}; ceiling_mb={ceiling_mb}; suggested_workers={limit}; minimum reservation {needed_mb} MiB exceeds the idle host budget of {ceiling_mb} MiB"
        ),
        agent_hint,
        budget: Some(budget),
    }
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

    if matches!(reason, WaitReason::InsufficientHeadroom { .. }) {
        maybe_start_drain(state, req, now, max_heavy_wait);
    }

    if req.origin.is_agent_bounded_wait() && now.saturating_sub(req.enqueued_at) >= max_agent_wait {
        let backfill_blocked = matches!(
            reason,
            WaitReason::BackfillReserved { .. }
                | WaitReason::BackfillLockConflict { .. }
                | WaitReason::BackfillLimit { .. }
        );
        if !backfill_blocked && let Some(degraded_mb) = try_emergency_degraded(state, cfg, req, now)
        {
            let popped = state
                .remove_session_head(sid)
                .unwrap_or_else(|| unreachable!("head checked by caller"));
            return Some(state.commit_grant(cfg, popped, 1, degraded_mb, true, now));
        }

        let popped = state
            .remove_session_head(sid)
            .unwrap_or_else(|| unreachable!("head checked by caller"));
        let needed = popped
            .memory_model
            .estimate_mb(popped.explicit_workers.unwrap_or(1));
        let ceiling = admission_ceiling(state, cfg, &popped)
            .map_or_else(|| "unknown".to_owned(), |v| v.to_string());
        return Some(ScheduleDecision::Reject {
            request_id: popped.request_id,
            session_id: popped.session_id,
            reason: format!(
                "code=admission_timeout; cause={}; needed_mb={needed}; ceiling_mb={ceiling}; {}",
                reason.code(),
                reason.describe()
            ),
            agent_hint: format!(
                "Admission deferred after {}s. Check tinycorgi status --verbose and retry when resources are available.",
                max_agent_wait.as_secs()
            ),
            budget: None,
        });
    }

    if let Some(front) = state
        .session_queues
        .get_mut(sid)
        .and_then(VecDeque::front_mut)
    {
        front.last_wait_reason = Some(reason.describe());
        state
            .last_wait_reason_groups
            .insert(front.request_id, reason.group());
    }
    None
}

fn emit_wait_snapshots(state: &SchedulerState, cfg: &HostConfig) -> Vec<ScheduleDecision> {
    let headroom_mb = state.headroom_mb(cfg);
    let mut all_waiting: Vec<(Duration, u64, String, QueueReasonGroup)> = state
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
                state
                    .last_wait_reason_groups
                    .get(&r.request_id)
                    .copied()
                    .unwrap_or_else(|| {
                        QueueReasonGroup::classify(
                            r.last_wait_reason.as_deref().unwrap_or("queued"),
                        )
                    }),
            )
        })
        .collect();
    all_waiting.sort_by_key(|(enq, id, _, _)| (*enq, *id));

    all_waiting
        .into_iter()
        .enumerate()
        .map(
            |(idx, (_, request_id, reason, reason_group))| ScheduleDecision::UpdateWait {
                request_id,
                position: (idx + 1) as u32,
                reason,
                reason_group,
                headroom_mb,
            },
        )
        .collect()
}

#[derive(Debug, Clone)]
enum WaitReason {
    PressureGateThrottled,
    HostHold(String),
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
    BackfillReserved {
        protected_request_id: u64,
        needed_mb: u64,
        surplus_mb: u64,
    },
    BackfillLockConflict {
        protected_request_id: u64,
        lock: LockKey,
    },
    BackfillLimit {
        protected_request_id: u64,
    },
}

impl WaitReason {
    fn code(&self) -> &'static str {
        match self {
            Self::PressureGateThrottled => "pressure_gate_throttled",
            Self::HostHold(_) => "host_hold",
            Self::LockHeld { .. } => "lock_held",
            Self::DrainForHeavyActive { .. } => "drain_for_heavy",
            Self::ColdStartProbeBusy => "cold_start_probe_busy",
            Self::InteractiveProbeStagger { .. } => "interactive_probe_stagger",
            Self::WarmupStagger => "warmup_stagger",
            Self::InsufficientHeadroom { .. } => "insufficient_headroom",
            Self::BackfillReserved { .. } => "backfill_surplus_reserved",
            Self::BackfillLockConflict { .. } => "backfill_lock_reserved",
            Self::BackfillLimit { .. } => "backfill_limit_reached",
        }
    }

    fn group(&self) -> QueueReasonGroup {
        match self {
            Self::PressureGateThrottled | Self::HostHold(_) => QueueReasonGroup::Pressure,
            Self::LockHeld { .. } | Self::BackfillLockConflict { .. } => QueueReasonGroup::Lock,
            Self::DrainForHeavyActive { .. }
            | Self::InsufficientHeadroom { .. }
            | Self::BackfillReserved { .. }
            | Self::BackfillLimit { .. } => QueueReasonGroup::Memory,
            Self::ColdStartProbeBusy
            | Self::InteractiveProbeStagger { .. }
            | Self::WarmupStagger => QueueReasonGroup::Warmup,
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::PressureGateThrottled => "host pressure gate throttled".to_string(),
            Self::HostHold(reason) => reason.clone(),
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
            Self::BackfillReserved {
                protected_request_id,
                needed_mb,
                surplus_mb,
            } => format!(
                "waiting for surplus behind protected head #{protected_request_id}: \
                 need {needed_mb} MB, surplus {surplus_mb} MB remains after its headroom reservation"
            ),
            Self::BackfillLockConflict {
                protected_request_id,
                lock,
            } => format!("lock '{lock}' is reserved for protected head #{protected_request_id}"),
            Self::BackfillLimit {
                protected_request_id,
            } => format!(
                "backfill grant bound reached while protected head #{protected_request_id} awaits headroom"
            ),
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

fn apply_drain_gate(
    state: &SchedulerState,
    req: &QueuedRequest,
    pressure_max_w: &mut u32,
) -> Option<WaitReason> {
    let target_id = state.drain_target?;
    if state.blocks_for_drain(req) {
        return Some(WaitReason::DrainForHeavyActive { target_id });
    }
    if req.request_id != target_id {
        // Invariant: a drain bypass grants at most the one worker whose reservation was
        // checked by `blocks_for_drain`.
        *pressure_max_w = (*pressure_max_w).min(1);
    }
    None
}

fn evaluate_candidate(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
    now: Duration,
) -> CandidateOutcome {
    evaluate_candidate_with_headroom(state, cfg, req, now, None)
}

fn evaluate_candidate_with_headroom(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
    now: Duration,
    headroom_override: Option<u64>,
) -> CandidateOutcome {
    // Gate 1: Pressure gate with hysteresis.
    if let Some(reason) = &state.host_hold {
        return CandidateOutcome::Wait(WaitReason::HostHold(reason.clone()));
    }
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
    if let Some(reason) = apply_drain_gate(state, req, &mut pressure_max_w) {
        return CandidateOutcome::Wait(reason);
    }

    // Gate 4: Single cold-start probe slot, with an optional host-bounded exception.
    let probe_budget_mb =
        if req.memory_model.is_cold_start && state.has_active_cold_start_probe(now) {
            let Some(budget_mb) = interactive_probe_budget_mb(state, cfg, req)
                .or_else(|| cold_test_pair_budget_mb(state, cfg, req))
            else {
                return CandidateOutcome::Wait(WaitReason::ColdStartProbeBusy);
            };
            // Gate 4b: an opted-in micro-stagger holds the exception, not the normal path.
            if let Some(reason) = interactive_probe_stagger_wait(state, cfg, req, now) {
                return CandidateOutcome::Wait(reason);
            }
            if req.memory_model.is_generic_cold_start {
                pressure_max_w = 1;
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
    let headroom = headroom_override.unwrap_or_else(|| state.headroom_mb(cfg));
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

    let w_cpu_cap = automatic_cpu_cap(state, cfg).min(pressure_max_w).max(1);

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

fn automatic_cpu_cap(state: &SchedulerState, cfg: &HostConfig) -> u32 {
    let cores = state.pressure.logical_cores;
    let Some(reserve) = cfg.policy.adaptive_cpu_reserve else {
        let workers = state.running.values().fold(0u32, |sum, lease| {
            sum.saturating_add(lease.allocated_workers)
        });
        return cores.saturating_sub(workers / 2);
    };
    let available = state.running.values().fold(
        u64::from(cores.saturating_sub(reserve)) * 1000,
        |remaining, lease| {
            let demand = lease
                .cpu_millicores
                .map_or(u64::from(lease.allocated_workers) * 1000, u64::from);
            remaining.saturating_sub(demand)
        },
    );
    u32::try_from(available / 1000).unwrap_or(cores)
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

/// Restrict the experiment to exactly two small tests. Gate 6 still checks
/// actual headroom and applies this ceiling at the granted worker count.
fn cold_test_pair_budget_mb(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
) -> Option<u64> {
    let ceiling = cfg
        .policy
        .cold_cargo_pair_max_mb
        .or(cfg.policy.known_test_pair_max_mb)?
        .min(state.pressure.mem_total_mb / 4);
    let mut running = state.running.values();
    let first = running.next()?;
    let eligible = |fp: &Fingerprint| {
        let identity = (fp.runner.as_str(), fp.subcommand.as_str());
        identity == ("cargo", "test")
            || (cfg.policy.known_test_pair_max_mb.is_some()
                && matches!(
                    identity,
                    ("go", "test") | ("pytest" | "nextest" | "cargo-nextest", "run")
                ))
    };
    if running.next().is_some()
        || !first.is_cold_start
        || !eligible(&first.fingerprint)
        || !eligible(&req.fingerprint)
        || req.memory_model.is_generic_cold_start
        || first.reservation_mb > ceiling
        || state.gate_state != GateState::Open
        || state
            .pressure
            .triggers_high_watermark(&cfg.pressure, cfg.host.memory_reserve_mb)
        || !state
            .pressure
            .satisfies_low_watermark(&cfg.pressure, cfg.host.memory_reserve_mb)
        || state.drain_target.is_some()
    {
        return None;
    }
    Some(ceiling)
}

fn interactive_probe_budget_mb(
    state: &SchedulerState,
    cfg: &HostConfig,
    req: &QueuedRequest,
) -> Option<u64> {
    let probe = cfg.policy.interactive_probe.as_ref()?;
    if state.gate_state != GateState::Open || !is_interactive_probe_runner(req, &probe.runner) {
        return None;
    }
    if probe.generic_program.is_some() && !req.generic_probe_match {
        return None;
    }
    if req.memory_model.is_generic_cold_start {
        let first = state.running.values().next()?;
        if probe.generic_program.is_none()
            || req.explicit_workers.is_some_and(|w| w != 1)
            || state.running.len() != 1
            || first.lifecycle != LeaseLifecycleState::Running
            || first.fingerprint.runner != "cargo"
            || first.fingerprint.subcommand != "test"
            || state.drain_target.is_some()
            || state
                .pressure
                .triggers_high_watermark(&cfg.pressure, cfg.host.memory_reserve_mb)
            || !state
                .pressure
                .satisfies_low_watermark(&cfg.pressure, cfg.host.memory_reserve_mb)
        {
            return None;
        }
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
    if state.host_hold.is_some()
        || req.explicit_workers.is_some_and(|workers| workers > 1)
        || state.locks_free(&req.locks).is_some()
        || state
            .pressure
            .is_critical(&cfg.pressure, cfg.host.memory_reserve_mb)
    {
        return None;
    }
    // A timed-out request must not bypass the experimental pair limits or full reserve.
    if (cfg.policy.cold_cargo_pair_max_mb.is_some() || cfg.policy.known_test_pair_max_mb.is_some())
        && req.memory_model.is_cold_start
        && state.has_active_cold_start_probe(now)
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
        if req.memory_model.is_generic_cold_start
            || interactive_probe_budget_mb(state, cfg, req).is_none_or(|limit| needed > limit)
        {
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

/// Hypothetical outcome reported by [`shadow_backfill_candidates`] for a queued request that is not
/// the head of its session queue.
///
/// The variant mirrors the internal candidate outcome without committing any state: `Grant`
/// describes what *would* be admitted if the request could bypass its session head, and `Wait`
/// carries the reason the same pure gates would give a head.
///
/// `Grant` has no degraded-mode flag because bounded-wait emergency `W=1` degradation is a queue
/// timeout handled per session head, so the shadow probe can never produce it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShadowBackfillOutcome {
    /// The candidate would be admitted on its own against the current immutable state.
    Grant {
        /// Shaped worker count `W*` that would be granted.
        workers: u32,
        /// Memory reservation `R_k` in megabytes that would be reserved.
        reservation_mb: u64,
    },
    /// The candidate would still wait under the same gate that blocks a session head.
    Wait {
        /// Human-readable wait reason produced by the pure admission gates.
        reason: String,
    },
}

/// Read-only shadow record for one queued request sitting behind its session head.
///
/// Emitted by [`shadow_backfill_candidates`] for conservative-backfill experiments; it is never
/// consumed by [`decide`] and does not alter admission order or runtime schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowBackfillCandidate {
    /// Owning session whose FIFO queue holds the request.
    pub session_id: SessionId,
    /// Internal monotonic request ID.
    pub request_id: u64,
    /// Zero-based index inside the owning session queue (`0` is the head and is never reported).
    pub queue_position: usize,
    /// Normalized workload fingerprint, kept so experiments can group by workload identity.
    pub fingerprint: Fingerprint,
    /// Hypothetical admission outcome evaluated against the current immutable state.
    pub outcome: ShadowBackfillOutcome,
}

/// Pure read-only shadow probe reporting hypothetical admission results for queued requests that
/// are not the head of their session queue (conservative backfill experiment).
///
/// The probe borrows [`SchedulerState`] immutably, never mutates it, and reuses the same pure
/// per-request candidate evaluation that [`decide`] runs for a session head, so the pressure gate,
/// exclusive locks, drain-for-heavy, cold-start probe slot, warm-up stagger, explicit worker flags
/// (`INV-05`), and headroom shaping are all honored exactly as for a session head. [`decide`],
/// admission order, and default admission behavior remain unchanged.
///
/// Each candidate is evaluated independently against the current immutable state: the probe does
/// not simulate cumulative admission, so a `Grant` for one candidate is not reflected in the
/// headroom or locks seen by the next candidate.
///
/// Results are deterministic: sessions are visited in `SessionId` order and each queue in FIFO
/// order, so the returned candidates are stable for a given state and timestamp.
#[must_use]
pub fn shadow_backfill_candidates(
    state: &SchedulerState,
    cfg: &HostConfig,
    now: Duration,
) -> Vec<ShadowBackfillCandidate> {
    let mut candidates = Vec::new();
    for (session_id, queue) in &state.session_queues {
        for (queue_position, req) in queue.iter().enumerate().skip(1) {
            let outcome = match evaluate_candidate(state, cfg, req, now) {
                CandidateOutcome::Grant {
                    workers,
                    reservation_mb,
                    ..
                } => ShadowBackfillOutcome::Grant {
                    workers,
                    reservation_mb,
                },
                CandidateOutcome::Wait(reason) => ShadowBackfillOutcome::Wait {
                    reason: reason.describe(),
                },
            };
            candidates.push(ShadowBackfillCandidate {
                session_id: session_id.clone(),
                request_id: req.request_id,
                queue_position,
                fingerprint: req.fingerprint.clone(),
                outcome,
            });
        }
    }
    candidates
}

#[cfg(test)]
mod tests;
