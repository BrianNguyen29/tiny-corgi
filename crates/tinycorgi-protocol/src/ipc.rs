//! Local IPC wire protocol messages between client executors and the daemon.

use serde::{Deserialize, Serialize};

use crate::diagnosis::{DeadlineCpuWindow, DiagnosisPayload};
use crate::model::{Fingerprint, IngressOrigin, LeaseId, LockKey, Priority, SessionId};

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u16 = 1;

/// Hard cap on a single length-prefixed IPC JSON frame (`1 MiB`) to prevent local denial-of-service.
pub const MAX_IPC_FRAME_BYTES: usize = 1024 * 1024;

/// Versioned envelope wrapping every IPC frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireEnvelope<T> {
    /// Wire protocol version (`PROTOCOL_VERSION`).
    pub protocol_version: u16,
    /// Inner message payload.
    pub payload: T,
}

impl<T> WireEnvelope<T> {
    /// Wraps `payload` using [`PROTOCOL_VERSION`].
    #[must_use]
    pub const fn new(payload: T) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            payload,
        }
    }
}

/// Handle registered by the client executor so the daemon can reap orphans if the client dies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ContainmentHandle {
    /// Linux `systemd --user` transient cgroup v2 scope.
    SystemdScope {
        /// Unit name (`tinycorgi-<lease_id>.scope`).
        unit_name: String,
        /// Full path under `/sys/fs/cgroup/...`.
        cgroup_path: String,
        /// Root child PID inside the scope.
        root_pid: u32,
        /// Process start time in Linux clock ticks (guards against PID reuse).
        start_time_ticks: u64,
    },
    /// Windows Win32 Job Object.
    Win32Job {
        /// Kernel object name (`Local\\tinycorgi-<lease_id>`).
        job_name: String,
        /// Root child PID inside the job.
        root_pid: u32,
        /// Process creation timestamp in 100-nanosecond intervals.
        start_time_100ns: u64,
    },
    /// POSIX process group fallback (`L1`/`L2`).
    ProcessGroup {
        /// POSIX process group ID.
        pgid: u32,
        /// Root child PID.
        root_pid: u32,
        /// Process start time in ticks/milliseconds.
        start_time_ticks: u64,
    },
}

/// Active lease descriptor sent during daemon crash recovery (`Reannounce`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReannouncedLease {
    /// Existing lease identifier.
    pub lease_id: LeaseId,
    /// Command fingerprint.
    pub fingerprint: Fingerprint,
    /// Owning session identifier.
    pub session_id: SessionId,
    /// Held memory reservation in megabytes.
    pub reservation_mb: u64,
    /// Workers allocated when granted.
    pub allocated_workers: u32,
    /// Held exclusive locks.
    pub locks: Vec<LockKey>,
    /// OS containment handle for orphan reaping.
    pub handle: ContainmentHandle,
    /// Unix timestamp in seconds when the lease started running.
    pub started_at_unix_s: i64,
    /// Runtime limit originally granted by the daemon, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_sec: Option<u64>,
    /// `true` when this lease is the opt-in retry of an earlier lease.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retried: bool,
}

/// Messages sent from client executors/CLI/MCP to `tinycorgi daemon`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    /// Step 1: Request an execution lease and shaped worker count `W`.
    LeaseRequest {
        /// Normalized workload fingerprint.
        fingerprint: Fingerprint,
        /// Originating agent or terminal session.
        session_id: String,
        /// Canonical worktree path.
        worktree_path: String,
        /// Current Git tree hash if inside a Git repo (for `FlakyCandidate` correlation).
        git_tree_hash: Option<String>,
        /// Original command arguments.
        raw_command: Vec<String>,
        /// Requested scheduling priority.
        priority: Priority,
        /// Explicit worker flag detected in caller args, if any.
        explicit_workers: Option<u32>,
        /// Maximum workers allowed after clamping repo/host limits.
        max_workers_cap: u32,
        /// Clamped memory hint in megabytes, if configured.
        memory_mb_hint: Option<u64>,
        /// Requested runtime limit. The daemon clamps it to host policy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_sec: Option<u64>,
        /// Exclusive lock keys required by this workload.
        locks: Vec<LockKey>,
        /// Caller ingress path.
        origin: IngressOrigin,
        /// Client shim/CLI PID.
        client_pid: u32,
        /// Client start timestamp in ticks to guard against PID reuse.
        client_start_time: u64,
        /// `true` when this request is the single opt-in retry of an earlier lease.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        retried: bool,
    },
    /// Step 2: Client confirms child is contained and spawned under `handle`.
    Attached {
        /// Granted lease ID.
        lease_id: LeaseId,
        /// OS containment handle.
        handle: ContainmentHandle,
    },
    /// Step 3: Periodic 2s heartbeat reporting observed memory usage.
    Heartbeat {
        /// Running lease ID.
        lease_id: LeaseId,
        /// Observed current memory footprint in megabytes.
        usage_mb: u64,
        /// Observed approximate CPU percentage.
        cpu_pct: f32,
    },
    /// Step 4: Final workload report releasing the lease and requesting diagnosis.
    Report {
        /// Lease ID.
        lease_id: LeaseId,
        /// Wall-clock duration in milliseconds.
        duration_ms: u64,
        /// Child exit code (`None` if killed by signal).
        exit_code: Option<i32>,
        /// Terminating signal name if any.
        signal: Option<String>,
        /// Observed peak memory in megabytes.
        peak_mb: Option<u64>,
        /// Peak read from cgroup v2 `memory.peak`, when available independently of fallback telemetry.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cgroup_peak_mb: Option<u64>,
        /// Cumulative CPU time of the measured scope, in microseconds.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_usage_usec: Option<u64>,
        /// Whether the client confirmed cleanup of the tracked processes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reclaim_confirmed: Option<bool>,
        /// The client failed to establish the contained command after receiving a lease.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        launch_failed: bool,
        /// A local interrupt or cancellation was observed by the managing client.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        client_cancelled: bool,
        /// CPU evidence sampled by the client near a managed timeout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_cpu: Option<DeadlineCpuWindow>,
        /// Git tree observed with a clean checkout both before and after the run.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        verified_git_tree_hash: Option<String>,
        /// Kernel cgroup `oom_kill` count.
        cgroup_oom_kills: u64,
        /// Kernel cgroup `high` throttle event count.
        cgroup_memory_high_events: u64,
        /// Whether Win32 Job Object emitted `JOB_OBJECT_MSG_JOB_MEMORY_LIMIT`.
        win32_job_memory_limit_hit: bool,
        /// Pattern names matched by the client log scanner.
        matched_log_patterns: Vec<String>,
        /// Redacted tail of stderr for evidence attribution.
        stderr_tail: String,
        /// Redacted tail of stdout when the runner and terminal policy allow capture.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        stdout_tail: String,
    },
    /// Recovery announcement sent by surviving clients after daemon restart.
    Reannounce {
        /// Leases currently active under this client.
        active_leases: Vec<ReannouncedLease>,
    },
    /// Query current daemon scheduler, headroom, and lock state.
    QueryStatus {
        /// Optional filter by `session_id`.
        session_filter: Option<String>,
    },
    /// Request cancellation of a running or queued lease.
    CancelJob {
        /// Target lease ID.
        lease_id: LeaseId,
        /// Requesting session ID for ownership enforcement.
        requester_session_id: Option<String>,
        /// Whether operator forced cancellation across sessions.
        force: bool,
        /// Reason for cancellation.
        reason: String,
    },
}

/// A request that cannot fit even when the managed pool is idle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionBudget {
    /// Minimum reservation respecting explicit concurrency.
    pub needed_mb: u64,
    /// Maximum achievable headroom under the host policy.
    pub ceiling_mb: u64,
    /// Largest feasible lower worker count, when one exists.
    pub suggested_workers: Option<u32>,
}

/// Messages sent from `tinycorgi daemon` back to client executors/CLI/MCP.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonMsg {
    /// Request is currently waiting in the scheduler queue.
    Queued {
        /// 1-based queue position.
        position: u32,
        /// Human/machine-readable wait reason.
        reason: String,
        /// Typed queue reason supplied by the scheduler when available.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason_group: Option<QueueReasonGroup>,
        /// Rough wait estimate in seconds, if predictable.
        estimated_wait_sec: Option<u32>,
        /// Current available memory headroom in megabytes.
        headroom_mb: u64,
        /// Queue wait budget remaining when the notice was produced, in milliseconds.
        ///
        /// This is relative because daemon and client monotonic clocks have different epochs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        queue_remaining_ms: Option<u64>,
    },
    /// Lease granted with shaped worker count and OS containment limits.
    Granted {
        /// Newly assigned lease ID.
        lease_id: LeaseId,
        /// Shaped worker count `W*`.
        allocated_workers: u32,
        /// Admission memory reservation in megabytes.
        ///
        /// Charged to scheduler headroom; it is not itself a kernel limit.
        reservation_mb: u64,
        /// Configured soft memory throttle ceiling (`MemoryHigh`) in megabytes, if applicable.
        #[serde(default)]
        memory_high_mb: Option<u64>,
        /// Configured hard memory ceiling (`MemoryMax` / Job Object limit) in megabytes.
        ///
        /// Absent when no explicit kernel hard limit applies to the lease.
        #[serde(default)]
        memory_max_mb: Option<u64>,
        /// Scheduling CPU weight.
        cpu_weight: u32,
        /// Hard runtime deadline in seconds.
        deadline_sec: u64,
        /// `true` if granted under emergency `W=1` bounded-wait degradation.
        degraded_mode: bool,
    },
    /// Request exceeded the queue deadline or cannot fit the host budget.
    Rejected {
        /// Present only for infeasible reservations.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        budget: Option<AdmissionBudget>,
        /// Reason for rejection.
        reason: String,
        /// Suggested exit code (75 for a timeout, 78 for an infeasible budget).
        exit_code_suggestion: i32,
        /// Structured guidance for the caller or coding agent.
        agent_hint: String,
        /// Lookup ID when the daemon saved an admission diagnosis.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        diagnosis_id: Option<LeaseId>,
    },
    /// Acknowledgment for a heartbeat, optionally requesting cancellation.
    HeartbeatAck {
        /// `true` if a remote cancel or deadline breach demands stopping the child.
        should_cancel: bool,
        /// Reason string if `should_cancel` is true.
        cancel_reason: Option<String>,
    },
    /// Final classification and evidence payload returned after [`ClientMsg::Report`].
    DiagnosisResult {
        /// Full diagnosis payload.
        diagnosis: Box<DiagnosisPayload>,
        /// A durable environmental OOM diagnosis for a released, uncancelled lease.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        retry_allowed: bool,
    },
    /// Snapshot returned in response to [`ClientMsg::QueryStatus`].
    StatusSnapshot(HostStatusSnapshot),
}

/// Snapshot of daemon scheduler state for `tinycorgi status` and MCP `tinycorgi_status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostStatusSnapshot {
    /// Total physical host memory in megabytes.
    pub mem_total_mb: u64,
    /// OS available memory in megabytes.
    pub mem_available_mb: u64,
    /// Computed scheduler headroom `H(t)` in megabytes.
    pub headroom_mb: u64,
    /// Whether the pressure gate is currently throttled.
    pub pressure_throttled: bool,
    /// Active running jobs.
    pub running: Vec<ActiveJobView>,
    /// Waiting queued requests.
    pub queued: Vec<QueuedJobView>,
    /// Currently held exclusive locks.
    pub locks: Vec<HeldLockView>,
    /// Logical CPU cores reported by the host pressure sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_total_cores: Option<u32>,
    /// Whole CPU cores still available to new grants at snapshot time.
    ///
    /// Derived from [`Self::cpu_total_cores`] minus the measured or allocated
    /// demand of running leases. It is a scheduler budget, not a cgroup quota.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_available_cores: Option<u32>,
    /// Linux PSI `memory.some.avg10` percentage, absent when the host or
    /// platform does not expose pressure stall information.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_memory_some_avg10: Option<f64>,
}

/// Bounded queue wait reason groups shared by the daemon, CLI and dashboard.
///
/// The classification is a pure string mapping over the wait reasons the
/// scheduler records. It never derives memory shortfalls or other numeric
/// evidence from free-form text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QueueReasonGroup {
    /// Memory reservation or headroom wait.
    Memory,
    /// Worker or CPU budget wait.
    Cpu,
    /// Exclusive lock held by another lease.
    Lock,
    /// Cold-start warm-up probe slot wait.
    Warmup,
    /// Host pressure gate or throttle wait.
    Pressure,
    /// Any other or unrecognized reason.
    Other,
}

impl QueueReasonGroup {
    /// Classifies one recorded wait reason into a bounded group.
    #[must_use]
    pub fn classify(reason: &str) -> Self {
        let reason = reason.to_ascii_lowercase();
        if reason.contains("lock") {
            Self::Lock
        } else if reason.contains("pressure") || reason.contains("thrott") {
            Self::Pressure
        } else if reason.contains("warm") || reason.contains("probe") {
            Self::Warmup
        } else if reason.contains("cpu") || reason.contains("worker") {
            Self::Cpu
        } else if reason.contains("headroom") || reason.contains("memory") || reason.contains("ram")
        {
            Self::Memory
        } else {
            Self::Other
        }
    }

    /// Returns the canonical lowercase group label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Cpu => "cpu",
            Self::Lock => "lock",
            Self::Warmup => "warmup",
            Self::Pressure => "pressure",
            Self::Other => "other",
        }
    }
}

impl std::fmt::Display for QueueReasonGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Summary view of a running lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveJobView {
    /// Lease identifier.
    pub lease_id: LeaseId,
    /// Owning session identifier.
    pub session_id: SessionId,
    /// Runner name.
    pub runner: String,
    /// Shaped worker count.
    pub allocated_workers: u32,
    /// Held memory reservation in megabytes.
    pub reservation_mb: u64,
    /// Latest reported usage in megabytes.
    pub usage_mb: u64,
    /// Elapsed runtime in seconds.
    pub elapsed_sec: u64,
    /// Recent positive CPU activity. Legacy heartbeats also use zero for unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millicores: Option<u32>,
    /// Available when a new daemon is reclaiming the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup: Option<CleanupView>,
}

/// Bounded diagnostic state without platform paths or raw error text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupView {
    /// Three or more attempts have failed without confirmation.
    #[serde(default)]
    pub stalled: bool,
    /// Seconds since cleanup was requested.
    #[serde(default)]
    pub elapsed_sec: u64,
    /// Failed cleanup attempts since this daemon started.
    pub failures: u32,
    /// Seconds until retry, absent while cleanup is running.
    pub retry_in_sec: Option<u64>,
    /// Whether the last failure was a containment identity mismatch.
    pub handle_mismatch: bool,
}

/// Summary view of a queued request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedJobView {
    /// CPU-only worker projections for one job, reserving two, one, or zero cores.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_shadow_workers: Option<[u32; 3]>,
    /// Valid observations consumed by the reservation model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_samples: Option<usize>,
    /// 1-based position.
    pub position: u32,
    /// Requesting session identifier.
    pub session_id: SessionId,
    /// Runner name.
    pub runner: String,
    /// Time spent waiting in seconds.
    pub waited_sec: u64,
    /// Reason currently waiting.
    pub reason: String,
    /// Bounded group of [`Self::reason`] for grouping and filtering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_group: Option<QueueReasonGroup>,
}

/// Summary view of an active exclusive lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldLockView {
    /// Normalized lock key.
    pub lock: LockKey,
    /// Holding lease identifier.
    pub lease_id: LeaseId,
    /// Holding session identifier.
    pub session_id: SessionId,
}
