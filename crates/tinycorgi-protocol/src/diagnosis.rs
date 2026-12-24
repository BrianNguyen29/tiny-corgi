//! Evidence-based execution outcome classifications and agent-legible diagnosis payloads.

use serde::{Deserialize, Serialize};

use crate::model::{Fingerprint, LeaseId, SessionId};

/// Ten mutually exclusive execution outcomes defined in `docs/DIAGNOSTICS.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OutcomeClass {
    /// Command exited with status `0`.
    Passed,
    /// Command failed normally without resource or lock conflict evidence.
    TestFailure,
    /// OOM kill where peak memory exceeded `1.5x` historical p90 while host pressure was normal.
    #[serde(rename = "OomKilled.SuspectedMemoryRegression")]
    OomKilledSuspectedMemoryRegression,
    /// OOM kill within historical footprint or under host-wide memory contention.
    #[serde(rename = "OomKilled.EnvironmentalPressure")]
    OomKilledEnvironmentalPressure,
    /// OOM kill without sufficient historical baseline to attribute cause.
    #[serde(rename = "OomKilled.Unknown")]
    OomKilledUnknown,
    /// Runner worker crashed (e.g. OOM) leaving master hung with zero CPU/output progress.
    RunnerWorkerCrashHang,
    /// Command exceeded its lease `deadline_sec`.
    Timeout,
    /// Output or lock state indicates network port, database, or lockfile collision.
    PortOrLockConflict,
    /// Failure occurred before or outside the child workload (missing binary, scope error).
    InfraError,
    /// Cancelled by the user, agent, or session policy.
    Cancelled,
}

impl OutcomeClass {
    /// Returns `true` when `stderr` should include the `[tinycorgi] diagnosis` summary block.
    #[must_use]
    pub const fn should_emit_stderr_diagnosis(self) -> bool {
        !matches!(self, Self::Passed | Self::TestFailure)
    }

    /// Returns the canonical diagnostic label string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "Passed",
            Self::TestFailure => "TestFailure",
            Self::OomKilledSuspectedMemoryRegression => "OomKilled.SuspectedMemoryRegression",
            Self::OomKilledEnvironmentalPressure => "OomKilled.EnvironmentalPressure",
            Self::OomKilledUnknown => "OomKilled.Unknown",
            Self::RunnerWorkerCrashHang => "RunnerWorkerCrashHang",
            Self::Timeout => "Timeout",
            Self::PortOrLockConflict => "PortOrLockConflict",
            Self::InfraError => "InfraError",
            Self::Cancelled => "Cancelled",
        }
    }

    /// Parses a canonical label stored by older history rows.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "Passed" => Some(Self::Passed),
            "TestFailure" => Some(Self::TestFailure),
            "OomKilled.SuspectedMemoryRegression" => Some(Self::OomKilledSuspectedMemoryRegression),
            "OomKilled.EnvironmentalPressure" => Some(Self::OomKilledEnvironmentalPressure),
            "OomKilled.Unknown" => Some(Self::OomKilledUnknown),
            "RunnerWorkerCrashHang" => Some(Self::RunnerWorkerCrashHang),
            "Timeout" => Some(Self::Timeout),
            "PortOrLockConflict" => Some(Self::PortOrLockConflict),
            "InfraError" => Some(Self::InfraError),
            "Cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Maximum bytes accepted for one bounded observation-context token.
pub const MAX_CONTEXT_TOKEN_BYTES: usize = 64;

/// Returns `Some(token)` only for a short privacy-safe label.
///
/// Context labels are identifier tokens, never raw commands, working directories, URLs, or
/// environment values. Whitespace, path separators, quotes, and secret-like key/value pairs are
/// rejected so an untrusted or careless producer cannot leak them into persisted history.
#[must_use]
pub fn bounded_context_token(raw: &str) -> Option<String> {
    let token = raw.trim();
    if token.is_empty()
        || token.len() > MAX_CONTEXT_TOKEN_BYTES
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return None;
    }
    Some(token.to_owned())
}

/// Bounded estimator context attached to one historical observation.
///
/// Every field is optional so older observations remain readable. Producers must supply labels
/// (for example a runner/toolchain family, selected profile name, cache state such as `cold` or
/// `warm`, and the clamped worker cap), not raw command lines or filesystem paths.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ObservationContext {
    /// Runner/toolchain family label, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub toolchain: Option<String>,
    /// Selected repository profile name, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Build/cache state label, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_mode: Option<String>,
    /// Worker cap after host and repository clamping, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_cap: Option<u32>,
}

impl ObservationContext {
    /// Builds a sanitized context, dropping any token that is not a short label.
    #[must_use]
    pub fn bounded(
        toolchain: Option<&str>,
        profile: Option<&str>,
        cache_mode: Option<&str>,
        worker_cap: Option<u32>,
    ) -> Self {
        let mut context = Self {
            toolchain: toolchain.and_then(bounded_context_token),
            profile: profile.and_then(bounded_context_token),
            cache_mode: cache_mode.and_then(bounded_context_token),
            worker_cap: worker_cap.filter(|cap| *cap > 0),
        };
        context.sanitize();
        context
    }

    /// Drops invalid tokens and non-positive worker caps in place.
    pub fn sanitize(&mut self) {
        self.toolchain = self.toolchain.as_deref().and_then(bounded_context_token);
        self.profile = self.profile.as_deref().and_then(bounded_context_token);
        self.cache_mode = self.cache_mode.as_deref().and_then(bounded_context_token);
        self.worker_cap = self.worker_cap.filter(|cap| *cap > 0);
    }

    /// Reports whether no context label is available.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.toolchain.is_none()
            && self.profile.is_none()
            && self.cache_mode.is_none()
            && self.worker_cap.is_none()
    }
}

/// Calibration status of one observed run peak.
///
/// Only [`ObservationStatus::Success`] is an uncensored clean success: it has a positive peak and
/// was not capped, killed, or missing telemetry. Every other variant is censored evidence and
/// must not enter uncensored calibration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationStatus {
    /// Clean completion with an observed positive peak.
    #[default]
    Success,
    /// Memory cap or soft throttle bounded the run, so the true peak is censored.
    MemoryCapped,
    /// OOM kill censored the true peak.
    Oom,
    /// Host memory pressure failure (including environmental-pressure OOM) censored the peak.
    PressureFailure,
    /// No positive peak was recorded.
    MissingPeak,
    /// Any other non-success outcome.
    Failed,
}

impl ObservationStatus {
    /// Returns the stable `snake_case` label persisted in the history store.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::MemoryCapped => "memory_capped",
            Self::Oom => "oom",
            Self::PressureFailure => "pressure_failure",
            Self::MissingPeak => "missing_peak",
            Self::Failed => "failed",
        }
    }

    /// Parses a stored `snake_case` label. Unknown legacy values return `None`.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "success" => Some(Self::Success),
            "memory_capped" => Some(Self::MemoryCapped),
            "oom" => Some(Self::Oom),
            "pressure_failure" => Some(Self::PressureFailure),
            "missing_peak" => Some(Self::MissingPeak),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }

    /// Reports whether this observation is an uncensored clean success.
    #[must_use]
    pub const fn is_uncensored(self) -> bool {
        matches!(self, Self::Success)
    }

    /// Reports whether this observation is censored and must stay out of calibration.
    #[must_use]
    pub const fn is_censored(self) -> bool {
        !self.is_uncensored()
    }

    /// Equals `1` for uncensored observations and `0` for censored ones.
    #[must_use]
    pub const fn calibration_weight(self) -> u32 {
        if self.is_uncensored() { 1 } else { 0 }
    }

    /// Reports whether an OOM kill (direct or pressure-attributed) is recorded.
    #[must_use]
    pub const fn involves_oom(self) -> bool {
        matches!(self, Self::Oom | Self::PressureFailure)
    }

    /// Derives observation status from an execution outcome, observed peak, and cap exposure.
    ///
    /// `peak_mb == 0` denotes a missing positive peak. OOM and host-pressure outcomes take
    /// precedence because they censor the true peak even when no positive peak was sampled.
    #[must_use]
    pub const fn from_outcome(outcome: OutcomeClass, peak_mb: u64, memory_capped: bool) -> Self {
        match outcome {
            OutcomeClass::OomKilledEnvironmentalPressure => Self::PressureFailure,
            OutcomeClass::OomKilledSuspectedMemoryRegression | OutcomeClass::OomKilledUnknown => {
                Self::Oom
            }
            _ if peak_mb == 0 => Self::MissingPeak,
            _ if memory_capped => Self::MemoryCapped,
            OutcomeClass::Passed => Self::Success,
            _ => Self::Failed,
        }
    }
}

/// Kernel CPU counters observed over a window ending near a managed deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadlineCpuWindow {
    /// Monotonic time between samples in microseconds.
    pub elapsed_us: u64,
    /// Increase in the scope's `cpu.stat:usage_usec`.
    pub usage_us: u64,
    /// Increase in the scope's `cpu.pressure:some total`, when readable in both samples.
    pub stall_us: Option<u64>,
}

/// Structured quantitative evidence supporting an [`OutcomeClass`] decision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum Evidence {
    /// Requested reservation exceeds the maximum available managed budget.
    InfeasibleMemory {
        /// Request and policy limits in MiB, with a possible lower worker count.
        budget: crate::ipc::AdmissionBudget,
    },
    /// Contained launch returned an error before providing the client with a handle.
    ContainedLaunchFailed,
    /// The scheduler exhausted the request's bounded queue wait before granting a lease.
    AdmissionWaitExpired {
        /// Configured maximum queue wait in seconds.
        queue_limit_sec: u64,
        /// Scheduler reason at rejection.
        reason: String,
    },
    /// CPU activity observed shortly before a deadline cancellation.
    DeadlineCpu {
        /// Scope CPU counter deltas and their observation interval.
        window: DeadlineCpuWindow,
    },
    /// Kernel cgroup v2 `memory.events` recorded an OOM kill.
    CgroupOomKill {
        /// Number of `oom_kill` events recorded in the scope.
        count: u64,
        /// Number of soft `MemoryHigh` throttle events recorded in the scope.
        memory_high_events: u64,
        /// Configured hard `MemoryMax` ceiling in megabytes, if any.
        memory_max_mb: Option<u64>,
    },
    /// Win32 Job Object notification `JOB_OBJECT_MSG_JOB_MEMORY_LIMIT`.
    Win32JobMemoryLimit {
        /// Configured commit limit in megabytes.
        limit_mb: u64,
        /// Peak committed memory observed in megabytes.
        peak_commit_mb: u64,
    },
    /// Child exited via signal (such as `SIGKILL` / exit `137`).
    SignalKill {
        /// Signal name if available.
        signal: String,
        /// Numeric exit code if recorded.
        exit_code: Option<i32>,
    },
    /// Comparison of observed peak memory against historical p90 for the same fingerprint.
    HistoricalComparison {
        /// Observed peak memory in megabytes.
        observed_peak_mb: u64,
        /// Historical p90 peak memory in megabytes at comparable worker count.
        historical_p90_mb: u64,
        /// Number of historical samples used.
        sample_count: u32,
        /// Ratio `observed_peak_mb / historical_p90_mb`.
        ratio_to_p90: f64,
    },
    /// Snapshot of host-wide pressure at the time of failure.
    HostPressureAtFailure {
        /// OS available memory in megabytes.
        mem_available_mb: u64,
        /// Linux PSI `memory.some.avg10` percentage.
        psi_memory_some_avg10: Option<f64>,
        /// Linux PSI `memory.full.avg10` percentage.
        psi_memory_full_avg10: Option<f64>,
        /// Count of concurrently running tinycorgi-managed jobs.
        concurrent_managed_jobs: u32,
    },
    /// Log scanner matched a known resource/port/worker failure signature.
    MatchedLogPattern {
        /// Name of the matched rule (e.g., `PortConflict`, `WorkerCrash`).
        pattern: String,
        /// Redacted single-line excerpt from the log tail.
        excerpt: String,
    },
    /// Failure or rejection caused by a held scoped lock.
    LockContention {
        /// Contended lock key.
        lock: String,
        /// Session currently holding the lock.
        holder_session: Option<String>,
    },
    /// Runner worker loss followed by master stall.
    WorkerCrashHang {
        /// Runner name (e.g. `pytest`).
        runner: String,
        /// Idle seconds observed after worker crash signal.
        idle_duration_sec: u64,
    },
}

/// Machine-readable next-step action category for coding agents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RecommendedActionType {
    /// Retry admission once the resource or lock becomes available.
    RetryAdmission,
    /// Retry with a reduced worker count under lower contention.
    RetryWithFewerWorkers,
    /// Inspect recent code changes for excessive memory allocation or leaks.
    InspectCodeForMemoryLeak,
    /// Add an exclusive scoped lock to `.tinycorgi.toml` or CLI `--lock`.
    AddScopedLock,
    /// Run `tinycorgi doctor` to diagnose host setup or missing binary issues.
    RunDoctor,
    /// Check tests/code for deadlocks or blocking I/O hangs.
    CheckDeadlockOrHang,
    /// Re-run single-threaded (`-n 0` / `--max-workers 1`) to capture direct stacktrace.
    IsolateWorkerFailure,
    /// No special action required.
    None,
}

/// Actionable recommendation attached to a [`DiagnosisPayload`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecommendedAction {
    /// Categorized recommendation.
    pub action_type: RecommendedActionType,
    /// Suggested worker count for retry, if applicable.
    pub suggested_workers: Option<u32>,
    /// Suggested exclusive locks to configure, if applicable.
    pub suggested_locks: Vec<String>,
    /// Concise explanation suitable for both humans and LLM coding agents.
    pub message: String,
}

/// Observed execution telemetry that is only recorded when measured.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ExecutionMeasurements {
    /// Memory reservation granted when the lease was first admitted.
    ///
    /// Kept separate from the final ratcheted [`ExecutionSummary::reservation_mb`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_mb: Option<u64>,
    /// Cumulative scope CPU time observed by the client, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_usage_usec: Option<u64>,
    /// Whether the client confirmed local cleanup of the containment, when observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reclaim_confirmed: Option<bool>,
}

/// Summary of the executed command and resource allocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSummary {
    /// Time spent waiting for admission, excluding client setup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_ms: Option<u64>,
    /// Last queue notice delivered before grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_reason: Option<String>,
    /// Peak measured for this execution, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_mb: Option<u64>,
    /// Executed command arguments.
    pub command: Vec<String>,
    /// Working directory where the command ran.
    pub cwd: String,
    /// Worker count granted by the scheduler, or zero when admission was refused.
    pub allocated_workers: u32,
    /// Explicit worker flag supplied by caller, if any.
    pub explicit_workers: Option<u32>,
    /// Model forecast in megabytes at the granted worker count, before any degraded grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forecast_mb: Option<u64>,
    /// Final memory reservation held by the lease in megabytes.
    ///
    /// Admission charges this value; it is distinct from the optional kernel limits below.
    pub reservation_mb: u64,
    /// Configured kernel `MemoryHigh` soft limit in megabytes, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_high_mb: Option<u64>,
    /// Configured kernel `MemoryMax` / Job Object commit limit in megabytes, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_max_mb: Option<u64>,
    /// Optional observed telemetry; older payloads omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measurements: Option<ExecutionMeasurements>,
    /// Total wall-clock runtime in milliseconds.
    pub duration_ms: u64,
    /// Child exit code if exited normally.
    pub exit_code: Option<i32>,
    /// Signal name if terminated by signal.
    pub signal: Option<String>,
}

/// Full structured diagnosis emitted by `tinycorgi explain <job_id> --json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiagnosisPayload {
    /// Diagnosis schema version (currently `1`).
    pub schema_version: u16,
    /// Lease identifier for a run or diagnostic lookup identifier for a rejected admission.
    pub job_id: LeaseId,
    /// Agent or terminal session identifier.
    pub session_id: SessionId,
    /// Normalized workload fingerprint.
    pub fingerprint: Fingerprint,
    /// Command and resource execution summary.
    pub execution: ExecutionSummary,
    /// Assigned outcome class.
    pub classification: OutcomeClass,
    /// Whether this execution was an automatic retry.
    pub retried: bool,
    /// Whether this fingerprint/tree flipped Fail -> Pass without source changes.
    pub flaky_candidate: bool,
    /// Quantitative evidence supporting `classification`.
    pub evidence: Vec<Evidence>,
    /// Actionable suggestion for the developer or coding agent.
    pub recommended_action: RecommendedAction,
}
