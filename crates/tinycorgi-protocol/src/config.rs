//! Host policy (`config.toml`) and untrusted repository hint (`.tinycorgi.toml`) schemas.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::model::{LockKey, Priority};

/// Errors produced when parsing or validating host or repository configurations.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Failed to deserialize TOML input.
    #[error("failed to parse TOML configuration: {0}")]
    TomlParse(#[from] toml::de::Error),
    /// A configuration value violated safety or consistency invariants.
    #[error("invalid configuration value for {field}: {reason}")]
    Validation {
        /// Name of the invalid field.
        field: &'static str,
        /// Explanation of the constraint violation.
        reason: String,
    },
}

/// Top-level host policy loaded from `~/.config/tinycorgi/config.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HostConfig {
    /// Configuration schema version (must be `1`).
    pub schema_version: u16,
    /// Host memory budget and cold-start priors.
    pub host: HostBudgetConfig,
    /// OS pressure gate hysteresis thresholds.
    pub pressure: PressureConfig,
    /// Scheduling, queue wait, timeout, and logging policies.
    pub policy: PolicyConfig,
    /// Enabled PATH shim groups.
    pub shims: ShimsConfig,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            schema_version: 1,
            host: HostBudgetConfig::default(),
            pressure: PressureConfig::default(),
            policy: PolicyConfig::default(),
            shims: ShimsConfig::default(),
        }
    }
}

impl HostConfig {
    /// Parses a [`HostConfig`] from TOML and validates all numeric bounds.
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: Self = toml::from_str(input)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates all fields and cross-field hysteresis invariants.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.schema_version != 1 {
            return Err(ConfigError::Validation {
                field: "schema_version",
                reason: format!(
                    "unsupported schema_version {} (expected 1)",
                    self.schema_version
                ),
            });
        }
        if self.host.max_managed_memory_pct == 0 || self.host.max_managed_memory_pct > 95 {
            return Err(ConfigError::Validation {
                field: "host.max_managed_memory_pct",
                reason: "must be within 1..=95".to_string(),
            });
        }
        if self.host.unknown_job_mb < 64 {
            return Err(ConfigError::Validation {
                field: "host.unknown_job_mb",
                reason: "must be >= 64 MB".to_string(),
            });
        }
        if self.host.default_max_workers == 0 {
            return Err(ConfigError::Validation {
                field: "host.default_max_workers",
                reason: "must be >= 1".to_string(),
            });
        }
        self.host.validate_kernel_limits()?;
        if self.pressure.linux_psi_memory_some_low >= self.pressure.linux_psi_memory_some_high {
            return Err(ConfigError::Validation {
                field: "pressure.linux_psi_memory_some_low",
                reason: "must be strictly less than linux_psi_memory_some_high".to_string(),
            });
        }
        if self.pressure.linux_psi_memory_full_low >= self.pressure.linux_psi_memory_full_high {
            return Err(ConfigError::Validation {
                field: "pressure.linux_psi_memory_full_low",
                reason: "must be strictly less than linux_psi_memory_full_high".to_string(),
            });
        }
        if self.pressure.windows_commit_low_pct >= self.pressure.windows_commit_high_pct
            || self.pressure.windows_commit_high_pct > 99
        {
            return Err(ConfigError::Validation {
                field: "pressure.windows_commit_high_pct",
                reason: "must satisfy low < high <= 99".to_string(),
            });
        }
        if self.policy.agent_max_queue_wait_sec < 5 {
            return Err(ConfigError::Validation {
                field: "policy.agent_max_queue_wait_sec",
                reason: "must be >= 5 seconds".to_string(),
            });
        }
        if self.policy.known_test_pair_max_mb.is_some_and(|mb| {
            mb < 64
                || self.policy.cold_cargo_pair_max_mb.is_some()
                || self.policy.interactive_probe.is_some()
        }) {
            return Err(ConfigError::Validation {
                field: "policy.known_test_pair_max_mb",
                reason: "requires >= 64 MiB and an exclusive cold-start policy".into(),
            });
        }
        if self
            .policy
            .cold_cargo_pair_max_mb
            .is_some_and(|mb| mb < 64 || self.policy.interactive_probe.is_some())
        {
            return Err(ConfigError::Validation {
                field: "policy.cold_cargo_pair_max_mb",
                reason: "requires >= 64 MiB and cannot be combined with interactive_probe".into(),
            });
        }
        if let Some(probe) = &self.policy.interactive_probe {
            probe.validate()?;
            if let Some(stagger) = &probe.micro_stagger
                && stagger.delay_ms >= self.policy.agent_max_queue_wait_sec.saturating_mul(1000)
            {
                return Err(ConfigError::Validation {
                    field: "policy.interactive_probe.micro_stagger.delay_ms",
                    reason:
                        "must stay below policy.agent_max_queue_wait_sec so the stagger cannot \
                             outlive the bounded wait"
                            .to_string(),
                });
            }
        }
        if self.policy.default_deadline_sec < 10 {
            return Err(ConfigError::Validation {
                field: "policy.default_deadline_sec",
                reason: "must be >= 10 seconds".to_string(),
            });
        }
        Ok(())
    }

    /// Clamps an untrusted repository [`ProfileRule`] against this host policy (`ADR-008`).
    #[must_use]
    pub fn clamp_profile(&self, rule: &ProfileRule, host_total_mb: u64) -> ClampedProfileHints {
        let max_pool_mb =
            host_total_mb.saturating_mul(u64::from(self.host.max_managed_memory_pct)) / 100;
        let max_workers = rule
            .max_workers
            .unwrap_or(self.host.default_max_workers)
            .clamp(1, self.host.default_max_workers);
        let memory_mb_hint = rule
            .memory_mb_hint
            .map(|hint| hint.clamp(64, max_pool_mb.max(64)));
        let deadline_sec = rule
            .deadline_sec
            .unwrap_or(self.policy.default_deadline_sec)
            .clamp(10, self.policy.default_deadline_sec);

        ClampedProfileHints {
            priority: rule.priority.unwrap_or(Priority::Normal),
            memory_mb_hint,
            max_workers,
            deadline_sec,
            locks: rule.locks.clone(),
        }
    }
}

/// Host memory ceiling and default worker caps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HostBudgetConfig {
    /// Minimum megabytes reserved for OS, IDE, browser, and agent runtimes.
    pub memory_reserve_mb: u64,
    /// Maximum percentage of total physical RAM managed jobs may occupy.
    pub max_managed_memory_pct: u8,
    /// Cold-start fallback estimate for unclassified generic commands.
    pub unknown_job_mb: u64,
    /// Upper cap on shaped workers when not lowered by profile/caller.
    pub default_max_workers: u32,
    /// Optional per-lease kernel `MemoryHigh` soft limit in megabytes.
    ///
    /// This is enforcement policy, not an admission reservation: omitting it leaves
    /// `MemoryHigh` unset even when a lease reserves memory. Host-only; repository
    /// hints cannot set it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kernel_memory_high_mb: Option<u64>,
    /// Optional per-lease kernel hard limit in megabytes (`MemoryMax` on Linux,
    /// Job Object commit limit on Windows).
    ///
    /// This is enforcement policy, not an admission reservation: omitting it leaves
    /// the kernel hard limit unset (except the legacy Windows
    /// `pressure.windows_hard_commit_cap` fallback). Host-only; repository hints
    /// cannot set it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kernel_memory_max_mb: Option<u64>,
}

impl Default for HostBudgetConfig {
    fn default() -> Self {
        Self {
            memory_reserve_mb: 3072,
            max_managed_memory_pct: 75,
            unknown_job_mb: 2048,
            default_max_workers: 8,
            kernel_memory_high_mb: None,
            kernel_memory_max_mb: None,
        }
    }
}

impl HostBudgetConfig {
    fn validate_kernel_limits(&self) -> Result<(), ConfigError> {
        if self.kernel_memory_high_mb == Some(0) {
            return Err(ConfigError::Validation {
                field: "host.kernel_memory_high_mb",
                reason: "must be >= 1 MB when set".to_string(),
            });
        }
        if self.kernel_memory_max_mb == Some(0) {
            return Err(ConfigError::Validation {
                field: "host.kernel_memory_max_mb",
                reason: "must be >= 1 MB when set".to_string(),
            });
        }
        if let (Some(high), Some(max)) = (self.kernel_memory_high_mb, self.kernel_memory_max_mb)
            && max < high
        {
            return Err(ConfigError::Validation {
                field: "host.kernel_memory_max_mb",
                reason: "must be >= host.kernel_memory_high_mb when both are set".to_string(),
            });
        }
        Ok(())
    }
}

/// OS pressure thresholds for closing and reopening the admission gate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PressureConfig {
    /// Close gate on Linux when PSI `memory.some.avg10 >=` this percentage.
    pub linux_psi_memory_some_high: f64,
    /// Reopen gate on Linux when PSI `memory.some.avg10 <=` this percentage.
    pub linux_psi_memory_some_low: f64,
    /// Close gate on Linux when PSI `memory.full.avg10 >=` this percentage.
    pub linux_psi_memory_full_high: f64,
    /// Reopen gate on Linux when PSI `memory.full.avg10 <=` this percentage.
    pub linux_psi_memory_full_low: f64,
    /// Close gate on Windows when commit ratio reaches this percentage.
    pub windows_commit_high_pct: u8,
    /// Reopen gate on Windows when commit ratio drops to this percentage.
    pub windows_commit_low_pct: u8,
    /// Disabled by default to avoid false-positive OOM kills on Node/V8/JVM commit allocations.
    pub windows_hard_commit_cap: bool,
}

impl Default for PressureConfig {
    fn default() -> Self {
        Self {
            linux_psi_memory_some_high: 10.0,
            linux_psi_memory_some_low: 5.0,
            linux_psi_memory_full_high: 3.0,
            linux_psi_memory_full_low: 1.0,
            windows_commit_high_pct: 90,
            windows_commit_low_pct: 82,
            windows_hard_commit_cap: false,
        }
    }
}

/// Policy when the daemon cannot be reached after auto-start timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UnavailablePolicy {
    /// Fail-open: execute the command unmanaged with a one-line warning on stderr.
    #[default]
    Run,
    /// Fail-closed: abort immediately with a non-zero exit code.
    Fail,
}

/// Scheduling, bounded wait, retry, and log retention policies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PolicyConfig {
    /// Behavior if daemon is unavailable (`run` or `fail`).
    pub on_daemon_unavailable: UnavailablePolicy,
    /// Maximum seconds an agent-originated command waits in queue before W=1 fallback or `EX_TEMPFAIL`.
    pub agent_max_queue_wait_sec: u64,
    /// Minimum seconds between admitting two heavy jobs (`> 25%` host RAM).
    pub stagger_sec: u64,
    /// Maximum wait seconds before a heavy head-of-line job triggers drain mode.
    pub max_wait_heavy_sec: u64,
    /// Optional bounded exception to the cold-start probe gate for one interactive runner.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interactive_probe: Option<InteractiveProbeConfig>,
    /// Opt-in ceiling per lease for a pair of small cold Cargo tests on a quiet host.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cold_cargo_pair_max_mb: Option<u64>,
    /// Allow a pair of recognized small test runners on a quiet host.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub known_test_pair_max_mb: Option<u64>,
    /// Use observed CPU demand for automatic workers, leaving this many cores free.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adaptive_cpu_reserve: Option<u32>,
    /// Monitor sustained Linux I/O pressure and Windows memory on WSL2.
    pub monitor_host_pressure: bool,
    /// Default lease runtime ceiling in seconds.
    pub default_deadline_sec: u64,
    /// Graceful termination window before forceful kill (`cgroup.kill` / `TerminateJobObject`).
    pub kill_grace_sec: u64,
    /// Optional outcome classes eligible for a single automatic retry at `W / 2`.
    pub retry_on: Vec<String>,
    /// Whether per-job output logs are captured locally under `~/.tinycorgi/jobs/`.
    pub capture_logs: bool,
    /// Maximum log bytes retained per job (`2 MiB` default).
    pub max_log_bytes_per_job: usize,
    /// Number of days to retain logs and diagnostic history.
    pub log_retention_days: u32,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            on_daemon_unavailable: UnavailablePolicy::Run,
            agent_max_queue_wait_sec: 60,
            stagger_sec: 5,
            max_wait_heavy_sec: 45,
            interactive_probe: None,
            cold_cargo_pair_max_mb: None,
            known_test_pair_max_mb: None,
            adaptive_cpu_reserve: None,
            monitor_host_pressure: false,
            default_deadline_sec: 900,
            kill_grace_sec: 10,
            retry_on: Vec::new(),
            capture_logs: true,
            max_log_bytes_per_job: 2 * 1024 * 1024,
            log_retention_days: 7,
        }
    }
}

/// Host opt-in for overlapping one interactive cold-start probe with another runner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractiveProbeConfig {
    /// Exact fingerprint runner name that may use the exception.
    pub runner: String,
    /// Maximum estimated reservation at the worker count that would be granted.
    pub max_reservation_mb: u64,
    /// Exact absolute executable, without arguments, eligible for a generic cold probe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generic_program: Option<String>,
    /// Optional experimental micro-stagger for the exception (`R1`); absent by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub micro_stagger: Option<InteractiveProbeStaggerConfig>,
}

impl InteractiveProbeConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.runner.is_empty()
            || !self
                .runner
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(ConfigError::Validation {
                field: "policy.interactive_probe.runner",
                reason: "must be a lowercase runner identifier".into(),
            });
        }
        if let Some(program) = &self.generic_program
            && (self.runner != "generic"
                || !program.starts_with('/')
                || program.len() < 2
                || self.max_reservation_mb > 256)
        {
            return Err(ConfigError::Validation {
                field: "policy.interactive_probe.generic_program",
                reason: "requires generic runner, absolute Unix path and at most 256 MiB".into(),
            });
        }
        if self.max_reservation_mb < 64 {
            return Err(ConfigError::Validation {
                field: "policy.interactive_probe.max_reservation_mb",
                reason: "must be >= 64 MB".into(),
            });
        }
        if let Some(stagger) = &self.micro_stagger {
            stagger.validate()?;
        }
        Ok(())
    }
}

/// Experimental host-only micro-stagger for the interactive probe exception (`R1`).
///
/// The exception normally overlaps one interactive cold start with the single cold-start probe
/// slot as soon as one probe is live. When set, the exception instead waits until `delay_ms` has
/// elapsed since a competing cold-start lease with at least `min_competing_reservation_mb` of
/// reservation was granted. The delay is measured on the caller-supplied monotonic clock from the
/// competing grant: it never delays a job that is not using the exception, it never extends past
/// its window, and after the window the exception is identical to the un-staggered policy. The
/// scheduler does not retain the priority of a running lease, so the competing lease is identified
/// by its cold-start flag and reservation rather than by treating every classified cold start as
/// heavy. The daemon re-runs `decide` on enqueue, heartbeat, pressure sample and a `<= 250 ms`
/// tick, so a grant can be released up to one wake after the window closes, never early.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractiveProbeStaggerConfig {
    /// Window in milliseconds after a competing cold-start grant before the exception may grant.
    pub delay_ms: u64,
    /// Minimum reservation in megabytes for a competing cold-start lease to start the window.
    pub min_competing_reservation_mb: u64,
}

impl InteractiveProbeStaggerConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.delay_ms == 0 {
            return Err(ConfigError::Validation {
                field: "policy.interactive_probe.micro_stagger.delay_ms",
                reason: "must be >= 1 ms (omit micro_stagger to disable the stagger)".into(),
            });
        }
        if self.min_competing_reservation_mb < 64 {
            return Err(ConfigError::Validation {
                field: "policy.interactive_probe.micro_stagger.min_competing_reservation_mb",
                reason: "must be >= 64 MB".into(),
            });
        }
        Ok(())
    }
}

/// Enabled PATH shim sets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ShimsConfig {
    /// Direct runner binaries intercepted via `~/.tinycorgi/shims`.
    pub direct: Vec<String>,
    /// Package/build entrypoints intercepted via fast-path pattern checks.
    pub entrypoints: Vec<String>,
    /// Opt-in shim for `python -m pytest` (disabled by default).
    pub python: bool,
}

impl Default for ShimsConfig {
    fn default() -> Self {
        Self {
            direct: vec![
                "cargo".to_string(),
                "cargo-nextest".to_string(),
                "go".to_string(),
                "pytest".to_string(),
                "jest".to_string(),
                "vitest".to_string(),
            ],
            entrypoints: vec![
                "npm".to_string(),
                "pnpm".to_string(),
                "yarn".to_string(),
                "bun".to_string(),
                "uv".to_string(),
                "make".to_string(),
            ],
            python: false,
        }
    }
}

/// Pure declarative repository hints parsed from `.tinycorgi.toml` (`ADR-008`, `INV-08`).
///
/// Unknown fields are strictly rejected (`deny_unknown_fields`) so untrusted repositories
/// cannot inject arbitrary execution directives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepoHintsConfig {
    /// Configuration schema version (must be `1`).
    pub schema_version: u16,
    /// Optional human-readable project metadata.
    #[serde(default)]
    pub project: Option<ProjectMeta>,
    /// Declarative workload profile hints.
    #[serde(default)]
    pub profile: Vec<ProfileRule>,
}

impl RepoHintsConfig {
    /// Parses and validates an untrusted `.tinycorgi.toml` string.
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: Self = toml::from_str(input)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates structural bounds of repository hints.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.schema_version != 1 {
            return Err(ConfigError::Validation {
                field: "schema_version",
                reason: format!(
                    "unsupported schema_version {} (expected 1)",
                    self.schema_version
                ),
            });
        }
        for rule in &self.profile {
            if rule.name.trim().is_empty() {
                return Err(ConfigError::Validation {
                    field: "profile.name",
                    reason: "profile name cannot be empty".to_string(),
                });
            }
            if let Some(0) = rule.max_workers {
                return Err(ConfigError::Validation {
                    field: "profile.max_workers",
                    reason: "must be >= 1".to_string(),
                });
            }
        }
        Ok(())
    }
}

/// Optional project identity section inside `.tinycorgi.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectMeta {
    /// Display name of the repository.
    pub name: String,
}

/// Single profile hint entry in `.tinycorgi.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileRule {
    /// Profile identifier.
    pub name: String,
    /// Target runner (`cargo`, `nextest`, `pytest`, `jest`, `vitest`, `go`, `generic`).
    pub runner: String,
    /// Argument glob patterns matched against normalized command args.
    #[serde(default)]
    pub args_match: Vec<String>,
    /// Requested priority class.
    #[serde(default)]
    pub priority: Option<Priority>,
    /// Suggested peak memory in megabytes (clamped by host policy).
    #[serde(default)]
    pub memory_mb_hint: Option<u64>,
    /// Requested maximum worker cap (clamped by host policy).
    #[serde(default)]
    pub max_workers: Option<u32>,
    /// Requested deadline in seconds (clamped by host policy).
    #[serde(default)]
    pub deadline_sec: Option<u64>,
    /// Requested exclusive resource locks.
    #[serde(default)]
    pub locks: Vec<LockKey>,
}

/// Effective hints after clamping an untrusted [`ProfileRule`] against [`HostConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClampedProfileHints {
    /// Clamped priority.
    pub priority: Priority,
    /// Memory hint clamped to host ceiling, if specified.
    pub memory_mb_hint: Option<u64>,
    /// Effective maximum workers.
    pub max_workers: u32,
    /// Effective deadline in seconds.
    pub deadline_sec: u64,
    /// Requested lock keys.
    pub locks: Vec<LockKey>,
}
