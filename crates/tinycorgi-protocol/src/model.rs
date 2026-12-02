//! Core domain identifiers, capability enums, and normalized workload descriptors.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Errors returned when constructing validated domain identifiers.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ModelError {
    /// Identifier was empty or contained whitespace/control characters.
    #[error("invalid identifier for {kind}: {reason}")]
    InvalidIdentifier {
        /// Human-readable kind of identifier (`lease_id`, `session_id`, `lock_key`).
        kind: &'static str,
        /// Explanation of why validation failed.
        reason: &'static str,
    },
}

/// Unique identifier for a granted or queued execution lease (`tc_<...>`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LeaseId(String);

impl LeaseId {
    /// Creates and validates a [`LeaseId`].
    pub fn try_new(raw: impl Into<String>) -> Result<Self, ModelError> {
        let s = raw.into();
        if s.is_empty() || s.len() > 64 {
            return Err(ModelError::InvalidIdentifier {
                kind: "lease_id",
                reason: "must be 1..=64 bytes",
            });
        }
        if !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(ModelError::InvalidIdentifier {
                kind: "lease_id",
                reason: "must contain only ASCII alphanumeric, '_', or '-'",
            });
        }
        Ok(Self(s))
    }

    /// Returns the underlying string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for LeaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for LeaseId {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<String> for LeaseId {
    type Error = ModelError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<LeaseId> for String {
    fn from(value: LeaseId) -> Self {
        value.0
    }
}

/// Identifier representing an interactive terminal or coding agent session.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SessionId(String);

impl SessionId {
    /// Creates and validates a [`SessionId`].
    pub fn try_new(raw: impl Into<String>) -> Result<Self, ModelError> {
        let s = raw.into();
        if s.is_empty() || s.len() > 128 {
            return Err(ModelError::InvalidIdentifier {
                kind: "session_id",
                reason: "must be 1..=128 bytes",
            });
        }
        if s.bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err(ModelError::InvalidIdentifier {
                kind: "session_id",
                reason: "must not contain whitespace or control characters",
            });
        }
        Ok(Self(s))
    }

    /// Returns the underlying string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for SessionId {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<String> for SessionId {
    type Error = ModelError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<SessionId> for String {
    fn from(value: SessionId) -> Self {
        value.0
    }
}

/// Scope level parsed from a [`LockKey`] specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LockScope {
    /// Shared across the entire host machine (e.g., `host:port:5432`).
    Host,
    /// Shared across all Git worktrees of the same repository (`repo:<name>`).
    Repo,
    /// Scoped to a single worktree directory (`worktree:<name>`).
    Worktree,
}

/// Normalized exclusive resource lock key (`host:...`, `repo:...`, or `worktree:...`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LockKey(String);

impl LockKey {
    /// Creates and validates a raw or normalized [`LockKey`].
    pub fn try_new(raw: impl Into<String>) -> Result<Self, ModelError> {
        let s = raw.into();
        if s.is_empty() || s.len() > 160 {
            return Err(ModelError::InvalidIdentifier {
                kind: "lock_key",
                reason: "must be 1..=160 bytes",
            });
        }
        if s.bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err(ModelError::InvalidIdentifier {
                kind: "lock_key",
                reason: "must not contain whitespace or control characters",
            });
        }
        Ok(Self(s))
    }

    /// Determines the declared scope of this lock key.
    #[must_use]
    pub fn scope(&self) -> LockScope {
        if self.0.starts_with("host:") {
            LockScope::Host
        } else if self.0.starts_with("repo:") {
            LockScope::Repo
        } else {
            LockScope::Worktree
        }
    }

    /// Returns the underlying lock key string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for LockKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for LockKey {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<String> for LockKey {
    type Error = ModelError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<LockKey> for String {
    fn from(value: LockKey) -> Self {
        value.0
    }
}

/// Scheduling priority class assigned to a workload request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    /// User-triggered or fast unit tests that get priority access and tighter pressure tolerance.
    Interactive,
    /// Standard build or test workloads invoked by agents or shells.
    #[default]
    Normal,
    /// Heavy or non-urgent background jobs.
    Background,
}

impl Priority {
    /// Returns the base WFQ priority score defined in `docs/ADMISSION_POLICY.md`.
    #[must_use]
    pub const fn base_score(self) -> f64 {
        match self {
            Self::Interactive => 100.0,
            Self::Normal => 50.0,
            Self::Background => 10.0,
        }
    }

    /// Returns the Linux systemd `CPUWeight` matching this priority class.
    #[must_use]
    pub const fn linux_cpu_weight(self) -> u32 {
        match self {
            Self::Interactive => 100,
            Self::Normal => 50,
            Self::Background => 20,
        }
    }

    /// Returns the Windows Job Object CPU rate control weight (`1..=9`).
    #[must_use]
    pub const fn windows_cpu_weight(self) -> u32 {
        match self {
            Self::Interactive => 7,
            Self::Normal => 4,
            Self::Background => 2,
        }
    }
}

/// Entrypoint through which a command entered `tinycorgi`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IngressOrigin {
    /// Direct runner shim (`cargo`, `cargo-nextest`, `go`, `pytest`, `jest`, `vitest`).
    DirectShim,
    /// Package/build manager entrypoint shim (`npm`, `pnpm`, `yarn`, `bun`, `uv`, `make`).
    EntrypointShim,
    /// Explicit CLI invocation (`tinycorgi run -- ...` or `tinycorgi exec`).
    CliRun,
    /// Native MCP server tool call (`tinycorgi_run`).
    McpServer,
}

impl IngressOrigin {
    /// Returns `true` if this origin enforces bounded agent queue waiting (`EX_TEMPFAIL`).
    #[must_use]
    pub const fn is_agent_bounded_wait(self) -> bool {
        matches!(
            self,
            Self::DirectShim | Self::EntrypointShim | Self::McpServer
        )
    }
}

/// Normalized command fingerprint shared across all Git worktrees of the same repository.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Fingerprint {
    /// Canonical hash or path of `git --git-common-dir` (or directory fallback).
    pub repo_id: String,
    /// Normalized runner name (`cargo`, `nextest`, `pytest`, `jest`, `vitest`, `go`, `generic`).
    pub runner: String,
    /// Subcommand (`test`, `build`, `run`, etc.).
    pub subcommand: String,
    /// Target directory/workspace selector with worker flags stripped.
    pub normalized_target: String,
}

/// Honest OS containment capability tier exposed by `tinycorgi doctor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityLevel {
    /// Telemetry and duration/memory logging only.
    L0Observe,
    /// Process-tree supervision and deterministic cleanup (`0 orphan`).
    L1Supervise,
    /// L1 plus host-wide admission, worker shaping, priority lowering, and scoped locks.
    L2Shape,
    /// L2 plus kernel-enforced process-group memory boundaries and OOM accounting.
    L3Contain,
}

impl fmt::Display for CapabilityLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::L0Observe => "L0 Observe",
            Self::L1Supervise => "L1 Supervise",
            Self::L2Shape => "L2 Shape",
            Self::L3Contain => "L3 Contain",
        };
        f.write_str(label)
    }
}

/// Detailed OS capabilities reported by a platform backend.
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent OS capability flags matching the tinycorgi doctor --json contract"
)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlatformCapabilities {
    /// Highest verified capability tier on the current host.
    pub level: CapabilityLevel,
    /// Operating system family (`linux`, `wsl2`, `windows`, `macos`).
    pub os_family: String,
    /// Whether soft memory throttling (`MemoryHigh`) is enforced by the kernel.
    pub has_kernel_memory_high: bool,
    /// Whether hard memory containment (`MemoryMax` or Job Object memory cap) is available.
    pub has_kernel_memory_max: bool,
    /// `true` on Windows where Job Objects track committed virtual memory rather than RSS.
    pub memory_limit_is_commit_based: bool,
    /// Whether Linux Pressure Stall Information (`/proc/pressure/memory`) is readable.
    pub has_psi_pressure: bool,
    /// Whether kernel-level atomic process-tree termination (`cgroup.kill` or Job Object) exists.
    pub has_atomic_tree_kill: bool,
    /// Human-readable reasons if capability degraded below `L3Contain`.
    pub degradation_reasons: Vec<String>,
}
