//! OS-specific host pressure sampling and process containment backends (`INV-01`, `PLATFORM_CAPABILITIES`).

pub mod fallback;
#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
pub use macos::{DarwinProcessTree, spawn_after_attachment};
#[cfg(target_os = "windows")]
pub mod windows;

use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;
use tinycorgi_protocol::{ContainmentHandle, LeaseId, PlatformCapabilities};
use tokio::process::{Child, ChildStderr, ChildStdout};

use crate::scheduler::HostPressureSample;

/// Errors raised by OS pressure probing, contained spawning, or orphan reaping.
#[derive(Debug, Error)]
pub enum PlatformError {
    /// Child process creation or pipe synchronization failed.
    #[error("failed to spawn contained child process: {0}")]
    SpawnFailed(String),
    /// Assigning kernel cgroup/job limits failed prior to executing the workload.
    #[error("failed to establish containment handle: {0}")]
    ContainmentSetupFailed(String),
    /// Process identity check failed (`PID` was reused since lease creation).
    #[error(
        "refused signal due to process start-time mismatch (expected {expected}, got {actual})"
    )]
    HandleMismatch {
        /// Original recorded process start timestamp.
        expected: u64,
        /// Current observed process start timestamp for the same PID.
        actual: u64,
    },
    /// Terminating a containment handle failed.
    #[error("failed to terminate containment handle: {0}")]
    TerminateFailed(String),
    /// Host pressure inspection failed fatally.
    #[error("failed to read host pressure metrics: {0}")]
    PressureProbeFailed(String),
    /// Underlying OS I/O error.
    #[error("platform I/O error: {0}")]
    Io(#[from] io::Error),
}

/// How child standard output and error streams are connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StdioPolicy {
    /// Inherit the parent process's standard input/output/error descriptors.
    #[default]
    Inherit,
    /// Pipe stderr for diagnostics while inheriting stdin and stdout.
    CaptureStderr,
    /// Pipe both output streams for diagnostics while retaining inherited stdin.
    CaptureOutput,
    /// Pipe stdout and stderr for streaming and bounded diagnostic tail capture (`stdin` = null).
    Piped,
}

/// Sanitized child invocation built by CLI/shim/adapters before handing off to [`PlatformBackend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedCommand {
    /// Executable path or name to launch.
    pub program: PathBuf,
    /// Argument list (excluding `argv[0]`).
    pub args: Vec<String>,
    /// Working directory for the workload.
    pub cwd: PathBuf,
    /// Extra or overridden environment variables (e.g. `TINYCORGI_LEASE`, `CARGO_BUILD_JOBS`).
    pub env_overrides: BTreeMap<String, String>,
    /// Standard I/O wiring policy.
    pub stdio: StdioPolicy,
}

/// Kernel/OS containment parameters derived from a granted daemon lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainmentSpec {
    /// Lease identifier used in unit/job naming.
    pub lease_id: LeaseId,
    /// Soft memory throttling threshold (`MemoryHigh`) in megabytes, if applicable.
    pub memory_high_mb: Option<u64>,
    /// Hard memory ceiling (`MemoryMax` / Job limit) in megabytes, if applicable.
    pub memory_max_mb: Option<u64>,
    /// Optional swap limit (`MemorySwapMax`) in megabytes on Linux cgroup v2 (`Some(0)` disables swap spill).
    pub memory_swap_max_mb: Option<u64>,
    /// Scheduling weight (`CPUWeight` on Linux systemd, CPU rate weight on Windows).
    pub cpu_weight: u32,
}

/// Live or final resource consumption and kernel containment event telemetry for a child handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ContainmentStats {
    /// Latest observed current RSS/footprint in megabytes.
    pub current_mb: u64,
    /// Peak observed memory footprint in megabytes (`memory.peak` when supported by kernel).
    pub peak_mb: Option<u64>,
    /// Peak actually read from cgroup v2 `memory.peak`, without a sampled or synthetic fallback.
    pub cgroup_peak_mb: Option<u64>,
    /// Count of kernel cgroup `oom_kill` events recorded for the scope.
    pub cgroup_oom_kills: u64,
    /// Count of kernel cgroup `memory.events` `high` throttle events.
    pub cgroup_memory_high_events: u64,
    /// Time spent stopping the Linux sampler and collecting its final snapshot.
    pub cgroup_stats_finish: Option<std::time::Duration>,
    /// Linux systemd OOM fallback including any failed-unit reset, when attempted.
    pub systemd_oom_check: Option<std::time::Duration>,
    /// Whether Win32 Job Object emitted `JOB_OBJECT_MSG_JOB_MEMORY_LIMIT`.
    pub win32_job_memory_limit_hit: bool,
    /// Latest sampled Linux scope CPU usage, throttling count and throttled microseconds.
    pub scope_cpu: Option<(u64, Option<u64>, Option<u64>)>,
    /// Latest Win32 Job Object CPU sample as the monotonic time and total user/kernel microseconds.
    pub win32_job_cpu_sample: Option<(std::time::Instant, u64)>,
}

/// Normalized exit result of a contained child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitStatusSummary {
    /// Numeric exit code when exited normally (`None` if killed by signal).
    pub exit_code: Option<i32>,
    /// Terminating POSIX signal number when killed by signal.
    pub signal: Option<i32>,
    /// Human-readable signal name (e.g. `"SIGKILL"`, `"SIGTERM"`).
    pub signal_name: Option<String>,
    /// `true` if kernel OOM enforcement terminated the child/scope.
    pub oom_killed: bool,
}

impl ExitStatusSummary {
    /// Builds an [`ExitStatusSummary`] from a completed OS [`ExitStatus`] and containment telemetry.
    #[must_use]
    pub fn from_exit_status(status: ExitStatus, telemetry: ContainmentStats) -> Self {
        let exit_code = status.code();
        #[cfg(unix)]
        let signal = std::os::unix::process::ExitStatusExt::signal(&status);
        #[cfg(not(unix))]
        let signal: Option<i32> = None;

        let signal_name = signal.map(format_signal_name);
        let oom_killed = telemetry.cgroup_oom_kills > 0 || telemetry.win32_job_memory_limit_hit;
        Self {
            exit_code,
            signal,
            signal_name,
            oom_killed,
        }
    }
}

#[cfg(unix)]
fn format_signal_name(sig: i32) -> String {
    match sig {
        libc::SIGKILL => "SIGKILL".to_string(),
        libc::SIGTERM => "SIGTERM".to_string(),
        libc::SIGINT => "SIGINT".to_string(),
        libc::SIGSEGV => "SIGSEGV".to_string(),
        libc::SIGABRT => "SIGABRT".to_string(),
        libc::SIGBUS => "SIGBUS".to_string(),
        other => format!("SIG{other}"),
    }
}

#[cfg(not(unix))]
fn format_signal_name(sig: i32) -> String {
    format!("SIG{sig}")
}

/// Non-blocking reader handle for reading live containment telemetry while another branch awaits exit.
pub trait StatsReader: Send + Sync {
    /// Returns the latest containment metrics without performing blocking syscalls in async context.
    fn snapshot(&self) -> ContainmentStats;
}

/// Lifecycle control for an active telemetry monitor attached to a contained child.
#[async_trait]
pub trait StatsTracker: StatsReader {
    /// Stops background tracking (if any) and returns the final observed statistics.
    async fn finish(&mut self) -> ContainmentStats;
}

/// Handle to a spawned, contained child process managed by a [`PlatformBackend`].
pub struct ContainedChild {
    child: Child,
    handle: ContainmentHandle,
    tracker: Box<dyn StatsTracker>,
    stats_reader: Arc<dyn StatsReader>,
    #[cfg(target_os = "macos")]
    darwin_tree: Option<Arc<DarwinProcessTree>>,
}

impl ContainedChild {
    /// Wraps a spawned [`Child`], its registered [`ContainmentHandle`], and telemetry tracker.
    #[must_use]
    pub fn new(
        child: Child,
        handle: ContainmentHandle,
        tracker: Box<dyn StatsTracker>,
        stats_reader: Arc<dyn StatsReader>,
    ) -> Self {
        Self {
            child,
            handle,
            tracker,
            stats_reader,
            #[cfg(target_os = "macos")]
            darwin_tree: None,
        }
    }

    /// Returns the OS containment handle suitable for [`tinycorgi_protocol::ClientMsg::Attached`].
    #[must_use]
    pub const fn handle(&self) -> &ContainmentHandle {
        &self.handle
    }

    /// Returns the root OS PID of the contained child if it has not yet been reaped.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// Takes ownership of the child's stdout stream when it was piped.
    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    /// Takes ownership of the child's stderr stream when it was piped.
    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    /// Returns a cloneable non-blocking telemetry reader for periodic heartbeats during `select!`.
    #[must_use]
    pub fn stats_reader(&self) -> Arc<dyn StatsReader> {
        Arc::clone(&self.stats_reader)
    }

    /// Reads the latest telemetry snapshot without waiting for child exit.
    #[must_use]
    pub fn stats(&self) -> ContainmentStats {
        self.stats_reader.snapshot()
    }

    /// Awaits the root process without shutting down telemetry for any surviving descendants.
    pub async fn wait_for_exit(&mut self) -> Result<ExitStatus, PlatformError> {
        Ok(self.child.wait().await?)
    }

    /// Stops the containment and reaps the root before returning its exit status.
    pub async fn terminate_and_wait(
        &mut self,
        backend: &dyn PlatformBackend,
        grace: Duration,
    ) -> Result<ExitStatus, PlatformError> {
        #[cfg(target_os = "macos")]
        if matches!(self.handle, ContainmentHandle::ProcessGroup { .. }) {
            return fallback::terminate_process_group_child(self, grace).await;
        }
        backend.terminate_handle(&self.handle, grace).await?;
        self.wait_for_exit().await
    }

    /// Finalizes telemetry after the root has exited and the backend has cleaned the containment.
    pub async fn finish(
        &mut self,
        exit_status: ExitStatus,
    ) -> (ExitStatusSummary, ContainmentStats) {
        let telemetry = self.tracker.finish().await;
        (
            ExitStatusSummary::from_exit_status(exit_status, telemetry),
            telemetry,
        )
    }

    /// Awaits root termination, stops telemetry tracking, and returns exit status plus final stats.
    pub async fn wait(&mut self) -> Result<(ExitStatusSummary, ContainmentStats), PlatformError> {
        let exit_status = self.wait_for_exit().await?;
        Ok(self.finish(exit_status).await)
    }
}

/// Platform abstraction implemented for Linux cgroups v2, Windows Job Objects, macOS, and fallback POSIX.
#[async_trait]
pub trait PlatformBackend: Send + Sync {
    /// Probes supported OS containment capabilities honestly without silently overclaiming.
    async fn probe_capabilities(&self) -> PlatformCapabilities;

    /// Collects a non-blocking snapshot of host memory availability and OS pressure signals.
    ///
    /// On Linux the sample is bounded by the tightest applicable ancestor cgroup v2
    /// `memory.max` and its remaining headroom.
    async fn sample_host_pressure(&self) -> Result<HostPressureSample, PlatformError>;

    /// Spawns `cmd` isolated under OS containment limits specified in `spec`.
    async fn spawn_contained(
        &self,
        cmd: PreparedCommand,
        spec: ContainmentSpec,
    ) -> Result<ContainedChild, PlatformError>;

    /// Spawns `cmd` contained with `raw_arg` appended verbatim to the child command line.
    ///
    /// Windows `.cmd`/`.bat` shims use this to pass one already-quoted `/s /c` operand to
    /// `cmd.exe` without the platform argument encoder re-quoting it. Backends that cannot
    /// honor a raw command line fail closed instead of launching a different command.
    async fn spawn_contained_with_raw_arg(
        &self,
        _cmd: PreparedCommand,
        _spec: ContainmentSpec,
        _raw_arg: String,
    ) -> Result<ContainedChild, PlatformError> {
        Err(PlatformError::SpawnFailed(
            "verbatim command-line arguments are only supported on Windows".to_string(),
        ))
    }

    /// Terminates `handle` and waits for its containment to empty. Zero grace skips the graceful signal.
    async fn terminate_handle(
        &self,
        handle: &ContainmentHandle,
        grace: Duration,
    ) -> Result<(), PlatformError>;

    /// Performs a best-effort scan for active containment handles surviving a daemon restart.
    async fn discover_active_handles(&self) -> Vec<ContainmentHandle>;

    /// Scans for active containment handles, propagating failures on backends that support discovery.
    /// Backends that rely on client reannouncement or kernel cleanup return their usual snapshot.
    async fn discover_active_handles_checked(
        &self,
    ) -> Result<Vec<ContainmentHandle>, PlatformError> {
        Ok(self.discover_active_handles().await)
    }
}

/// Reads the OS start-time identity for a process that still exists.
#[must_use]
pub fn process_start_time(pid: u32) -> Option<u64> {
    let started = fallback::read_process_start_time(pid);
    (started != 0).then_some(started)
}

/// Selects the primary [`PlatformBackend`] implementation for the current compile target OS.
#[must_use]
pub fn current_backend() -> Box<dyn PlatformBackend> {
    #[cfg(target_os = "linux")]
    let backend = linux::LinuxBackend::new();
    #[cfg(target_os = "windows")]
    let backend = windows::WindowsBackend::new();
    #[cfg(target_os = "macos")]
    let backend = macos::MacOsBackend::default();
    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
    let backend = fallback::FallbackBackend::new();
    Box::new(backend)
}
