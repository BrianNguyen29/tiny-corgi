//! `tinycorgi doctor`: read-only platform diagnostics for `S1.4` (Phase `A1.1`–`A1.3`).
//!
//! The default command only inspects the host: it never writes configuration, never touches the
//! history store, never starts the daemon, and never executes a binary it discovers on `PATH`. The
//! optional `--smoke` mode uses isolated temporary state to verify daemon, lease, workload, and
//! cleanup lifecycle. The default network-ish action is one time-bounded, peer-verified
//! `QueryStatus` probe against the local IPC endpoint (`A1.3`).
//!
//! Host measurements come from the same [`tinycorgi_core::platform::PlatformBackend`] probe the
//! daemon uses, so `tinycorgi preset` (`A2`) can reuse [`sample_resources`] instead of duplicating
//! OS pressure APIs.

mod host_probe;
mod report;
mod smoke;

use report::{
    benchmark_to_json, readiness_to_json, render_benchmark_text, render_readiness_text,
    render_text, report_to_json,
};

use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;
use serde_json::Value;
use tinycorgi_core::ipc::{IpcError, connect_local_verified, send_and_recv};
use tinycorgi_core::platform::current_backend;
use tinycorgi_core::scheduler::HostPressureSample;
use tinycorgi_protocol::{
    CapabilityLevel, ClientMsg, DaemonMsg, HostConfig, HostStatusSnapshot, PlatformCapabilities,
    protocol_version,
};

use self::host_probe::{
    CgroupLimits, CgroupV2Report, OPTIONAL_CONTROLLERS, REQUIRED_CONTROLLERS, SwapUsage,
};

/// Upper bound for the single daemon liveness probe (`A1.3`).
const IPC_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// Directory (relative to `$HOME`) where per-runner shims are installed.
const SHIM_DIR_NAME: &str = "shims";
/// Delegation drop-in that grants `systemd --user` the controllers `L3` needs.
const DELEGATE_CONF_FIX: &str = "sudo install -d -m 0755 /etc/systemd/system/user@.service.d && \
printf '[Service]\\nDelegate=cpu cpuset io memory pids\\n' | \
sudo tee /etc/systemd/system/user@.service.d/delegate.conf && sudo systemctl daemon-reload";
/// WSL2 switch that makes `systemd --user` (and therefore cgroup delegation) available.
const WSL_SYSTEMD_FIX: &str = "printf '[boot]\\nsystemd=true\\n' | sudo tee -a /etc/wsl.conf && \
wsl.exe --shutdown";

/// Arguments for the read-only environment diagnostic.
#[derive(Debug, Args)]
#[allow(clippy::struct_excessive_bools)]
pub struct DoctorArgs {
    /// Emit the versioned machine-readable report instead of the human-readable one.
    #[arg(long)]
    json: bool,
    /// Inspect this host policy file instead of the default `config.toml` lookup.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Inspect this daemon IPC endpoint instead of `$TINYCORGI_SOCKET`/the platform default.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Emit a concise host execution-readiness report (text, or JSON with `--json`).
    #[arg(long, conflicts_with = "benchmark")]
    readiness: bool,
    /// Emit a P5e benchmark eligibility and preflight report (text, or JSON with `--json`).
    #[arg(long, conflicts_with = "readiness")]
    benchmark: bool,
    /// Verify a temporary daemon, managed workload and cleanup.
    #[arg(long, conflicts_with_all = ["readiness", "benchmark", "socket", "config"])]
    smoke: bool,
}

/// Runs the diagnostic and prints it, returning a process exit code.
///
/// A degraded host is still a successful diagnostic run: the exit code only reflects whether the
/// report itself could be produced (for example an unreadable `--config` file).
pub async fn execute(args: DoctorArgs) -> anyhow::Result<i32> {
    if args.smoke {
        let smoke = smoke::run().await;
        if args.json {
            println!("{}", serde_json::to_string_pretty(&smoke.to_json())?);
        } else {
            print!("{}", smoke.to_text());
        }
        return Ok(if smoke.passed() { 0 } else { 3 });
    }
    if args.readiness {
        let report = build_report(&args).await?;
        let readiness = ReadinessReport::from_report(&report);
        if args.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&readiness_to_json(&readiness))?
            );
        } else {
            print!("{}", render_readiness_text(&readiness));
        }
        return Ok(0);
    }
    if args.benchmark {
        let report = build_report(&args).await?;
        let benchmark = BenchmarkReport::from_report(&report);
        if args.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&benchmark_to_json(&benchmark))?
            );
        } else {
            print!("{}", render_benchmark_text(&benchmark));
        }
        return Ok(0);
    }
    if args.json {
        println!("{}", serde_json::to_string_pretty(&inspect(&args).await?)?);
    } else {
        print!("{}", render_text(&build_report(&args).await?));
    }
    Ok(0)
}

/// Builds the versioned `--json` report for `A2`/MCP consumers.
pub(super) async fn inspect(args: &DoctorArgs) -> anyhow::Result<Value> {
    Ok(report_to_json(&build_report(args).await?))
}

/// Host resource measurements shared by `tinycorgi doctor` and `tinycorgi preset` (`A2`).
///
/// `effective_*` fields are the physical measurements clamped to any finite cgroup v2 limit on the
/// current process hierarchy, so downstream worker/RAM budgeting never over-commits a container.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct DoctorResources {
    /// Logical CPU count reported by the OS.
    pub logical_cores: u32,
    /// Effective total memory in megabytes (`min(physical, cgroup memory.max)`).
    pub effective_memory_total_mb: u64,
    /// Effective available memory in megabytes (`min(MemAvailable, cgroup headroom)`).
    pub effective_memory_available_mb: u64,
    /// Remaining space before cgroup reclaim from a finite `memory.high` threshold.
    pub memory_high_headroom_mb: Option<u64>,
    /// Effective CPU budget in cores when a finite `cpu.max` quota exists.
    pub effective_cpu_cores: Option<f64>,
    /// Windows commit charge percentage, when the platform reports it.
    pub windows_commit_pct: Option<u8>,
}

/// Samples host resources through the shared platform backend for `tinycorgi preset`.
pub(super) async fn sample_resources() -> anyhow::Result<DoctorResources> {
    let snapshot = sample_host_snapshot().await?;
    Ok(DoctorResources {
        logical_cores: snapshot.physical_cores,
        effective_memory_total_mb: snapshot.effective_total_mb,
        effective_memory_available_mb: snapshot.effective_available_mb,
        memory_high_headroom_mb: snapshot.cgroup_limits.memory_high_headroom_mb,
        effective_cpu_cores: snapshot.effective_cpu_cores,
        windows_commit_pct: snapshot.pressure.windows_commit_pct,
    })
}

/// Waits for the daemon-independent part of the report.
async fn sample_host_snapshot() -> anyhow::Result<HostSnapshot> {
    let pressure = current_backend()
        .sample_host_pressure()
        .await
        .map_err(|error| anyhow::anyhow!("host pressure probe failed: {error}"))?;
    Ok(HostSnapshot::new(pressure))
}

/// Physical and cgroup-clamped host measurements plus optional OS swap/commit telemetry.
#[derive(Debug, Clone, PartialEq)]
struct HostSnapshot {
    physical_total_mb: u64,
    physical_available_mb: u64,
    physical_cores: u32,
    effective_total_mb: u64,
    effective_available_mb: u64,
    effective_cpu_cores: Option<f64>,
    pressure: HostPressureSample,
    swap: Option<SwapUsage>,
    cgroup_limits: CgroupLimits,
}

impl HostSnapshot {
    fn new(pressure: HostPressureSample) -> Self {
        #[cfg(target_os = "linux")]
        let (physical_total_mb, physical_available_mb) = {
            let meminfo = std::fs::read_to_string("/proc/meminfo").ok();
            physical_memory_baseline(&pressure, meminfo.as_deref())
        };
        #[cfg(not(target_os = "linux"))]
        let (physical_total_mb, physical_available_mb) =
            (pressure.mem_total_mb, pressure.mem_available_mb);
        let snapshot = Self {
            physical_total_mb,
            physical_available_mb,
            physical_cores: pressure.logical_cores,
            effective_total_mb: pressure.mem_total_mb,
            effective_available_mb: pressure.mem_available_mb,
            effective_cpu_cores: None,
            pressure,
            swap: read_swap_usage(),
            cgroup_limits: CgroupLimits::default(),
        };
        #[cfg(target_os = "linux")]
        let snapshot = snapshot.clamp_to_cgroup();
        snapshot
    }

    /// Shrinks the physical numbers to the tightest finite cgroup limit above this process.
    #[cfg(target_os = "linux")]
    fn clamp_to_cgroup(mut self) -> Self {
        let Some(limits) = current_cgroup_limits() else {
            return self;
        };
        if let Some(max_mb) = limits.memory_max_mb {
            self.effective_total_mb = self.effective_total_mb.min(max_mb);
            self.effective_available_mb = self.effective_available_mb.min(max_mb);
        }
        if let Some(headroom_mb) = limits.memory_headroom_mb {
            self.effective_available_mb = self.effective_available_mb.min(headroom_mb);
        }
        if let Some(cores) = limits.cpu_quota_cores {
            self.effective_cpu_cores = Some(cores.min(f64::from(self.physical_cores.max(1))));
        }
        self.cgroup_limits = limits;
        self
    }
}

/// Keeps raw physical memory distinct from the cgroup-bounded Linux pressure sample.
#[cfg(target_os = "linux")]
fn physical_memory_baseline(pressure: &HostPressureSample, meminfo: Option<&str>) -> (u64, u64) {
    meminfo
        .and_then(tinycorgi_core::platform::linux::parse_meminfo_mb)
        .unwrap_or((pressure.mem_total_mb, pressure.mem_available_mb))
}

#[cfg(target_os = "linux")]
fn current_cgroup_limits() -> Option<CgroupLimits> {
    let raw = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let group = host_probe::parse_self_cgroup_path(&raw)?;
    Some(host_probe::effective_cgroup_limits(
        Path::new(host_probe::CGROUP_MOUNT_ROOT),
        &group,
    ))
}

#[cfg(target_os = "linux")]
fn read_swap_usage() -> Option<SwapUsage> {
    host_probe::read_swap_usage()
}

#[cfg(not(target_os = "linux"))]
fn read_swap_usage() -> Option<SwapUsage> {
    None
}

/// Host budget limits derived from the validated [`HostConfig`] (`ADR-008`: never raised by repos).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BudgetReport {
    safety_reserve_mb: u64,
    max_managed_memory_pct: u8,
    max_managed_pool_mb: u64,
    worker_cap: u32,
    unknown_job_mb: u64,
}

impl BudgetReport {
    fn from_config(cfg: &HostConfig, effective_total_mb: u64) -> Self {
        Self {
            safety_reserve_mb: cfg.host.memory_reserve_mb,
            max_managed_memory_pct: cfg.host.max_managed_memory_pct,
            max_managed_pool_mb: effective_total_mb
                .saturating_mul(u64::from(cfg.host.max_managed_memory_pct))
                / 100,
            worker_cap: cfg.host.default_max_workers,
            unknown_job_mb: cfg.host.unknown_job_mb,
        }
    }
}

/// Filesystem class of the current working directory.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkspaceReport {
    cwd: String,
    /// Windows drive mount (`/mnt/<letter>`) when the workspace sits on DrvFs/9P inside WSL2.
    windows_mount: Option<String>,
}

impl WorkspaceReport {
    fn current(is_wsl: bool) -> Self {
        let cwd = std::env::current_dir().ok();
        let windows_mount = if is_wsl {
            cwd.as_deref().and_then(host_probe::wsl_windows_mount)
        } else {
            None
        };
        Self {
            cwd: cwd.map_or_else(|| ".".to_string(), |path| path.display().to_string()),
            windows_mount,
        }
    }

    fn is_windows_mount(&self) -> bool {
        self.windows_mount.is_some()
    }
}

/// Semantic class of an IPC probe outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IpcStatus {
    /// The daemon answered a `QueryStatus` request over a peer-verified local transport.
    Reachable,
    /// No endpoint exists at the resolved path (the daemon is simply not running).
    Missing,
    /// An endpoint exists or was attempted but could not be used.
    Unavailable,
}

impl IpcStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Reachable => "reachable",
            Self::Missing => "missing",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Daemon state observed by the single bounded probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DaemonSummary {
    headroom_mb: u64,
    pressure_throttled: bool,
    running: usize,
    queued: usize,
    locks: usize,
}

/// Result of the read-only IPC liveness probe.
#[derive(Debug, Clone, PartialEq, Eq)]
struct IpcReport {
    transport: &'static str,
    endpoint: String,
    status: IpcStatus,
    detail: String,
    transport_verified: bool,
    daemon: Option<DaemonSummary>,
}

/// Runner discovered on `PATH` without executing it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RunnerReport {
    name: String,
    kind: &'static str,
    path: Option<String>,
}

/// PATH shim installation state for the runners `tinycorgi` intercepts.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ShimsReport {
    directory: Option<String>,
    directory_exists: bool,
    on_path: bool,
    first_in_path: bool,
    active_shims: usize,
    runners: Vec<RunnerReport>,
}

/// Severity of one diagnostic check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CheckStatus {
    Ok,
    Warn,
    Fail,
}

impl CheckStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }
}

/// One diagnostic finding with an optional copy-pasteable remedy.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Check {
    id: &'static str,
    status: CheckStatus,
    summary: String,
    fix: Option<String>,
}

impl Check {
    fn new(id: &'static str, status: CheckStatus, summary: impl Into<String>) -> Self {
        Self {
            id,
            status,
            summary: summary.into(),
            fix: None,
        }
    }

    fn with_fix(mut self, fix: impl Into<String>) -> Self {
        self.fix = Some(fix.into());
        self
    }
}

/// Fully assembled diagnostic report (converted to JSON or text at the edges).
#[derive(Debug, Clone)]
struct DoctorReport {
    tool_version: &'static str,
    protocol_version: u16,
    status: &'static str,
    platform: PlatformReport,
    host: HostReport,
    cgroup: Option<CgroupV2Report>,
    workspace: WorkspaceReport,
    ipc: IpcReport,
    shims: ShimsReport,
    checks: Vec<Check>,
}

#[derive(Debug, Clone)]
struct PlatformReport {
    os_name: String,
    kernel: Option<String>,
    architecture: String,
    is_wsl: bool,
    capabilities: PlatformCapabilities,
}

#[derive(Debug, Clone)]
struct HostReport {
    snapshot: HostSnapshot,
    budget: BudgetReport,
}

/// Minimum effective logical CPU cores required by the P5e pilot protocol.
const P5E_MIN_EFFECTIVE_CORES: u32 = 8;

/// Effective host resources derived from the measured doctor snapshot.
#[derive(Debug, Clone, PartialEq)]
struct EffectiveResources {
    /// Whether the host probe produced any real measurement.
    measured: bool,
    /// Logical CPU count reported by the OS, when measured.
    logical_cores: Option<u32>,
    /// Physical cores clamped by any finite cgroup CPU quota.
    effective_cpu_cores: Option<f64>,
    /// Finite `cpu.max` quota in cores, when present.
    cpu_quota_cores: Option<f64>,
    /// Whether effective memory is below physical memory because of cgroup limits.
    cgroup_limited: bool,
    /// Effective total memory in megabytes, when measured.
    total_memory_mb: Option<u64>,
    /// Effective available memory in megabytes, when measured.
    available_memory_mb: Option<u64>,
    /// Tightest finite cgroup `memory.max` in megabytes.
    memory_max_mb: Option<u64>,
    /// Tightest finite cgroup `memory.high` in megabytes.
    memory_high_mb: Option<u64>,
    /// Remaining headroom before `memory.high` reclaim.
    memory_high_headroom_mb: Option<u64>,
    /// Configured maximum managed memory pool in megabytes.
    max_managed_pool_mb: Option<u64>,
    /// Configured memory safety reserve in megabytes.
    safety_reserve_mb: u64,
    /// Configured maximum workers per job.
    worker_cap: u32,
    /// Configured prior reservation for unknown jobs in megabytes.
    unknown_job_mb: u64,
}

impl EffectiveResources {
    fn from_report(report: &DoctorReport) -> Self {
        let snapshot = &report.host.snapshot;
        let measured = snapshot.effective_total_mb > 0;
        let effective_cpu_cores = measured.then(|| {
            snapshot
                .effective_cpu_cores
                .unwrap_or_else(|| f64::from(snapshot.physical_cores.max(1)))
        });
        Self {
            measured,
            logical_cores: measured.then_some(snapshot.physical_cores),
            effective_cpu_cores,
            cpu_quota_cores: snapshot.effective_cpu_cores,
            cgroup_limited: measured && snapshot.effective_total_mb < snapshot.physical_total_mb,
            total_memory_mb: measured.then_some(snapshot.effective_total_mb),
            available_memory_mb: measured.then_some(snapshot.effective_available_mb),
            memory_max_mb: snapshot.cgroup_limits.memory_max_mb,
            memory_high_mb: snapshot.cgroup_limits.memory_high_mb,
            memory_high_headroom_mb: snapshot.cgroup_limits.memory_high_headroom_mb,
            max_managed_pool_mb: measured.then_some(report.host.budget.max_managed_pool_mb),
            safety_reserve_mb: report.host.budget.safety_reserve_mb,
            worker_cap: report.host.budget.worker_cap,
            unknown_job_mb: report.host.budget.unknown_job_mb,
        }
    }
}

/// Observed environment, containment level, and cgroup delegation state.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EnvironmentSummary {
    /// OS name reported by the platform backend.
    os_name: String,
    /// OS family string used by capability classification.
    os_family: String,
    /// Whether the guest is WSL2.
    is_wsl: bool,
    /// Human-readable capability level.
    capability_level: String,
    /// Whether kernel-enforced L3 containment is available.
    l3_contain: bool,
    /// Whether the unified cgroup v2 hierarchy is mounted, when observed.
    cgroup_v2_mounted: Option<bool>,
    /// Whether memory, cpu, and pids controllers are delegated, when observed.
    required_controllers_delegated: Option<bool>,
    /// Whether a systemd user manager delegation path is active, when observed.
    systemd_user_active: Option<bool>,
    /// Delegated systemd user manager cgroup path, when observed.
    systemd_delegation_path: Option<String>,
    /// Whether CPU PSI is readable, when observed.
    cpu_psi_readable: Option<bool>,
    /// Windows drive mount containing the workspace on WSL2, if any.
    workspace_windows_mount: Option<String>,
}

impl EnvironmentSummary {
    fn from_report(report: &DoctorReport) -> Self {
        let capabilities = &report.platform.capabilities;
        let cgroup = report.cgroup.as_ref();
        let cgroup_v2_mounted = cgroup.map(|item| item.mounted);
        let required_controllers_delegated = cgroup.map(|item| {
            REQUIRED_CONTROLLERS.iter().all(|name| {
                item.available_controllers
                    .iter()
                    .any(|available| available == name)
            })
        });
        let systemd_user_active =
            cgroup.map(|item| item.pid1_is_systemd && item.delegation_path.is_some());
        let cpu_psi_readable = cgroup.map(|item| item.psi_cpu).or_else(|| {
            matches!(capabilities.os_family.as_str(), "linux" | "wsl2")
                .then_some(capabilities.has_psi_pressure)
        });
        Self {
            os_name: report.platform.os_name.clone(),
            os_family: capabilities.os_family.clone(),
            is_wsl: report.platform.is_wsl,
            capability_level: capabilities.level.to_string(),
            l3_contain: capabilities.level == CapabilityLevel::L3Contain,
            cgroup_v2_mounted,
            required_controllers_delegated,
            systemd_user_active,
            systemd_delegation_path: cgroup.and_then(|item| item.delegation_path.clone()),
            cpu_psi_readable,
            workspace_windows_mount: report.workspace.windows_mount.clone(),
        }
    }
}

/// Observed host pressure and available-memory margin.
#[derive(Debug, Clone, PartialEq)]
struct PressureSummary {
    /// Coarse pressure state: `open`, `throttled`, `unavailable`, or `unknown`.
    state: &'static str,
    /// Whether the pressure check reports high pressure, when measured.
    throttled: Option<bool>,
    /// Effective available memory in megabytes, when measured.
    available_mb: Option<u64>,
    /// Configured safety reserve in megabytes.
    safety_reserve_mb: u64,
    /// Available memory above the safety reserve, when measured.
    available_above_reserve_mb: Option<u64>,
    /// Whether availability is below the safety reserve, when measured.
    below_reserve: Option<bool>,
    /// Linux PSI memory some avg10 percentage, when readable.
    psi_memory_some_avg10: Option<f64>,
    /// Linux PSI memory full avg10 percentage, when readable.
    psi_memory_full_avg10: Option<f64>,
    /// Windows commit charge percentage, when reported.
    windows_commit_pct: Option<u8>,
    /// macOS pressure level, when reported.
    mac_pressure_level: Option<u8>,
    /// Remaining headroom before cgroup `memory.high` reclaim.
    cgroup_memory_high_headroom_mb: Option<u64>,
}

impl PressureSummary {
    fn from_report(report: &DoctorReport, effective: &EffectiveResources) -> Self {
        let snapshot = &report.host.snapshot;
        let reserve = report.host.budget.safety_reserve_mb;
        let pressure_check = report
            .checks
            .iter()
            .find(|item| item.id == "host_pressure")
            .map(|item| item.status);
        let throttled = if effective.measured {
            Some(match pressure_check {
                Some(CheckStatus::Ok) => false,
                Some(CheckStatus::Warn | CheckStatus::Fail) => true,
                None => snapshot.effective_available_mb < reserve,
            })
        } else {
            None
        };
        let state = match (effective.measured, throttled) {
            (false, _) => "unavailable",
            (true, Some(true)) => "throttled",
            (true, Some(false)) => "open",
            (true, None) => "unknown",
        };
        let available_above_reserve_mb = effective
            .available_memory_mb
            .map(|available| available.saturating_sub(reserve));
        Self {
            state,
            throttled,
            available_mb: effective.available_memory_mb,
            safety_reserve_mb: reserve,
            available_above_reserve_mb,
            below_reserve: effective
                .available_memory_mb
                .map(|available| available < reserve),
            psi_memory_some_avg10: snapshot.pressure.psi_memory_some_avg10,
            psi_memory_full_avg10: snapshot.pressure.psi_memory_full_avg10,
            windows_commit_pct: snapshot.pressure.windows_commit_pct,
            mac_pressure_level: snapshot.pressure.mac_pressure_level,
            cgroup_memory_high_headroom_mb: snapshot.cgroup_limits.memory_high_headroom_mb,
        }
    }
}

/// State of one P5e preflight condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreflightState {
    /// Observed condition passed.
    Pass,
    /// Observed condition failed; the host is ineligible.
    Fail,
    /// Condition requires a live or calibration action not performed by doctor.
    Pending,
}

impl PreflightState {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Pending => "pending",
        }
    }
}

/// One observable or pending P5e benchmark preflight step.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PreflightStep {
    /// Stable check identifier.
    id: &'static str,
    /// Observed or pending state.
    state: PreflightState,
    /// Observation or action description.
    detail: String,
}

/// P5e benchmark eligibility derived only from observed measurements.
#[derive(Debug, Clone, PartialEq)]
struct P5eEligibility {
    /// Aggregated eligibility: `eligible`, `ineligible`, or `pending`.
    status: &'static str,
    /// Required minimum effective CPU cores.
    min_effective_cores: u32,
    /// Observed effective CPU cores, when measured.
    effective_cores: Option<f64>,
    /// Observed disqualifiers.
    reasons: Vec<String>,
    /// Preflight identifiers that still require live verification.
    pending: Vec<&'static str>,
    /// Full observed and pending preflight checklist.
    preflight: Vec<PreflightStep>,
}

fn push_p5e_step(
    preflight: &mut Vec<PreflightStep>,
    reasons: &mut Vec<String>,
    id: &'static str,
    state: PreflightState,
    detail: String,
) {
    if state == PreflightState::Fail {
        reasons.push(detail.clone());
    }
    preflight.push(PreflightStep { id, state, detail });
}

fn p5e_status(steps: &[PreflightStep]) -> &'static str {
    if steps.iter().any(|step| step.state == PreflightState::Fail) {
        "ineligible"
    } else if steps
        .iter()
        .any(|step| step.state == PreflightState::Pending)
    {
        "pending"
    } else {
        "eligible"
    }
}

fn push_platform_preflight(
    preflight: &mut Vec<PreflightStep>,
    reasons: &mut Vec<String>,
    environment: &EnvironmentSummary,
) {
    let native_linux = environment.os_family == "linux" && !environment.is_wsl;
    let linux_detail = if environment.is_wsl {
        "WSL2 guest; P5e requires a native Linux host outside WSL2".to_string()
    } else {
        format!("os_family {}", environment.os_family)
    };
    push_p5e_step(
        preflight,
        reasons,
        "linux_outside_wsl2",
        if native_linux {
            PreflightState::Pass
        } else {
            PreflightState::Fail
        },
        linux_detail,
    );
    push_p5e_step(
        preflight,
        reasons,
        "l3_contain",
        if environment.l3_contain {
            PreflightState::Pass
        } else {
            PreflightState::Fail
        },
        format!("capability {}", environment.capability_level),
    );
}

fn push_core_preflight(
    preflight: &mut Vec<PreflightStep>,
    reasons: &mut Vec<String>,
    cores: Option<f64>,
) {
    let (state, detail) = match cores {
        Some(cores) if cores >= f64::from(P5E_MIN_EFFECTIVE_CORES) => (
            PreflightState::Pass,
            format!("{cores:.2} effective CPU cores"),
        ),
        Some(cores) => (
            PreflightState::Fail,
            format!(
                "{cores:.2} effective CPU cores; P5e requires at least {P5E_MIN_EFFECTIVE_CORES}"
            ),
        ),
        None => (
            PreflightState::Pending,
            "host CPU measurement unavailable".to_string(),
        ),
    };
    push_p5e_step(preflight, reasons, "effective_cpu_cores", state, detail);
}

fn push_delegation_preflight(
    preflight: &mut Vec<PreflightStep>,
    reasons: &mut Vec<String>,
    environment: &EnvironmentSummary,
) {
    let (state, detail) = match (
        environment.cgroup_v2_mounted,
        environment.required_controllers_delegated,
    ) {
        (Some(true), Some(true)) => (
            PreflightState::Pass,
            "cgroup v2 mounted with memory, cpu and pids delegated".to_string(),
        ),
        (Some(false), _) => (
            PreflightState::Fail,
            "cgroup v2 unified hierarchy is not mounted".to_string(),
        ),
        (_, Some(false)) => (
            PreflightState::Fail,
            "memory, cpu or pids controller is not delegated".to_string(),
        ),
        _ => (
            PreflightState::Pending,
            "cgroup v2 delegation was not observed".to_string(),
        ),
    };
    push_p5e_step(preflight, reasons, "cgroup_v2_delegation", state, detail);
    let (state, detail) = match environment.systemd_user_active {
        Some(true) => (
            PreflightState::Pass,
            format!(
                "systemd user manager active ({})",
                environment
                    .systemd_delegation_path
                    .as_deref()
                    .unwrap_or("delegation path observed")
            ),
        ),
        Some(false) => (
            PreflightState::Fail,
            "systemd user manager or delegation path is unavailable".to_string(),
        ),
        None => (
            PreflightState::Pending,
            "systemd user manager was not observed".to_string(),
        ),
    };
    push_p5e_step(preflight, reasons, "systemd_user_manager", state, detail);
    let (state, detail) = match environment.cpu_psi_readable {
        Some(true) => (PreflightState::Pass, "CPU PSI readable".to_string()),
        Some(false) => (PreflightState::Fail, "CPU PSI is not readable".to_string()),
        None => (
            PreflightState::Pending,
            "CPU PSI readability was not observed".to_string(),
        ),
    };
    push_p5e_step(preflight, reasons, "cpu_psi", state, detail);
}

fn push_pending_preflight(preflight: &mut Vec<PreflightStep>) {
    for (id, detail) in [
        (
            "cpu_affinity_cpuset_ancestor_quota",
            "live preflight must verify CPU affinity, cpuset and ancestor quota for the benchmark account",
        ),
        (
            "writable_delegation_scope_create",
            "live preflight must create a temporary `systemd-run --user --scope` with MemoryMax; doctor is read-only",
        ),
        (
            "representable_memory_ceiling",
            "P5e calibration must confirm a representable grant/bound RAM ceiling on the target host",
        ),
    ] {
        preflight.push(PreflightStep {
            id,
            state: PreflightState::Pending,
            detail: detail.to_string(),
        });
    }
}

impl P5eEligibility {
    fn from_observation(effective: &EffectiveResources, environment: &EnvironmentSummary) -> Self {
        let mut preflight = Vec::new();
        let mut reasons = Vec::new();
        push_platform_preflight(&mut preflight, &mut reasons, environment);
        let cores = effective.effective_cpu_cores;
        push_core_preflight(&mut preflight, &mut reasons, cores);
        push_delegation_preflight(&mut preflight, &mut reasons, environment);
        push_pending_preflight(&mut preflight);
        let status = p5e_status(&preflight);
        let pending = preflight
            .iter()
            .filter(|step| step.state == PreflightState::Pending)
            .map(|step| step.id)
            .collect();
        Self {
            status,
            min_effective_cores: P5E_MIN_EFFECTIVE_CORES,
            effective_cores: cores,
            reasons,
            pending,
            preflight,
        }
    }
}

fn readiness_status(effective: &EffectiveResources, checks: &[Check]) -> &'static str {
    if !effective.measured || checks.iter().any(|check| check.status == CheckStatus::Fail) {
        "not_ready"
    } else if checks.iter().any(|check| check.status == CheckStatus::Warn) {
        "degraded"
    } else {
        "ready"
    }
}

/// Concise execution-readiness report derived from the full doctor report.
#[derive(Debug, Clone)]
struct ReadinessReport {
    /// CLI package version.
    tool_version: &'static str,
    /// Wire protocol version.
    protocol_version: u16,
    /// Aggregated readiness: `ready`, `degraded`, or `not_ready`.
    status: &'static str,
    /// Effective host resources.
    effective: EffectiveResources,
    /// Environment and containment observations.
    environment: EnvironmentSummary,
    /// Pressure and safe-headroom observations.
    pressure: PressureSummary,
    /// P5e benchmark eligibility summary.
    p5e: P5eEligibility,
    /// Full diagnostic checks with fixes.
    checks: Vec<Check>,
}

impl ReadinessReport {
    fn from_report(report: &DoctorReport) -> Self {
        let effective = EffectiveResources::from_report(report);
        let environment = EnvironmentSummary::from_report(report);
        let pressure = PressureSummary::from_report(report, &effective);
        let p5e = P5eEligibility::from_observation(&effective, &environment);
        let status = readiness_status(&effective, &report.checks);
        Self {
            tool_version: report.tool_version,
            protocol_version: report.protocol_version,
            status,
            effective,
            environment,
            pressure,
            p5e,
            checks: report.checks.clone(),
        }
    }
}

/// P5e benchmark eligibility report derived from the full doctor report.
#[derive(Debug, Clone)]
struct BenchmarkReport {
    /// CLI package version.
    tool_version: &'static str,
    /// Wire protocol version.
    protocol_version: u16,
    /// Aggregated P5e eligibility status.
    status: &'static str,
    /// Effective host resources.
    effective: EffectiveResources,
    /// Environment and containment observations.
    environment: EnvironmentSummary,
    /// Pressure and safe-headroom observations.
    pressure: PressureSummary,
    /// P5e eligibility and preflight details.
    p5e: P5eEligibility,
}

impl BenchmarkReport {
    fn from_report(report: &DoctorReport) -> Self {
        let effective = EffectiveResources::from_report(report);
        let environment = EnvironmentSummary::from_report(report);
        let pressure = PressureSummary::from_report(report, &effective);
        let p5e = P5eEligibility::from_observation(&effective, &environment);
        let status = p5e.status;
        Self {
            tool_version: report.tool_version,
            protocol_version: report.protocol_version,
            status,
            effective,
            environment,
            pressure,
            p5e,
        }
    }
}

async fn build_report(args: &DoctorArgs) -> anyhow::Result<DoctorReport> {
    let cfg = crate::config::load_host_config(args.config.as_deref())?;
    let socket = crate::config::resolve_socket_path(args.socket.as_deref());
    let capabilities = current_backend().probe_capabilities().await;
    let is_wsl = capabilities.os_family == "wsl2";

    let mut checks = Vec::new();
    let snapshot = match sample_host_snapshot().await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            checks.push(
                Check::new(
                    "host_measurements",
                    CheckStatus::Fail,
                    format!("host memory/CPU measurement failed: {error}"),
                )
                .with_fix(
                    "verify /proc/meminfo (Linux) or Win32 memory status (Windows) is readable, then \
re-run `tinycorgi doctor`",
                ),
            );
            HostSnapshot::unavailable()
        }
    };

    #[cfg(target_os = "linux")]
    let cgroup = Some(host_probe::probe_cgroup_v2());
    #[cfg(not(target_os = "linux"))]
    let cgroup: Option<CgroupV2Report> = None;
    let workspace = WorkspaceReport::current(is_wsl);
    let ipc = probe_ipc(&socket).await;
    let shims = shim_report(&cfg);
    let budget = BudgetReport::from_config(&cfg, snapshot.effective_total_mb);
    #[cfg(target_os = "linux")]
    if cfg.policy.monitor_host_pressure {
        let hold = tinycorgi_core::platform::linux::host_admission_hold(true).await;
        checks.push(Check::new(
            "admission_preflight",
            if hold.is_some() {
                CheckStatus::Warn
            } else {
                CheckStatus::Ok
            },
            hold.unwrap_or("Host meets admission start thresholds")
                .to_owned(),
        ));
    }

    checks.extend(build_checks(
        &capabilities,
        &snapshot,
        cgroup.as_ref(),
        &workspace,
        &ipc,
        &shims,
        &cfg,
    ));

    Ok(DoctorReport {
        tool_version: env!("CARGO_PKG_VERSION"),
        protocol_version: protocol_version(),
        status: overall_status(&checks),
        platform: PlatformReport {
            os_name: std::env::consts::OS.to_string(),
            kernel: kernel_release(),
            architecture: std::env::consts::ARCH.to_string(),
            is_wsl,
            capabilities,
        },
        host: HostReport { snapshot, budget },
        cgroup,
        workspace,
        ipc,
        shims,
        checks,
    })
}

impl HostSnapshot {
    /// Zeroed measurements used when the platform probe fails so a report is still produced.
    fn unavailable() -> Self {
        Self {
            physical_total_mb: 0,
            physical_available_mb: 0,
            physical_cores: 1,
            effective_total_mb: 0,
            effective_available_mb: 0,
            effective_cpu_cores: None,
            pressure: HostPressureSample {
                mem_total_mb: 0,
                mem_available_mb: 0,
                logical_cores: 1,
                psi_memory_some_avg10: None,
                psi_memory_full_avg10: None,
                windows_commit_pct: None,
                mac_pressure_level: None,
            },
            swap: None,
            cgroup_limits: CgroupLimits::default(),
        }
    }
}

/// Kernel release string when the OS exposes one (`/proc/sys/kernel/osrelease` on Linux).
#[cfg(target_os = "linux")]
fn kernel_release() -> Option<String> {
    std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .ok()
        .map(|raw| raw.trim().to_string())
        .filter(|release| !release.is_empty())
}

#[cfg(not(target_os = "linux"))]
fn kernel_release() -> Option<String> {
    None
}

/// Overall report status derived from the individual checks.
fn overall_status(checks: &[Check]) -> &'static str {
    if checks.iter().any(|check| check.status == CheckStatus::Fail) {
        "unsupported"
    } else if checks.iter().any(|check| check.status == CheckStatus::Warn) {
        "degraded"
    } else {
        "ready"
    }
}

fn build_checks(
    capabilities: &PlatformCapabilities,
    host: &HostSnapshot,
    cgroup: Option<&CgroupV2Report>,
    workspace: &WorkspaceReport,
    ipc: &IpcReport,
    shims: &ShimsReport,
    cfg: &HostConfig,
) -> Vec<Check> {
    let mut checks = Vec::new();

    checks.push(capability_check(capabilities));
    if let Some(cgroup) = cgroup {
        checks.extend(cgroup_checks(cgroup, capabilities.os_family == "wsl2"));
    }
    checks.push(host_pressure_check(host, cfg));
    checks.push(workspace_check(workspace));
    checks.push(ipc_check(ipc));
    checks.push(shims_check(shims));
    checks.push(budget_check(host, cfg, workspace));
    checks.push(runners_check(shims));
    checks
}

fn capability_check(capabilities: &PlatformCapabilities) -> Check {
    let level = capabilities.level;
    let summary = format!(
        "{} ({}){}",
        level,
        capabilities.os_family,
        if capabilities.degradation_reasons.is_empty() {
            String::new()
        } else {
            format!(": {}", capabilities.degradation_reasons.join("; "))
        }
    );
    match level {
        CapabilityLevel::L3Contain => Check::new("capability_level", CheckStatus::Ok, summary),
        CapabilityLevel::L2Shape => Check::new("capability_level", CheckStatus::Warn, summary)
            .with_fix(capability_fix(capabilities)),
        CapabilityLevel::L1Supervise | CapabilityLevel::L0Observe => {
            Check::new("capability_level", CheckStatus::Fail, summary)
                .with_fix(capability_fix(capabilities))
        }
    }
}

fn capability_fix(capabilities: &PlatformCapabilities) -> String {
    match capabilities.os_family.as_str() {
        "wsl2" => format!(
            "enable systemd inside WSL2 ({WSL_SYSTEMD_FIX}), then delegate controllers: \
{DELEGATE_CONF_FIX}"
        ),
        "linux" => {
            format!("delegate cgroup v2 controllers to the user session: {DELEGATE_CONF_FIX}")
        }
        "windows" => {
            "run the native Windows build (`tinycorgi.exe doctor`) so Win32 Job Objects can \
enforce `L3 Contain`; WSL2 guests cannot place Windows processes inside a Job Object"
                .to_string()
        }
        other => format!(
            "`L3 Contain` needs Linux cgroup v2 or Windows Job Objects; `{other}` remains at \
`{capabilities_level}` until a kernel-level group memory controller exists",
            capabilities_level = capabilities.level
        ),
    }
}

fn cgroup_checks(cgroup: &CgroupV2Report, is_wsl: bool) -> Vec<Check> {
    let mut checks = cgroup_delegation_checks(cgroup, is_wsl);
    checks.extend(cgroup_kernel_feature_checks(cgroup));
    checks
}

/// Delegation checks: unified hierarchy, `systemd --user`, and the controller sets (`A1.2`).
fn cgroup_delegation_checks(cgroup: &CgroupV2Report, is_wsl: bool) -> Vec<Check> {
    let mut checks = Vec::new();
    let has = |name: &str| cgroup.available_controllers.iter().any(|item| item == name);

    checks.push(if cgroup.mounted {
        Check::new(
            "cgroup_v2_unified",
            CheckStatus::Ok,
            format!(
                "unified hierarchy mounted at {} (process group {})",
                cgroup.mount_root,
                cgroup.current_group.as_deref().unwrap_or("unknown")
            ),
        )
    } else {
        Check::new(
            "cgroup_v2_unified",
            CheckStatus::Fail,
            format!(
                "unified cgroup v2 hierarchy is not mounted at {}",
                cgroup.mount_root
            ),
        )
        .with_fix(
            "boot a kernel with cgroup v2 (`CONFIG_CGROUPS`/`CONFIG_MEMCG`) and mount it with \
`sudo mount -t cgroup2 none /sys/fs/cgroup`",
        )
    });

    checks.push(systemd_user_check(cgroup, is_wsl));

    let missing_required: Vec<&str> = REQUIRED_CONTROLLERS
        .iter()
        .copied()
        .filter(|name| !has(name))
        .collect();
    checks.push(if missing_required.is_empty() {
        Check::new(
            "cgroup_controllers_required",
            CheckStatus::Ok,
            format!(
                "memory, cpu, pids delegated ({})",
                cgroup.delegation_summary()
            ),
        )
    } else {
        Check::new(
            "cgroup_controllers_required",
            CheckStatus::Fail,
            format!(
                "missing required controller(s) {:?} at {} (found: {:?})",
                missing_required,
                cgroup
                    .delegation_path
                    .as_deref()
                    .unwrap_or(cgroup.mount_root.as_str()),
                cgroup.available_controllers
            ),
        )
        .with_fix(DELEGATE_CONF_FIX)
    });

    let missing_optional: Vec<&str> = OPTIONAL_CONTROLLERS
        .iter()
        .copied()
        .filter(|name| !has(name))
        .collect();
    checks.push(if missing_optional.is_empty() {
        Check::new(
            "cgroup_controllers_optional",
            CheckStatus::Ok,
            "io controller delegated (I/O weight shaping available)",
        )
    } else {
        Check::new(
            "cgroup_controllers_optional",
            CheckStatus::Warn,
            format!(
                "optional controller(s) {missing_optional:?} not delegated; CPU/memory containment \
still enforced"
            ),
        )
        .with_fix(DELEGATE_CONF_FIX)
    });

    checks
}

/// Kernel feature checks: `memory.peak`, `cgroup.kill`, effective limits, and PSI.
fn systemd_user_check(cgroup: &CgroupV2Report, is_wsl: bool) -> Check {
    if !cgroup.pid1_is_systemd {
        return Check::new(
            "systemd_user",
            CheckStatus::Fail,
            "PID 1 is not systemd. User transient scopes are unavailable.",
        )
        .with_fix(if is_wsl {
            WSL_SYSTEMD_FIX
        } else {
            "run on a Linux host booted with systemd and a user manager session"
        });
    }
    if let Some(path) = &cgroup.delegation_path {
        Check::new("systemd_user", CheckStatus::Ok, format!("active ({path})"))
    } else {
        Check::new("systemd_user", CheckStatus::Warn, "systemd is running and the user manager cgroup is missing")
            .with_fix("check the user manager with `systemctl --user status` or enable lingering with `loginctl enable-linger $USER`")
    }
}

fn cgroup_kernel_feature_checks(cgroup: &CgroupV2Report) -> Vec<Check> {
    let mut checks = Vec::new();

    checks.push(if cgroup.memory_peak_supported {
        Check::new(
            "cgroup_memory_peak",
            CheckStatus::Ok,
            "memory.peak supported (kernel >= 5.19)",
        )
    } else {
        Check::new(
            "cgroup_memory_peak",
            CheckStatus::Warn,
            "memory.peak unavailable (kernel < 5.19); peak RSS falls back to 500 ms sampling",
        )
        .with_fix(
            "upgrade to kernel 5.19+ for exact `memory.peak` accounting (sampling fallback is still \
correct, just less precise)",
        )
    });

    checks.push(if cgroup.cgroup_kill_supported {
        Check::new(
            "cgroup_kill",
            CheckStatus::Ok,
            "cgroup.kill supported (kernel >= 5.14; atomic tree kill)",
        )
    } else {
        Check::new(
            "cgroup_kill",
            CheckStatus::Warn,
            "cgroup.kill unavailable (kernel < 5.14); cancel escalates through KillUnit/SIGKILL",
        )
        .with_fix("upgrade to kernel 5.14+ so cancellation can kill a whole cgroup atomically")
    });

    checks.push(effective_limits_check(cgroup));

    if cgroup.mounted && !cgroup.psi_memory {
        checks.push(
            Check::new(
                "psi_memory",
                CheckStatus::Warn,
                "/proc/pressure/memory is unreadable; pressure gating falls back to MemAvailable \
slopes",
            )
            .with_fix(
                "enable PSI: add `kernelCommandLine = psi=1` under `[wsl2]` in \
`%UserProfile%\\.wslconfig` (WSL2) or boot with `psi=1` (Linux), then restart the guest",
            ),
        );
    } else if cgroup.psi_memory {
        checks.push(Check::new(
            "psi_memory",
            CheckStatus::Ok,
            format!(
                "/proc/pressure readable (memory {}, cpu {}, io {})",
                yes_no(cgroup.psi_memory),
                yes_no(cgroup.psi_cpu),
                yes_no(cgroup.psi_io)
            ),
        ));
    }

    checks
}

/// Reports the finite cgroup limits the worker/RAM budget is clamped against (`A1.2`).
fn effective_limits_check(cgroup: &CgroupV2Report) -> Check {
    let limits = &cgroup.limits;
    let mut parts = Vec::new();
    if let Some(max_mb) = limits.memory_max_mb {
        parts.push(format!(
            "memory.max {max_mb} MB (from {})",
            limits.memory_source_group.as_deref().unwrap_or("unknown")
        ));
    }
    if let Some(high_mb) = limits.memory_high_mb {
        parts.push(format!("memory.high {high_mb} MB"));
    }
    if let Some(cores) = limits.cpu_quota_cores {
        parts.push(format!("cpu.max {cores:.2} cores"));
    }
    let summary = if parts.is_empty() {
        "no finite cgroup memory/CPU limit above this process".to_string()
    } else {
        parts.join("; ")
    };
    Check::new("cgroup_effective_limits", CheckStatus::Ok, summary)
}

fn host_pressure_check(host: &HostSnapshot, cfg: &HostConfig) -> Check {
    let throttled = host
        .pressure
        .triggers_high_watermark(&cfg.pressure, cfg.host.memory_reserve_mb);
    let summary = format!(
        "{} MB available of {} MB ({} MB safety reserve)",
        host.physical_available_mb, host.physical_total_mb, cfg.host.memory_reserve_mb
    );
    if throttled {
        Check::new(
            "host_pressure",
            CheckStatus::Warn,
            format!("{summary}; host is above the high pressure watermark"),
        )
        .with_fix(
            "close heavy IDE/browser/agent processes or lower `host.memory_reserve_mb` only if the \
host can tolerate it; admission stays closed while pressure is high",
        )
    } else {
        Check::new("host_pressure", CheckStatus::Ok, summary)
    }
}

fn workspace_check(workspace: &WorkspaceReport) -> Check {
    match &workspace.windows_mount {
        Some(mount) => Check::new(
            "workspace_filesystem",
            CheckStatus::Warn,
            format!(
                "{} is on a Windows drive mount ({mount}/...); DrvFs/9P I/O is far slower than a \
native Linux filesystem",
                workspace.cwd
            ),
        )
        .with_fix(
            "move the worktree onto the Linux filesystem, for example `git clone <repo> \
~/src/<repo>` (or `cp -a` it), and restart agents from that path",
        ),
        None => Check::new(
            "workspace_filesystem",
            CheckStatus::Ok,
            format!("{} (no WSL2 Windows drive mount)", workspace.cwd),
        ),
    }
}

fn ipc_check(ipc: &IpcReport) -> Check {
    match ipc.status {
        IpcStatus::Reachable => Check::new(
            "ipc_daemon",
            CheckStatus::Ok,
            format!(
                "{} daemon answered QueryStatus at {} (headroom {} MB, running {}, queued {})",
                ipc.transport,
                ipc.endpoint,
                ipc.daemon.map_or(0, |daemon| daemon.headroom_mb),
                ipc.daemon.map_or(0, |daemon| daemon.running),
                ipc.daemon.map_or(0, |daemon| daemon.queued)
            ),
        ),
        IpcStatus::Missing => Check::new(
            "ipc_daemon",
            CheckStatus::Warn,
            format!(
                "{} endpoint {} does not exist ({})",
                ipc.transport, ipc.endpoint, ipc.detail
            ),
        )
        .with_fix(
            "start the control plane with `tinycorgi daemon` (or let a shim auto-start it); with \
`on_daemon_unavailable = \"run\"` commands still run unmanaged",
        ),
        IpcStatus::Unavailable => Check::new(
            "ipc_daemon",
            CheckStatus::Warn,
            format!(
                "{} endpoint {} is not usable ({})",
                ipc.transport, ipc.endpoint, ipc.detail
            ),
        )
        .with_fix(if cfg!(windows) {
            "verify the daemon is running under the same Windows user and uses the matching tinycorgi version"
        } else {
            "verify the daemon version and check that the socket directory is mode 0700 and owned by the current user"
        }),
    }
}

fn shims_check(shims: &ShimsReport) -> Check {
    let directory = shims.directory.as_deref().unwrap_or("<unknown>");
    if !shims.directory_exists {
        return Check::new(
            "path_shims",
            CheckStatus::Warn,
            format!("{directory} does not exist; no runner is intercepted yet"),
        )
        .with_fix(shim_install_fix(directory));
    }
    if shims.first_in_path {
        return Check::new(
            "path_shims",
            CheckStatus::Ok,
            format!(
                "{directory} is first in PATH ({} active shim(s))",
                shims.active_shims
            ),
        );
    }
    let summary = if shims.on_path {
        format!("{directory} is in PATH but not first; real runners may win")
    } else {
        format!("{directory} is missing from PATH; runners bypass tinycorgi")
    };
    Check::new("path_shims", CheckStatus::Warn, summary).with_fix(shim_path_fix(directory))
}

fn shim_install_fix(directory: &str) -> String {
    if cfg!(windows) {
        format!(
            "create the shim directory and put it first on PATH: \
`New-Item -ItemType Directory -Force '{directory}'`, then add it to the front of `$env:Path`"
        )
    } else {
        format!(
            "create the shim directory and put it first on PATH: `mkdir -p {directory}`, then \
`export PATH=\"{directory}:$PATH\"` in your shell profile"
        )
    }
}

fn shim_path_fix(directory: &str) -> String {
    if cfg!(windows) {
        format!("prepend the shim directory to PATH: `$env:Path = '{directory};' + $env:Path`")
    } else {
        format!("prepend the shim directory to PATH: `export PATH=\"{directory}:$PATH\"`")
    }
}

fn budget_check(host: &HostSnapshot, cfg: &HostConfig, workspace: &WorkspaceReport) -> Check {
    let pool_mb = host
        .effective_total_mb
        .saturating_mul(u64::from(cfg.host.max_managed_memory_pct))
        / 100;
    if host.effective_total_mb == 0 {
        return Check::new(
            "host_budget",
            CheckStatus::Fail,
            "no host memory measurement; the managed pool cannot be computed",
        );
    }
    let effective_note = if host.effective_total_mb < host.physical_total_mb {
        format!(
            " (cgroup-limited from {} MB physical{})",
            host.physical_total_mb,
            if workspace.is_windows_mount() {
                ", workspace on Windows mount"
            } else {
                ""
            }
        )
    } else {
        String::new()
    };
    let summary = format!(
        "{} MB safety reserve | {} MB max managed pool{} | {} worker cap",
        cfg.host.memory_reserve_mb, pool_mb, effective_note, cfg.host.default_max_workers
    );
    if host.effective_available_mb < cfg.host.memory_reserve_mb {
        Check::new(
            "host_budget",
            CheckStatus::Warn,
            format!(
                "{summary}; only {} MB is available, below the {} MB safety reserve",
                host.effective_available_mb, cfg.host.memory_reserve_mb
            ),
        )
        .with_fix(
            "free memory before running heavy jobs, or lower `host.memory_reserve_mb` in \
`~/.config/tinycorgi/config.toml` only on a host that tolerates it",
        )
    } else {
        Check::new("host_budget", CheckStatus::Ok, summary)
    }
}

fn runners_check(shims: &ShimsReport) -> Check {
    let detected: Vec<&str> = shims
        .runners
        .iter()
        .filter(|runner| runner.path.is_some())
        .map(|runner| runner.name.as_str())
        .collect();
    let direct = shims
        .runners
        .iter()
        .filter(|runner| runner.kind == "direct" && runner.path.is_some())
        .count();
    if direct > 0 {
        Check::new(
            "known_runners",
            CheckStatus::Ok,
            format!(
                "{} known runner(s) on PATH: {}",
                detected.len(),
                detected.join(", ")
            ),
        )
    } else {
        Check::new(
            "known_runners",
            CheckStatus::Warn,
            format!(
                "no shimmed runner binary found on PATH (looked for {:?})",
                shims
                    .runners
                    .iter()
                    .filter(|runner| runner.kind == "direct")
                    .map(|runner| runner.name.as_str())
                    .collect::<Vec<_>>()
            ),
        )
        .with_fix(
            "install the toolchains you actually run (for example `rustup` for cargo) or trim \
`shims.direct` in `~/.config/tinycorgi/config.toml` to the runners present on this host",
        )
    }
}

const fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

async fn probe_ipc(endpoint: &Path) -> IpcReport {
    let mut report = IpcReport {
        transport: ipc_transport_name(),
        endpoint: endpoint.display().to_string(),
        status: IpcStatus::Unavailable,
        detail: String::new(),
        transport_verified: false,
        daemon: None,
    };

    let reply = tokio::time::timeout(IPC_PROBE_TIMEOUT, async {
        let mut stream = connect_local_verified(endpoint).await?;
        report.transport_verified = true;
        let request = ClientMsg::QueryStatus {
            session_filter: None,
        };
        send_and_recv::<_, ClientMsg, DaemonMsg>(&mut stream, &request).await
    })
    .await;

    match reply {
        Ok(Ok(DaemonMsg::StatusSnapshot(snapshot))) => {
            report.status = IpcStatus::Reachable;
            report.detail =
                "peer-verified local transport; daemon answered QueryStatus".to_string();
            report.daemon = Some(DaemonSummary::from_snapshot(&snapshot));
        }
        Ok(Ok(_)) => {
            report.detail = "daemon did not return a status snapshot".to_string();
        }
        Ok(Err(error)) => {
            let (status, detail) = classify_ipc_error(&error);
            report.status = status;
            report.detail = detail;
        }
        Err(_) => {
            report.detail = format!(
                "verified status probe timed out after {}s",
                IPC_PROBE_TIMEOUT.as_secs()
            );
        }
    }
    report
}

impl DaemonSummary {
    fn from_snapshot(snapshot: &HostStatusSnapshot) -> Self {
        Self {
            headroom_mb: snapshot.headroom_mb,
            pressure_throttled: snapshot.pressure_throttled,
            running: snapshot.running.len(),
            queued: snapshot.queued.len(),
            locks: snapshot.locks.len(),
        }
    }
}

/// Maps a local IPC failure onto the coarse `reachable`/`missing`/`unavailable` classification.
fn classify_ipc_error(error: &IpcError) -> (IpcStatus, String) {
    match error {
        IpcError::Io(inner) if inner.kind() == std::io::ErrorKind::NotFound => {
            (IpcStatus::Missing, "daemon not running".to_string())
        }
        IpcError::Io(inner)
            if matches!(
                inner.kind(),
                std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::ConnectionReset
            ) =>
        {
            (
                IpcStatus::Unavailable,
                format!("stale endpoint or crashed daemon: {inner}"),
            )
        }
        IpcError::UnsafePermissions { reason, .. } => (
            IpcStatus::Unavailable,
            format!("transport security check rejected the endpoint: {reason}"),
        ),
        IpcError::PeerUidMismatch { .. } => (
            IpcStatus::Unavailable,
            format!("peer identity check failed: {error}"),
        ),
        IpcError::ProtocolVersionMismatch { expected, actual } => (
            IpcStatus::Unavailable,
            format!("protocol mismatch: this binary speaks v{expected}, daemon speaks v{actual}"),
        ),
        other => (IpcStatus::Unavailable, other.to_string()),
    }
}

const fn ipc_transport_name() -> &'static str {
    if cfg!(windows) {
        "named_pipe"
    } else {
        "unix_domain_socket"
    }
}

#[cfg(windows)]
const fn runner_suffixes() -> &'static [&'static str] {
    &["exe", "cmd", "bat", "com"]
}

#[cfg(not(windows))]
const fn runner_suffixes() -> &'static [&'static str] {
    &[]
}

/// Candidate file names for `name` on a platform whose executables use `suffixes`.
fn runner_candidates(name: &str, suffixes: &[&str]) -> Vec<String> {
    if suffixes.is_empty() {
        return vec![name.to_string()];
    }
    suffixes
        .iter()
        .map(|suffix| format!("{name}.{suffix}"))
        .collect()
}

/// Split `PATH` into absolute search directories, dropping empty and cwd-relative entries.
fn path_directories_from(raw: &std::ffi::OsStr) -> Vec<PathBuf> {
    std::env::split_paths(raw)
        .filter(|directory| directory.is_absolute())
        .collect()
}

pub(super) fn path_directories() -> Vec<PathBuf> {
    std::env::var_os("PATH").map_or_else(Vec::new, |raw| path_directories_from(&raw))
}

pub(super) fn default_shim_dir() -> Option<PathBuf> {
    let home = std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|value| !value.is_empty()))?;
    Some(PathBuf::from(home).join(".tinycorgi").join(SHIM_DIR_NAME))
}

pub(super) fn is_executable_file(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        metadata.is_file()
    }
}

/// Finds `name` in the first `PATH` directory that contains an executable candidate.
///
/// `shim_dir` is skipped so a shim is never mistaken for the real runner it forwards to.
fn locate_runner(name: &str, directories: &[PathBuf], shim_dir: Option<&Path>) -> Option<PathBuf> {
    for directory in directories {
        if shim_dir.is_some_and(|shim| shim == directory) {
            continue;
        }
        for candidate in runner_candidates(name, runner_suffixes()) {
            let path = directory.join(candidate);
            if is_executable_file(&path) {
                return Some(path);
            }
        }
    }
    None
}

pub(super) fn runner_paths<'a>(
    names: &[&'a str],
) -> std::collections::BTreeMap<&'a str, Option<String>> {
    let directories = path_directories();
    let shim_dir = default_shim_dir();
    names
        .iter()
        .map(|&name| {
            let path = locate_runner(name, &directories, shim_dir.as_deref());
            (name, path.map(|path| path.display().to_string()))
        })
        .collect()
}

fn shim_report(cfg: &HostConfig) -> ShimsReport {
    let directories = path_directories();
    let shim_dir = default_shim_dir();
    let mut runners = Vec::new();
    let mut active_shims = 0;

    for (kind, names) in [
        ("direct", &cfg.shims.direct),
        ("entrypoint", &cfg.shims.entrypoints),
    ] {
        for name in names {
            runners.push(RunnerReport {
                name: name.clone(),
                kind,
                path: locate_runner(name, &directories, shim_dir.as_deref())
                    .map(|path| path.display().to_string()),
            });
        }
    }
    if let Some(shim_dir) = shim_dir.as_deref() {
        active_shims = cfg
            .shims
            .direct
            .iter()
            .filter(|name| {
                runner_candidates(name, runner_suffixes())
                    .iter()
                    .any(|candidate| is_executable_file(&shim_dir.join(candidate)))
            })
            .count();
    }

    let directory_exists = shim_dir.as_deref().is_some_and(Path::is_dir);
    let on_path = shim_dir
        .as_deref()
        .is_some_and(|shim| directories.iter().any(|directory| directory == shim));
    ShimsReport {
        directory: shim_dir.as_ref().map(|path| path.display().to_string()),
        directory_exists,
        on_path,
        first_in_path: on_path
            && shim_dir
                .as_deref()
                .zip(directories.first())
                .is_some_and(|(shim, first)| shim == first),
        active_shims,
        runners,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(id: &'static str, status: CheckStatus) -> Check {
        Check::new(id, status, "synthetic")
    }

    #[test]
    fn overall_status_reports_worst_check_severity() {
        assert_eq!(overall_status(&[check("a", CheckStatus::Ok)]), "ready");
        assert_eq!(
            overall_status(&[check("a", CheckStatus::Ok), check("b", CheckStatus::Warn)]),
            "degraded"
        );
        assert_eq!(
            overall_status(&[check("a", CheckStatus::Warn), check("b", CheckStatus::Fail)]),
            "unsupported"
        );
    }

    #[test]
    fn runner_candidates_use_platform_suffixes() {
        assert_eq!(runner_candidates("cargo", &[]), vec!["cargo".to_string()]);
        assert_eq!(
            runner_candidates("npm", &["exe", "cmd", "bat", "com"]),
            vec![
                "npm.exe".to_string(),
                "npm.cmd".to_string(),
                "npm.bat".to_string(),
                "npm.com".to_string()
            ]
        );
    }

    #[test]
    fn path_directories_ignore_relative_entries() {
        let absolute = if cfg!(windows) {
            r"C:\tools"
        } else {
            "/usr/bin"
        };
        let raw = std::env::join_paths(["", "usr/bin", "", "relative/bin", absolute, ""])
            .expect("join probe PATH entries");
        let directories = path_directories_from(&raw);
        assert_eq!(
            directories.len(),
            1,
            "only the root-absolute entry survives"
        );
        assert!(directories[0].is_absolute());
        assert_eq!(path_directories_from(std::ffi::OsStr::new("")).len(), 0);
    }

    #[test]
    fn classify_ipc_error_separates_missing_from_unavailable() {
        let missing = IpcError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "no such file",
        ));
        assert_eq!(classify_ipc_error(&missing).0, IpcStatus::Missing);

        let stale = IpcError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "connection refused",
        ));
        assert_eq!(classify_ipc_error(&stale).0, IpcStatus::Unavailable);

        let insecure = IpcError::UnsafePermissions {
            path: PathBuf::from("/tmp/sock"),
            reason: "socket directory mode 0777 allows group/world access".to_string(),
        };
        let (status, detail) = classify_ipc_error(&insecure);
        assert_eq!(status, IpcStatus::Unavailable);
        assert!(detail.contains("security check"));
    }

    /// Synthetic report covering every text section without depending on the running host.
    fn synthetic_report() -> DoctorReport {
        DoctorReport {
            tool_version: "0.1.0",
            protocol_version: 1,
            status: "degraded",
            platform: PlatformReport {
                os_name: "linux".to_string(),
                kernel: Some("6.6.87.2-microsoft-standard-WSL2".to_string()),
                architecture: "x86_64".to_string(),
                is_wsl: true,
                capabilities: PlatformCapabilities {
                    level: CapabilityLevel::L3Contain,
                    os_family: "wsl2".to_string(),
                    has_kernel_memory_high: true,
                    has_kernel_memory_max: true,
                    memory_limit_is_commit_based: false,
                    has_psi_pressure: true,
                    has_atomic_tree_kill: true,
                    degradation_reasons: Vec::new(),
                },
            },
            host: HostReport {
                snapshot: HostSnapshot::unavailable(),
                budget: BudgetReport {
                    safety_reserve_mb: 3072,
                    max_managed_memory_pct: 75,
                    max_managed_pool_mb: 12288,
                    worker_cap: 8,
                    unknown_job_mb: 2048,
                },
            },
            cgroup: Some(CgroupV2Report {
                mounted: true,
                mount_root: "/sys/fs/cgroup".to_string(),
                current_group: Some("/user.slice/session.scope".to_string()),
                delegation_path: Some(
                    "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service".to_string(),
                ),
                pid1_is_systemd: true,
                available_controllers: vec![
                    "cpu".to_string(),
                    "memory".to_string(),
                    "pids".to_string(),
                ],
                enabled_controllers: vec!["memory".to_string(), "pids".to_string()],
                memory_peak_supported: true,
                cgroup_kill_supported: true,
                psi_memory: true,
                psi_cpu: true,
                psi_io: true,
                latency_controls: host_probe::LinuxLatencyControls::default(),
                limits: CgroupLimits {
                    memory_max_mb: Some(8192),
                    memory_current_mb: Some(1024),
                    memory_headroom_mb: Some(7168),
                    memory_high_headroom_mb: None,
                    memory_high_mb: None,
                    cpu_quota_cores: Some(2.0),
                    memory_source_group: Some("/user.slice".to_string()),
                    cpu_source_group: Some("/user.slice".to_string()),
                },
            }),
            workspace: WorkspaceReport {
                cwd: "/mnt/c/repo".to_string(),
                windows_mount: Some("/mnt/c".to_string()),
            },
            ipc: IpcReport {
                transport: "unix_domain_socket",
                endpoint: "/run/user/1000/tinycorgi/sock".to_string(),
                status: IpcStatus::Missing,
                detail: "endpoint does not exist (daemon not running)".to_string(),
                transport_verified: false,
                daemon: None,
            },
            shims: ShimsReport {
                directory: None,
                directory_exists: false,
                on_path: false,
                first_in_path: false,
                active_shims: 0,
                runners: Vec::new(),
            },
            checks: vec![
                check("workspace_filesystem", CheckStatus::Warn)
                    .with_fix("move the worktree onto the Linux filesystem"),
            ],
        }
    }

    #[test]
    fn text_report_names_every_required_section() {
        let report = synthetic_report();
        let text = render_text(&report);
        for required in [
            "Capability Level",
            "Host Memory",
            "Effective Memory",
            "Host Budget",
            "Swap / Commit",
            "Cgroup v2",
            "Workspace",
            "Local IPC",
            "PATH Shims",
            "Checks",
            "Fixes",
            "Status: DEGRADED",
        ] {
            assert!(text.contains(required), "missing section {required}");
        }

        let json = report_to_json(&report);
        assert_eq!(json["schema"], "tinycorgi.doctor");
        assert_eq!(json["status"], "degraded");
        assert_eq!(json["workspace"]["windows_mount"], "/mnt/c");
        assert_eq!(json["cgroup"]["effective_limits"]["memory_max_mb"], 8192);
        assert_eq!(
            json["cgroup"]["controllers"]["required"]["all_present"],
            true
        );
        assert_eq!(json["cgroup"]["controllers"]["optional"]["io"], false);
    }

    /// Measured fixture with configurable core count, cgroup quota, and WSL2 state.
    fn measured_report(
        is_wsl: bool,
        cores: u32,
        quota: Option<f64>,
        psi_cpu: bool,
    ) -> DoctorReport {
        let mut report = synthetic_report();
        report.status = "ready";
        report.platform.is_wsl = is_wsl;
        report.platform.capabilities.os_family = if is_wsl { "wsl2" } else { "linux" }.to_string();
        report.platform.capabilities.level = CapabilityLevel::L3Contain;
        report.platform.capabilities.has_psi_pressure = psi_cpu;
        report.platform.capabilities.degradation_reasons = Vec::new();
        report.host.snapshot = HostSnapshot {
            physical_total_mb: 16_384,
            physical_available_mb: 12_000,
            physical_cores: cores,
            effective_total_mb: 12_288,
            effective_available_mb: 12_000,
            effective_cpu_cores: quota,
            pressure: HostPressureSample {
                mem_total_mb: 16_384,
                mem_available_mb: 12_000,
                logical_cores: cores,
                psi_memory_some_avg10: Some(1.0),
                psi_memory_full_avg10: Some(0.2),
                windows_commit_pct: None,
                mac_pressure_level: None,
            },
            swap: None,
            cgroup_limits: CgroupLimits {
                memory_max_mb: Some(12_288),
                memory_current_mb: Some(288),
                memory_headroom_mb: Some(12_000),
                memory_high_headroom_mb: None,
                memory_high_mb: None,
                cpu_quota_cores: quota,
                memory_source_group: Some("/user.slice".to_string()),
                cpu_source_group: quota.map(|_| "/user.slice".to_string()),
            },
        };
        report.host.budget = BudgetReport {
            safety_reserve_mb: 3_072,
            max_managed_memory_pct: 75,
            max_managed_pool_mb: 9_216,
            worker_cap: 8,
            unknown_job_mb: 2_048,
        };
        if let Some(cgroup) = report.cgroup.as_mut() {
            cgroup.psi_cpu = psi_cpu;
        }
        report.checks = vec![
            Check::new("capability_level", CheckStatus::Ok, "L3 Contain (linux)"),
            Check::new(
                "host_pressure",
                CheckStatus::Ok,
                "below high pressure watermark",
            ),
            Check::new("host_budget", CheckStatus::Ok, "budget ok"),
        ];
        report
    }

    #[test]
    fn p5e_status_requires_all_preflight_steps_to_pass() {
        let step = |state| PreflightStep {
            id: "probe",
            state,
            detail: String::new(),
        };
        assert_eq!(p5e_status(&[step(PreflightState::Pass)]), "eligible");
        assert_eq!(
            p5e_status(&[step(PreflightState::Pass), step(PreflightState::Pending)]),
            "pending"
        );
        assert_eq!(
            p5e_status(&[
                step(PreflightState::Pass),
                step(PreflightState::Fail),
                step(PreflightState::Pending)
            ]),
            "ineligible"
        );
    }

    #[test]
    fn readiness_reports_effective_resources_and_checked_environment() {
        let report = measured_report(false, 12, Some(6.5), true);
        let readiness = ReadinessReport::from_report(&report);
        assert_eq!(readiness.status, "ready");
        assert!(readiness.effective.measured);
        assert_eq!(readiness.effective.effective_cpu_cores, Some(6.5));
        assert!(readiness.effective.cgroup_limited);
        assert_eq!(readiness.pressure.state, "open");
        assert_eq!(readiness.pressure.available_mb, Some(12_000));
        assert_eq!(readiness.pressure.available_above_reserve_mb, Some(8_928));
        assert_eq!(readiness.pressure.below_reserve, Some(false));
        assert_eq!(readiness.environment.cgroup_v2_mounted, Some(true));
        assert_eq!(
            readiness.environment.required_controllers_delegated,
            Some(true)
        );
        assert_eq!(readiness.environment.systemd_user_active, Some(true));
        assert_eq!(readiness.environment.cpu_psi_readable, Some(true));
        assert_eq!(readiness.p5e.status, "ineligible");
        assert!(
            readiness
                .p5e
                .reasons
                .iter()
                .any(|reason| reason.contains("at least 8"))
        );

        let json = readiness_to_json(&readiness);
        assert_eq!(json["schema"], "tinycorgi.readiness");
        assert_eq!(json["status"], "ready");
        assert_eq!(json["effective_resources"]["effective_cpu_cores"], 6.5);
        assert_eq!(json["effective_resources"]["total_memory_mb"], 12_288);
        assert_eq!(json["p5e"]["status"], "ineligible");
        assert_eq!(json["checks"].as_array().map(Vec::len), Some(3));

        let text = render_readiness_text(&readiness);
        for required in [
            "Status: READY",
            "Effective resources",
            "Environment",
            "WSL / L3",
            "Pressure",
            "P5e benchmark",
            "Checks",
        ] {
            assert!(text.contains(required), "missing section {required}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn physical_baseline_stays_unclamped_when_pressure_is_cgroup_bounded() {
        let pressure = HostPressureSample {
            mem_total_mb: 8192,
            mem_available_mb: 2048,
            logical_cores: 8,
            psi_memory_some_avg10: Some(1.0),
            psi_memory_full_avg10: Some(0.1),
            windows_commit_pct: None,
            mac_pressure_level: None,
        };
        let meminfo = "MemTotal:       16777216 kB\nMemAvailable:   12582912 kB\n";
        assert_eq!(
            physical_memory_baseline(&pressure, Some(meminfo)),
            (16_384, 12_288)
        );
        assert_eq!(physical_memory_baseline(&pressure, None), (8192, 2048));
    }

    #[test]
    fn readiness_suggests_a_smaller_preset_when_memory_is_tight() {
        let mut report = measured_report(false, 6, Some(6.0), true);
        report.host.snapshot.effective_available_mb = report.host.budget.safety_reserve_mb + 128;
        let readiness = ReadinessReport::from_report(&report);
        let text = render_readiness_text(&readiness);
        assert!(text.contains("tinycorgi preset --mode safe"));
        assert!(text.contains("tinycorgi status --verbose"));
    }

    #[test]
    fn readiness_does_not_invent_missing_measurements() {
        let report = synthetic_report();
        let readiness = ReadinessReport::from_report(&report);
        assert_eq!(readiness.status, "not_ready");
        assert!(!readiness.effective.measured);
        assert_eq!(readiness.effective.logical_cores, None);
        assert_eq!(readiness.effective.total_memory_mb, None);
        assert_eq!(readiness.effective.effective_cpu_cores, None);
        assert_eq!(readiness.effective.max_managed_pool_mb, None);
        assert_eq!(readiness.pressure.state, "unavailable");

        let json = readiness_to_json(&readiness);
        assert!(json["effective_resources"]["total_memory_mb"].is_null());
        assert!(json["effective_resources"]["effective_cpu_cores"].is_null());
        assert_eq!(json["pressure"]["state"], "unavailable");

        let text = render_readiness_text(&readiness);
        assert!(text.contains("Status: NOT_READY"));
        assert!(text.contains("unavailable"));
    }

    #[test]
    fn benchmark_marks_live_preflight_pending_on_observed_host() {
        let report = measured_report(false, 16, None, true);
        let benchmark = BenchmarkReport::from_report(&report);
        assert_eq!(benchmark.status, "pending");
        assert_eq!(benchmark.p5e.status, "pending");
        assert_eq!(benchmark.p5e.reasons, Vec::<String>::new());
        assert_eq!(benchmark.p5e.pending.len(), 3);
        assert!(benchmark.p5e.preflight.iter().any(|step| {
            step.id == "writable_delegation_scope_create" && step.state == PreflightState::Pending
        }));

        let json = benchmark_to_json(&benchmark);
        assert_eq!(json["schema"], "tinycorgi.benchmark");
        assert_eq!(json["status"], "pending");
        assert_eq!(json["p5e"]["status"], "pending");
        assert_eq!(
            json["preflight"].as_array().map(Vec::len),
            Some(benchmark.p5e.preflight.len())
        );

        let text = render_benchmark_text(&benchmark);
        for required in [
            "Status: PENDING",
            "Effective resources",
            "WSL / L3",
            "Pressure",
            "P5e eligibility",
            "Observed blockers: none",
            "Preflight",
            "[pending]",
        ] {
            assert!(text.contains(required), "missing section {required}");
        }
    }

    #[test]
    fn benchmark_rejects_wsl_host_and_reports_reasons() {
        let report = measured_report(true, 4, Some(4.0), true);
        let benchmark = BenchmarkReport::from_report(&report);
        assert_eq!(benchmark.status, "ineligible");
        assert!(
            benchmark
                .p5e
                .reasons
                .iter()
                .any(|reason| reason.contains("WSL2"))
        );
        assert!(
            benchmark
                .p5e
                .reasons
                .iter()
                .any(|reason| reason.contains("at least 8"))
        );
        assert_eq!(benchmark.p5e.preflight[0].id, "linux_outside_wsl2");
        assert_eq!(benchmark.p5e.preflight[0].state, PreflightState::Fail);

        let json = benchmark_to_json(&benchmark);
        assert_eq!(json["status"], "ineligible");
        assert_eq!(json["p5e"]["status"], "ineligible");
        assert_eq!(json["preflight"][0]["state"], "fail");
    }
}
