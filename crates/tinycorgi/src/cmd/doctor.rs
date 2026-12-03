//! `tinycorgi doctor`: read-only platform diagnostics for `S1.4` (Phase `A1.1`–`A1.3`).
//!
//! The command only inspects the host: it never writes configuration, never touches the history
//! store, never starts the daemon, and never executes a binary it discovers on `PATH`. The single
//! network-ish action is one time-bounded, peer-verified `QueryStatus` probe against the local IPC
//! endpoint (`A1.3`), which is enough to classify the daemon as reachable, missing, or unavailable.
//!
//! Host measurements come from the same [`tinycorgi_core::platform::PlatformBackend`] probe the
//! daemon uses, so `tinycorgi preset` (`A2`) can reuse [`sample_resources`] instead of duplicating
//! OS pressure APIs.

mod host_probe;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;
use serde_json::{Value, json};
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

/// Schema identifier written into every `--json` report.
const REPORT_SCHEMA: &str = "tinycorgi.doctor";
/// Schema revision of the `--json` payload, bumped on any breaking field change.
const REPORT_SCHEMA_VERSION: u32 = 1;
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
}

/// Runs the diagnostic and prints it, returning a process exit code.
///
/// A degraded host is still a successful diagnostic run: the exit code only reflects whether the
/// report itself could be produced (for example an unreadable `--config` file).
pub async fn execute(args: DoctorArgs) -> anyhow::Result<i32> {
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
        let snapshot = Self {
            physical_total_mb: pressure.mem_total_mb,
            physical_available_mb: pressure.mem_available_mb,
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

    const fn tag(self) -> &'static str {
        match self {
            Self::Ok => "[ok]  ",
            Self::Warn => "[warn]",
            Self::Fail => "[fail]",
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

fn report_to_json(report: &DoctorReport) -> Value {
    json!({
        "schema": REPORT_SCHEMA,
        "schema_version": REPORT_SCHEMA_VERSION,
        "tool": {
            "name": "tinycorgi",
            "version": report.tool_version,
            "protocol_version": report.protocol_version,
        },
        "status": report.status,
        "platform": {
            "os_name": report.platform.os_name,
            "os_family": report.platform.capabilities.os_family,
            "kernel": report.platform.kernel,
            "architecture": report.platform.architecture,
            "is_wsl": report.platform.is_wsl,
            "capability_level": report.platform.capabilities.level,
            "capability_label": report.platform.capabilities.level.to_string(),
            "capabilities": {
                "has_kernel_memory_high": report.platform.capabilities.has_kernel_memory_high,
                "has_kernel_memory_max": report.platform.capabilities.has_kernel_memory_max,
                "memory_limit_is_commit_based":
                    report.platform.capabilities.memory_limit_is_commit_based,
                "has_psi_pressure": report.platform.capabilities.has_psi_pressure,
                "has_atomic_tree_kill": report.platform.capabilities.has_atomic_tree_kill,
                "degradation_reasons": report.platform.capabilities.degradation_reasons,
            },
        },
        "host": host_json(&report.host),
        "cgroup": report.cgroup.as_ref().map(cgroup_json),
        "workspace": workspace_json(&report.workspace),
        "ipc": ipc_json(&report.ipc),
        "shims": shims_json(&report.shims),
        "checks": report.checks.iter().map(check_json).collect::<Vec<_>>(),
    })
}

fn host_json(host: &HostReport) -> Value {
    let snapshot = &host.snapshot;
    json!({
        "physical": {
            "total_memory_mb": snapshot.physical_total_mb,
            "available_memory_mb": snapshot.physical_available_mb,
            "logical_cores": snapshot.physical_cores,
        },
        "effective": {
            "total_memory_mb": snapshot.effective_total_mb,
            "available_memory_mb": snapshot.effective_available_mb,
            "cpu_cores": snapshot.effective_cpu_cores,
            "cgroup_limited": snapshot.effective_total_mb < snapshot.physical_total_mb,
        },
        "swap": snapshot.swap.map(|swap| json!({
            "total_mb": swap.total_mb,
            "used_mb": swap.used_mb,
        })),
        "pressure": {
            "psi_memory_some_avg10": snapshot.pressure.psi_memory_some_avg10,
            "psi_memory_full_avg10": snapshot.pressure.psi_memory_full_avg10,
            "windows_commit_pct": snapshot.pressure.windows_commit_pct,
            "mac_pressure_level": snapshot.pressure.mac_pressure_level,
        },
        "budget": {
            "safety_reserve_mb": host.budget.safety_reserve_mb,
            "max_managed_memory_pct": host.budget.max_managed_memory_pct,
            "max_managed_pool_mb": host.budget.max_managed_pool_mb,
            "worker_cap": host.budget.worker_cap,
            "unknown_job_mb": host.budget.unknown_job_mb,
        },
        "cgroup_limits": limits_json(&snapshot.cgroup_limits),
    })
}

fn limits_json(limits: &CgroupLimits) -> Value {
    json!({
        "memory_max_mb": limits.memory_max_mb,
        "memory_high_mb": limits.memory_high_mb,
        "memory_current_mb": limits.memory_current_mb,
        "memory_headroom_mb": limits.memory_headroom_mb,
        "memory_high_headroom_mb": limits.memory_high_headroom_mb,
        "cpu_quota_cores": limits.cpu_quota_cores,
        "memory_source_group": limits.memory_source_group,
        "cpu_source_group": limits.cpu_source_group,
    })
}

fn cgroup_json(cgroup: &CgroupV2Report) -> Value {
    let has = |name: &str| cgroup.available_controllers.iter().any(|item| item == name);
    json!({
        "version": "v2",
        "mounted": cgroup.mounted,
        "mount_root": cgroup.mount_root,
        "delegation_path": cgroup.delegation_path,
        "current_group": cgroup.current_group,
        "pid1_is_systemd": cgroup.pid1_is_systemd,
        "controllers": {
            "required": {
                "memory": has("memory"),
                "cpu": has("cpu"),
                "pids": has("pids"),
                "all_present": REQUIRED_CONTROLLERS.iter().all(|name| has(name)),
            },
            "optional": {
                "io": has("io"),
            },
            "available": cgroup.available_controllers,
            "enabled_for_children": cgroup.enabled_controllers,
        },
        "memory_peak_supported": cgroup.memory_peak_supported,
        "cgroup_kill_supported": cgroup.cgroup_kill_supported,
        "psi": {
            "memory": cgroup.psi_memory,
            "cpu": cgroup.psi_cpu,
            "io": cgroup.psi_io,
        },
        "latency_controls": {
            "io_weight_exposed": cgroup.latency_controls.io_weight_exposed,
            "io_latency_exposed": cgroup.latency_controls.io_latency_exposed,
            "io_stat_readable": cgroup.latency_controls.io_stat_readable,
            "workspace_block_device": cgroup.latency_controls.workspace_block_device,
            "workspace_queue_device": cgroup.latency_controls.workspace_queue_device,
            "workspace_queue_scheduler": cgroup.latency_controls.workspace_queue_scheduler,
            "workspace_io_cost_enabled": cgroup.latency_controls.workspace_io_cost_enabled,
            "workspace_io_cost_model": cgroup.latency_controls.workspace_io_cost_model,
            "sched_ext_state": cgroup.latency_controls.sched_ext_state,
            "sched_ext_ops": cgroup.latency_controls.sched_ext_ops,
        },
        "effective_limits": limits_json(&cgroup.limits),
    })
}

fn workspace_json(workspace: &WorkspaceReport) -> Value {
    json!({
        "cwd": workspace.cwd,
        "filesystem": if workspace.is_windows_mount() { "windows_mount" } else { "native" },
        "windows_mount": workspace.windows_mount,
    })
}

fn ipc_json(ipc: &IpcReport) -> Value {
    json!({
        "transport": ipc.transport,
        "endpoint": ipc.endpoint,
        "status": ipc.status.as_str(),
        "detail": ipc.detail,
        "transport_verified": ipc.transport_verified,
        "daemon": ipc.daemon.map(|daemon| json!({
            "headroom_mb": daemon.headroom_mb,
            "pressure_throttled": daemon.pressure_throttled,
            "running": daemon.running,
            "queued": daemon.queued,
            "locks": daemon.locks,
        })),
    })
}

fn shims_json(shims: &ShimsReport) -> Value {
    json!({
        "directory": shims.directory,
        "directory_exists": shims.directory_exists,
        "on_path": shims.on_path,
        "first_in_path": shims.first_in_path,
        "active_shims": shims.active_shims,
        "runners": shims.runners.iter().map(|runner| json!({
            "name": runner.name,
            "kind": runner.kind,
            "path": runner.path,
        })).collect::<Vec<_>>(),
    })
}

fn check_json(check: &Check) -> Value {
    json!({
        "id": check.id,
        "status": check.status.as_str(),
        "summary": check.summary,
        "fix": check.fix,
    })
}

fn render_text(report: &DoctorReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "tinycorgi doctor {} (protocol v{})",
        report.tool_version, report.protocol_version
    );
    let _ = writeln!(out, "{}", "=".repeat(52));
    render_summary(&mut out, report);
    render_check_rows(&mut out, &report.checks);
    render_fix_rows(&mut out, &report.checks);
    render_status_line(&mut out, report);
    out
}

/// Host/platform summary block of the text report.
fn render_summary(out: &mut String, report: &DoctorReport) {
    let platform = &report.platform;
    let capabilities = &platform.capabilities;
    let _ = writeln!(
        out,
        "{:<19}: {} {} ({})",
        "OS / Kernel",
        os_label(&platform.os_name),
        platform.kernel.as_deref().unwrap_or("unknown"),
        platform.architecture
    );
    let environment = if platform.is_wsl {
        "WSL2"
    } else {
        os_label(&capabilities.os_family)
    };
    let _ = writeln!(out, "{:<19}: {environment}", "Environment");
    let _ = writeln!(out, "{:<19}: {}", "Capability Level", capabilities.level);
    if !capabilities.degradation_reasons.is_empty() {
        let _ = writeln!(
            out,
            "{:<19}: {}",
            "Degraded because",
            capabilities.degradation_reasons.join("; ")
        );
    }

    let snapshot = &report.host.snapshot;
    let _ = writeln!(
        out,
        "{:<19}: {} MB total | {} MB available | {} logical cores",
        "Host Memory",
        snapshot.physical_total_mb,
        snapshot.physical_available_mb,
        snapshot.physical_cores
    );
    let quota = snapshot
        .effective_cpu_cores
        .map_or_else(String::new, |cores| format!(" | {cores:.2} core quota"));
    let _ = writeln!(
        out,
        "{:<19}: {} MB total | {} MB available{quota}",
        "Effective Memory", snapshot.effective_total_mb, snapshot.effective_available_mb
    );
    let _ = writeln!(
        out,
        "{:<19}: {} MB safety reserve | {} MB max managed pool | {} worker cap",
        "Host Budget",
        report.host.budget.safety_reserve_mb,
        report.host.budget.max_managed_pool_mb,
        report.host.budget.worker_cap
    );
    let _ = writeln!(out, "{:<19}: {}", "Swap / Commit", swap_line(snapshot.swap));
    let _ = writeln!(
        out,
        "{:<19}: {}",
        "Pressure",
        pressure_line(&snapshot.pressure)
    );
    if let Some(cgroup) = report.cgroup.as_ref() {
        let _ = writeln!(out, "{:<19}: {}", "Cgroup v2", cgroup_line(cgroup));
    }
    let mount_note = report
        .workspace
        .windows_mount
        .as_ref()
        .map_or_else(String::new, |mount| {
            format!(" (Windows drive mount {mount})")
        });
    let _ = writeln!(
        out,
        "{:<19}: {}{mount_note}",
        "Workspace", report.workspace.cwd
    );
    let _ = writeln!(
        out,
        "{:<19}: {} ({})",
        "Local IPC",
        report.ipc.endpoint,
        report.ipc.status.as_str()
    );
    let _ = writeln!(
        out,
        "{:<19}: {} ({} shim(s) active)",
        "PATH Shims",
        report.shims.directory.as_deref().unwrap_or("<unknown>"),
        report.shims.active_shims
    );
}

fn render_check_rows(out: &mut String, checks: &[Check]) {
    let _ = writeln!(out);
    let _ = writeln!(out, "Checks");
    let _ = writeln!(out, "------");
    for check in checks {
        let _ = writeln!(
            out,
            "{} {:<27} {}",
            check.status.tag(),
            check.id,
            check.summary
        );
    }
}

fn render_fix_rows(out: &mut String, checks: &[Check]) {
    let fixes: Vec<&Check> = checks.iter().filter(|check| check.fix.is_some()).collect();
    if fixes.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "Fixes");
    let _ = writeln!(out, "-----");
    for check in fixes {
        if let Some(fix) = check.fix.as_deref() {
            let _ = writeln!(out, "- {}: {fix}", check.id);
        }
    }
}

fn render_status_line(out: &mut String, report: &DoctorReport) {
    let failures = report
        .checks
        .iter()
        .filter(|check| check.status == CheckStatus::Fail)
        .count();
    let warnings = report
        .checks
        .iter()
        .filter(|check| check.status == CheckStatus::Warn)
        .count();
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "Status: {} ({failures} failure(s), {warnings} warning(s))",
        report.status.to_uppercase()
    );
}

/// Human-readable OS name for the text report (`linux` -> `Linux`).
fn os_label(os: &str) -> &str {
    match os {
        "linux" => "Linux",
        "windows" => "Windows",
        "macos" => "macOS",
        other => other,
    }
}

fn swap_line(swap: Option<SwapUsage>) -> String {
    swap.map_or_else(
        || "swap disabled or not inspected on this platform".to_string(),
        |swap| format!("{} MB used of {} MB", swap.used_mb, swap.total_mb),
    )
}

fn pressure_line(pressure: &HostPressureSample) -> String {
    let mut parts = Vec::new();
    if let (Some(some), Some(full)) = (
        pressure.psi_memory_some_avg10,
        pressure.psi_memory_full_avg10,
    ) {
        parts.push(format!("PSI memory some {some:.2}% / full {full:.2}%"));
    }
    if let Some(pct) = pressure.windows_commit_pct {
        parts.push(format!("commit charge {pct}%"));
    }
    if let Some(level) = pressure.mac_pressure_level {
        parts.push(format!("macOS pressure level {level}"));
    }
    if parts.is_empty() {
        "unavailable".to_string()
    } else {
        parts.join("; ")
    }
}

fn cgroup_line(cgroup: &CgroupV2Report) -> String {
    let mut line = format!(
        "{} (delegation {}; {} active)",
        if cgroup.mounted {
            "unified"
        } else {
            "not mounted"
        },
        cgroup.delegation_path.as_deref().unwrap_or("absent"),
        cgroup.delegation_summary()
    );
    if let Some(max_mb) = cgroup.limits.memory_max_mb {
        let _ = write!(
            line,
            " | memory.max {max_mb} MB from {}",
            cgroup
                .limits
                .memory_source_group
                .as_deref()
                .unwrap_or("unknown")
        );
    }
    if let Some(cores) = cgroup.limits.cpu_quota_cores {
        let _ = write!(line, " | cpu.max {cores:.2} cores");
    }
    let latency = &cgroup.latency_controls;
    let _ = write!(
        line,
        " | io.weight {} | io.latency {} | sched_ext {}",
        yes_no(latency.io_weight_exposed),
        yes_no(latency.io_latency_exposed),
        latency.sched_ext_state.as_deref().unwrap_or("unavailable")
    );
    if let Some(ops) = &latency.sched_ext_ops {
        let _ = write!(line, " ({ops})");
    }
    if let Some(queue) = &latency.workspace_queue_device {
        let enabled = match latency.workspace_io_cost_enabled {
            Some(true) => "enabled",
            Some(false) => "disabled",
            None => "unknown",
        };
        let _ = write!(line, " | IOCost {enabled} on queue {queue}");
        if let Some(scheduler) = &latency.workspace_queue_scheduler {
            let _ = write!(line, " ({scheduler})");
        }
    } else if cgroup.mounted {
        line.push_str(" | IOCost unknown (workspace queue unresolved)");
    }
    line
}

impl CgroupV2Report {
    /// Comma-joined delegated controllers for text output.
    fn delegation_summary(&self) -> String {
        if self.available_controllers.is_empty() {
            "none".to_string()
        } else {
            self.available_controllers.join(", ")
        }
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
        assert_eq!(json["schema"], REPORT_SCHEMA);
        assert_eq!(json["status"], "degraded");
        assert_eq!(json["workspace"]["windows_mount"], "/mnt/c");
        assert_eq!(json["cgroup"]["effective_limits"]["memory_max_mb"], 8192);
        assert_eq!(
            json["cgroup"]["controllers"]["required"]["all_present"],
            true
        );
        assert_eq!(json["cgroup"]["controllers"]["optional"]["io"], false);
    }
}
