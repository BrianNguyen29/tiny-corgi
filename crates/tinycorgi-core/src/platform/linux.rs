//! Linux L3 containment backend (`systemd --user` transient scopes, cgroup v2 `memory.events`/`memory.peak`,
//! `pre_exec` synchronization pipe, and `/proc/pressure/memory` PSI).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nix::errno::Errno;
use nix::fcntl::OFlag;
use nix::unistd::pipe2;
use tinycorgi_protocol::{CapabilityLevel, ContainmentHandle, PlatformCapabilities};
use tokio::process::Command;
use zbus::wire::Variant;

use crate::platform::fallback::{FallbackBackend, build_std_command, sample_sysinfo_pressure};
use crate::platform::{
    ContainedChild, ContainmentSpec, ContainmentStats, PlatformBackend, PlatformError,
    PreparedCommand, StatsReader, StatsTracker,
};
use crate::scheduler::HostPressureSample;

const SYSTEMD_BUS_NAME: &str = "org.freedesktop.systemd1";
const SYSTEMD_OBJ_PATH: &str = "/org/freedesktop/systemd1";
const SYSTEMD_MGR_IFACE: &str = "org.freedesktop.systemd1.Manager";
const CGROUP_POLL_TIMEOUT_MS: i32 = 50;
const SCOPE_ATTACH_TIMEOUT: Duration = Duration::from_secs(2);
const CGROUP_EVENTS_BUF_LEN: usize = 4096;
const CGROUP_SCALAR_BUF_LEN: usize = 64;
const CGROUP2_MOUNT_ROOT: &str = "/sys/fs/cgroup";
const BYTES_PER_MB: u64 = 1024 * 1024;

/// Primary Linux backend (`L3Contain` via `systemd --user`, gracefully degrading to `L2Shape`).
#[derive(Debug, Default)]
pub struct LinuxBackend;

impl LinuxBackend {
    /// Creates a new [`LinuxBackend`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

#[async_trait]
impl PlatformBackend for LinuxBackend {
    async fn probe_capabilities(&self) -> PlatformCapabilities {
        probe_capabilities_with_connection().await.0
    }

    async fn sample_host_pressure(&self) -> Result<HostPressureSample, PlatformError> {
        tokio::task::spawn_blocking(read_linux_pressure_sample)
            .await
            .map_err(|err| PlatformError::PressureProbeFailed(err.to_string()))?
    }

    async fn spawn_contained(
        &self,
        cmd: PreparedCommand,
        spec: ContainmentSpec,
    ) -> Result<ContainedChild, PlatformError> {
        let (caps, bus_conn) = probe_capabilities_with_connection().await;
        if caps.level != CapabilityLevel::L3Contain {
            tracing::debug!(
                level = %caps.level,
                reasons = ?caps.degradation_reasons,
                "falling back from Linux L3 systemd scope to POSIX process group"
            );
            return FallbackBackend::new().spawn_process_group(cmd).await;
        }

        spawn_l3_systemd_scope(cmd, spec, &caps, bus_conn).await
    }

    async fn terminate_handle(
        &self,
        handle: &ContainmentHandle,
        grace: Duration,
    ) -> Result<(), PlatformError> {
        stop_handle(handle, grace, nix::sys::signal::Signal::SIGTERM).await
    }

    async fn discover_active_handles(&self) -> Vec<ContainmentHandle> {
        self.discover_active_handles_checked()
            .await
            .unwrap_or_default()
    }

    async fn discover_active_handles_checked(
        &self,
    ) -> Result<Vec<ContainmentHandle>, PlatformError> {
        let uid = nix::unistd::Uid::effective().as_raw();
        let slice_name = tinycorgi_slice_name();
        let slice_dir = PathBuf::from(format!(
            "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/{slice_name}"
        ));
        let handles = tokio::task::spawn_blocking(move || discover_linux_active_scopes(&slice_dir))
            .await
            .map_err(io::Error::other)??;
        Ok(handles)
    }
}

async fn probe_capabilities_with_connection() -> (PlatformCapabilities, Option<zbus::Connection>) {
    let static_probe = tokio::task::spawn_blocking(probe_static_linux)
        .await
        .unwrap_or_else(|_| StaticLinuxProbe::degraded("static Linux probe panicked"));

    let bus_conn = match connect_user_bus().await {
        Ok(conn) => ping_systemd_manager(&conn).await.is_ok().then_some(conn),
        Err(_) => None,
    };
    let caps = capabilities_from_probe(static_probe, bus_conn.is_some());
    (caps, bus_conn)
}

fn capabilities_from_probe(
    static_probe: StaticLinuxProbe,
    has_bus_connection: bool,
) -> PlatformCapabilities {
    let mut reasons = static_probe.reasons;
    if !has_bus_connection {
        reasons.push("systemd --user D-Bus manager is unreachable".to_string());
    }

    let has_l3 = static_probe.tier == StaticTier::L3Delegated && has_bus_connection;
    let level = if has_l3 {
        CapabilityLevel::L3Contain
    } else if static_probe.tier != StaticTier::L1Only {
        CapabilityLevel::L2Shape
    } else {
        CapabilityLevel::L1Supervise
    };

    PlatformCapabilities {
        level,
        os_family: static_probe.os_family,
        has_kernel_memory_high: has_l3,
        has_kernel_memory_max: has_l3,
        memory_limit_is_commit_based: false,
        has_psi_pressure: static_probe.has_psi_pressure,
        has_atomic_tree_kill: has_l3 && static_probe.has_cgroup_kill,
        degradation_reasons: reasons,
    }
}

fn tinycorgi_slice_name() -> String {
    let raw = std::env::var("TINYCORGI_SLICE").unwrap_or_default();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "tinycorgi.slice".to_string();
    }
    let stem = trimmed.strip_suffix(".slice").unwrap_or(trimmed);
    let sanitized: String = stem
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "tinycorgi.slice".to_string()
    } else if sanitized.starts_with("tinycorgi") {
        format!("{sanitized}.slice")
    } else {
        format!("tinycorgi_{sanitized}.slice")
    }
}

fn discover_linux_active_scopes(slice_dir: &Path) -> io::Result<Vec<ContainmentHandle>> {
    let entries = match fs::read_dir(slice_dir) {
        Ok(entries) => entries,
        // The slice is created lazily. A missing directory is normal before the first grant.
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };

    let mut handles = Vec::new();
    for entry in entries {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.starts_with("tinycorgi-")
            || Path::new(name).extension().is_none_or(|ext| ext != "scope")
        {
            continue;
        }
        if !read_cgroup_populated(&path)? {
            continue;
        }
        let procs = match fs::read_to_string(path.join("cgroup.procs")) {
            Ok(procs) => procs,
            // The job may finish between the population check and the PID scan.
            Err(error) if is_cgroup_removed(&error) && !read_cgroup_populated(&path)? => continue,
            Err(error) => return Err(error),
        };
        // A populated scope may have processes only in descendant cgroups. The named
        // scope is still the cleanup boundary even when there's no root PID to check.
        let root_pid = procs
            .lines()
            .find_map(|line| line.trim().parse::<u32>().ok())
            .unwrap_or(0);
        let start_time_ticks = read_proc_stat_start_time(root_pid).unwrap_or(0);
        handles.push(ContainmentHandle::SystemdScope {
            unit_name: name.to_string(),
            cgroup_path: path.to_string_lossy().into_owned(),
            root_pid,
            start_time_ticks,
        });
    }
    Ok(handles)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StaticTier {
    L3Delegated,
    L2MemoryInfoOnly,
    L1Only,
}

struct StaticLinuxProbe {
    os_family: String,
    tier: StaticTier,
    has_cgroup_kill: bool,
    has_psi_pressure: bool,
    reasons: Vec<String>,
}

impl StaticLinuxProbe {
    fn degraded(reason: &str) -> Self {
        Self {
            os_family: "linux".to_string(),
            tier: StaticTier::L1Only,
            has_cgroup_kill: false,
            has_psi_pressure: false,
            reasons: vec![reason.to_string()],
        }
    }
}

fn detect_os_family() -> String {
    let release = fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    let version = fs::read_to_string("/proc/version").unwrap_or_default();
    if release.to_ascii_lowercase().contains("microsoft")
        || version.to_ascii_lowercase().contains("microsoft")
        || release.to_ascii_lowercase().contains("wsl")
    {
        "wsl2".to_string()
    } else {
        "linux".to_string()
    }
}

/// Additional opt-in admission signals. Only the fixed OS query runs on WSL.
pub async fn host_admission_hold(recovering: bool) -> Option<&'static str> {
    let io = tokio::fs::read_to_string("/proc/pressure/io").await.ok();
    let some = io.as_deref().and_then(|text| parse_psi_memory(text).0);
    match some {
        None => return Some("Linux I/O pressure unavailable"),
        Some(value) if value >= if recovering { 5.0 } else { 10.0 } => {
            return Some("Linux I/O pressure high");
        }
        _ => {}
    }
    if detect_os_family() != "wsl2" {
        return None;
    }
    let mut probe = tokio::process::Command::new(
        "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe",
    );
    probe.current_dir("/mnt/c/Windows/System32")
        .kill_on_drop(true)
        .args(["-NoProfile", "-NonInteractive", "-Command",
            "$os = Get-CimInstance Win32_OperatingSystem -Property FreePhysicalMemory,FreeVirtualMemory -ErrorAction Stop; $os.FreePhysicalMemory; $os.FreeVirtualMemory"]);
    let output = tokio::time::timeout(Duration::from_secs(5), probe.output()).await;
    let Ok(Ok(output)) = output else {
        return Some("Windows memory query unavailable");
    };
    if !output.status.success() {
        return Some("Windows memory query failed");
    }
    windows_memory_hold(&String::from_utf8_lossy(&output.stdout), recovering)
}

fn windows_memory_hold(raw: &str, recovering: bool) -> Option<&'static str> {
    let mut fields = raw.split_whitespace().map(str::parse::<u64>);
    let (Some(Ok(physical)), Some(Ok(commit)), None) =
        (fields.next(), fields.next(), fields.next())
    else {
        return Some("Windows memory counters unavailable");
    };
    let minimum_kib = if recovering { 3 } else { 2 } * 1024 * 1024;
    if physical < minimum_kib {
        Some("Windows physical memory low")
    } else if commit < minimum_kib {
        Some("Windows commit headroom low")
    } else {
        None
    }
}

fn probe_static_linux() -> StaticLinuxProbe {
    let mut reasons = Vec::new();
    let os_family = detect_os_family();
    let uid = nix::unistd::Uid::effective().as_raw();

    let pid1_comm = fs::read_to_string("/proc/1/comm").unwrap_or_default();
    let pid1_is_systemd = pid1_comm.trim() == "systemd";
    if !pid1_is_systemd {
        reasons.push(format!("PID 1 is {:?}, not systemd", pid1_comm.trim()));
    }

    let cgroup2_mounted = Path::new("/sys/fs/cgroup/cgroup.controllers").exists();
    if !cgroup2_mounted {
        reasons.push("unified cgroup v2 hierarchy not mounted at /sys/fs/cgroup".to_string());
    }

    let user_service_cg = format!("/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service");
    let controllers_raw =
        fs::read_to_string(format!("{user_service_cg}/cgroup.controllers")).unwrap_or_default();
    let controllers: Vec<&str> = controllers_raw.split_whitespace().collect();
    let has_memory_controller = controllers.contains(&"memory");
    let has_pids_controller = controllers.contains(&"pids");
    if !has_memory_controller || !has_pids_controller {
        reasons.push(format!(
            "cgroup v2 user delegation at {user_service_cg} missing memory/pids (found: {controllers_raw:?})"
        ));
    }

    let has_cgroup_kill = Path::new(&format!("{user_service_cg}/cgroup.kill")).exists();
    let has_psi_pressure = fs::read_to_string("/proc/pressure/memory")
        .is_ok_and(|raw| parse_psi_memory(&raw).0.is_some());
    if !has_psi_pressure {
        reasons.push("/proc/pressure/memory (PSI) unavailable".to_string());
    }

    let has_mem_available = fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|raw| parse_meminfo_mb(&raw))
        .is_some();
    if !has_mem_available {
        reasons.push("/proc/meminfo unavailable".to_string());
    }

    let tier = if pid1_is_systemd && cgroup2_mounted && has_memory_controller && has_pids_controller
    {
        StaticTier::L3Delegated
    } else if has_mem_available {
        StaticTier::L2MemoryInfoOnly
    } else {
        StaticTier::L1Only
    };

    StaticLinuxProbe {
        os_family,
        tier,
        has_cgroup_kill,
        has_psi_pressure,
        reasons,
    }
}

fn read_linux_pressure_sample() -> Result<HostPressureSample, PlatformError> {
    let Ok(meminfo) = fs::read_to_string("/proc/meminfo") else {
        return sample_sysinfo_pressure().map(bound_host_pressure_by_cgroup);
    };

    let (mem_total_mb, mem_available_mb) = parse_meminfo_mb(&meminfo).ok_or_else(|| {
        PlatformError::PressureProbeFailed(
            "missing MemTotal/MemAvailable in /proc/meminfo".to_string(),
        )
    })?;

    let logical_cores = std::thread::available_parallelism()
        .map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));

    let (psi_memory_some_avg10, psi_memory_full_avg10) =
        fs::read_to_string("/proc/pressure/memory")
            .ok()
            .map_or((None, None), |raw| parse_psi_memory(&raw));

    Ok(bound_host_pressure_by_cgroup(HostPressureSample {
        mem_total_mb,
        mem_available_mb,
        logical_cores,
        psi_memory_some_avg10,
        psi_memory_full_avg10,
        windows_commit_pct: None,
        mac_pressure_level: None,
    }))
}

/// Effective memory capacity imposed by finite `memory.max` limits on ancestor cgroups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct CgroupMemoryCapacity {
    /// Tightest finite `memory.max` across the ancestor hierarchy, in MiB.
    max_mb: Option<u64>,
    /// Smallest remaining allowance below a finite `memory.max`, in MiB.
    available_mb: Option<u64>,
}

/// Bounds this process's host pressure sample by its effective cgroup v2 ancestor memory cap.
fn bound_host_pressure_by_cgroup(sample: HostPressureSample) -> HostPressureSample {
    let Ok(raw) = fs::read_to_string("/proc/self/cgroup") else {
        return sample;
    };
    let Some(group) = parse_unified_cgroup_path(&raw) else {
        return sample;
    };
    let capacity = effective_cgroup_memory_capacity(Path::new(CGROUP2_MOUNT_ROOT), &group);
    bound_host_pressure(sample, capacity)
}

fn bound_host_pressure(
    sample: HostPressureSample,
    capacity: CgroupMemoryCapacity,
) -> HostPressureSample {
    if capacity.max_mb.is_none() && capacity.available_mb.is_none() {
        return sample;
    }
    let mut bounded = sample;
    if let Some(max_mb) = capacity.max_mb {
        bounded.mem_total_mb = bounded.mem_total_mb.min(max_mb);
        bounded.mem_available_mb = bounded.mem_available_mb.min(max_mb);
    }
    if let Some(available_mb) = capacity.available_mb {
        bounded.mem_available_mb = bounded.mem_available_mb.min(available_mb);
    }
    bounded
}

fn parse_unified_cgroup_path(raw: &str) -> Option<String> {
    raw.lines()
        .find_map(|line| line.strip_prefix("0::"))
        .and_then(normalize_cgroup_path)
}

fn normalize_cgroup_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    let mut parts = Vec::new();
    for part in trimmed.split('/') {
        match part {
            "" | "." => {}
            ".." => return None,
            name => parts.push(name),
        }
    }
    Some(format!("/{}", parts.join("/")))
}

fn cgroup_ancestor_prefixes(group: &str) -> Vec<String> {
    let mut prefixes = vec![String::new()];
    let mut accumulated = String::new();
    for part in group.split('/').filter(|part| !part.is_empty()) {
        accumulated.push('/');
        accumulated.push_str(part);
        prefixes.push(accumulated.clone());
    }
    prefixes
}

fn read_cgroup_u64(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse::<u64>().ok()
}

/// Walks the cgroup v2 ancestor chain under `mount_root` and collects the tightest finite limits.
fn effective_cgroup_memory_capacity(mount_root: &Path, group: &str) -> CgroupMemoryCapacity {
    let Some(group) = normalize_cgroup_path(group) else {
        return CgroupMemoryCapacity::default();
    };
    let mut capacity = CgroupMemoryCapacity::default();
    for prefix in cgroup_ancestor_prefixes(&group) {
        let dir = if prefix.is_empty() {
            mount_root.to_path_buf()
        } else {
            mount_root.join(prefix.trim_start_matches('/'))
        };
        let Some(max_bytes) = read_cgroup_u64(&dir.join("memory.max")) else {
            continue;
        };
        let max_mb = max_bytes / BYTES_PER_MB;
        capacity.max_mb = Some(capacity.max_mb.map_or(max_mb, |old| old.min(max_mb)));
        if let Some(current_bytes) = read_cgroup_u64(&dir.join("memory.current")) {
            let available_mb = max_bytes.saturating_sub(current_bytes) / BYTES_PER_MB;
            capacity.available_mb = Some(
                capacity
                    .available_mb
                    .map_or(available_mb, |old| old.min(available_mb)),
            );
        }
    }
    capacity
}

/// Parses `MemTotal` and `MemAvailable` (or `MemFree`) from `/proc/meminfo` into megabytes.
///
/// This reports raw host memory and does not apply cgroup ancestor limits.
#[must_use]
pub fn parse_meminfo_mb(raw: &str) -> Option<(u64, u64)> {
    let mut mem_total_kb = None;
    let mut mem_available_kb = None;
    let mut mem_free_kb = None;

    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let key = parts.next()?;
        let val = parts.next().and_then(|v| v.parse::<u64>().ok());
        match key {
            "MemTotal:" => mem_total_kb = val,
            "MemAvailable:" => mem_available_kb = val,
            "MemFree:" => mem_free_kb = val,
            _ => {}
        }
    }

    let total_mb = mem_total_kb? / 1024;
    let avail_mb = mem_available_kb.or(mem_free_kb)? / 1024;
    if total_mb == 0 {
        return None;
    }
    Some((total_mb, avail_mb))
}

pub(crate) fn parse_psi_memory(raw: &str) -> (Option<f64>, Option<f64>) {
    let mut some_avg10 = None;
    let mut full_avg10 = None;

    for line in raw.lines() {
        let mut tokens = line.split_whitespace();
        let Some(kind) = tokens.next() else {
            continue;
        };
        for tok in tokens {
            if let Some(val_str) = tok.strip_prefix("avg10=")
                && let Ok(val) = val_str.parse::<f64>()
                && val.is_finite()
            {
                if kind == "some" {
                    some_avg10 = Some(val);
                } else if kind == "full" {
                    full_avg10 = Some(val);
                }
            }
        }
    }

    (some_avg10, full_avg10)
}

/// Parses Linux `/proc/<pid>/stat` field 3 (`state`, e.g. `'R'`, `'S'`, `'Z'`).
#[must_use]
pub fn parse_proc_stat_state(raw: &str) -> Option<char> {
    let rparen = raw.rfind(')')?;
    raw.get(rparen + 1..)?.trim_start().chars().next()
}

/// Parses Linux `/proc/<pid>/stat` field 22 (`starttime` in clock ticks) safely even if `comm` contains spaces or `)`.
pub(crate) fn parse_proc_stat_start_time_str(raw: &str) -> Option<u64> {
    let rparen = raw.rfind(')')?;
    let tail = raw.get(rparen + 1..)?.trim_start();
    // Fields after `(comm)` start at field 3 (`state` = index 0); field 22 (`starttime`) is index 19.
    tail.split_whitespace().nth(19)?.parse::<u64>().ok()
}

pub(crate) fn read_proc_stat_start_time(pid: u32) -> io::Result<u64> {
    let path = format!("/proc/{pid}/stat");
    let raw = fs::read_to_string(&path)?;
    parse_proc_stat_start_time_str(&raw).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("could not parse starttime field 22 from {path}"),
        )
    })
}

async fn connect_user_bus() -> Result<zbus::Connection, zbus::Error> {
    if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some_and(|v| !v.is_empty()) {
        return zbus::Connection::session().await;
    }

    let uid = nix::unistd::Uid::effective().as_raw();
    let fallback_sock = format!("/run/user/{uid}/bus");
    if Path::new(&fallback_sock).exists() {
        let addr = format!("unix:path={fallback_sock}");
        return zbus::connection::Builder::address(addr.as_str())
            .build()
            .await;
    }
    zbus::Connection::session().await
}

async fn ping_systemd_manager(conn: &zbus::Connection) -> Result<(), zbus::Error> {
    conn.call_method(
        Some(SYSTEMD_BUS_NAME),
        SYSTEMD_OBJ_PATH,
        Some("org.freedesktop.DBus.Properties"),
        "Get",
        &(SYSTEMD_MGR_IFACE, "Version"),
    )
    .await?;
    Ok(())
}

fn install_pre_exec_sync(
    std_cmd: &mut std::process::Command,
    child_pid_read_raw: i32,
    child_pid_write_raw: i32,
    release_read_raw: i32,
    release_write_raw: i32,
) {
    // SAFETY: Inside `pre_exec` (post-`fork`, pre-`execve`), only async-signal-safe syscalls
    // (`close`, `getpid`, `write`, `read`) are executed with no heap allocation or locks.
    unsafe {
        std_cmd.pre_exec(move || {
            let _ = libc::close(child_pid_read_raw);
            let _ = libc::close(release_write_raw);
            write_child_pid_to_pipe(child_pid_write_raw)?;
            wait_for_release_byte(release_read_raw)
        });
    }
}

fn write_child_pid_to_pipe(child_pid_write_raw: i32) -> io::Result<()> {
    // SAFETY: `libc::getpid` and `libc::write` are async-signal-safe.
    unsafe {
        let pid = libc::getpid();
        let pid_bytes = pid.to_ne_bytes();
        let mut offset = 0usize;
        while offset < pid_bytes.len() {
            let n = libc::write(
                child_pid_write_raw,
                pid_bytes[offset..].as_ptr().cast(),
                pid_bytes.len() - offset,
            );
            if n > 0 {
                offset += n as usize;
            } else {
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return Err(err);
            }
        }
    }
    Ok(())
}

fn wait_for_release_byte(release_read_raw: i32) -> io::Result<()> {
    let mut go_buf = [0u8; 1];
    loop {
        // SAFETY: `libc::read` into a local byte buffer is async-signal-safe.
        let n = unsafe { libc::read(release_read_raw, go_buf.as_mut_ptr().cast(), 1) };
        if n == 1 {
            if go_buf[0] == 1 {
                return Ok(());
            }
            return Err(io::Error::other("containment setup aborted by parent"));
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "containment pipe closed before child release",
            ));
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(err);
    }
}

async fn spawn_l3_systemd_scope(
    cmd: PreparedCommand,
    spec: ContainmentSpec,
    _caps: &PlatformCapabilities,
    bus_conn: Option<zbus::Connection>,
) -> Result<ContainedChild, PlatformError> {
    let (pid_read_fd, pid_write_fd) = pipe2(OFlag::O_CLOEXEC)
        .map_err(|err| PlatformError::SpawnFailed(format!("pid pipe2 failed: {err}")))?;
    let (go_read_fd, go_write_fd) = pipe2(OFlag::O_CLOEXEC)
        .map_err(|err| PlatformError::SpawnFailed(format!("go pipe2 failed: {err}")))?;

    let mut std_cmd = build_std_command(&cmd);
    install_pre_exec_sync(
        &mut std_cmd,
        pid_read_fd.as_raw_fd(),
        pid_write_fd.as_raw_fd(),
        go_read_fd.as_raw_fd(),
        go_write_fd.as_raw_fd(),
    );

    // Move `pid_write_fd` and `go_read_fd` into the blocking spawn task so if `spawn()` fails
    // before `fork()`, dropping `pid_write_fd` immediately wakes the PID reader with EOF.
    let mut tokio_cmd = Command::from(std_cmd);
    let spawn_handle = tokio::task::spawn_blocking(move || {
        let _child_pipe_ends = (pid_write_fd, go_read_fd);
        tokio_cmd.spawn()
    });

    let child_pid = match read_child_pid(pid_read_fd).await {
        Ok(pid) => pid,
        Err(pipe_err) => {
            drop(go_write_fd);
            return match spawn_handle.await {
                Ok(Err(spawn_err)) => Err(PlatformError::SpawnFailed(spawn_err.to_string())),
                _ => Err(PlatformError::SpawnFailed(format!(
                    "failed to read pre_exec child PID: {pipe_err}"
                ))),
            };
        }
    };

    let start_time_ticks = read_proc_stat_start_time(child_pid).map_err(|err| {
        PlatformError::ContainmentSetupFailed(format!(
            "failed to read /proc/{child_pid}/stat while frozen: {err}"
        ))
    })?;

    let unit_name = format!("tinycorgi-{}.scope", spec.lease_id.as_str());
    let setup_res = setup_transient_scope(&unit_name, child_pid, &spec, bus_conn).await;

    let (cgroup_path, connection) = match setup_res {
        Ok(scope) => scope,
        Err(err) => {
            // Abort frozen child cleanly before execve by closing go pipe.
            drop(go_write_fd);
            let _ = spawn_handle.await;
            return Err(err);
        }
    };

    ensure_oom_group_enabled(&cgroup_path);
    let tracker =
        CgroupStatsTracker::attach(&cgroup_path, &unit_name, spec.memory_max_mb, connection);
    let stats_reader = tracker.reader();

    if let Err(err) = send_go_byte(go_write_fd).await {
        let _ = spawn_handle.await;
        return Err(PlatformError::SpawnFailed(format!(
            "failed to release pre_exec child via go pipe: {err}"
        )));
    }

    let tokio_child = spawn_handle
        .await
        .map_err(|err| PlatformError::SpawnFailed(format!("spawn_blocking join error: {err}")))?
        .map_err(|err| PlatformError::SpawnFailed(err.to_string()))?;

    let cgroup_str = cgroup_path.to_string_lossy().into_owned();
    let handle = ContainmentHandle::SystemdScope {
        unit_name,
        cgroup_path: cgroup_str,
        root_pid: child_pid,
        start_time_ticks,
    };

    Ok(ContainedChild::new(
        tokio_child,
        handle,
        Box::new(tracker),
        stats_reader,
    ))
}

async fn read_child_pid(pid_read_fd: OwnedFd) -> io::Result<u32> {
    tokio::task::spawn_blocking(move || {
        // SAFETY: `pid_read_fd` is exclusively owned by this blocking task.
        let mut file = File::from(pid_read_fd);
        let mut buf = [0u8; 4];
        file.read_exact(&mut buf)?;
        let raw_pid = i32::from_ne_bytes(buf);
        u32::try_from(raw_pid).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid child PID {raw_pid}"),
            )
        })
    })
    .await
    .map_err(io::Error::other)?
}

async fn send_go_byte(go_write_fd: OwnedFd) -> io::Result<()> {
    tokio::task::spawn_blocking(move || {
        let mut file = File::from(go_write_fd);
        file.write_all(&[1u8])?;
        file.flush()
    })
    .await
    .map_err(io::Error::other)?
}

async fn setup_transient_scope(
    unit_name: &str,
    child_pid: u32,
    spec: &ContainmentSpec,
    bus_conn: Option<zbus::Connection>,
) -> Result<(PathBuf, zbus::Connection), PlatformError> {
    let conn = match bus_conn {
        Some(conn) => conn,
        None => connect_user_bus().await.map_err(|err| {
            PlatformError::ContainmentSetupFailed(format!(
                "D-Bus user session connect failed: {err}"
            ))
        })?,
    };

    let pids = vec![child_pid];
    let slice_name = tinycorgi_slice_name();
    let mut props: Vec<(&str, Variant<'_>)> = vec![
        (
            "Description",
            Variant::from("tinycorgi managed workload scope"),
        ),
        ("Slice", Variant::from(slice_name.as_str())),
        ("CollectMode", Variant::from("inactive")),
        ("PIDs", Variant::from(pids)),
        ("MemoryAccounting", Variant::from(true)),
        ("CPUAccounting", Variant::from(true)),
        ("TasksAccounting", Variant::from(true)),
        ("OOMPolicy", Variant::from("kill")),
        ("CPUWeight", Variant::from(u64::from(spec.cpu_weight))),
    ];

    if let Some(high_mb) = spec.memory_high_mb {
        props.push((
            "MemoryHigh",
            Variant::from(high_mb.saturating_mul(1024 * 1024)),
        ));
    }
    if let Some(max_mb) = spec.memory_max_mb {
        props.push((
            "MemoryMax",
            Variant::from(max_mb.saturating_mul(1024 * 1024)),
        ));
    }
    if let Some(swap_max_mb) = spec.memory_swap_max_mb {
        props.push((
            "MemorySwapMax",
            Variant::from(swap_max_mb.saturating_mul(1024 * 1024)),
        ));
    }

    let aux: Vec<(&str, Vec<(&str, Variant<'_>)>)> = Vec::new();
    let call_res = conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            SYSTEMD_OBJ_PATH,
            Some(SYSTEMD_MGR_IFACE),
            "StartTransientUnit",
            &(unit_name, "replace", &props, &aux),
        )
        .await;

    if let Err(first_err) = call_res {
        let msg = first_err.to_string();
        if msg.contains("UnitExists") {
            let _ = conn
                .call_method(
                    Some(SYSTEMD_BUS_NAME),
                    SYSTEMD_OBJ_PATH,
                    Some(SYSTEMD_MGR_IFACE),
                    "ResetFailedUnit",
                    &unit_name,
                )
                .await;
            conn.call_method(
                Some(SYSTEMD_BUS_NAME),
                SYSTEMD_OBJ_PATH,
                Some(SYSTEMD_MGR_IFACE),
                "StartTransientUnit",
                &(unit_name, "replace", &props, &aux),
            )
            .await
            .map_err(|err| {
                PlatformError::ContainmentSetupFailed(format!(
                    "StartTransientUnit({unit_name}) failed after reset: {err}"
                ))
            })?;
        } else {
            return Err(PlatformError::ContainmentSetupFailed(format!(
                "StartTransientUnit({unit_name}) failed: {first_err}"
            )));
        }
    }

    let path = wait_for_scope_cgroup(child_pid, unit_name).await?;
    Ok((path, conn))
}

async fn wait_for_scope_cgroup(child_pid: u32, unit_name: &str) -> Result<PathBuf, PlatformError> {
    let proc_cgroup = format!("/proc/{child_pid}/cgroup");
    let deadline = tokio::time::Instant::now() + SCOPE_ATTACH_TIMEOUT;

    while tokio::time::Instant::now() < deadline {
        if let Ok(content) = fs::read_to_string(&proc_cgroup)
            && let Some(rel) = extract_v2_cgroup_relpath(&content)
            && rel.ends_with(unit_name)
        {
            return Ok(PathBuf::from(format!("/sys/fs/cgroup{rel}")));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    Err(PlatformError::ContainmentSetupFailed(format!(
        "timed out waiting for PID {child_pid} to appear inside {unit_name}"
    )))
}

fn extract_v2_cgroup_relpath(raw: &str) -> Option<&str> {
    for line in raw.lines() {
        if let Some(rel) = line.strip_prefix("0::") {
            return Some(rel.trim());
        }
    }
    None
}

fn ensure_oom_group_enabled(cgroup_path: &Path) {
    let oom_group = cgroup_path.join("memory.oom.group");
    if let Ok(raw) = fs::read_to_string(&oom_group)
        && raw.trim() == "0"
    {
        let _ = fs::write(&oom_group, b"1\n");
    }
}

impl ContainedChild {
    /// Interrupt the managed Linux scope or process group, then reap its root.
    pub async fn interrupt_and_wait(
        &mut self,
        grace: Duration,
    ) -> Result<std::process::ExitStatus, PlatformError> {
        stop_handle(self.handle(), grace, nix::sys::signal::Signal::SIGINT).await?;
        self.wait_for_exit().await
    }
}

async fn stop_handle(
    handle: &ContainmentHandle,
    grace: Duration,
    signal: nix::sys::signal::Signal,
) -> Result<(), PlatformError> {
    match handle {
        ContainmentHandle::SystemdScope {
            unit_name,
            cgroup_path,
            root_pid,
            start_time_ticks,
        } => {
            terminate_systemd_scope(
                unit_name,
                cgroup_path,
                *root_pid,
                *start_time_ticks,
                grace,
                signal,
            )
            .await
        }
        ContainmentHandle::ProcessGroup { .. } | ContainmentHandle::Win32Job { .. } => {
            super::fallback::stop_process_group(handle, grace, signal).await
        }
    }
}

async fn terminate_systemd_scope(
    unit_name: &str,
    cgroup_path: &str,
    root_pid: u32,
    expected_start_time: u64,
    grace: Duration,
    signal: nix::sys::signal::Signal,
) -> Result<(), PlatformError> {
    let cg = Path::new(cgroup_path);
    if !unit_name.starts_with("tinycorgi-")
        || Path::new(unit_name)
            .extension()
            .is_none_or(|ext| ext != "scope")
        || cg.file_name().is_none_or(|name| name != unit_name)
        || !cg.starts_with("/sys/fs/cgroup")
        || cg
            .components()
            .any(|part| part == std::path::Component::ParentDir)
    {
        return Err(PlatformError::TerminateFailed(
            "invalid tinycorgi scope path".into(),
        ));
    }
    if !read_cgroup_populated(cg)? {
        return Ok(());
    }
    if expected_start_time != 0
        && let Ok(actual) = read_proc_stat_start_time(root_pid)
        && actual != expected_start_time
    {
        return Err(PlatformError::HandleMismatch {
            expected: expected_start_time,
            actual,
        });
    }

    if !grace.is_zero() {
        let started = tokio::time::Instant::now();
        let _ = tokio::time::timeout(
            grace.min(SCOPE_ATTACH_TIMEOUT),
            signal_scope(unit_name, signal as i32),
        )
        .await;
        if wait_for_empty_cgroup(cg, grace.saturating_sub(started.elapsed())).await? {
            return Ok(());
        }
    }

    if let Err(write_err) = fs::write(cg.join("cgroup.kill"), b"1")
        && read_cgroup_populated(cg)?
    {
        let result =
            tokio::time::timeout(SCOPE_ATTACH_TIMEOUT, signal_scope(unit_name, libc::SIGKILL))
                .await;
        if !matches!(result, Ok(Ok(()))) && read_cgroup_populated(cg)? {
            return Err(PlatformError::TerminateFailed(format!(
                "cannot kill scope {unit_name}: cgroup.kill: {write_err}, KillUnit: {result:?}"
            )));
        }
    }
    if wait_for_empty_cgroup(cg, SCOPE_ATTACH_TIMEOUT).await? {
        Ok(())
    } else {
        Err(PlatformError::TerminateFailed(format!(
            "scope {unit_name} remains populated"
        )))
    }
}

async fn signal_scope(unit_name: &str, signal: i32) -> Result<(), zbus::Error> {
    connect_user_bus()
        .await?
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            SYSTEMD_OBJ_PATH,
            Some(SYSTEMD_MGR_IFACE),
            "KillUnit",
            &(unit_name, "all", signal),
        )
        .await?;
    Ok(())
}

async fn wait_for_empty_cgroup(cg: &Path, wait: Duration) -> io::Result<bool> {
    let started = tokio::time::Instant::now();
    while read_cgroup_populated(cg)? {
        if started.elapsed() >= wait {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(true)
}

fn read_cgroup_populated(cg: &Path) -> io::Result<bool> {
    let raw = match fs::read_to_string(cg.join("cgroup.events")) {
        Ok(raw) => raw,
        // The cgroup can disappear while an open cgroup.events file is being read.
        Err(err)
            if (err.kind() == io::ErrorKind::NotFound
                || err.raw_os_error() == Some(libc::ENODEV))
                && !cg.try_exists()? =>
        {
            return Ok(false);
        }
        Err(err) => return Err(err),
    };
    match raw.lines().find_map(|line| line.strip_prefix("populated ")) {
        Some("0") => Ok(false),
        Some("1") => Ok(true),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "cgroup.events has no valid populated field",
        )),
    }
}

#[derive(Debug)]
struct CgroupStatsState {
    stats: Mutex<ContainmentStats>,
}

impl StatsReader for CgroupStatsState {
    fn snapshot(&self) -> ContainmentStats {
        self.stats.lock().map(|guard| *guard).unwrap_or_default()
    }
}

struct CgroupStatsTracker {
    unit_name: String,
    connection: zbus::Connection,
    memory_max_mb: Option<u64>,
    state: Arc<CgroupStatsState>,
    stop_write_fd: Option<OwnedFd>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl CgroupStatsTracker {
    fn attach(
        cgroup_path: &Path,
        unit_name: &str,
        memory_max_mb: Option<u64>,
        connection: zbus::Connection,
    ) -> Self {
        let state = Arc::new(CgroupStatsState {
            stats: Mutex::new(ContainmentStats::default()),
        });

        let ev_file = OpenOptions::new()
            .read(true)
            .open(cgroup_path.join("memory.events"))
            .ok();
        let pk_file = OpenOptions::new()
            .read(true)
            .open(cgroup_path.join("memory.peak"))
            .ok();
        let cur_file = OpenOptions::new()
            .read(true)
            .open(cgroup_path.join("memory.current"))
            .ok();

        sample_cgroup_fds(
            ev_file.as_ref(),
            pk_file.as_ref(),
            cur_file.as_ref(),
            &state.stats,
        );

        let Ok((stop_r, stop_w)) = pipe2(OFlag::O_CLOEXEC | OFlag::O_NONBLOCK) else {
            return Self {
                unit_name: unit_name.to_string(),
                connection,
                memory_max_mb,
                state,
                stop_write_fd: None,
                worker: None,
            };
        };

        let cpu_file = File::open(cgroup_path.join("cpu.stat")).ok();
        let worker_state = Arc::clone(&state);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let worker = std::thread::Builder::new()
            .name("tc-cgroup-mon".to_string())
            .spawn(move || {
                let _ = ready_tx.send(());
                monitor_cgroup_loop(
                    ev_file.as_ref(),
                    pk_file.as_ref(),
                    cur_file.as_ref(),
                    cpu_file.as_ref(),
                    &stop_r,
                    &worker_state.stats,
                );
            })
            .ok();
        if worker.is_some() {
            let _ = ready_rx.recv();
        }

        Self {
            unit_name: unit_name.to_string(),
            connection,
            memory_max_mb,
            state,
            stop_write_fd: Some(stop_w),
            worker,
        }
    }

    fn reader(&self) -> Arc<dyn StatsReader> {
        Arc::clone(&self.state) as Arc<dyn StatsReader>
    }
}

impl Drop for CgroupStatsTracker {
    fn drop(&mut self) {
        drop(self.stop_write_fd.take());
    }
}

impl StatsReader for CgroupStatsTracker {
    fn snapshot(&self) -> ContainmentStats {
        self.state.snapshot()
    }
}

#[async_trait]
impl StatsTracker for CgroupStatsTracker {
    async fn finish(&mut self) -> ContainmentStats {
        let started = std::time::Instant::now();
        if let Some(fd) = self.stop_write_fd.take() {
            let mut file = File::from(fd);
            let _ = file.write_all(&[1u8]);
        }
        if let Some(handle) = self.worker.take() {
            let _ = tokio::task::spawn_blocking(move || handle.join()).await;
        }
        let mut snap = self.state.snapshot();
        snap.cgroup_stats_finish = Some(started.elapsed());
        if snap.cgroup_oom_kills > 0 {
            return snap;
        }
        let query_started = std::time::Instant::now();
        let killed = query_scope_oom_and_reset_failed(&self.connection, &self.unit_name).await;
        snap.systemd_oom_check = Some(query_started.elapsed());
        if killed {
            snap.cgroup_oom_kills = 1;
            if snap.peak_mb.unwrap_or(0) == 0
                && let Some(max_mb) = self.memory_max_mb
            {
                snap.peak_mb = Some(max_mb);
            }
        }
        snap
    }
}

async fn dbus_get_string_property(
    conn: &zbus::Connection,
    path: &zbus::OwnedObjectPath,
    iface: &str,
    prop: &str,
) -> Result<Option<String>, ()> {
    let reply = match conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            path.as_ref(),
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &(iface, prop),
        )
        .await
    {
        Ok(reply) => reply,
        // A successfully drained transient scope can disappear between polls.
        Err(zbus::Error::MethodError(name, _, _))
            if matches!(
                name.as_str(),
                "org.freedesktop.DBus.Error.UnknownObject" | "org.freedesktop.systemd1.NoSuchUnit"
            ) =>
        {
            return Ok(None);
        }
        Err(_) => return Err(()),
    };
    let val = reply
        .body()
        .deserialize::<zbus::OwnedVariant>()
        .map_err(|_| ())?;
    String::try_from(val).map(Some).map_err(|_| ())
}

async fn query_scope_oom_and_reset_failed(connection: &zbus::Connection, unit_name: &str) -> bool {
    // The session bus may have restarted during a long job. Retry reads once,
    // sharing the poll budget and never replaying ResetFailedUnit.
    let mut remaining = SCOPE_POLL_DELAYS_MS.len() + 1;
    let mut connection = connection.clone();
    let result = tokio::time::timeout(SCOPE_ATTACH_TIMEOUT, async {
        let first = poll_scope_result(&connection, unit_name, &mut remaining).await;
        if first.is_ok() || remaining == 0 {
            return first;
        }
        connection = connect_user_bus().await.map_err(|_| ())?;
        poll_scope_result(&connection, unit_name, &mut remaining).await
    })
    .await;
    let Ok(Ok(Some(result))) = result else {
        return false;
    };
    // A slow reset must not discard a known OOM result.
    let _ = tokio::time::timeout(
        SCOPE_ATTACH_TIMEOUT,
        connection.call_method(
            Some(SYSTEMD_BUS_NAME),
            SYSTEMD_OBJ_PATH,
            Some(SYSTEMD_MGR_IFACE),
            "ResetFailedUnit",
            &unit_name,
        ),
    )
    .await;
    result == "oom-kill"
}

// Probe sooner for short jobs while retaining ten reads and the 90 ms delay budget.
const SCOPE_POLL_DELAYS_MS: [u64; 9] = [2, 4, 6, 8, 10, 12, 14, 16, 18];

// Only failed units have a Result to read and a failed state to reset.
async fn poll_scope_result(
    conn: &zbus::Connection,
    unit_name: &str,
    remaining: &mut usize,
) -> Result<Option<String>, ()> {
    // The object path is stable for the lifetime of this unit. Resolve again on reconnect.
    let reply = match conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            SYSTEMD_OBJ_PATH,
            Some(SYSTEMD_MGR_IFACE),
            "GetUnit",
            &unit_name,
        )
        .await
    {
        Ok(reply) => reply,
        Err(zbus::Error::MethodError(name, _, _))
            if name.as_str() == "org.freedesktop.systemd1.NoSuchUnit" =>
        {
            return Ok(None);
        }
        Err(_) => return Err(()),
    };
    let unit_path = reply
        .body()
        .deserialize::<zbus::OwnedObjectPath>()
        .map_err(|_| ())?;
    while *remaining > 0 {
        *remaining -= 1;
        let Some(state) = dbus_get_string_property(
            conn,
            &unit_path,
            "org.freedesktop.systemd1.Unit",
            "ActiveState",
        )
        .await?
        else {
            return Ok(None);
        };
        if state == "failed" {
            return dbus_get_string_property(
                conn,
                &unit_path,
                "org.freedesktop.systemd1.Scope",
                "Result",
            )
            .await;
        }
        if state == "inactive" || *remaining == 0 {
            break;
        }
        let delay = SCOPE_POLL_DELAYS_MS[SCOPE_POLL_DELAYS_MS.len() - *remaining];
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    Ok(None)
}

fn monitor_cgroup_loop(
    ev_file: Option<&File>,
    pk_file: Option<&File>,
    cur_file: Option<&File>,
    cpu_file: Option<&File>,
    stop_r: &OwnedFd,
    stats: &Mutex<ContainmentStats>,
) {
    let mut iter_count = 0u32;
    loop {
        let mut fds = [
            libc::pollfd {
                fd: ev_file.map_or(-1, AsRawFd::as_raw_fd),
                events: libc::POLLPRI | libc::POLLERR,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_r.as_raw_fd(),
                events: libc::POLLIN | libc::POLLHUP,
                revents: 0,
            },
        ];
        let (ptr, nfds) = if ev_file.is_some() {
            (fds.as_mut_ptr(), 2)
        } else {
            (fds[1..].as_mut_ptr(), 1)
        };

        let timeout_ms = if iter_count < 10 {
            10
        } else {
            CGROUP_POLL_TIMEOUT_MS
        };
        iter_count = iter_count.saturating_add(1);

        // SAFETY: `ptr` points into stack-pinned `fds` for `nfds` valid entries and owned FDs.
        let rc = unsafe { libc::poll(ptr, nfds, timeout_ms) };
        if rc < 0 && Errno::last() == Errno::EINTR {
            continue;
        }

        let stop_signaled = fds[1].revents != 0;
        let ev_triggered =
            ev_file.is_some() && (fds[0].revents & (libc::POLLPRI | libc::POLLERR)) != 0;

        // Fast path: on memory.events POLLPRI (`high`/`max` often immediately preceding `oom_kill`),
        // read `memory.events` in 1 syscall so we re-arm `poll` cleanly; once `oom_kill > 0`, also
        // snapshot `memory.peak` before `systemd` removes the scope.
        if ev_triggered && !stop_signaled {
            match sample_memory_events_only(ev_file, stats) {
                EventsPollOutcome::Alive {
                    oom_detected: false,
                } => continue,
                EventsPollOutcome::Alive { oom_detected: true } => {
                    if !sample_cgroup_fds(ev_file, pk_file, cur_file, stats) {
                        break;
                    }
                    continue;
                }
                EventsPollOutcome::Removed => break,
            }
        }

        if let Some(raw) = cpu_file.and_then(|file| pread_to_string(file, 1024).ok()) {
            let field = |key: &str| {
                raw.lines()
                    .find_map(|line| line.strip_prefix(key))?
                    .parse::<u64>()
                    .ok()
            };
            if let Some(usage) = field("usage_usec ")
                && let Ok(mut snapshot) = stats.lock()
            {
                snapshot.scope_cpu =
                    Some((usage, field("nr_throttled "), field("throttled_usec ")));
            }
        }
        let alive = sample_cgroup_fds(ev_file, pk_file, cur_file, stats);
        if stop_signaled || !alive {
            break;
        }
    }
}

enum EventsPollOutcome {
    Alive { oom_detected: bool },
    Removed,
}

fn sample_memory_events_only(
    ev_file: Option<&File>,
    stats: &Mutex<ContainmentStats>,
) -> EventsPollOutcome {
    let Some(file) = ev_file else {
        return EventsPollOutcome::Alive {
            oom_detected: false,
        };
    };
    match pread_to_string(file, CGROUP_EVENTS_BUF_LEN) {
        Ok(raw) => {
            let (high_events, oom_kills) = parse_memory_events(&raw);
            if let Ok(mut guard) = stats.lock() {
                guard.cgroup_memory_high_events = guard.cgroup_memory_high_events.max(high_events);
                guard.cgroup_oom_kills = guard.cgroup_oom_kills.max(oom_kills);
            }
            EventsPollOutcome::Alive {
                oom_detected: oom_kills > 0,
            }
        }
        Err(err) if is_cgroup_removed(&err) => EventsPollOutcome::Removed,
        Err(_) => EventsPollOutcome::Alive {
            oom_detected: false,
        },
    }
}

/// Reads cgroup v2 `memory.events`, `memory.peak`, and `memory.current` via `pread` so open FDs
/// capture OOM telemetry right as `systemd` unlinks the cgroup; returns `false` on `ENODEV`.
fn sample_cgroup_fds(
    ev_file: Option<&File>,
    pk_file: Option<&File>,
    cur_file: Option<&File>,
    stats: &Mutex<ContainmentStats>,
) -> bool {
    let mut still_alive = true;

    let parsed_events =
        ev_file.and_then(|file| match pread_to_string(file, CGROUP_EVENTS_BUF_LEN) {
            Ok(raw) => Some(parse_memory_events(&raw)),
            Err(err) if is_cgroup_removed(&err) => {
                still_alive = false;
                None
            }
            Err(_) => None,
        });

    let parsed_peak_mb =
        pk_file.and_then(|file| match pread_to_string(file, CGROUP_SCALAR_BUF_LEN) {
            Ok(raw) => raw.trim().parse::<u64>().ok().map(bytes_to_mb_ceil),
            Err(err) if is_cgroup_removed(&err) => {
                still_alive = false;
                None
            }
            Err(_) => None,
        });

    let parsed_cur_mb =
        cur_file.and_then(|file| match pread_to_string(file, CGROUP_SCALAR_BUF_LEN) {
            Ok(raw) => raw.trim().parse::<u64>().ok().map(bytes_to_mb_ceil),
            Err(err) if is_cgroup_removed(&err) => {
                still_alive = false;
                None
            }
            Err(_) => None,
        });

    if let Ok(mut guard) = stats.lock() {
        if let Some((high_events, oom_kills)) = parsed_events {
            guard.cgroup_memory_high_events = guard.cgroup_memory_high_events.max(high_events);
            guard.cgroup_oom_kills = guard.cgroup_oom_kills.max(oom_kills);
        }
        if let Some(cur_mb) = parsed_cur_mb {
            guard.current_mb = cur_mb;
            let best_peak = guard.peak_mb.unwrap_or(0).max(cur_mb);
            guard.peak_mb = Some(best_peak);
        }
        if let Some(pk_mb) = parsed_peak_mb {
            guard.cgroup_peak_mb = Some(guard.cgroup_peak_mb.unwrap_or(0).max(pk_mb));
            guard.peak_mb = Some(guard.peak_mb.unwrap_or(0).max(pk_mb));
        }
    }

    still_alive
}

fn is_cgroup_removed(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::ENODEV | libc::ENOENT))
}

fn pread_to_string(file: &File, capacity: usize) -> io::Result<String> {
    use std::os::unix::fs::FileExt;
    let mut buf = vec![0u8; capacity];
    let n = file.read_at(&mut buf, 0)?;
    buf.truncate(n);
    String::from_utf8(buf).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

pub(crate) fn parse_memory_events(raw: &str) -> (u64, u64) {
    let mut high = 0u64;
    let mut oom_kill = 0u64;
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "high" => high = val,
            "oom_kill" => oom_kill = val,
            _ => {}
        }
    }
    (high, oom_kill)
}

pub(crate) const fn bytes_to_mb_ceil(bytes: u64) -> u64 {
    bytes.div_ceil(1024 * 1024)
}

#[cfg(test)]
mod tests {
    use super::{
        CgroupMemoryCapacity, StaticLinuxProbe, StaticTier, bound_host_pressure, bytes_to_mb_ceil,
        capabilities_from_probe, discover_linux_active_scopes, effective_cgroup_memory_capacity,
        extract_v2_cgroup_relpath, parse_meminfo_mb, parse_memory_events,
        parse_proc_stat_start_time_str, parse_psi_memory, parse_unified_cgroup_path,
        windows_memory_hold,
    };
    use crate::scheduler::HostPressureSample;
    use std::{fs, io};
    use tinycorgi_protocol::{CapabilityLevel, ContainmentHandle};

    fn test_probe(tier: StaticTier, has_cgroup_kill: bool) -> StaticLinuxProbe {
        StaticLinuxProbe {
            os_family: "linux".to_string(),
            tier,
            has_cgroup_kill,
            has_psi_pressure: true,
            reasons: Vec::new(),
        }
    }

    #[test]
    fn capability_levels_and_reasons_do_not_change_with_connection_reuse() {
        let l3 = capabilities_from_probe(test_probe(StaticTier::L3Delegated, true), true);
        assert_eq!(l3.level, CapabilityLevel::L3Contain);
        assert!(l3.has_kernel_memory_high && l3.has_kernel_memory_max);
        assert!(l3.has_atomic_tree_kill);
        assert_eq!(l3.degradation_reasons, Vec::<String>::new());

        let unreachable = capabilities_from_probe(test_probe(StaticTier::L3Delegated, true), false);
        assert_eq!(unreachable.level, CapabilityLevel::L2Shape);
        assert!(!unreachable.has_kernel_memory_high && !unreachable.has_atomic_tree_kill);
        assert!(
            unreachable
                .degradation_reasons
                .iter()
                .any(|r| r.contains("unreachable"))
        );

        let l2 = capabilities_from_probe(test_probe(StaticTier::L2MemoryInfoOnly, false), true);
        assert_eq!(l2.level, CapabilityLevel::L2Shape);

        let l1 = capabilities_from_probe(test_probe(StaticTier::L1Only, false), false);
        assert_eq!(l1.level, CapabilityLevel::L1Supervise);
    }

    #[test]
    fn discovery_only_accepts_an_absent_slice_as_empty() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let slice = dir.path().join("tinycorgi.slice");
        assert_eq!(discover_linux_active_scopes(&slice)?, []);
        fs::write(&slice, "not a cgroup directory")?;
        assert_eq!(
            discover_linux_active_scopes(&slice)
                .expect_err("scan must confirm absence")
                .kind(),
            io::ErrorKind::NotADirectory
        );
        Ok(())
    }

    #[test]
    fn discovery_requires_evidence_and_can_retry_a_populated_scope() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let scope = dir.path().join("tinycorgi-tc_00000001.scope");
        fs::create_dir(&scope)?;
        let events = scope.join("cgroup.events");
        fs::write(&events, "populated unknown\n")?;
        assert_eq!(
            discover_linux_active_scopes(dir.path())
                .expect_err("unreadable state is not empty")
                .kind(),
            io::ErrorKind::InvalidData
        );
        fs::write(&events, "populated 1\n")?;
        assert!(discover_linux_active_scopes(dir.path()).is_err());
        fs::write(scope.join("cgroup.procs"), "")?;
        assert!(matches!(
            discover_linux_active_scopes(dir.path())?.as_slice(),
            [ContainmentHandle::SystemdScope { root_pid: 0, .. }]
        ));
        fs::write(&events, "populated 0\n")?;
        assert_eq!(discover_linux_active_scopes(dir.path())?, []);

        fs::write(&events, "populated 1\n")?;
        let current_pid = std::process::id();
        fs::write(scope.join("cgroup.procs"), format!("{current_pid}\n"))?;
        let handles = discover_linux_active_scopes(dir.path())?;
        assert!(
            matches!(
                handles.as_slice(),
                [ContainmentHandle::SystemdScope {
                    root_pid,
                    start_time_ticks,
                    ..
                }] if *root_pid == current_pid && *start_time_ticks > 0
            ),
            "populated scope must preserve its root PID and start time: {handles:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_wait_accepts_an_empty_scope_with_a_large_grace() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("cgroup.events"), "populated 0\n")?;
        assert!(super::wait_for_empty_cgroup(dir.path(), std::time::Duration::MAX).await?);
        Ok(())
    }

    #[test]
    fn parses_proc_stat_start_time_with_spaces_and_parens_in_comm() {
        let sample = "4210 (my (weird) proc) S 1 4210 4210 0 -1 4194304 100 0 0 0 1 2 3 4 20 0 1 0 987654321 12345 67";
        assert_eq!(parse_proc_stat_start_time_str(sample), Some(987_654_321));
    }

    #[test]
    fn windows_admission_requires_both_counters_and_recovery_margin() {
        assert_eq!(windows_memory_hold("3145728\r\n3145728\r\n", true), None);
        assert_eq!(windows_memory_hold("2500000 2500000", false), None);
        for raw in [
            "",
            "5000000",
            "bad 5000000",
            "1 5000000",
            "5000000 0",
            "5000000 5000000 1",
        ] {
            assert!(windows_memory_hold(raw, false).is_some());
        }
        assert!(windows_memory_hold("2500000 2500000", true).is_some());
    }

    #[test]
    fn parses_meminfo_psi_and_memory_events() {
        let meminfo = "MemTotal:       12251692 kB\nMemFree:          431608 kB\nMemAvailable:    8669256 kB\n";
        assert_eq!(parse_meminfo_mb(meminfo), Some((11964, 8466)));

        let psi = "some avg10=12.50 avg60=4.20 avg300=1.00 total=100\nfull avg10=3.75 avg60=1.10 avg300=0.20 total=50\n";
        assert_eq!(parse_psi_memory(psi), (Some(12.5), Some(3.75)));

        let events = "low 0\nhigh 14\nmax 35\noom 1\noom_kill 2\noom_group_kill 1\n";
        assert_eq!(parse_memory_events(events), (14, 2));
        assert_eq!(bytes_to_mb_ceil(16_777_216), 16);
    }

    #[test]
    fn extracts_cgroup_v2_relpath() {
        assert_eq!(
            extract_v2_cgroup_relpath(
                "0::/user.slice/user-1000.slice/tinycorgi.slice/tinycorgi-tc_1.scope\n"
            ),
            Some("/user.slice/user-1000.slice/tinycorgi.slice/tinycorgi-tc_1.scope")
        );
    }

    #[test]
    fn parses_only_normalized_unified_cgroup_paths() {
        assert_eq!(
            parse_unified_cgroup_path("2:cpu:/legacy\n0::/user.slice/user-1000.slice\n").as_deref(),
            Some("/user.slice/user-1000.slice")
        );
        assert_eq!(parse_unified_cgroup_path("0::/\n").as_deref(), Some("/"));
        for raw in [
            "",
            "2:cpu:/legacy\n",
            "0::relative/path\n",
            "0::/../../escape\n",
            "0::/user/../escape\n",
        ] {
            assert!(parse_unified_cgroup_path(raw).is_none(), "accepted {raw:?}");
        }
    }

    #[test]
    fn effective_cgroup_capacity_keeps_tightest_max_and_headroom() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        fs::write(root.join("memory.max"), "max\n")?;
        let slice = root.join("user.slice");
        fs::create_dir(&slice)?;
        fs::write(slice.join("memory.max"), "17179869184\n")?; // 16 GiB
        fs::write(slice.join("memory.current"), "16642998272\n")?; // 15.5 GiB
        let leaf = slice.join("session.scope");
        fs::create_dir(&leaf)?;
        fs::write(leaf.join("memory.max"), "8589934592\n")?; // 8 GiB
        fs::write(leaf.join("memory.current"), "1073741824\n")?; // 1 GiB

        let capacity = effective_cgroup_memory_capacity(root, "/user.slice/session.scope");
        assert_eq!(
            capacity,
            CgroupMemoryCapacity {
                max_mb: Some(8192),
                available_mb: Some(512),
            }
        );

        fs::write(slice.join("memory.current"), "1048576000\n")?; // 1000 MiB
        let capacity = effective_cgroup_memory_capacity(root, "/user.slice/session.scope");
        assert_eq!(capacity.available_mb, Some(7168));

        let escaped = effective_cgroup_memory_capacity(root, "/../../etc");
        assert_eq!(escaped, CgroupMemoryCapacity::default());
        Ok(())
    }

    #[test]
    fn cgroup_capacity_bounds_pressure_but_preserves_other_signals() {
        let sample = HostPressureSample {
            mem_total_mb: 16_384,
            mem_available_mb: 12_000,
            logical_cores: 8,
            psi_memory_some_avg10: Some(2.5),
            psi_memory_full_avg10: Some(0.5),
            windows_commit_pct: None,
            mac_pressure_level: None,
        };
        let unchanged = bound_host_pressure(sample, CgroupMemoryCapacity::default());
        assert_eq!(unchanged, sample);

        let bounded = bound_host_pressure(
            sample,
            CgroupMemoryCapacity {
                max_mb: Some(8192),
                available_mb: Some(2048),
            },
        );
        assert_eq!(bounded.mem_total_mb, 8192);
        assert_eq!(bounded.mem_available_mb, 2048);
        assert_eq!(bounded.logical_cores, sample.logical_cores);
        assert_eq!(bounded.psi_memory_some_avg10, sample.psi_memory_some_avg10);
        assert_eq!(bounded.psi_memory_full_avg10, sample.psi_memory_full_avg10);

        let max_only = bound_host_pressure(
            sample,
            CgroupMemoryCapacity {
                max_mb: Some(8192),
                available_mb: None,
            },
        );
        assert_eq!(max_only.mem_total_mb, 8192);
        assert_eq!(max_only.mem_available_mb, 8192);

        let generous = bound_host_pressure(
            HostPressureSample {
                mem_total_mb: 4096,
                mem_available_mb: 3000,
                ..sample
            },
            CgroupMemoryCapacity {
                max_mb: Some(8192),
                available_mb: Some(7000),
            },
        );
        assert_eq!(generous.mem_total_mb, 4096);
        assert_eq!(generous.mem_available_mb, 3000);
    }
}
