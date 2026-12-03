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

use crate::platform::fallback::{
    FallbackBackend, build_std_command, sample_sysinfo_pressure, terminate_process_group_handle,
};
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
        let static_probe = tokio::task::spawn_blocking(probe_static_linux)
            .await
            .unwrap_or_else(|_| StaticLinuxProbe::degraded("static Linux probe panicked"));

        let bus_ok = match connect_user_bus().await {
            Ok(conn) => ping_systemd_manager(&conn).await.is_ok(),
            Err(_) => false,
        };

        let mut reasons = static_probe.reasons;
        if !bus_ok {
            reasons.push("systemd --user D-Bus manager is unreachable".to_string());
        }

        let has_l3 = static_probe.tier == StaticTier::L3Delegated && bus_ok;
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
        let caps = self.probe_capabilities().await;
        if caps.level != CapabilityLevel::L3Contain {
            tracing::debug!(
                level = %caps.level,
                reasons = ?caps.degradation_reasons,
                "falling back from Linux L3 systemd scope to POSIX process group"
            );
            return FallbackBackend::new().spawn_process_group(cmd).await;
        }

        spawn_l3_systemd_scope(cmd, spec, &caps).await
    }

    async fn terminate_handle(
        &self,
        handle: &ContainmentHandle,
        grace: Duration,
    ) -> Result<(), PlatformError> {
        match handle {
            ContainmentHandle::SystemdScope {
                unit_name,
                cgroup_path,
                root_pid,
                start_time_ticks,
            } => {
                terminate_systemd_scope(unit_name, cgroup_path, *root_pid, *start_time_ticks, grace)
                    .await
            }
            ContainmentHandle::ProcessGroup { .. } | ContainmentHandle::Win32Job { .. } => {
                terminate_process_group_handle(handle, grace).await
            }
        }
    }

    async fn discover_active_handles(&self) -> Vec<ContainmentHandle> {
        tokio::task::spawn_blocking(discover_linux_active_scopes)
            .await
            .unwrap_or_default()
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

fn discover_linux_active_scopes() -> Vec<ContainmentHandle> {
    let uid = nix::unistd::Uid::effective().as_raw();
    let slice_name = tinycorgi_slice_name();
    let slice_dir = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/{slice_name}"
    ));
    let Ok(entries) = fs::read_dir(&slice_dir) else {
        return Vec::new();
    };

    let mut handles = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.starts_with("tinycorgi-")
            || Path::new(name).extension().is_none_or(|ext| ext != "scope")
        {
            continue;
        }
        if !cgroup_is_populated(&path) {
            continue;
        }
        let Some(root_pid) = fs::read_to_string(path.join("cgroup.procs"))
            .ok()
            .and_then(|raw| raw.lines().find_map(|l| l.trim().parse::<u32>().ok()))
        else {
            continue;
        };
        let start_time_ticks = read_proc_stat_start_time(root_pid).unwrap_or(0);
        handles.push(ContainmentHandle::SystemdScope {
            unit_name: name.to_string(),
            cgroup_path: path.to_string_lossy().into_owned(),
            root_pid,
            start_time_ticks,
        });
    }
    handles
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
        return sample_sysinfo_pressure();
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

    Ok(HostPressureSample {
        mem_total_mb,
        mem_available_mb,
        logical_cores,
        psi_memory_some_avg10,
        psi_memory_full_avg10,
        windows_commit_pct: None,
        mac_pressure_level: None,
    })
}

pub(crate) fn parse_meminfo_mb(raw: &str) -> Option<(u64, u64)> {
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
    let setup_res = setup_transient_scope(&unit_name, child_pid, &spec).await;

    let cgroup_path = match setup_res {
        Ok(path) => path,
        Err(err) => {
            // Abort frozen child cleanly before execve by closing go pipe.
            drop(go_write_fd);
            let _ = spawn_handle.await;
            return Err(err);
        }
    };

    ensure_oom_group_enabled(&cgroup_path);
    let tracker = CgroupStatsTracker::attach(&cgroup_path, &unit_name, spec.memory_max_mb);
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
) -> Result<PathBuf, PlatformError> {
    let conn = connect_user_bus().await.map_err(|err| {
        PlatformError::ContainmentSetupFailed(format!("D-Bus user session connect failed: {err}"))
    })?;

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

    wait_for_scope_cgroup(child_pid, unit_name).await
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

async fn terminate_systemd_scope(
    unit_name: &str,
    cgroup_path: &str,
    root_pid: u32,
    expected_start_time: u64,
    grace: Duration,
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
            signal_scope(unit_name, libc::SIGTERM),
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
    let deadline = tokio::time::Instant::now() + wait;
    while read_cgroup_populated(cg)? {
        if tokio::time::Instant::now() >= deadline {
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

fn cgroup_is_populated(cg: &Path) -> bool {
    read_cgroup_populated(cg).unwrap_or(true)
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
    memory_max_mb: Option<u64>,
    state: Arc<CgroupStatsState>,
    stop_write_fd: Option<OwnedFd>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl CgroupStatsTracker {
    fn attach(cgroup_path: &Path, unit_name: &str, memory_max_mb: Option<u64>) -> Self {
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
                memory_max_mb,
                state,
                stop_write_fd: None,
                worker: None,
            };
        };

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
        if let Some(fd) = self.stop_write_fd.take() {
            let mut file = File::from(fd);
            let _ = file.write_all(&[1u8]);
        }
        if let Some(handle) = self.worker.take() {
            let _ = tokio::task::spawn_blocking(move || handle.join()).await;
        }
        let mut snap = self.state.snapshot();
        if snap.cgroup_oom_kills == 0 && query_scope_oom_and_reset_failed(&self.unit_name).await {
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
) -> Option<String> {
    let reply = conn
        .call_method(
            Some(SYSTEMD_BUS_NAME),
            path.as_ref(),
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &(iface, prop),
        )
        .await
        .ok()?;
    let val = reply.body().deserialize::<zbus::OwnedVariant>().ok()?;
    String::try_from(val).ok()
}

async fn query_scope_oom_and_reset_failed(unit_name: &str) -> bool {
    let Ok(conn) = connect_user_bus().await else {
        return false;
    };
    let mut is_oom = false;
    for _ in 0..10 {
        let Ok(reply) = conn
            .call_method(
                Some(SYSTEMD_BUS_NAME),
                SYSTEMD_OBJ_PATH,
                Some(SYSTEMD_MGR_IFACE),
                "GetUnit",
                &unit_name,
            )
            .await
        else {
            break;
        };
        let Ok(unit_path) = reply.body().deserialize::<zbus::OwnedObjectPath>() else {
            break;
        };
        let Some(state) = dbus_get_string_property(
            &conn,
            &unit_path,
            "org.freedesktop.systemd1.Unit",
            "ActiveState",
        )
        .await
        else {
            break;
        };
        if state == "failed" {
            is_oom = dbus_get_string_property(
                &conn,
                &unit_path,
                "org.freedesktop.systemd1.Scope",
                "Result",
            )
            .await
            .is_some_and(|res| res == "oom-kill");
            let _ = conn
                .call_method(
                    Some(SYSTEMD_BUS_NAME),
                    SYSTEMD_OBJ_PATH,
                    Some(SYSTEMD_MGR_IFACE),
                    "ResetFailedUnit",
                    &unit_name,
                )
                .await;
            break;
        }
        if state == "inactive" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    is_oom
}

fn monitor_cgroup_loop(
    ev_file: Option<&File>,
    pk_file: Option<&File>,
    cur_file: Option<&File>,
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
        bytes_to_mb_ceil, extract_v2_cgroup_relpath, parse_meminfo_mb, parse_memory_events,
        parse_proc_stat_start_time_str, parse_psi_memory,
    };

    #[test]
    fn parses_proc_stat_start_time_with_spaces_and_parens_in_comm() {
        let sample = "4210 (my (weird) proc) S 1 4210 4210 0 -1 4194304 100 0 0 0 1 2 3 4 20 0 1 0 987654321 12345 67";
        assert_eq!(parse_proc_stat_start_time_str(sample), Some(987_654_321));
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
}
