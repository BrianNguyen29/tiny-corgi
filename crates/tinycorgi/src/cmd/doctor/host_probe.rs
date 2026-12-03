//! Read-only host inventory for `tinycorgi doctor` (`S1.4` A1.2–A1.3).
//!
//! Every helper here only inspects files and directory entries: it never writes to the host, never
//! starts the daemon, and never executes a discovered binary. Paths derived from `/proc` or from a
//! caller-supplied mount root are normalized lexically so a malformed entry cannot escape the
//! cgroup mount root (`..` components are rejected).

use std::path::{Component, Path};

/// Bytes per megabyte used for every cgroup metric conversion.
#[cfg(any(target_os = "linux", test))]
const BYTES_PER_MB: u64 = 1024 * 1024;

/// Cgroup v2 mount point used by the real (non-synthetic) probe.
#[cfg(target_os = "linux")]
pub(super) const CGROUP_MOUNT_ROOT: &str = "/sys/fs/cgroup";

/// Swap usage derived from `/proc/meminfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SwapUsage {
    /// Configured swap size in megabytes.
    pub total_mb: u64,
    /// Currently used swap in megabytes.
    pub used_mb: u64,
}

/// Parses `SwapTotal`/`SwapFree` from `/proc/meminfo` content.
///
/// Returns `None` when swap is disabled (`SwapTotal: 0 kB`) so reports can distinguish "no swap"
/// from "swap not inspected".
#[cfg(any(target_os = "linux", test))]
pub(super) fn parse_swap_usage(meminfo: &str) -> Option<SwapUsage> {
    let mut total_kb = None;
    let mut free_kb = None;
    for line in meminfo.lines() {
        let mut fields = line.split_whitespace();
        match fields.next() {
            Some("SwapTotal:") => total_kb = fields.next().and_then(|raw| raw.parse::<u64>().ok()),
            Some("SwapFree:") => free_kb = fields.next().and_then(|raw| raw.parse::<u64>().ok()),
            _ => {}
        }
    }
    let total = total_kb?;
    if total == 0 {
        return None;
    }
    let free = free_kb.unwrap_or(0).min(total);
    Some(SwapUsage {
        total_mb: total / 1024,
        used_mb: (total - free) / 1024,
    })
}

/// Reads swap usage on Linux; the OS exposes no equivalent through the binary's dependencies.
#[cfg(target_os = "linux")]
pub(super) fn read_swap_usage() -> Option<SwapUsage> {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|raw| parse_swap_usage(&raw))
}

/// Returns the WSL2 Windows drive mount (for example `/mnt/c`) that contains `cwd`.
///
/// Detection is lexical so it works for paths that do not exist yet: only `/mnt/<single letter>`
/// roots count, which keeps `/mnt/wsl`, `/mnt/wslg`, and distribution-specific mount points such as
/// `/mnt/dd-sde` out of the warning.
pub(super) fn wsl_windows_mount(cwd: &Path) -> Option<String> {
    let mut components = cwd.components();
    if !matches!(components.next(), Some(Component::RootDir)) {
        return None;
    }
    if components.next()?.as_os_str() != "mnt" {
        return None;
    }
    let drive = components.next()?.as_os_str().to_str()?;
    let mut chars = drive.chars();
    let letter = chars.next()?;
    if !letter.is_ascii_alphabetic() || chars.next().is_some() {
        return None;
    }
    Some(format!("/mnt/{}", letter.to_ascii_lowercase()))
}

/// Parses a cgroup v2 byte counter such as `memory.max`/`memory.current`/`memory.high`.
///
/// Returns `None` for the literal `max` (no limit) and for unparsable content, so callers can keep
/// "unlimited" and "not discoverable" distinct.
#[cfg(any(target_os = "linux", test))]
pub(super) fn parse_cgroup_mb(raw: &str) -> Option<u64> {
    raw.trim()
        .parse::<u64>()
        .ok()
        .map(|bytes| bytes / BYTES_PER_MB)
}

/// Parses cgroup v2 `cpu.max` (`"<quota|max> <period>"`) into an effective CPU core budget.
#[cfg(any(target_os = "linux", test))]
pub(super) fn parse_cpu_max_cores(raw: &str) -> Option<f64> {
    let mut fields = raw.split_whitespace();
    let quota: f64 = fields.next()?.parse().ok()?;
    let period: f64 = fields.next()?.parse().ok()?;
    if period <= 0.0 || quota <= 0.0 {
        return None;
    }
    Some(quota / period)
}

/// Splits a `cgroup.controllers`/`cgroup.subtree_control` value into controller names.
#[cfg(any(target_os = "linux", test))]
pub(super) fn parse_controller_list(raw: &str) -> Vec<String> {
    let mut controllers: Vec<String> = raw
        .split_whitespace()
        .map(|name| name.trim_start_matches('+').to_string())
        .filter(|name| !name.is_empty())
        .collect();
    controllers.sort();
    controllers.dedup();
    controllers
}

/// Extracts and normalizes the unified (cgroup v2) hierarchy path from `/proc/self/cgroup`.
#[cfg(any(target_os = "linux", test))]
pub(super) fn parse_self_cgroup_path(raw: &str) -> Option<String> {
    raw.lines()
        .find_map(|line| line.strip_prefix("0::"))
        .and_then(normalize_group_path)
}

/// Normalizes a mount-relative cgroup path, rejecting traversal components.
#[cfg(any(target_os = "linux", test))]
pub(super) fn normalize_group_path(raw: &str) -> Option<String> {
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

/// Builds the mount-relative ancestor chain of a normalized cgroup path, root first.
#[cfg(any(target_os = "linux", test))]
pub(super) fn ancestor_prefixes(group: &str) -> Vec<String> {
    let mut prefixes = vec![String::new()];
    let mut accumulated = String::new();
    for part in group.split('/').filter(|part| !part.is_empty()) {
        accumulated.push('/');
        accumulated.push_str(part);
        prefixes.push(accumulated.clone());
    }
    prefixes
}

/// Tightest finite cgroup v2 limits discovered along the current process hierarchy.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct CgroupLimits {
    /// Tightest finite `memory.max` in megabytes (`None` when unlimited or not discoverable).
    pub memory_max_mb: Option<u64>,
    /// `memory.current` of the deepest inspected group in MiB.
    pub memory_current_mb: Option<u64>,
    /// Smallest remaining `memory.max` allowance after accounting for sibling usage.
    pub memory_headroom_mb: Option<u64>,
    /// Smallest remaining allowance before a finite `memory.high` starts throttling.
    pub memory_high_headroom_mb: Option<u64>,
    /// Tightest finite `memory.high` soft throttle threshold in megabytes.
    pub memory_high_mb: Option<u64>,
    /// Tightest finite `cpu.max` quota expressed as CPU cores.
    pub cpu_quota_cores: Option<f64>,
    /// Mount-relative group that imposed [`Self::memory_max_mb`].
    pub memory_source_group: Option<String>,
    /// Mount-relative group that imposed [`Self::cpu_quota_cores`].
    pub cpu_source_group: Option<String>,
}

#[cfg(any(target_os = "linux", test))]
fn read_trimmed(path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(path).ok()?;
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Walks `group` and its ancestors under `mount_root` and keeps the tightest finite limits.
///
/// `mount_root` is a parameter (not a constant) so unit tests can build a synthetic nested
/// hierarchy in a temporary directory instead of depending on the running host's cgroup layout.
#[cfg(any(target_os = "linux", test))]
pub(super) fn effective_cgroup_limits(mount_root: &Path, group: &str) -> CgroupLimits {
    let mut limits = CgroupLimits::default();
    let Some(group) = normalize_group_path(group) else {
        return limits;
    };

    for prefix in ancestor_prefixes(&group) {
        let dir = if prefix.is_empty() {
            mount_root.to_path_buf()
        } else {
            mount_root.join(prefix.trim_start_matches('/'))
        };

        let label = if prefix.is_empty() {
            "/".to_string()
        } else {
            prefix.clone()
        };
        let read_bytes =
            |file| read_trimmed(&dir.join(file)).and_then(|raw| raw.parse::<u64>().ok());
        let current_bytes = read_bytes("memory.current");
        if let Some(max_bytes) = read_bytes("memory.max") {
            let max_mb = max_bytes / BYTES_PER_MB;
            if limits
                .memory_max_mb
                .is_none_or(|existing| max_mb < existing)
            {
                limits.memory_max_mb = Some(max_mb);
                limits.memory_source_group = Some(label.clone());
            }
            if let Some(current_bytes) = current_bytes {
                let remaining = max_bytes.saturating_sub(current_bytes) / BYTES_PER_MB;
                limits.memory_headroom_mb = Some(
                    limits
                        .memory_headroom_mb
                        .map_or(remaining, |old| old.min(remaining)),
                );
            }
        }
        if let Some(high_bytes) = read_bytes("memory.high") {
            let high_mb = high_bytes / BYTES_PER_MB;
            limits.memory_high_mb = Some(
                limits
                    .memory_high_mb
                    .map_or(high_mb, |old| old.min(high_mb)),
            );
            if let Some(current_bytes) = current_bytes {
                let remaining = high_bytes.saturating_sub(current_bytes) / BYTES_PER_MB;
                limits.memory_high_headroom_mb = Some(
                    limits
                        .memory_high_headroom_mb
                        .map_or(remaining, |old| old.min(remaining)),
                );
            }
        }
        if let Some(raw) = read_trimmed(&dir.join("cpu.max"))
            && let Some(cores) = parse_cpu_max_cores(&raw)
            && limits
                .cpu_quota_cores
                .is_none_or(|existing| cores < existing)
        {
            limits.cpu_quota_cores = Some(cores);
            limits.cpu_source_group = Some(label);
        }
    }

    let leaf = if group == "/" {
        mount_root.to_path_buf()
    } else {
        mount_root.join(group.trim_start_matches('/'))
    };
    limits.memory_current_mb = read_trimmed(&leaf.join("memory.current"))
        .as_deref()
        .and_then(parse_cgroup_mb);
    limits
}

/// Linux cgroup v2 delegation, controller, and limit status.
///
/// The boolean fields are independent kernel probes (mirroring [`tinycorgi_protocol::PlatformCapabilities`]),
/// not a state machine, so they stay as separate flags.
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent kernel probes reported verbatim in `doctor --json`"
)]
#[derive(Debug, Clone, PartialEq)]
pub(super) struct CgroupV2Report {
    /// Whether the unified hierarchy is mounted at [`CGROUP_MOUNT_ROOT`].
    pub mounted: bool,
    /// Mount point inspected for limits (`/sys/fs/cgroup`).
    pub mount_root: String,
    /// Unified cgroup path of this process from `/proc/self/cgroup`.
    pub current_group: Option<String>,
    /// Delegated `user@<uid>.service` cgroup directory, when systemd created it.
    pub delegation_path: Option<String>,
    /// Whether PID 1 is systemd (required for `systemd --user` transient scopes).
    pub pid1_is_systemd: bool,
    /// Controllers available at the delegated cgroup (or the mount root as a fallback).
    pub available_controllers: Vec<String>,
    /// Controllers enabled for child cgroups (`cgroup.subtree_control`).
    pub enabled_controllers: Vec<String>,
    /// Whether `memory.peak` exists (kernel >= 5.19).
    pub memory_peak_supported: bool,
    /// Whether `cgroup.kill` exists (kernel >= 5.14).
    pub cgroup_kill_supported: bool,
    /// Whether `/proc/pressure/memory` is readable.
    pub psi_memory: bool,
    /// Whether `/proc/pressure/cpu` is readable.
    pub psi_cpu: bool,
    /// Whether `/proc/pressure/io` is readable.
    pub psi_io: bool,
    /// Read-only inventory of optional kernel latency controls.
    pub latency_controls: LinuxLatencyControls,
    /// Tightest finite limits along the current process hierarchy.
    pub limits: CgroupLimits,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct LinuxLatencyControls {
    pub io_weight_exposed: bool,
    pub io_latency_exposed: bool,
    pub io_stat_readable: bool,
    pub workspace_block_device: Option<String>,
    pub workspace_queue_device: Option<String>,
    pub workspace_queue_scheduler: Option<String>,
    pub workspace_io_cost_enabled: Option<bool>,
    pub workspace_io_cost_model: Option<String>,
    pub sched_ext_state: Option<String>,
    pub sched_ext_ops: Option<String>,
}

#[cfg(target_os = "linux")]
fn probe_latency_controls(mount_root: &Path, controller_dir: &Path) -> LinuxLatencyControls {
    use std::os::unix::fs::MetadataExt as _;

    let workspace_block_device = std::fs::metadata(".").ok().and_then(|metadata| {
        let device = metadata.dev();
        let id = format!("{}:{}", libc::major(device), libc::minor(device));
        Path::new("/sys/dev/block").join(&id).exists().then_some(id)
    });
    let queue = workspace_block_device
        .as_deref()
        .and_then(|device| resolve_block_queue(Path::new("/sys"), device));
    let workspace_queue_device = queue.as_ref().map(|queue| queue.device.clone());
    let workspace_queue_scheduler = queue
        .as_ref()
        .and_then(|queue| read_trimmed(&queue.path.join("queue/scheduler")));
    let workspace_io_cost_enabled = workspace_queue_device.as_deref().and_then(|device| {
        let qos = read_trimmed(&mount_root.join("io.cost.qos"))?;
        io_cost_enabled(&qos, device)
    });
    let workspace_io_cost_model = workspace_queue_device.as_deref().and_then(|device| {
        let model = read_trimmed(&mount_root.join("io.cost.model"))?;
        io_cost_fields(&model, device)
            .find_map(|field| field.strip_prefix("model="))
            .map(str::to_owned)
    });
    let sched_ext = Path::new("/sys/kernel/sched_ext");
    LinuxLatencyControls {
        io_weight_exposed: controller_dir.join("io.weight").exists(),
        io_latency_exposed: controller_dir.join("io.latency").exists(),
        io_stat_readable: std::fs::read_to_string(controller_dir.join("io.stat")).is_ok(),
        workspace_block_device,
        workspace_queue_device,
        workspace_queue_scheduler,
        workspace_io_cost_enabled,
        workspace_io_cost_model,
        sched_ext_state: read_trimmed(&sched_ext.join("state")),
        sched_ext_ops: read_trimmed(&sched_ext.join("root/ops")).filter(|ops| !ops.is_empty()),
    }
}

#[cfg(target_os = "linux")]
struct BlockQueue {
    device: String,
    path: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
fn resolve_block_queue(sys: &Path, device: &str) -> Option<BlockQueue> {
    let devices = sys.join("devices");
    let mut path = sys.join("dev/block").join(device).canonicalize().ok()?;
    let mut visited = std::collections::HashSet::new();
    while path.starts_with(&devices) && visited.insert(path.clone()) {
        if path.join("partition").is_file() {
            path = path.parent()?.to_path_buf();
            continue;
        }
        let mut slaves = std::fs::read_dir(path.join("slaves")).ok()?;
        if let Some(slave) = slaves.next() {
            if slaves.next().is_some() {
                return None;
            }
            path = slave.ok()?.path().canonicalize().ok()?;
            continue;
        }
        if !path.join("queue").is_dir() {
            return None;
        }
        let device = read_trimmed(&path.join("dev"))?;
        let (major, minor) = device.split_once(':')?;
        major.parse::<u32>().ok()?;
        minor.parse::<u32>().ok()?;
        return Some(BlockQueue { device, path });
    }
    None
}

#[cfg(any(target_os = "linux", test))]
fn io_cost_fields<'a>(table: &'a str, device: &str) -> impl Iterator<Item = &'a str> {
    table
        .lines()
        .map(str::split_whitespace)
        .find_map(|mut fields| (fields.next() == Some(device)).then_some(fields))
        .into_iter()
        .flatten()
}

#[cfg(any(target_os = "linux", test))]
fn io_cost_enabled(qos: &str, device: &str) -> Option<bool> {
    io_cost_fields(qos, device).find_map(|field| match field {
        "enable=0" => Some(false),
        "enable=1" => Some(true),
        _ => None,
    })
}

/// Controller names `tinycorgi` cannot enforce containment without.
pub(super) const REQUIRED_CONTROLLERS: [&str; 3] = ["memory", "cpu", "pids"];

/// Controllers that improve scheduling fairness without being mandatory for `L3`.
pub(super) const OPTIONAL_CONTROLLERS: [&str; 1] = ["io"];

#[cfg(target_os = "linux")]
fn psi_readable(resource: &str) -> bool {
    std::fs::read_to_string(format!("/proc/pressure/{resource}"))
        .is_ok_and(|raw| raw.contains("some"))
}

/// Probes the live Linux cgroup v2 hierarchy without writing to it.
#[cfg(target_os = "linux")]
pub(super) fn probe_cgroup_v2() -> CgroupV2Report {
    let mount_root = Path::new(CGROUP_MOUNT_ROOT);
    let mounted = mount_root.join("cgroup.controllers").exists();
    let current_group = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|raw| parse_self_cgroup_path(&raw));

    let uid = tinycorgi_core::ipc::unix::current_euid();
    let delegation_dir = mount_root.join(format!("user.slice/user-{uid}.slice/user@{uid}.service"));
    let delegation_exists = delegation_dir.is_dir();
    let controller_dir = if delegation_exists {
        delegation_dir.as_path()
    } else {
        mount_root
    };

    let available_controllers = read_trimmed(&controller_dir.join("cgroup.controllers"))
        .map_or_else(Vec::new, |raw| parse_controller_list(&raw));
    let enabled_controllers = read_trimmed(&controller_dir.join("cgroup.subtree_control"))
        .map_or_else(Vec::new, |raw| parse_controller_list(&raw));

    let limits = current_group
        .as_deref()
        .map_or_else(CgroupLimits::default, |group| {
            effective_cgroup_limits(mount_root, group)
        });

    CgroupV2Report {
        mounted,
        mount_root: CGROUP_MOUNT_ROOT.to_string(),
        current_group,
        delegation_path: delegation_exists.then(|| delegation_dir.display().to_string()),
        pid1_is_systemd: std::fs::read_to_string("/proc/1/comm")
            .is_ok_and(|raw| raw.trim() == "systemd"),
        memory_peak_supported: controller_dir.join("memory.peak").exists()
            || mount_root.join("memory.peak").exists(),
        cgroup_kill_supported: controller_dir.join("cgroup.kill").exists(),
        psi_memory: psi_readable("memory"),
        psi_cpu: psi_readable("cpu"),
        psi_io: psi_readable("io"),
        latency_controls: probe_latency_controls(mount_root, controller_dir),
        limits,
        available_controllers,
        enabled_controllers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qos_is_reported_only_for_the_workspace_block_device() {
        let qos = "8:1 enable=0 ctrl=auto\n8:10 enable=1 ctrl=user";
        assert_eq!(io_cost_enabled(qos, "8:1"), Some(false));
        assert_eq!(io_cost_enabled(qos, "8:10"), Some(true));
        assert_eq!(io_cost_enabled(qos, "8:100"), None);
        assert_eq!(io_cost_enabled("8:1 ctrl=auto", "8:1"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn block_queue_resolution_accepts_one_leaf_and_rejects_ambiguous_or_cyclic_stacks() {
        use std::{fs, os::unix::fs::symlink};

        let temp = tempfile::tempdir().expect("sysfs fixture");
        let sys = temp.path();
        let disk = sys.join("devices/nvme0n1");
        let partition = disk.join("nvme0n1p1");
        let mapped = sys.join("devices/dm-0");
        for directory in [
            "dev/block",
            "devices/nvme0n1/queue",
            "devices/nvme0n1/slaves",
            "devices/nvme0n1/nvme0n1p1",
            "devices/dm-0/slaves",
        ] {
            fs::create_dir_all(sys.join(directory)).expect("fixture directory");
        }
        fs::write(partition.join("partition"), "1\n").expect("partition marker");
        fs::write(disk.join("dev"), "259:0\n").expect("queue device ID");
        symlink(&partition, sys.join("dev/block/259:1")).expect("partition link");
        symlink(&mapped, sys.join("dev/block/252:0")).expect("mapper link");
        symlink(&partition, mapped.join("slaves/nvme0n1p1")).expect("mapper underlying device");

        for source in ["259:1", "252:0"] {
            let queue = resolve_block_queue(sys, source).expect("unique block queue");
            assert_eq!(queue.path, disk);
            assert_eq!(queue.device, "259:0");
            assert_eq!(
                io_cost_enabled("259:0 enable=1 ctrl=auto", &queue.device),
                Some(true)
            );
        }
        symlink(&disk, mapped.join("slaves/second")).expect("second backing device link");
        assert!(resolve_block_queue(sys, "252:0").is_none());
        fs::remove_file(mapped.join("slaves/second")).expect("remove second backing device link");
        symlink(&mapped, disk.join("slaves/dm-0")).expect("cyclic backing device link");
        assert!(resolve_block_queue(sys, "252:0").is_none());
        assert!(resolve_block_queue(sys, "0:1").is_none());
    }

    #[test]
    fn wsl_windows_mount_detects_c_and_d_drives_only() {
        assert_eq!(
            wsl_windows_mount(Path::new("/mnt/c/Users/dev/repo")).as_deref(),
            Some("/mnt/c")
        );
        assert_eq!(
            wsl_windows_mount(Path::new("/mnt/D/repo")).as_deref(),
            Some("/mnt/d")
        );
        assert_eq!(
            wsl_windows_mount(Path::new("/mnt/c")).as_deref(),
            Some("/mnt/c")
        );
        assert_eq!(wsl_windows_mount(Path::new("/mnt/wsl/Ubuntu")), None);
        assert_eq!(wsl_windows_mount(Path::new("/mnt/dd-sde/repo")), None);
        assert_eq!(wsl_windows_mount(Path::new("/home/dev/repo")), None);
        assert_eq!(wsl_windows_mount(Path::new("relative/repo")), None);
        assert_eq!(wsl_windows_mount(Path::new("C:\\Users\\dev")), None);
    }

    #[test]
    fn parse_swap_usage_distinguishes_disabled_swap() {
        let enabled = "MemTotal:       12566528 kB\nSwapTotal:       2097152 kB\n\
SwapFree:           1024 kB\n";
        assert_eq!(
            parse_swap_usage(enabled),
            Some(SwapUsage {
                total_mb: 2048,
                used_mb: 2047
            })
        );
        let disabled = "SwapTotal:             0 kB\nSwapFree:              0 kB\n";
        assert_eq!(parse_swap_usage(disabled), None);
        assert_eq!(parse_swap_usage("MemTotal: 1024 kB\n"), None);
    }

    #[test]
    fn parse_self_cgroup_path_rejects_traversal_and_v1_entries() {
        assert_eq!(
            parse_self_cgroup_path("0::/user.slice/user-1000.slice\n").as_deref(),
            Some("/user.slice/user-1000.slice")
        );
        assert_eq!(
            parse_self_cgroup_path("1:memory:/../../escape\n0::/../../escape\n"),
            None
        );
        assert_eq!(parse_self_cgroup_path("2:cpu:/legacy\n"), None);
    }

    #[test]
    fn parse_cgroup_scalars_keep_unlimited_distinct() {
        assert_eq!(parse_cgroup_mb("1073741824\n"), Some(1024));
        assert_eq!(parse_cgroup_mb("max\n"), None);
        assert_eq!(parse_cpu_max_cores("50000 100000\n"), Some(0.5));
        assert_eq!(parse_cpu_max_cores("max 100000\n"), None);
        assert_eq!(
            parse_controller_list("+cpu +memory pids\n"),
            vec!["cpu".to_string(), "memory".to_string(), "pids".to_string()]
        );
    }

    #[test]
    fn effective_cgroup_limits_uses_tightest_nested_limit_and_reports_source() {
        let sandbox = tempfile::TempDir::new().expect("tempdir");
        let root = sandbox.path();
        std::fs::create_dir_all(root.join("user.slice/user-1000.slice/user@1000.service"))
            .expect("create nested cgroups");

        std::fs::write(root.join("memory.max"), "max\n").expect("root memory.max");
        std::fs::write(root.join("cpu.max"), "max 100000\n").expect("root cpu.max");
        let service = root.join("user.slice/user-1000.slice/user@1000.service");
        std::fs::write(service.join("memory.max"), "8589934592\n").expect("service memory.max");
        std::fs::write(service.join("memory.current"), "8053063680\n")
            .expect("service current including siblings");
        std::fs::write(service.join("memory.high"), "4294967296\n").expect("service memory.high");
        std::fs::write(service.join("cpu.max"), "200000 100000\n").expect("service cpu.max");
        let scope = service.join("session.scope");
        std::fs::create_dir_all(&scope).expect("create scope");
        std::fs::write(scope.join("memory.current"), "1073741824\n").expect("scope current");

        let limits = effective_cgroup_limits(
            root,
            "/user.slice/user-1000.slice/user@1000.service/session.scope",
        );
        assert_eq!(limits.memory_max_mb, Some(8192));
        assert_eq!(limits.memory_high_mb, Some(4096));
        assert_eq!(limits.memory_high_headroom_mb, Some(0));
        assert_eq!(limits.memory_current_mb, Some(1024));
        assert_eq!(limits.memory_headroom_mb, Some(512));
        assert_eq!(limits.cpu_quota_cores, Some(2.0));
        assert_eq!(
            limits.memory_source_group.as_deref(),
            Some("/user.slice/user-1000.slice/user@1000.service")
        );

        // A tighter grandparent limit must win over a looser nested one.
        std::fs::write(root.join("user.slice/memory.max"), "2147483648\n").expect("slice max");
        std::fs::write(root.join("user.slice/memory.current"), "1073741824\n")
            .expect("slice current");
        let tighter = effective_cgroup_limits(
            root,
            "/user.slice/user-1000.slice/user@1000.service/session.scope",
        );
        assert_eq!(tighter.memory_max_mb, Some(2048));
        assert_eq!(tighter.memory_headroom_mb, Some(512));
        assert_eq!(tighter.memory_source_group.as_deref(), Some("/user.slice"));
    }

    #[test]
    fn effective_cgroup_limits_tolerates_absent_probes() {
        let sandbox = tempfile::TempDir::new().expect("tempdir");
        let limits = effective_cgroup_limits(sandbox.path(), "/does/not/exist");
        assert_eq!(limits, CgroupLimits::default());
        let traversal = effective_cgroup_limits(sandbox.path(), "/../../etc");
        assert_eq!(traversal, CgroupLimits::default());
    }
}
