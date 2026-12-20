//! Cross-platform POSIX process-group (`L1`/`L2`) fallback backend.

use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use sysinfo::System;
#[cfg(not(target_os = "macos"))]
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate};
use tinycorgi_protocol::{CapabilityLevel, ContainmentHandle, PlatformCapabilities};
use tokio::process::Command;

use crate::platform::{
    ContainedChild, ContainmentSpec, ContainmentStats, PlatformBackend, PlatformError,
    PreparedCommand, StatsReader, StatsTracker, StdioPolicy,
};
use crate::scheduler::HostPressureSample;

/// Portable POSIX process-group containment backend (`L1Supervise` / fallback `L2Shape`).
#[derive(Debug, Default)]
pub struct FallbackBackend;

impl FallbackBackend {
    /// Constructs a new fallback backend.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Spawns a command placed into its own POSIX process group (`setpgid(0, 0)` on Unix).
    pub async fn spawn_process_group(
        &self,
        cmd: PreparedCommand,
    ) -> Result<ContainedChild, PlatformError> {
        spawn_process_group_async(build_std_command(&cmd)).await
    }
}

pub(super) async fn spawn_process_group_async(
    command: std::process::Command,
) -> Result<ContainedChild, PlatformError> {
    tokio::task::spawn_blocking(move || spawn_process_group_sync(command))
        .await
        .map_err(|err| PlatformError::SpawnFailed(format!("spawn_blocking join error: {err}")))?
}

fn spawn_process_group_sync(
    #[cfg_attr(not(unix), allow(unused_mut))] mut std_cmd: std::process::Command,
) -> Result<ContainedChild, PlatformError> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        std_cmd.process_group(0);
    }

    let mut tokio_cmd = Command::from(std_cmd);
    let child = tokio_cmd
        .spawn()
        .map_err(|err| PlatformError::SpawnFailed(err.to_string()))?;

    let root_pid = child.id().ok_or_else(|| {
        PlatformError::ContainmentSetupFailed("spawned child has no OS PID".to_string())
    })?;
    Ok(process_group_child(
        child,
        root_pid,
        read_process_start_time(root_pid),
    ))
}

pub(super) fn process_group_child(
    child: tokio::process::Child,
    root_pid: u32,
    start_time_ticks: u64,
) -> ContainedChild {
    let handle = ContainmentHandle::ProcessGroup {
        pgid: root_pid,
        root_pid,
        start_time_ticks,
    };

    #[cfg(target_os = "macos")]
    let darwin_tree = super::macos::DarwinProcessTree::new(&handle).map(Arc::new);
    let tracker = SysinfoTracker::spawn(
        root_pid,
        #[cfg(target_os = "macos")]
        darwin_tree.clone(),
    );
    let stats_reader: Arc<dyn StatsReader> = Arc::clone(&tracker) as Arc<dyn StatsReader>;
    #[cfg_attr(not(target_os = "macos"), allow(unused_mut))]
    let mut child = ContainedChild::new(
        child,
        handle,
        Box::new(SharedSysinfoTracker(tracker)),
        stats_reader,
    );
    #[cfg(target_os = "macos")]
    {
        child.darwin_tree = darwin_tree;
    }
    child
}

#[async_trait]
impl PlatformBackend for FallbackBackend {
    async fn probe_capabilities(&self) -> PlatformCapabilities {
        PlatformCapabilities {
            level: CapabilityLevel::L1Supervise,
            os_family: std::env::consts::OS.to_string(),
            has_kernel_memory_high: false,
            has_kernel_memory_max: false,
            memory_limit_is_commit_based: false,
            has_psi_pressure: false,
            has_atomic_tree_kill: false,
            degradation_reasons: vec![
                "using portable process-group fallback without kernel memory limits".to_string(),
            ],
        }
    }

    async fn sample_host_pressure(&self) -> Result<HostPressureSample, PlatformError> {
        tokio::task::spawn_blocking(sample_sysinfo_pressure)
            .await
            .map_err(|err| PlatformError::PressureProbeFailed(err.to_string()))?
    }

    async fn spawn_contained(
        &self,
        cmd: PreparedCommand,
        _spec: ContainmentSpec,
    ) -> Result<ContainedChild, PlatformError> {
        self.spawn_process_group(cmd).await
    }

    async fn terminate_handle(
        &self,
        handle: &ContainmentHandle,
        grace: Duration,
    ) -> Result<(), PlatformError> {
        terminate_process_group_handle(handle, grace).await
    }

    async fn discover_active_handles(&self) -> Vec<ContainmentHandle> {
        Vec::new()
    }
}

pub(crate) fn build_std_command(cmd: &PreparedCommand) -> std::process::Command {
    let mut std_cmd = std::process::Command::new(&cmd.program);
    apply_invocation(&mut std_cmd, cmd);
    std_cmd
}

pub(super) fn apply_invocation(std_cmd: &mut std::process::Command, cmd: &PreparedCommand) {
    std_cmd.args(&cmd.args);
    std_cmd.current_dir(&cmd.cwd);
    for (k, v) in &cmd.env_overrides {
        std_cmd.env(k, v);
    }
    match cmd.stdio {
        StdioPolicy::Inherit => {
            std_cmd
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
        }
        StdioPolicy::CaptureStderr => {
            std_cmd
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::piped());
        }
        StdioPolicy::CaptureOutput => {
            std_cmd
                .stdin(Stdio::inherit())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
        }
        StdioPolicy::Piped => {
            std_cmd
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
        }
    }
}

pub(crate) fn sample_sysinfo_pressure() -> Result<HostPressureSample, PlatformError> {
    let mut sys = System::new()
        .map_err(|err| PlatformError::PressureProbeFailed(format!("sysinfo init failed: {err}")))?;
    sys.refresh_memory();
    let mem_total_mb = sys.total_memory() / (1024 * 1024);
    let mem_available_mb = sys.available_memory() / (1024 * 1024);
    let logical_cores = std::thread::available_parallelism()
        .map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));

    if mem_total_mb == 0 {
        return Err(PlatformError::PressureProbeFailed(
            "sysinfo reported 0 MB total physical memory".to_string(),
        ));
    }

    Ok(HostPressureSample {
        mem_total_mb,
        mem_available_mb,
        logical_cores,
        psi_memory_some_avg10: None,
        psi_memory_full_avg10: None,
        windows_commit_pct: None,
        mac_pressure_level: None,
    })
}

pub(crate) fn read_process_start_time(pid: u32) -> u64 {
    #[cfg(target_os = "linux")]
    if let Ok(ticks) = crate::platform::linux::read_proc_stat_start_time(pid) {
        return ticks;
    }
    #[cfg(target_os = "windows")]
    if let Some(ticks) = crate::platform::windows::read_process_start_time(pid) {
        return ticks;
    }

    #[cfg(target_os = "macos")]
    {
        super::macos::process_start_time(pid).unwrap_or(0)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let Ok(mut sys) = System::new() else {
            return 0;
        };
        let target = Pid::from_u32(pid);
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[target]),
            false,
            ProcessRefreshKind::nothing(),
        );
        sys.process(target).map_or(0, sysinfo::Process::start_time)
    }
}

#[cfg_attr(not(unix), allow(clippy::unused_async))]
pub(crate) async fn terminate_process_group_handle(
    handle: &ContainmentHandle,
    grace: Duration,
) -> Result<(), PlatformError> {
    #[cfg(unix)]
    {
        stop_process_group(handle, grace, nix::sys::signal::Signal::SIGTERM).await
    }

    #[cfg(not(unix))]
    {
        let _ = (handle, grace);
        Err(PlatformError::TerminateFailed(
            "process group termination is only implemented on Unix".to_string(),
        ))
    }
}

#[cfg(unix)]
pub(super) async fn stop_process_group(
    handle: &ContainmentHandle,
    grace: Duration,
    signal: nix::sys::signal::Signal,
) -> Result<(), PlatformError> {
    if let Some(pgid) = signal_process_group(
        handle,
        grace,
        signal,
        #[cfg(target_os = "macos")]
        None,
    )
    .await?
    {
        confirm_process_group_empty(
            pgid,
            #[cfg(target_os = "macos")]
            None,
        )
        .await?;
    }
    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) async fn terminate_tracked_group(
    handle: &ContainmentHandle,
    grace: Duration,
    tree: &Arc<super::macos::DarwinProcessTree>,
) -> Result<(), PlatformError> {
    if let Some(pgid) =
        signal_process_group(handle, grace, nix::sys::signal::Signal::SIGTERM, Some(tree)).await?
    {
        confirm_process_group_empty(pgid, Some(tree)).await?;
    }
    Ok(())
}

#[cfg(unix)]
async fn signal_process_group(
    handle: &ContainmentHandle,
    grace: Duration,
    initial_signal: nix::sys::signal::Signal,
    #[cfg(target_os = "macos")] tree: Option<&Arc<super::macos::DarwinProcessTree>>,
) -> Result<Option<nix::unistd::Pid>, PlatformError> {
    use nix::errno::Errno;
    use nix::sys::signal::{Signal, killpg};
    use nix::unistd::Pid as NixPid;

    let (pgid, root_pid, expected_start_time) = match handle {
        ContainmentHandle::ProcessGroup {
            pgid,
            root_pid,
            start_time_ticks,
        } => (*pgid, *root_pid, *start_time_ticks),
        ContainmentHandle::SystemdScope {
            root_pid,
            start_time_ticks,
            ..
        } => (*root_pid, *root_pid, *start_time_ticks),
        ContainmentHandle::Win32Job { .. } => {
            return Err(PlatformError::TerminateFailed(
                "cannot terminate Win32Job handle on POSIX fallback backend".to_string(),
            ));
        }
    };

    if pgid <= 1 || pgid != root_pid {
        return Err(PlatformError::TerminateFailed(format!(
            "invalid workload process group {pgid}"
        )));
    }
    let pgid_i32 = i32::try_from(pgid)
        .map_err(|_| PlatformError::TerminateFailed(format!("pgid {pgid} overflows i32")))?;
    let nix_pgid = NixPid::from_raw(pgid_i32);
    let signal_group = move |signal| {
        let current = read_process_start_time(root_pid);
        if expected_start_time != 0 && current != 0 && current != expected_start_time {
            return Err(PlatformError::HandleMismatch {
                expected: expected_start_time,
                actual: current,
            });
        }
        match killpg(nix_pgid, signal) {
            Ok(()) | Err(Errno::ESRCH) => Ok(()),
            // Darwin can deny signals to groups containing only zombies. The caller
            // still verifies that no live group members remain before releasing the lease.
            #[cfg(target_os = "macos")]
            Err(Errno::EPERM) => Ok(()),
            Err(err) => Err(PlatformError::TerminateFailed(format!(
                "killpg {signal} failed for pgid {pgid}: {err}"
            ))),
        }
    };

    let signal_all = |signal| async move {
        #[cfg(target_os = "macos")]
        if let Some(tree) = tree {
            let tree = Arc::clone(tree);
            return tokio::task::spawn_blocking(move || {
                tree.refresh_before_signal();
                signal_group(signal)?;
                tree.signal_escaped(signal)
            })
            .await
            .map_err(|err| PlatformError::TerminateFailed(err.to_string()))?;
        }
        signal_group(signal)
    };
    if !grace.is_zero() {
        signal_all(initial_signal).await?;
        if wait_for_empty_process_group(
            nix_pgid,
            grace,
            #[cfg(target_os = "macos")]
            tree,
        )
        .await?
        {
            return Ok(None);
        }
    }
    signal_all(Signal::SIGKILL).await?;
    Ok(Some(nix_pgid))
}

#[cfg(unix)]
async fn confirm_process_group_empty(
    pgid: nix::unistd::Pid,
    #[cfg(target_os = "macos")] tree: Option<&Arc<super::macos::DarwinProcessTree>>,
) -> Result<(), PlatformError> {
    if wait_for_empty_process_group(
        pgid,
        Duration::from_secs(2),
        #[cfg(target_os = "macos")]
        tree,
    )
    .await?
    {
        Ok(())
    } else {
        Err(PlatformError::TerminateFailed(format!(
            "process group {pgid} remains populated"
        )))
    }
}

#[cfg(target_os = "macos")]
pub(super) async fn terminate_process_group_child(
    child: &mut ContainedChild,
    grace: Duration,
) -> Result<std::process::ExitStatus, PlatformError> {
    // Keep the root PID reserved through the final signal. The subsequent probe only
    // observes the group, so the root can be reaped without risking a signal to a reused PGID.
    let tree = child.darwin_tree.clone();
    let remaining = signal_process_group(
        child.handle(),
        grace,
        nix::sys::signal::Signal::SIGTERM,
        tree.as_ref(),
    )
    .await?;
    if let Some(pgid) = remaining {
        let (status, ()) = tokio::try_join!(
            child.wait_for_exit(),
            confirm_process_group_empty(pgid, tree.as_ref()),
        )?;
        Ok(status)
    } else {
        child.wait_for_exit().await
    }
}

#[cfg(unix)]
async fn wait_for_empty_process_group(
    pgid: nix::unistd::Pid,
    wait: Duration,
    #[cfg(target_os = "macos")] tree: Option<&Arc<super::macos::DarwinProcessTree>>,
) -> Result<bool, PlatformError> {
    let started = tokio::time::Instant::now();
    loop {
        #[cfg(not(target_os = "macos"))]
        {
            use nix::{errno::Errno, sys::signal::killpg};
            match killpg(pgid, None) {
                Err(Errno::ESRCH) => return Ok(true),
                Ok(()) | Err(Errno::EPERM) => {}
                Err(err) => {
                    return Err(PlatformError::TerminateFailed(format!(
                        "failed to check process group {pgid}: {err}"
                    )));
                }
            }
            // Linux still reports a group containing only unreaped zombies as present.
            #[cfg(target_os = "linux")]
            if !tokio::task::spawn_blocking(move || linux_group_has_live_members(pgid.as_raw()))
                .await
                .map_err(|err| PlatformError::TerminateFailed(err.to_string()))??
            {
                return Ok(true);
            }
        }
        #[cfg(target_os = "macos")]
        {
            let tree = tree.cloned();
            let live = tokio::task::spawn_blocking(move || {
                if super::macos::group_has_live_members(pgid.as_raw())? {
                    return Ok(true);
                }
                tree.map_or(Ok(false), |tree| tree.has_live_members())
            })
            .await
            .map_err(|err| PlatformError::TerminateFailed(err.to_string()))??;
            if !live {
                return Ok(true);
            }
        }
        if started.elapsed() >= wait {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(target_os = "linux")]
fn linux_group_has_live_members(pgid: i32) -> std::io::Result<bool> {
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .and_then(|pid| pid.parse::<u32>().ok())
            .is_none()
        {
            continue;
        }
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        let Some((_, fields)) = stat.rsplit_once(')') else {
            continue;
        };
        let mut fields = fields.split_whitespace();
        let state = fields.next();
        if fields.nth(1).and_then(|group| group.parse::<i32>().ok()) == Some(pgid)
            && !matches!(state, Some("Z" | "X" | "x"))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Debug)]
struct SysinfoTracker {
    stats: Mutex<ContainmentStats>,
    stop_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl SysinfoTracker {
    fn spawn(
        root_pid: u32,
        #[cfg(target_os = "macos")] tree: Option<Arc<super::macos::DarwinProcessTree>>,
    ) -> Arc<Self> {
        let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
        let tracker = Arc::new(Self {
            stats: Mutex::new(ContainmentStats::default()),
            stop_tx: Mutex::new(Some(stop_tx)),
            worker: Mutex::new(None),
        });

        let cloned = Arc::clone(&tracker);
        let worker = tokio::task::spawn_blocking(move || {
            #[cfg(not(target_os = "macos"))]
            let Ok(mut sys) = System::new() else {
                return;
            };
            loop {
                #[cfg(target_os = "macos")]
                let bytes = tree
                    .as_ref()
                    .and_then(|tree| tree.footprint_bytes())
                    .or_else(|| super::macos::group_footprint_bytes(root_pid));
                #[cfg(not(target_os = "macos"))]
                let bytes = Some(sample_process_memory(&mut sys, root_pid));
                if let Some(bytes) = bytes
                    && let Ok(mut guard) = cloned.stats.lock()
                {
                    let mb = bytes.div_ceil(1024 * 1024);
                    guard.current_mb = mb;
                    guard.peak_mb = Some(guard.peak_mb.unwrap_or(0).max(mb));
                }
                let interval = Duration::from_millis(250);
                if !matches!(
                    stop_rx.recv_timeout(interval),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
            }
        });
        if let Ok(mut guard) = tracker.worker.lock() {
            *guard = Some(worker);
        }
        tracker
    }
}

#[cfg(not(target_os = "macos"))]
fn sample_process_memory(sys: &mut System, root_pid: u32) -> u64 {
    let target = Pid::from_u32(root_pid);
    sys.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    sys.processes()
        .values()
        .filter(|proc_info| proc_info.pid() == target || proc_info.parent() == Some(target))
        .map(sysinfo::Process::memory)
        .sum()
}

impl StatsReader for SysinfoTracker {
    fn snapshot(&self) -> ContainmentStats {
        self.stats.lock().map(|guard| *guard).unwrap_or_default()
    }
}

struct SharedSysinfoTracker(Arc<SysinfoTracker>);

impl StatsReader for SharedSysinfoTracker {
    fn snapshot(&self) -> ContainmentStats {
        self.0.snapshot()
    }
}

impl SharedSysinfoTracker {
    fn stop(&self) {
        if let Ok(mut tx_guard) = self.0.stop_tx.lock()
            && let Some(tx) = tx_guard.take()
        {
            let _ = tx.send(());
        }
    }
}

impl Drop for SharedSysinfoTracker {
    fn drop(&mut self) {
        self.stop();
    }
}

#[async_trait]
impl StatsTracker for SharedSysinfoTracker {
    async fn finish(&mut self) -> ContainmentStats {
        self.stop();
        let handle = self.0.worker.lock().ok().and_then(|mut guard| guard.take());
        if let Some(join) = handle {
            let _ = join.await;
        }
        self.0.snapshot()
    }
}
