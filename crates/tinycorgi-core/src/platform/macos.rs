//! Darwin process groups, utility `QoS` clamping and memory pressure sampling.

use std::collections::HashMap;
use std::io;
use std::mem::{MaybeUninit, size_of};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tinycorgi_protocol::{CapabilityLevel, ContainmentHandle, PlatformCapabilities, Priority};
use tokio::net::UnixStream;

use super::fallback::{
    FallbackBackend, apply_invocation, process_group_child, sample_sysinfo_pressure,
    spawn_process_group_async,
};
use super::{ContainedChild, ContainmentSpec, PlatformBackend, PlatformError, PreparedCommand};
use crate::scheduler::HostPressureSample;

const TASKPOLICY: &str = "/usr/sbin/taskpolicy";
// Darwin <sys/proc_info.h>. libc exposes proc_listpids but does not export this selector.
const PROC_PGRP_ONLY: u32 = 2;
const PROC_UID_ONLY: u32 = 4;

unsafe extern "C" {
    fn mach_port_deallocate(
        task: libc::mach_port_t,
        name: libc::mach_port_t,
    ) -> libc::kern_return_t;
}

#[derive(Default)]
pub(super) struct MacOsBackend {
    fallback: FallbackBackend,
}

#[async_trait]
impl PlatformBackend for MacOsBackend {
    async fn probe_capabilities(&self) -> PlatformCapabilities {
        let mut caps = self.fallback.probe_capabilities().await;
        if taskpolicy_available() {
            caps.level = CapabilityLevel::L2Shape;
        } else {
            caps.degradation_reasons
                .push(format!("{TASKPOLICY} is unavailable"));
        }
        if pressure_level().is_none() {
            caps.degradation_reasons
                .push("Darwin memory pressure level is unavailable".into());
        }
        caps
    }

    async fn sample_host_pressure(&self) -> Result<HostPressureSample, PlatformError> {
        tokio::task::spawn_blocking(|| {
            let mut sample = sample_sysinfo_pressure()?;
            sample.mem_available_mb = available_memory_mb()?.min(sample.mem_total_mb);
            sample.mac_pressure_level = pressure_level();
            Ok(sample)
        })
        .await
        .map_err(|err| PlatformError::PressureProbeFailed(err.to_string()))?
    }

    async fn spawn_contained(
        &self,
        cmd: PreparedCommand,
        spec: ContainmentSpec,
    ) -> Result<ContainedChild, PlatformError> {
        spawn_process_group_async(darwin_command(&cmd, spec.cpu_weight)?).await
    }

    async fn terminate_handle(
        &self,
        handle: &ContainmentHandle,
        grace: Duration,
    ) -> Result<(), PlatformError> {
        self.fallback.terminate_handle(handle, grace).await
    }

    async fn discover_active_handles(&self) -> Vec<ContainmentHandle> {
        self.fallback.discover_active_handles().await
    }
}

const fn requires_utility(cpu_weight: u32) -> bool {
    // The wire grant uses the same priority weights as Linux; leave interactive QoS inherited.
    cpu_weight < Priority::Interactive.linux_cpu_weight()
}

fn taskpolicy_available() -> bool {
    // SAFETY: The pointer names a static NUL-terminated system path.
    unsafe { libc::access(c"/usr/sbin/taskpolicy".as_ptr(), libc::X_OK) == 0 }
}

fn darwin_command(cmd: &PreparedCommand, cpu_weight: u32) -> Result<Command, PlatformError> {
    let mut command = if requires_utility(cpu_weight) && taskpolicy_available() {
        // taskpolicy can exec successfully and only then report that the requested
        // runner was missing. Catch missing explicit paths before attaching the lease.
        if cmd.program.is_absolute() || cmd.program.components().count() > 1 {
            std::fs::metadata(cmd.cwd.join(&cmd.program)).map_err(|err| {
                PlatformError::SpawnFailed(format!("{}: {err}", cmd.program.display()))
            })?;
        }
        utility_command(&cmd.program)
    } else {
        Command::new(&cmd.program)
    };
    apply_invocation(&mut command, cmd);
    Ok(command)
}

fn utility_command(program: &std::path::Path) -> Command {
    // taskpolicy replaces itself through POSIX_SPAWN_SETEXEC, retaining the group and stdio.
    let mut command = Command::new(TASKPOLICY);
    command.args(["-c", "utility", "--"]).arg(program);
    command
}

/// Starts a Darwin workload only after `attach` confirms its process-group handle.
///
/// # Errors
/// Returns an error if the child cannot be prepared, its identity cannot be read, the
/// attachment is rejected, or the command fails to spawn. A child waiting at the gate
/// exits without running the command if the client closes its socket or dies.
pub async fn spawn_after_attachment<F, Fut>(
    cmd: PreparedCommand,
    spec: ContainmentSpec,
    attach: F,
) -> Result<ContainedChild, PlatformError>
where
    F: FnOnce(ContainmentHandle) -> Fut,
    Fut: Future<Output = Result<(), PlatformError>>,
{
    let mut command = darwin_command(&cmd, spec.cpu_weight)?;
    command.process_group(0);

    let spawn_error = |err: io::Error| PlatformError::SpawnFailed(err.to_string());
    let (parent_gate, child_gate) = std::os::unix::net::UnixStream::pair().map_err(spawn_error)?;
    parent_gate.set_nonblocking(true).map_err(spawn_error)?;
    let parent_gate = SpawnGate(Arc::new(
        UnixStream::from_std(parent_gate).map_err(spawn_error)?,
    ));
    let parent_fd = parent_gate.0.as_raw_fd();
    let parent_descriptor = Arc::clone(&parent_gate.0);
    let child_fd = child_gate.as_raw_fd();
    // SAFETY: The descriptors are kept open through fork. The callback only uses
    // async-signal-safe syscalls. Both descriptors are close-on-exec.
    unsafe {
        command.pre_exec(move || {
            libc::close(parent_fd);
            wait_at_spawn_gate(child_fd)
        });
    }
    let spawn = tokio::task::spawn_blocking(move || {
        let _descriptors = (parent_descriptor, child_gate);
        tokio::process::Command::from(command)
            .kill_on_drop(true)
            .spawn()
    });
    let setup = async {
        let mut pid_bytes = [0; size_of::<u32>()];
        let mut remaining = pid_bytes.as_mut_slice();
        while !remaining.is_empty() {
            parent_gate.0.readable().await.map_err(spawn_error)?;
            match parent_gate.0.try_read(remaining) {
                Ok(0) => {
                    return Err(PlatformError::SpawnFailed(
                        "Darwin child exited before the launch gate".into(),
                    ));
                }
                Ok(count) => remaining = &mut remaining[count..],
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => return Err(spawn_error(err)),
            }
        }
        let pid = u32::from_ne_bytes(pid_bytes);
        let start = process_start_time(pid).ok_or_else(|| {
            PlatformError::ContainmentSetupFailed(format!(
                "cannot identify Darwin pre-exec child {pid}"
            ))
        })?;
        attach(ContainmentHandle::ProcessGroup {
            pgid: pid,
            root_pid: pid,
            start_time_ticks: start,
        })
        .await?;
        loop {
            parent_gate.0.writable().await.map_err(spawn_error)?;
            match parent_gate.0.try_write(&[1]) {
                Ok(1) => break,
                Ok(_) => {
                    return Err(PlatformError::SpawnFailed(
                        "Darwin launch gate did not release the child".into(),
                    ));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => return Err(spawn_error(err)),
            }
        }
        Ok::<_, PlatformError>((pid, start))
    };
    let setup = tokio::time::timeout(Duration::from_secs(5), setup).await;
    drop(parent_gate);
    let child = spawn
        .await
        .map_err(|err| PlatformError::SpawnFailed(err.to_string()))?;
    let (pid, start) = setup.map_err(|_| {
        PlatformError::ContainmentSetupFailed("Darwin launch gate timed out".into())
    })??;
    Ok(process_group_child(child.map_err(spawn_error)?, pid, start))
}

struct SpawnGate(Arc<UnixStream>);

impl Drop for SpawnGate {
    fn drop(&mut self) {
        // SAFETY: The socket stays open through the fork even if the async setup is
        // cancelled. Shutting down its write side lets the child observe EOF either way.
        unsafe { libc::shutdown(self.0.as_raw_fd(), libc::SHUT_WR) };
    }
}

fn wait_at_spawn_gate(fd: libc::c_int) -> io::Result<()> {
    // SAFETY: `getpid` is async-signal-safe and takes no arguments.
    let bytes = unsafe { libc::getpid() }.to_ne_bytes();
    let mut remaining = bytes.as_slice();
    while !remaining.is_empty() {
        // SAFETY: The slice is readable for the supplied length. send is async-signal-safe.
        let count = unsafe { libc::send(fd, remaining.as_ptr().cast(), remaining.len(), 0) };
        if count > 0 {
            remaining = &remaining[count.unsigned_abs()..];
        } else {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EINTR) {
                return Err(error);
            }
        }
    }
    loop {
        let mut release = 0u8;
        // SAFETY: `release` is writable for one byte. read is async-signal-safe.
        let count = unsafe { libc::read(fd, (&raw mut release).cast(), 1) };
        if count >= 0 {
            return if release == 1 {
                Ok(())
            } else {
                Err(io::Error::from_raw_os_error(libc::ECANCELED))
            };
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EINTR) {
            return Err(error);
        }
    }
}

fn pressure_level() -> Option<u8> {
    let mut level: libc::c_int = 0;
    let mut len = size_of::<libc::c_int>();
    // SAFETY: `level` and `len` are live writable arguments, with no replacement value.
    let rc = unsafe {
        libc::sysctlbyname(
            c"kern.memorystatus_vm_pressure_level".as_ptr(),
            (&raw mut level).cast(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && len == size_of::<libc::c_int>() && matches!(level, 1 | 2 | 4))
        .then(|| u8::try_from(level).expect("known Darwin pressure level fits in u8"))
}

fn available_memory_mb() -> Result<u64, PlatformError> {
    // A kernel can return an older revision than libc's buffer. The counts we consume
    // are in the common prefix; `count` is expressed in Mach integer-sized words.
    const REQUIRED_BYTES: usize =
        std::mem::offset_of!(libc::vm_statistics64, inactive_count) + size_of::<libc::natural_t>();
    let mut stats = MaybeUninit::<libc::vm_statistics64>::zeroed();
    let mut count = libc::HOST_VM_INFO64_COUNT;
    // SAFETY: The VM statistics buffer has the exact size required by HOST_VM_INFO64.
    // The Mach host send right is released after the query, on success or failure.
    let (result, page_size) = unsafe {
        #[allow(deprecated)]
        let host = libc::mach_host_self();
        let result = libc::host_statistics64(
            host,
            libc::HOST_VM_INFO64,
            stats.as_mut_ptr().cast(),
            &raw mut count,
        );
        #[allow(deprecated)]
        mach_port_deallocate(libc::mach_task_self(), host);
        (result, libc::sysconf(libc::_SC_PAGESIZE))
    };
    let returned_bytes = count as usize * size_of::<libc::integer_t>();
    if result != libc::KERN_SUCCESS || returned_bytes < REQUIRED_BYTES || page_size <= 0 {
        return Err(PlatformError::PressureProbeFailed(format!(
            "Darwin VM statistics unavailable ({result}, {count} words, page size {page_size})"
        )));
    }
    // SAFETY: The buffer was zero-initialized and the kernel returned the fields read below.
    let stats = unsafe { stats.assume_init() };
    // Free already includes speculative pages. Inactive pages can be reclaimed under pressure.
    let pages = u64::from(stats.free_count) + u64::from(stats.inactive_count);
    Ok(pages.saturating_mul(page_size.unsigned_abs()) / (1024 * 1024))
}

fn group_pids(pgid: u32) -> io::Result<Vec<libc::pid_t>> {
    process_pids(PROC_PGRP_ONLY, pgid)
}

fn process_pids(selector: u32, value: u32) -> io::Result<Vec<libc::pid_t>> {
    const PID_BYTES: usize = size_of::<libc::pid_t>();
    // SAFETY: A null buffer and zero size ask libproc for the required buffer size.
    let bytes = unsafe { libc::proc_listpids(selector, value, std::ptr::null_mut(), 0) };
    if bytes <= 0 {
        return Err(io::Error::last_os_error());
    }
    let mut capacity = usize::try_from(bytes).map_err(io::Error::other)? / PID_BYTES + 32;
    for _ in 0..3 {
        let mut pids = vec![0; capacity];
        let buffer_bytes = i32::try_from(capacity * PID_BYTES).map_err(io::Error::other)?;
        // SAFETY: errno is thread-local. A zero-byte successful enumeration leaves it clear.
        // The initialized array is writable for `buffer_bytes` bytes.
        let bytes = unsafe {
            *libc::__error() = 0;
            libc::proc_listpids(selector, value, pids.as_mut_ptr().cast(), buffer_bytes)
        };
        if bytes == 0 {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(0) {
                Ok(Vec::new())
            } else {
                Err(error)
            };
        }
        if bytes < 0 {
            return Err(io::Error::last_os_error());
        }
        if bytes < buffer_bytes {
            pids.truncate(usize::try_from(bytes).map_err(io::Error::other)? / PID_BYTES);
            pids.retain(|pid| *pid > 0);
            return Ok(pids);
        }
        capacity *= 2;
    }
    Err(io::Error::other("Darwin process enumeration was truncated"))
}

fn process_info(pid: libc::pid_t) -> io::Result<libc::proc_bsdinfo> {
    let mut info = MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = i32::try_from(size_of::<libc::proc_bsdinfo>()).map_err(io::Error::other)?;
    // SAFETY: The output is writable for the exact buffer size passed to libproc.
    // A nonzero argument includes zombies, whose PIDs remain reserved until reaped.
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            1,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if read != size {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: libproc populated the full structure on success.
    Ok(unsafe { info.assume_init() })
}

pub(super) fn process_start_time(pid: u32) -> Option<u64> {
    process_start(&process_info(i32::try_from(pid).ok()?).ok()?)
}

fn process_start(info: &libc::proc_bsdinfo) -> Option<u64> {
    info.pbi_start_tvsec
        .checked_mul(1_000_000)?
        .checked_add(info.pbi_start_tvusec)
}

pub(super) fn group_has_live_members(pgid: i32) -> Result<bool, PlatformError> {
    let error = |err: io::Error| {
        PlatformError::TerminateFailed(format!("inspect Darwin process group {pgid}: {err}"))
    };
    for pid in group_pids(pgid.unsigned_abs()).map_err(error)? {
        match process_info(pid) {
            Ok(info) if info.pbi_status != libc::SZOMB && info.pbi_pgid == pgid.unsigned_abs() => {
                return Ok(true);
            }
            Ok(_) => {}
            Err(err) if err.raw_os_error() == Some(libc::ESRCH) => {}
            Err(err) => return Err(error(err)),
        }
    }
    Ok(false)
}

/// Best-effort Darwin ancestry observed while this lease is active.
///
/// The process group remains the primary containment. Live identities in this cache can
/// still be found after reparenting. The cache is local to the monitoring process.
#[derive(Debug)]
pub struct DarwinProcessTree {
    pgid: u32,
    root_started: u64,
    observed: Mutex<HashMap<libc::pid_t, u64>>,
}

impl DarwinProcessTree {
    pub(super) fn new(handle: &ContainmentHandle) -> Option<Self> {
        let ContainmentHandle::ProcessGroup {
            pgid,
            root_pid,
            start_time_ticks,
        } = *handle
        else {
            return None;
        };
        (pgid == root_pid && pgid > 1 && start_time_ticks != 0 && i32::try_from(pgid).is_ok()).then(
            || Self {
                pgid,
                root_started: start_time_ticks,
                observed: Mutex::new(HashMap::new()),
            },
        )
    }

    /// Starts a daemon-side watcher whose lifetime is tied to the returned handle.
    #[must_use]
    pub fn track(handle: &ContainmentHandle) -> Option<Arc<Self>> {
        let tree = Arc::new(Self::new(handle)?);
        let monitor = Arc::downgrade(&tree);
        tokio::spawn(async move {
            while let Some(tree) = monitor.upgrade() {
                if tokio::task::spawn_blocking(move || {
                    let _ = tree.refresh();
                })
                .await
                .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        });
        Some(tree)
    }

    /// Terminates the group and the descendants still identifiable to this watcher.
    pub async fn terminate(self: &Arc<Self>, grace: Duration) -> Result<(), PlatformError> {
        let handle = ContainmentHandle::ProcessGroup {
            pgid: self.pgid,
            root_pid: self.pgid,
            start_time_ticks: self.root_started,
        };
        super::fallback::terminate_tracked_group(&handle, grace, self).await
    }

    fn refresh(&self) -> Result<HashMap<libc::pid_t, u64>, PlatformError> {
        let mut observed = self.observed.lock().map_err(inspect_error)?;
        // SAFETY: geteuid only reads the current credential.
        let uid = unsafe { libc::geteuid() };
        let mut children = HashMap::<u32, Vec<(libc::pid_t, u64)>>::new();
        let mut pending = Vec::new();
        let current_root = process_start_time(self.pgid);
        let group_matches = current_root.is_none_or(|start| start == self.root_started);
        for pid in process_pids(PROC_UID_ONLY, uid).map_err(inspect_error)? {
            let Ok(info) = process_info(pid) else {
                continue;
            };
            let Some(start) = process_start(&info) else {
                continue;
            };
            if info.pbi_uid != uid || info.pbi_status == libc::SZOMB || start < self.root_started {
                continue;
            }
            if observed.get(&pid) == Some(&start) || (group_matches && info.pbi_pgid == self.pgid) {
                pending.push((pid, start));
            }
            children
                .entry(info.pbi_ppid)
                .or_default()
                .push((pid, start));
        }
        observed.retain(|pid, start| !matches!(identity_info(*pid, *start), Ok(None)));
        let mut live = HashMap::new();
        while let Some((pid, start)) = pending.pop() {
            if live.insert(pid, start).is_some() {
                continue;
            }
            observed.insert(pid, start);
            if let Some(descendants) = children.remove(&pid.unsigned_abs()) {
                pending.extend(
                    descendants
                        .into_iter()
                        .filter(|(_, child_start)| *child_start >= start),
                );
            }
        }
        Ok(live)
    }

    pub(super) fn footprint_bytes(&self) -> Option<u64> {
        let mut footprints = self.refresh().ok()?.into_iter().filter_map(|(pid, start)| {
            identity_info(pid, start).ok()??;
            process_footprint_bytes(pid)
        });
        let first = footprints.next()?;
        Some(footprints.fold(first, u64::saturating_add))
    }

    pub(super) fn signal_escaped(
        &self,
        signal: nix::sys::signal::Signal,
    ) -> Result<(), PlatformError> {
        let observed = self.observed.lock().map_err(inspect_error)?;
        for (&pid, &start) in observed.iter() {
            if identity_info(pid, start)?.is_some_and(|info| info.pbi_pgid != self.pgid) {
                match nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), signal) {
                    Ok(()) | Err(nix::errno::Errno::ESRCH) => {}
                    Err(error) => return Err(inspect_error(error)),
                }
            }
        }
        Ok(())
    }

    pub(super) fn refresh_before_signal(&self) {
        // A failed scan must not discard previously verified identities.
        let _ = self.refresh();
    }

    pub(super) fn has_live_members(&self) -> Result<bool, PlatformError> {
        let observed = self.observed.lock().map_err(inspect_error)?;
        for (&pid, &start) in observed.iter() {
            if identity_info(pid, start)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn inspect_error(error: impl std::fmt::Display) -> PlatformError {
    PlatformError::TerminateFailed(format!("inspect Darwin workload descendants: {error}"))
}

fn identity_info(
    pid: libc::pid_t,
    started: u64,
) -> Result<Option<libc::proc_bsdinfo>, PlatformError> {
    match process_info(pid) {
        Ok(info) if process_start(&info) == Some(started) && info.pbi_status != libc::SZOMB => {
            Ok(Some(info))
        }
        Ok(_) => Ok(None),
        Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Ok(None),
        Err(error) => Err(inspect_error(error)),
    }
}

pub(super) fn group_footprint_bytes(pgid: u32) -> Option<u64> {
    let mut footprints = group_pids(pgid)
        .ok()?
        .into_iter()
        .filter_map(process_footprint_bytes);
    let first = footprints.next()?;
    Some(footprints.fold(first, u64::saturating_add))
}

fn process_footprint_bytes(pid: libc::pid_t) -> Option<u64> {
    Some(process_usage(pid)?.ri_phys_footprint)
}

fn process_usage(pid: libc::pid_t) -> Option<libc::rusage_info_v4> {
    let mut usage = MaybeUninit::<libc::rusage_info_v4>::zeroed();
    // SAFETY: RUSAGE_INFO_V4 writes one rusage_info_v4 into this correctly sized buffer.
    let rc = unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V4, usage.as_mut_ptr().cast()) };
    if rc != 0 {
        return None;
    }
    // SAFETY: libproc populated the zero-initialized structure on success.
    Some(unsafe { usage.assume_init() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platform::StdioPolicy;
    use std::collections::BTreeMap;
    use tinycorgi_protocol::LeaseId;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::time::{sleep, timeout};

    #[tokio::test]
    async fn macos_probe_reports_l2_shape() {
        let backend = MacOsBackend::default();
        let caps = backend.probe_capabilities().await;
        assert_eq!(caps.level, CapabilityLevel::L2Shape);
        assert!(!caps.has_kernel_memory_max && !caps.has_atomic_tree_kill);
        let sample = backend
            .sample_host_pressure()
            .await
            .expect("read Darwin VM statistics");
        assert!(sample.mem_available_mb > 0 && sample.mem_available_mb <= sample.mem_total_mb);
    }

    #[tokio::test]
    async fn macos_qos_utility_applied() {
        assert!(
            taskpolicy_available(),
            "expected system taskpolicy at {TASKPOLICY}"
        );
        let backend = MacOsBackend::default();
        let mut child = spawn_fixture(&backend, "while :; do :; done").await;
        let pid = child
            .pid()
            .and_then(|pid| i32::try_from(pid).ok())
            .expect("child PID");
        let observed = timeout(Duration::from_secs(4), async {
            loop {
                if let Some(usage) = process_usage(pid)
                    && usage.ri_cpu_time_qos_utility > 0
                {
                    break;
                }
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await;
        let exit = child
            .terminate_and_wait(&backend, Duration::ZERO)
            .await
            .expect("reap CPU fixture");
        let _ = child.finish(exit).await;
        assert!(
            observed.is_ok(),
            "running shell must record Utility CPU time"
        );
    }

    #[tokio::test]
    async fn macos_pgroup_reaps_children_zero_orphan() {
        let backend = MacOsBackend::default();
        let mut child = spawn_fixture(&backend, "sleep 30 & printf '%s\\n' \"$!\"; wait").await;
        let mut stdout = BufReader::new(child.take_stdout().expect("piped stdout"));
        let mut line = String::new();
        let marker = timeout(Duration::from_secs(4), stdout.read_line(&mut line)).await;
        let descendant = line.trim().parse::<u32>().ok();
        let footprint = group_footprint_bytes(child.pid().expect("fixture root PID"));
        let exit = child
            .terminate_and_wait(&backend, Duration::ZERO)
            .await
            .expect("reap process group");
        let _ = child.finish(exit).await;
        assert!(marker.is_ok() && descendant.is_some() && footprint.is_some_and(|value| value > 0));
        let pid = i32::try_from(descendant.expect("descendant PID")).expect("Darwin PID fits i32");
        assert!(process_info(pid).map_or_else(
            |err| err.raw_os_error() == Some(libc::ESRCH),
            |info| info.pbi_status == libc::SZOMB,
        ));
    }

    #[tokio::test]
    async fn macos_handle_cleanup_accepts_an_unreaped_zombie() {
        let backend = MacOsBackend::default();
        let mut child = spawn_fixture(&backend, "exit 0").await;
        let pid = i32::try_from(child.pid().expect("fixture PID")).expect("Darwin PID fits i32");
        timeout(Duration::from_secs(4), async {
            while !process_info(pid).is_ok_and(|info| info.pbi_status == libc::SZOMB) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("root becomes an unreaped zombie");
        backend
            .terminate_handle(child.handle(), Duration::from_millis(50))
            .await
            .expect("zombie-only group is clean");
        assert!(child.wait_for_exit().await.expect("reap root").success());
    }

    #[tokio::test]
    async fn macos_launch_gate_waits_for_attachment() {
        let root = tempfile::tempdir_in("/tmp").expect("fixture directory");
        let marker = root.path().join("started");
        let (mut command, spec) = fixture("printf 'started' > \"$1\"");
        command
            .args
            .extend(["darwin-fixture".into(), marker.display().to_string()]);
        let marker_path = &marker;
        let mut child = spawn_after_attachment(command, spec, |handle| async move {
            let ContainmentHandle::ProcessGroup {
                root_pid,
                start_time_ticks,
                ..
            } = handle
            else {
                panic!("expected Darwin group handle");
            };
            assert_eq!(process_start_time(root_pid), Some(start_time_ticks));
            assert!(!marker_path.exists());
            Ok(())
        })
        .await
        .expect("release workload after attachment");
        assert!(
            child
                .wait_for_exit()
                .await
                .expect("reap workload")
                .success()
        );
        assert_eq!(
            std::fs::read_to_string(marker).expect("workload marker"),
            "started"
        );
    }

    #[tokio::test]
    async fn macos_launch_gate_aborts_if_attachment_future_is_dropped() {
        let root = tempfile::tempdir_in("/tmp").expect("fixture directory");
        let marker = root.path().join("started");
        let (mut command, spec) = fixture("printf 'started' > \"$1\"");
        command
            .args
            .extend(["darwin-fixture".into(), marker.display().to_string()]);
        let (prepared, frozen) = tokio::sync::oneshot::channel();
        let launch = tokio::spawn(spawn_after_attachment(command, spec, |handle| async move {
            let _ = prepared.send(handle);
            std::future::pending().await
        }));
        let ContainmentHandle::ProcessGroup {
            root_pid,
            start_time_ticks,
            ..
        } = timeout(Duration::from_secs(4), frozen)
            .await
            .expect("child reached launch gate")
            .expect("prepared child handle")
        else {
            panic!("expected Darwin group handle");
        };
        launch.abort();
        assert!(launch.await.is_err_and(|error| error.is_cancelled()));
        timeout(Duration::from_secs(4), async {
            while process_start_time(root_pid) == Some(start_time_ticks) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("gated child was reaped after client cancellation");
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn macos_ipc_getpeereid_verified() {
        use crate::ipc::unix::{accept_verified, bind_listener, connect_verified, current_euid};
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir_in("/tmp").expect("socket fixture directory");
        let path = root.path().join("socket");
        let listener = bind_listener(&path).expect("private socket listener");
        let permissions = path.metadata().expect("socket metadata").permissions();
        assert_eq!(permissions.mode() & 0o777, 0o600);
        let (client, peer) = tokio::join!(connect_verified(&path), accept_verified(&listener));
        let _client = client.expect("client verified daemon UID");
        let (_, peer) = peer.expect("daemon verified client UID");
        assert_eq!(peer.uid, current_euid());
        assert_eq!(peer.pid, Some(std::process::id()));
    }

    async fn spawn_fixture(backend: &MacOsBackend, script: &str) -> ContainedChild {
        let (command, spec) = fixture(script);
        backend
            .spawn_contained(command, spec)
            .await
            .expect("spawn isolated Darwin fixture")
    }

    fn fixture(script: &str) -> (PreparedCommand, ContainmentSpec) {
        (
            PreparedCommand {
                program: "/bin/sh".into(),
                args: vec!["-c".into(), script.into()],
                cwd: "/tmp".into(),
                env_overrides: BTreeMap::new(),
                stdio: StdioPolicy::Piped,
            },
            ContainmentSpec {
                lease_id: LeaseId::try_new("macos-fixture").expect("valid fixture lease ID"),
                memory_high_mb: None,
                memory_max_mb: None,
                memory_swap_max_mb: None,
                cpu_weight: Priority::Normal.linux_cpu_weight(),
            },
        )
    }

    #[test]
    fn macos_utility_command_preserves_program_argument() {
        assert!(requires_utility(Priority::Normal.linux_cpu_weight()));
        assert!(requires_utility(Priority::Background.linux_cpu_weight()));
        assert!(!requires_utility(Priority::Interactive.linux_cpu_weight()));
        let program = std::path::Path::new("./worktree with spaces/runner");
        let command = utility_command(program);
        assert_eq!(command.get_program(), TASKPOLICY);
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            [
                std::ffi::OsStr::new("-c"),
                std::ffi::OsStr::new("utility"),
                std::ffi::OsStr::new("--"),
                program.as_os_str()
            ]
        );
    }
}
