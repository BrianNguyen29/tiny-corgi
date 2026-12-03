//! Windows L3 containment backend (Win32 Job Objects `CREATE_SUSPENDED` + `KILL_ON_JOB_CLOSE`,
//! IOCP completion monitoring, and `GlobalMemoryStatusEx` / `GetPerformanceInfo` commit telemetry).

use std::ffi::OsStr;
use std::mem::{offset_of, size_of, zeroed};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tinycorgi_protocol::{CapabilityLevel, ContainmentHandle, PlatformCapabilities};
use tokio::process::Command;
use windows_sys::Win32::Foundation::{
    ERROR_FILE_NOT_FOUND, ERROR_INVALID_PARAMETER, ERROR_MORE_DATA, FILETIME, GetLastError, HANDLE,
    INVALID_HANDLE_VALUE, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
use windows_sys::Win32::System::IO::{
    CreateIoCompletionPort, GetQueuedCompletionStatus, OVERLAPPED, PostQueuedCompletionStatus,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_CPU_RATE_CONTROL_ENABLE,
    JOB_OBJECT_CPU_RATE_CONTROL_WEIGHT_BASED, JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION,
    JOB_OBJECT_LIMIT_JOB_MEMORY, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOB_OBJECT_LIMIT_PRIORITY_CLASS, JOBOBJECT_ASSOCIATE_COMPLETION_PORT,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_BASIC_PROCESS_ID_LIST,
    JOBOBJECT_CPU_RATE_CONTROL_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectAssociateCompletionPortInformation, JobObjectBasicAccountingInformation,
    JobObjectBasicProcessIdList, JobObjectCpuRateControlInformation,
    JobObjectExtendedLimitInformation, OpenJobObjectW, QueryInformationJobObject,
    SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::ProcessStatus::{
    GetPerformanceInfo, K32GetProcessMemoryInfo, PERFORMANCE_INFORMATION, PROCESS_MEMORY_COUNTERS,
    PROCESS_MEMORY_COUNTERS_EX,
};
use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};
use windows_sys::Win32::System::SystemServices::{
    JOB_OBJECT_MSG_JOB_MEMORY_LIMIT, JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT, JOB_OBJECT_QUERY,
    JOB_OBJECT_TERMINATE,
};
use windows_sys::Win32::System::Threading::{
    BELOW_NORMAL_PRIORITY_CLASS, CREATE_NEW_PROCESS_GROUP, CREATE_SUSPENDED, GetProcessTimes,
    OpenProcess, OpenThread, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    PROCESS_TERMINATE, ResumeThread, THREAD_SUSPEND_RESUME, TerminateProcess, WaitForSingleObject,
};

use crate::platform::fallback::build_std_command;
use crate::platform::{
    ContainedChild, ContainmentSpec, ContainmentStats, PlatformBackend, PlatformError,
    PreparedCommand, StatsReader, StatsTracker,
};
use crate::scheduler::HostPressureSample;

const JOB_COMPLETION_KEY: usize = 1;
const STOP_COMPLETION_KEY: usize = 2;
const IOCP_POLL_TIMEOUT_MS: u32 = 50;
/// Bytes per megabyte for every pressure/telemetry conversion in this backend.
const BYTES_PER_MB: u64 = 1024 * 1024;
/// Poll interval used while waiting for a Job Object to drain.
const JOB_DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Upper bound for verifying a hard-killed Job Object reports zero active processes.
const HARD_KILL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Primary Windows containment backend (`L3Contain` via Win32 Job Objects & IOCP).
#[derive(Debug, Default)]
pub struct WindowsBackend;

impl WindowsBackend {
    /// Creates a new [`WindowsBackend`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

#[async_trait]
impl PlatformBackend for WindowsBackend {
    async fn probe_capabilities(&self) -> PlatformCapabilities {
        let mut degradation_reasons = vec![
            "Win32 Job Objects enforce commit limits without soft MemoryHigh reclaim; hard commit cap disabled unless configured".to_string(),
        ];
        // Probe weight-based CPU rate control for real instead of promising it unconditionally.
        if let Err(reason) = probe_job_cpu_rate_control() {
            degradation_reasons.push(format!(
                "Win32 Job CPU rate control unavailable ({reason}); workloads keep the caller priority class"
            ));
        }
        PlatformCapabilities {
            level: CapabilityLevel::L3Contain,
            os_family: "windows".to_string(),
            has_kernel_memory_high: false,
            has_kernel_memory_max: true,
            memory_limit_is_commit_based: true,
            has_psi_pressure: false,
            has_atomic_tree_kill: true,
            degradation_reasons,
        }
    }

    async fn sample_host_pressure(&self) -> Result<HostPressureSample, PlatformError> {
        tokio::task::spawn_blocking(sample_windows_pressure)
            .await
            .map_err(|err| PlatformError::PressureProbeFailed(err.to_string()))?
    }

    async fn spawn_contained(
        &self,
        cmd: PreparedCommand,
        spec: ContainmentSpec,
    ) -> Result<ContainedChild, PlatformError> {
        tokio::task::spawn_blocking(move || spawn_win32_job_sync(&cmd, &spec, None))
            .await
            .map_err(|err| {
                PlatformError::SpawnFailed(format!("spawn_blocking join error: {err}"))
            })?
    }

    async fn spawn_contained_with_raw_arg(
        &self,
        cmd: PreparedCommand,
        spec: ContainmentSpec,
        raw_arg: String,
    ) -> Result<ContainedChild, PlatformError> {
        tokio::task::spawn_blocking(move || spawn_win32_job_sync(&cmd, &spec, Some(&raw_arg)))
            .await
            .map_err(|err| {
                PlatformError::SpawnFailed(format!("spawn_blocking join error: {err}"))
            })?
    }

    async fn terminate_handle(
        &self,
        handle: &ContainmentHandle,
        grace: Duration,
    ) -> Result<(), PlatformError> {
        let handle = handle.clone();
        tokio::task::spawn_blocking(move || terminate_win32_handle_sync(&handle, grace))
            .await
            .map_err(|err| {
                PlatformError::TerminateFailed(format!("terminate_handle join error: {err}"))
            })?
    }

    async fn discover_active_handles(&self) -> Vec<ContainmentHandle> {
        // On Windows, `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` automatically reaps orphaned jobs
        // when client executors die; surviving executors reannounce live handles on daemon restart.
        Vec::new()
    }
}

/// Reads the creation timestamp of a live process in 100-ns FILETIME intervals.
#[must_use]
pub fn read_process_start_time(pid: u32) -> Option<u64> {
    if pid == 0 {
        return None;
    }
    // SAFETY: `OpenProcess` validates the PID and returns NULL or an owned handle.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if raw.is_null() {
        return None;
    }
    // SAFETY: `raw` is a newly opened non-null kernel handle owned by us.
    let owned = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    // SAFETY: the handle is open with `PROCESS_SYNCHRONIZE`; a zero timeout polls liveness.
    if unsafe { WaitForSingleObject(raw, 0) } != WAIT_TIMEOUT {
        return None;
    }
    read_process_handle_start_time(owned.as_raw_handle().cast())
}

fn read_process_handle_start_time(proc_handle: HANDLE) -> Option<u64> {
    let mut created: FILETIME = unsafe { zeroed() };
    let mut exited: FILETIME = unsafe { zeroed() };
    let mut kernel: FILETIME = unsafe { zeroed() };
    let mut user: FILETIME = unsafe { zeroed() };
    // SAFETY: `proc_handle` is a valid open process handle and all FILETIME pointers are valid writes.
    let ok = unsafe {
        GetProcessTimes(
            proc_handle,
            &raw mut created,
            &raw mut exited,
            &raw mut kernel,
            &raw mut user,
        )
    };
    if ok == 0 {
        return None;
    }
    let val = (u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime);
    Some(val)
}

fn sample_windows_pressure() -> Result<HostPressureSample, PlatformError> {
    let mut mem: MEMORYSTATUSEX = unsafe { zeroed() };
    mem.dwLength = u32::try_from(size_of::<MEMORYSTATUSEX>()).unwrap_or(0);
    // SAFETY: `mem.dwLength` is initialized to exact struct size.
    if unsafe { GlobalMemoryStatusEx(&raw mut mem) } == 0 {
        return Err(PlatformError::PressureProbeFailed(format!(
            "GlobalMemoryStatusEx failed: {}",
            std::io::Error::last_os_error()
        )));
    }

    let mut perf: PERFORMANCE_INFORMATION = unsafe { zeroed() };
    perf.cb = u32::try_from(size_of::<PERFORMANCE_INFORMATION>()).unwrap_or(0);
    let commit = if unsafe { GetPerformanceInfo(&raw mut perf, perf.cb) } != 0 {
        let page_size = u64::try_from(perf.PageSize).unwrap_or(0);
        Some(CommitCharge {
            limit_bytes: u64::try_from(perf.CommitLimit).unwrap_or(0) * page_size,
            total_bytes: u64::try_from(perf.CommitTotal).unwrap_or(0) * page_size,
        })
    } else {
        None
    };
    let pressure = interpret_memory_pressure(mem.ullAvailPhys, commit);

    let logical_cores = std::thread::available_parallelism()
        .map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));

    Ok(HostPressureSample {
        mem_total_mb: mem.ullTotalPhys / BYTES_PER_MB,
        mem_available_mb: pressure.mem_available_mb,
        logical_cores,
        psi_memory_some_avg10: None,
        psi_memory_full_avg10: None,
        windows_commit_pct: pressure.commit_pct,
        mac_pressure_level: None,
    })
}

/// Page-accounted commit charge reported by `GetPerformanceInfo`, converted to bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CommitCharge {
    /// `CommitLimit` in bytes (maximum commit charge the system can back).
    limit_bytes: u64,
    /// `CommitTotal` in bytes (current committed virtual memory charge).
    total_bytes: u64,
}

/// Scheduler-facing memory pressure values derived from Win32 telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WindowsMemoryPressure {
    /// `min(AvailPhys, CommitLimit - CommitTotal)` in megabytes (`INV-03`).
    mem_available_mb: u64,
    /// Rounded commit utilization percentage when the commit limit is known.
    commit_pct: Option<u8>,
}

/// Combines physical availability with commit headroom into a single headroom figure (`INV-03`).
///
/// Windows fails `VirtualAlloc` as soon as commit charge is exhausted even when physical pages are
/// still free, so physical availability alone would overstate the headroom that workloads can use.
fn interpret_memory_pressure(
    avail_phys_bytes: u64,
    commit: Option<CommitCharge>,
) -> WindowsMemoryPressure {
    let Some(commit) = commit.filter(|charge| charge.limit_bytes > 0) else {
        return WindowsMemoryPressure {
            mem_available_mb: avail_phys_bytes / BYTES_PER_MB,
            commit_pct: None,
        };
    };

    let commit_headroom_bytes = commit.limit_bytes.saturating_sub(commit.total_bytes);
    let pct = (commit.total_bytes as f64 / commit.limit_bytes as f64) * 100.0;
    #[expect(clippy::cast_sign_loss)]
    let commit_pct = pct.round().clamp(0.0, 100.0) as u8;

    WindowsMemoryPressure {
        mem_available_mb: avail_phys_bytes.min(commit_headroom_bytes) / BYTES_PER_MB,
        commit_pct: Some(commit_pct),
    }
}

/// Windows CPU scheduling class derived from the granted Linux-scale `CPUWeight`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WindowsCpuClass {
    /// Interactive workloads keep the caller priority class (`CPUWeight = 100`).
    Interactive,
    /// Normal workloads run below normal priority (`CPUWeight = 50`).
    Normal,
    /// Background workloads run below normal priority with the smallest CPU weight.
    Background,
}

impl WindowsCpuClass {
    /// Maps the granted `CPUWeight` (`100`/`50`/`20`) onto a Windows scheduling class.
    const fn from_cpu_weight(cpu_weight: u32) -> Self {
        if cpu_weight >= 80 {
            Self::Interactive
        } else if cpu_weight >= 40 {
            Self::Normal
        } else {
            Self::Background
        }
    }

    /// `PriorityClass` enforced through `JOB_OBJECT_LIMIT_PRIORITY_CLASS`; only ever lowers priority.
    const fn priority_class(self) -> Option<u32> {
        match self {
            Self::Interactive => None,
            Self::Normal | Self::Background => Some(BELOW_NORMAL_PRIORITY_CLASS),
        }
    }

    /// Weight-based CPU rate control value (`1..=9`, where `5` is the default share).
    const fn rate_weight(self) -> u32 {
        match self {
            Self::Interactive => 7,
            Self::Normal => 4,
            Self::Background => 2,
        }
    }
}

fn spawn_win32_job_sync(
    cmd: &PreparedCommand,
    spec: &ContainmentSpec,
    raw_arg: Option<&str>,
) -> Result<ContainedChild, PlatformError> {
    let job_name = format!("Local\\tinycorgi-{}", spec.lease_id.as_str());
    let wide_name = encode_wide(&job_name);

    // SAFETY: `wide_name` is NUL-terminated UTF-16; returns NULL on failure.
    let raw_job = unsafe { CreateJobObjectW(std::ptr::null(), wide_name.as_ptr()) };
    if raw_job.is_null() {
        return Err(PlatformError::ContainmentSetupFailed(format!(
            "CreateJobObjectW({job_name}) failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: `raw_job` is non-null kernel Job Object handle owned exclusively here.
    let job_handle = unsafe { Arc::new(OwnedHandle::from_raw_handle(raw_job.cast())) };

    configure_job_limits(job_handle.as_raw_handle().cast(), spec)?;

    // SAFETY: creates a standalone I/O completion port for receiving Job Object memory-limit events.
    let raw_iocp =
        unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1) };
    if raw_iocp.is_null() {
        return Err(PlatformError::ContainmentSetupFailed(format!(
            "CreateIoCompletionPort failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: `raw_iocp` is non-null IOCP handle owned exclusively here.
    let iocp_handle = unsafe { Arc::new(OwnedHandle::from_raw_handle(raw_iocp.cast())) };

    associate_job_iocp(
        job_handle.as_raw_handle().cast(),
        iocp_handle.as_raw_handle().cast(),
        &job_name,
    )?;

    let mut std_cmd = build_std_command(cmd);
    if let Some(raw_arg) = raw_arg {
        use std::os::windows::process::CommandExt as _;
        std_cmd.raw_arg(raw_arg);
    }
    let mut tokio_cmd = Command::from(std_cmd);
    // `CREATE_NEW_PROCESS_GROUP` gives the workload its own console process group so graceful
    // cancellation can target it with `CTRL_BREAK_EVENT` without signalling anything else.
    tokio_cmd.creation_flags(CREATE_SUSPENDED | CREATE_NEW_PROCESS_GROUP);
    let mut tokio_child = tokio_cmd
        .spawn()
        .map_err(|err| PlatformError::SpawnFailed(err.to_string()))?;

    let child_pid = tokio_child.id().ok_or_else(|| {
        PlatformError::ContainmentSetupFailed("spawned child has no OS PID".to_string())
    })?;
    let proc_raw: HANDLE = tokio_child
        .raw_handle()
        .ok_or_else(|| {
            PlatformError::ContainmentSetupFailed("spawned child has no process handle".to_string())
        })?
        .cast();

    // SAFETY: `job_handle` and `proc_raw` are valid kernel handles; child is suspended prior to user execution.
    if unsafe { AssignProcessToJobObject(job_handle.as_raw_handle().cast(), proc_raw) } == 0 {
        let err = std::io::Error::last_os_error();
        let _ = tokio_child.start_kill();
        return Err(PlatformError::ContainmentSetupFailed(format!(
            "AssignProcessToJobObject({job_name}) failed: {err}"
        )));
    }

    let start_time_100ns = read_process_handle_start_time(proc_raw).unwrap_or(0);
    let tracker = Win32JobTracker::attach(Arc::clone(&job_handle), Arc::clone(&iocp_handle));
    let stats_reader = tracker.reader();

    if let Err(err) = resume_process_threads(child_pid) {
        // SAFETY: `job_handle` holds suspended process; terminate atomically before returning error.
        unsafe {
            let _ = TerminateJobObject(job_handle.as_raw_handle().cast(), 1);
        }
        let _ = tokio_child.start_kill();
        return Err(err);
    }

    let handle = ContainmentHandle::Win32Job {
        job_name,
        root_pid: child_pid,
        start_time_100ns,
    };

    Ok(ContainedChild::new(
        tokio_child,
        handle,
        Box::new(tracker),
        stats_reader,
    ))
}

fn configure_job_limits(job: HANDLE, spec: &ContainmentSpec) -> Result<(), PlatformError> {
    let cpu_class = WindowsCpuClass::from_cpu_weight(spec.cpu_weight);
    let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    // Never enable BREAKAWAY_OK or SILENT_BREAKAWAY_OK (THREAT_MODEL / AUDIT_CHECKLIST).
    let mut flags =
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION;

    if let Some(priority_class) = cpu_class.priority_class() {
        flags |= JOB_OBJECT_LIMIT_PRIORITY_CLASS;
        limits.BasicLimitInformation.PriorityClass = priority_class;
    }

    if let Some(max_mb) = spec.memory_max_mb.filter(|mb| *mb > 0) {
        flags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
        let bytes = max_mb.saturating_mul(BYTES_PER_MB);
        limits.JobMemoryLimit = usize::try_from(bytes).unwrap_or(usize::MAX);
    }

    limits.BasicLimitInformation.LimitFlags = flags;
    let info_len = u32::try_from(size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()).unwrap_or(0);
    // SAFETY: `limits` is fully initialized with matching struct length.
    if unsafe {
        SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            info_len,
        )
    } == 0
    {
        return Err(PlatformError::ContainmentSetupFailed(format!(
            "SetInformationJobObject(ExtendedLimit) failed: {}",
            std::io::Error::last_os_error()
        )));
    }

    if let Err(reason) = set_job_cpu_rate_control(job, cpu_class) {
        // CPU weighting is a refinement, never a correctness requirement: keep the workload running
        // but log the degradation instead of pretending the weight was applied.
        tracing::warn!(
            cpu_weight = spec.cpu_weight,
            cpu_rate_weight = cpu_class.rate_weight(),
            reason = %reason,
            "Win32 Job CPU rate control unavailable; workload keeps the caller scheduling class"
        );
    }
    Ok(())
}

/// Applies weight-based CPU rate control (`JOBOBJECT_CPU_RATE_CONTROL_INFORMATION`) to `job`.
fn set_job_cpu_rate_control(job: HANDLE, cpu_class: WindowsCpuClass) -> Result<(), String> {
    let mut rate: JOBOBJECT_CPU_RATE_CONTROL_INFORMATION = unsafe { zeroed() };
    rate.ControlFlags =
        JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_WEIGHT_BASED;
    rate.Anonymous.Weight = cpu_class.rate_weight();
    let info_len = u32::try_from(size_of::<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION>()).unwrap_or(0);
    // SAFETY: `rate` is a fully initialized struct of the reported length.
    if unsafe {
        SetInformationJobObject(
            job,
            JobObjectCpuRateControlInformation,
            (&raw const rate).cast(),
            info_len,
        )
    } == 0
    {
        return Err(format!(
            "SetInformationJobObject(CpuRateControl) failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Probes whether weight-based Job CPU rate control is enforceable on this host.
fn probe_job_cpu_rate_control() -> Result<(), String> {
    // SAFETY: anonymous Job Object owned exclusively here and closed on drop.
    let raw_job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if raw_job.is_null() {
        return Err(format!(
            "CreateJobObjectW probe failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `raw_job` is a non-null kernel handle owned here.
    let job = unsafe { OwnedHandle::from_raw_handle(raw_job.cast()) };
    set_job_cpu_rate_control(job.as_raw_handle().cast(), WindowsCpuClass::Normal)
}

fn associate_job_iocp(job: HANDLE, iocp: HANDLE, job_name: &str) -> Result<(), PlatformError> {
    let assoc = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
        CompletionKey: JOB_COMPLETION_KEY as *mut core::ffi::c_void,
        CompletionPort: iocp,
    };
    let assoc_len = u32::try_from(size_of::<JOBOBJECT_ASSOCIATE_COMPLETION_PORT>()).unwrap_or(0);
    // SAFETY: `assoc` points to valid completion port handle with matching struct length.
    if unsafe {
        SetInformationJobObject(
            job,
            JobObjectAssociateCompletionPortInformation,
            (&raw const assoc).cast(),
            assoc_len,
        )
    } == 0
    {
        return Err(PlatformError::ContainmentSetupFailed(format!(
            "SetInformationJobObject(AssociateCompletionPort) for {job_name} failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    Ok(())
}

fn resume_process_threads(target_pid: u32) -> Result<(), PlatformError> {
    // SAFETY: snapshots thread table cleanly; wrapped immediately in `OwnedHandle`.
    let raw_snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if raw_snap == INVALID_HANDLE_VALUE || raw_snap.is_null() {
        return Err(PlatformError::SpawnFailed(format!(
            "CreateToolhelp32Snapshot failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: `raw_snap` is a valid non-invalid snapshot handle.
    let _snap = unsafe { OwnedHandle::from_raw_handle(raw_snap.cast()) };

    let mut entry: THREADENTRY32 = unsafe { zeroed() };
    entry.dwSize = u32::try_from(size_of::<THREADENTRY32>()).unwrap_or(0);
    // SAFETY: `entry.dwSize` is set before calling `Thread32First`.
    if unsafe { Thread32First(raw_snap, &raw mut entry) } == 0 {
        return Err(PlatformError::SpawnFailed(format!(
            "Thread32First failed: {}",
            std::io::Error::last_os_error()
        )));
    }

    let mut resumed_any = false;
    loop {
        if entry.th32OwnerProcessID == target_pid {
            // SAFETY: opens thread belonging to newly spawned child with `THREAD_SUSPEND_RESUME`.
            let raw_thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if !raw_thread.is_null() {
                // SAFETY: valid thread handle wrapped cleanly to guarantee close on scope exit.
                let _thread = unsafe { OwnedHandle::from_raw_handle(raw_thread.cast()) };
                let prev = unsafe { ResumeThread(raw_thread) };
                if prev != u32::MAX {
                    resumed_any = true;
                }
            }
        }
        // SAFETY: `entry` carries initialized `dwSize`.
        if unsafe { Thread32Next(raw_snap, &raw mut entry) } == 0 {
            break;
        }
    }

    if resumed_any {
        Ok(())
    } else {
        Err(PlatformError::SpawnFailed(format!(
            "failed resuming suspended initial thread for PID {target_pid}"
        )))
    }
}

fn terminate_win32_handle_sync(
    handle: &ContainmentHandle,
    grace: Duration,
) -> Result<(), PlatformError> {
    match handle {
        ContainmentHandle::Win32Job {
            job_name,
            root_pid,
            start_time_100ns,
        } => terminate_win32_job(job_name, *root_pid, *start_time_100ns, grace),
        ContainmentHandle::ProcessGroup {
            root_pid,
            start_time_ticks,
            ..
        } => terminate_process(*root_pid, *start_time_ticks),
        ContainmentHandle::SystemdScope { .. } => Err(PlatformError::TerminateFailed(
            "cannot terminate SystemdScope handle on Windows".to_string(),
        )),
    }
}

fn terminate_process(pid: u32, expected_start_time: u64) -> Result<(), PlatformError> {
    // SAFETY: a non-null result is an owned handle with query, termination, and wait access.
    let process = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if process.is_null() {
        let error = std::io::Error::last_os_error();
        return if error.raw_os_error() == i32::try_from(ERROR_INVALID_PARAMETER).ok() {
            Ok(())
        } else {
            Err(PlatformError::TerminateFailed(format!(
                "OpenProcess({pid}): {error}"
            )))
        };
    }
    // SAFETY: the open process handle is owned exclusively by this function.
    let _owned = unsafe { OwnedHandle::from_raw_handle(process.cast()) };
    let actual = read_process_handle_start_time(process).ok_or_else(|| {
        PlatformError::TerminateFailed(format!("could not verify identity of PID {pid}"))
    })?;
    if actual != expected_start_time {
        return Err(PlatformError::HandleMismatch {
            expected: expected_start_time,
            actual,
        });
    }
    // SAFETY: the process identity was checked on the same handle used for termination.
    unsafe {
        let _ = TerminateProcess(process, 1);
    }
    let wait_ms = u32::try_from(HARD_KILL_DRAIN_TIMEOUT.as_millis()).unwrap_or(u32::MAX);
    // SAFETY: the owned process handle remains open with wait access.
    if unsafe { WaitForSingleObject(process, wait_ms) } == WAIT_OBJECT_0 {
        Ok(())
    } else {
        Err(PlatformError::TerminateFailed(format!(
            "PID {pid} did not exit after termination"
        )))
    }
}

/// Terminates a named Job Object: graceful `CTRL_BREAK_EVENT` inside `grace`, then atomic tree kill.
///
/// Returns only after the Job Object reports zero active processes, so callers can rely on the
/// `0 orphan processes` guarantee (`INV-10`). A zero `grace` skips the graceful step entirely.
fn terminate_win32_job(
    job_name: &str,
    root_pid: u32,
    start_time_100ns: u64,
    grace: Duration,
) -> Result<(), PlatformError> {
    verify_pid_not_reused(root_pid, start_time_100ns)?;
    let wide_name = encode_wide(job_name);
    // SAFETY: opens existing Job Object by name cleanly.
    let raw_job = unsafe {
        OpenJobObjectW(
            JOB_OBJECT_TERMINATE | JOB_OBJECT_QUERY,
            0,
            wide_name.as_ptr(),
        )
    };
    if raw_job.is_null() {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(i32::try_from(ERROR_FILE_NOT_FOUND).unwrap_or(2)) {
            return Ok(());
        }
        return Err(PlatformError::TerminateFailed(format!(
            "OpenJobObjectW({job_name}) failed: {err}"
        )));
    }
    // SAFETY: valid open Job handle wrapped in `OwnedHandle`.
    let job = unsafe { OwnedHandle::from_raw_handle(raw_job.cast()) };

    if !grace.is_zero() {
        match request_graceful_break(root_pid) {
            Ok(()) => {
                if wait_job_drain(job.as_raw_handle().cast(), grace)? {
                    return Ok(());
                }
            }
            Err(reason) => {
                tracing::warn!(
                    job = %job_name,
                    root_pid,
                    reason = %reason,
                    "graceful CTRL_BREAK unavailable; escalating straight to Job termination"
                );
            }
        }
    }

    // SAFETY: atomically terminates every process and grandchild inside the Job Object.
    if unsafe { TerminateJobObject(job.as_raw_handle().cast(), 1) } == 0 {
        return Err(PlatformError::TerminateFailed(format!(
            "TerminateJobObject({job_name}) failed: {}",
            std::io::Error::last_os_error()
        )));
    }

    if wait_job_drain(job.as_raw_handle().cast(), HARD_KILL_DRAIN_TIMEOUT)? {
        Ok(())
    } else {
        Err(PlatformError::TerminateFailed(format!(
            "Job Object {job_name} still reports active processes {}s after TerminateJobObject",
            HARD_KILL_DRAIN_TIMEOUT.as_secs()
        )))
    }
}

/// Polls `job` until it reports zero active processes or `timeout` elapses.
fn wait_job_drain(job: HANDLE, timeout: Duration) -> Result<bool, PlatformError> {
    let deadline = Instant::now() + timeout;
    loop {
        match job_active_processes(job) {
            Some(0) => return Ok(true),
            Some(_) => {}
            None => {
                return Err(PlatformError::TerminateFailed(
                    "QueryInformationJobObject(BasicAccounting) failed while waiting for the Job Object to drain".to_string(),
                ));
            }
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(JOB_DRAIN_POLL_INTERVAL);
    }
}

fn job_active_processes(job: HANDLE) -> Option<u32> {
    Some(job_accounting(job)?.ActiveProcesses)
}

fn job_accounting(job: HANDLE) -> Option<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION> {
    let mut accounting: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
    let info_len = u32::try_from(size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>()).unwrap_or(0);
    // SAFETY: `accounting` is sized and aligned for `JobObjectBasicAccountingInformation`.
    if unsafe {
        QueryInformationJobObject(
            job,
            JobObjectBasicAccountingInformation,
            (&raw mut accounting).cast(),
            info_len,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return None;
    }
    Some(accounting)
}

/// Sends `CTRL_BREAK_EVENT` to the workload's own process group (`CREATE_NEW_PROCESS_GROUP`).
fn request_graceful_break(root_pid: u32) -> Result<(), String> {
    if root_pid == 0 {
        return Err("workload has no console process-group id".to_string());
    }
    // SAFETY: `GenerateConsoleCtrlEvent` only reaches processes sharing the caller console; the
    // workload owns a separate process group, so the shim itself is never signalled.
    if unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, root_pid) } == 0 {
        return Err(format!(
            "GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, {root_pid}) failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

fn verify_pid_not_reused(root_pid: u32, expected_start_time: u64) -> Result<(), PlatformError> {
    if expected_start_time == 0 {
        return Ok(());
    }
    if let Some(actual) = read_process_start_time(root_pid)
        && actual != expected_start_time
    {
        return Err(PlatformError::HandleMismatch {
            expected: expected_start_time,
            actual,
        });
    }
    Ok(())
}

#[derive(Debug)]
struct Win32JobStatsState {
    stats: Mutex<ContainmentStats>,
}

impl StatsReader for Win32JobStatsState {
    fn snapshot(&self) -> ContainmentStats {
        self.stats.lock().map(|guard| *guard).unwrap_or_default()
    }
}

struct Win32JobTracker {
    job_handle: Arc<OwnedHandle>,
    iocp_handle: Arc<OwnedHandle>,
    state: Arc<Win32JobStatsState>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl Win32JobTracker {
    fn attach(job_handle: Arc<OwnedHandle>, iocp_handle: Arc<OwnedHandle>) -> Self {
        let state = Arc::new(Win32JobStatsState {
            stats: Mutex::new(ContainmentStats::default()),
        });
        sample_job_memory(job_handle.as_raw_handle().cast(), &state.stats);

        let w_job = Arc::clone(&job_handle);
        let w_iocp = Arc::clone(&iocp_handle);
        let w_state = Arc::clone(&state);
        let worker = std::thread::Builder::new()
            .name("tc-win-job-mon".to_string())
            .spawn(move || monitor_job_iocp(&w_job, &w_iocp, &w_state.stats))
            .ok();

        Self {
            job_handle,
            iocp_handle,
            state,
            worker,
        }
    }

    fn reader(&self) -> Arc<dyn StatsReader> {
        Arc::clone(&self.state) as Arc<dyn StatsReader>
    }
}

impl StatsReader for Win32JobTracker {
    fn snapshot(&self) -> ContainmentStats {
        self.state.snapshot()
    }
}

#[async_trait]
impl StatsTracker for Win32JobTracker {
    async fn finish(&mut self) -> ContainmentStats {
        post_monitor_stop(&self.iocp_handle);
        if let Some(handle) = self.worker.take() {
            let _ = tokio::task::spawn_blocking(move || handle.join()).await;
        }
        sample_job_memory(self.job_handle.as_raw_handle().cast(), &self.state.stats);
        self.state.snapshot()
    }
}

impl Drop for Win32JobTracker {
    fn drop(&mut self) {
        // Unblock and release the monitor thread deterministically: if it kept its `Arc` clones, the
        // Job handle would stay open and `KILL_ON_JOB_CLOSE` could never reap the workload.
        post_monitor_stop(&self.iocp_handle);
        drop(self.worker.take());
    }
}

fn post_monitor_stop(iocp: &OwnedHandle) {
    // SAFETY: posts a sentinel completion packet that unblocks `GetQueuedCompletionStatus`.
    unsafe {
        let _ = PostQueuedCompletionStatus(
            iocp.as_raw_handle().cast(),
            0,
            STOP_COMPLETION_KEY,
            std::ptr::null(),
        );
    }
}

fn monitor_job_iocp(job: &OwnedHandle, iocp: &OwnedHandle, stats: &Mutex<ContainmentStats>) {
    loop {
        let mut msg_id: u32 = 0;
        let mut key: usize = 0;
        let mut overlapped: *mut OVERLAPPED = std::ptr::null_mut();

        // SAFETY: valid owned IOCP handle and valid out-pointers for completion status.
        let ok = unsafe {
            GetQueuedCompletionStatus(
                iocp.as_raw_handle().cast(),
                &raw mut msg_id,
                &raw mut key,
                &raw mut overlapped,
                IOCP_POLL_TIMEOUT_MS,
            )
        };

        if ok != 0 {
            if key == STOP_COMPLETION_KEY {
                sample_job_memory(job.as_raw_handle().cast(), stats);
                break;
            }
            if key == JOB_COMPLETION_KEY {
                if matches!(
                    msg_id,
                    JOB_OBJECT_MSG_JOB_MEMORY_LIMIT | JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT
                ) && let Ok(mut guard) = stats.lock()
                {
                    guard.win32_job_memory_limit_hit = true;
                }
                sample_job_memory(job.as_raw_handle().cast(), stats);
            }
        } else {
            // SAFETY: checks Win32 thread error code safely.
            let last_err = unsafe { GetLastError() };
            if last_err == WAIT_TIMEOUT {
                sample_job_memory(job.as_raw_handle().cast(), stats);
            } else {
                break;
            }
        }
    }
}

fn sample_job_memory(job: HANDLE, stats: &Mutex<ContainmentStats>) {
    let mut ext: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    let ext_len = u32::try_from(size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()).unwrap_or(0);
    // SAFETY: `ext` is sized and aligned for `JobObjectExtendedLimitInformation`.
    let peak_mb = if unsafe {
        QueryInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            (&raw mut ext).cast(),
            ext_len,
            std::ptr::null_mut(),
        )
    } != 0
    {
        let bytes = u64::try_from(ext.PeakJobMemoryUsed).unwrap_or(u64::MAX);
        Some(bytes_to_mb_ceil(bytes))
    } else {
        None
    };

    let current_mb = sample_live_job_private_commit_mb(job);
    let cpu_sample = job_accounting(job).and_then(|accounting| {
        let user = u64::try_from(accounting.TotalUserTime).ok()?;
        let kernel = u64::try_from(accounting.TotalKernelTime).ok()?;
        Some((Instant::now(), user.checked_add(kernel)? / 10))
    });

    if let Ok(mut guard) = stats.lock() {
        guard.win32_job_cpu_sample = cpu_sample;
        if let Some(pk) = peak_mb {
            guard.peak_mb = Some(guard.peak_mb.unwrap_or(0).max(pk));
        }
        if let Some(cur) = current_mb {
            guard.current_mb = cur;
            guard.peak_mb = Some(guard.peak_mb.unwrap_or(0).max(cur));
        }
    }
}

fn job_process_ids(job: HANDLE) -> Option<Vec<usize>> {
    const PID_OFFSET: usize =
        offset_of!(JOBOBJECT_BASIC_PROCESS_ID_LIST, ProcessIdList) / size_of::<usize>();
    let mut buf = vec![0usize; 128];
    loop {
        let byte_len = u32::try_from(size_of_val(buf.as_slice())).ok()?;
        // SAFETY: the initialized buffer has pointer alignment and `byte_len` bytes available.
        let success = unsafe {
            QueryInformationJobObject(
                job,
                JobObjectBasicProcessIdList,
                buf.as_mut_ptr().cast(),
                byte_len,
                std::ptr::null_mut(),
            )
        };
        // SAFETY: the buffer has enough space for the two DWORD counts and the first PID.
        let header = unsafe { &*buf.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() };
        if success != 0 {
            let count = usize::try_from(header.NumberOfProcessIdsInList).ok()?;
            buf.truncate(PID_OFFSET.checked_add(count)?);
            return Some(buf.split_off(PID_OFFSET));
        }
        // SAFETY: checks the error from `QueryInformationJobObject` on this thread.
        if unsafe { GetLastError() } != ERROR_MORE_DATA {
            return None;
        }
        let assigned = usize::try_from(header.NumberOfAssignedProcesses).ok()?;
        let new_len = buf
            .len()
            .checked_mul(2)?
            .max(PID_OFFSET.checked_add(assigned)?);
        let _ = u32::try_from(new_len.checked_mul(size_of::<usize>())?).ok()?;
        buf.try_reserve_exact(new_len - buf.len()).ok()?;
        buf.resize(new_len, 0);
    }
}

fn sample_live_job_private_commit_mb(job: HANDLE) -> Option<u64> {
    let mut total_bytes: u64 = 0;
    for pid in job_process_ids(job)? {
        let Ok(pid) = u32::try_from(pid) else {
            continue;
        };
        let raw_proc = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if raw_proc.is_null() {
            continue;
        }
        // SAFETY: owned process handle.
        let proc = unsafe { OwnedHandle::from_raw_handle(raw_proc.cast()) };
        let mut counters: PROCESS_MEMORY_COUNTERS_EX = unsafe { zeroed() };
        counters.cb = u32::try_from(size_of::<PROCESS_MEMORY_COUNTERS_EX>()).unwrap_or(0);
        // SAFETY: `PROCESS_MEMORY_COUNTERS_EX` starts with `PROCESS_MEMORY_COUNTERS` and `cb` is set to EX size.
        if unsafe {
            K32GetProcessMemoryInfo(
                proc.as_raw_handle().cast(),
                (&raw mut counters).cast::<PROCESS_MEMORY_COUNTERS>(),
                counters.cb,
            )
        } != 0
        {
            total_bytes =
                total_bytes.saturating_add(u64::try_from(counters.PrivateUsage).unwrap_or(0));
        }
    }

    Some(bytes_to_mb_ceil(total_bytes))
}

const fn bytes_to_mb_ceil(bytes: u64) -> u64 {
    if bytes == 0 {
        0
    } else {
        bytes.div_ceil(1024 * 1024)
    }
}

pub(crate) fn encode_wide<S: AsRef<OsStr>>(s: S) -> Vec<u16> {
    s.as_ref().encode_wide().chain(std::iter::once(0)).collect()
}

#[cfg(test)]
mod tests {
    use super::{BYTES_PER_MB, CommitCharge, WindowsCpuClass, interpret_memory_pressure};

    const GIB: u64 = 1024 * BYTES_PER_MB;

    fn commit(limit_bytes: u64, total_bytes: u64) -> CommitCharge {
        CommitCharge {
            limit_bytes,
            total_bytes,
        }
    }

    #[test]
    fn interpret_memory_pressure_caps_physical_availability_by_commit_headroom() {
        let pressure =
            interpret_memory_pressure(32 * GIB, Some(commit(8 * GIB, 8 * GIB - 64 * BYTES_PER_MB)));
        assert_eq!(
            pressure.mem_available_mb, 64,
            "constrained commit headroom must cap the physical availability the scheduler sees"
        );
        assert_eq!(pressure.commit_pct, Some(99));
    }

    #[test]
    fn interpret_memory_pressure_prefers_the_scarcer_side() {
        let pressure = interpret_memory_pressure(512 * BYTES_PER_MB, Some(commit(8 * GIB, GIB)));
        assert_eq!(
            pressure.mem_available_mb, 512,
            "physical scarcity must win when commit headroom is larger"
        );
        assert_eq!(pressure.commit_pct, Some(13));
    }

    #[test]
    fn interpret_memory_pressure_handles_unknown_and_exhausted_commit() {
        let unknown = interpret_memory_pressure(4096 * BYTES_PER_MB, None);
        assert_eq!(unknown.mem_available_mb, 4096);
        assert_eq!(unknown.commit_pct, None);

        let no_limit = interpret_memory_pressure(4096 * BYTES_PER_MB, Some(commit(0, 0)));
        assert_eq!(
            no_limit.mem_available_mb, 4096,
            "an unknown commit limit must not be reported as exhausted commit"
        );
        assert_eq!(no_limit.commit_pct, None);

        let exhausted = interpret_memory_pressure(4096 * BYTES_PER_MB, Some(commit(GIB, 2 * GIB)));
        assert_eq!(
            exhausted.mem_available_mb, 0,
            "commit charge above the limit leaves zero headroom"
        );
        assert_eq!(exhausted.commit_pct, Some(100));
    }

    #[test]
    fn cpu_class_maps_granted_cpu_weight_to_priority_and_rate_weight() {
        assert_eq!(
            WindowsCpuClass::from_cpu_weight(100),
            WindowsCpuClass::Interactive
        );
        assert_eq!(
            WindowsCpuClass::from_cpu_weight(50),
            WindowsCpuClass::Normal
        );
        assert_eq!(
            WindowsCpuClass::from_cpu_weight(20),
            WindowsCpuClass::Background
        );
        assert_eq!(WindowsCpuClass::Interactive.rate_weight(), 7);
        assert_eq!(WindowsCpuClass::Normal.rate_weight(), 4);
        assert_eq!(WindowsCpuClass::Background.rate_weight(), 2);
        assert_eq!(
            WindowsCpuClass::Interactive.priority_class(),
            None,
            "interactive workloads must keep the caller priority class"
        );
        assert!(
            WindowsCpuClass::Normal.priority_class().is_some()
                && WindowsCpuClass::Background.priority_class().is_some(),
            "normal/background workloads must be lowered below normal priority"
        );
    }
}
