//! Integration tests for Windows L3 containment (Win32 Job Objects, `CREATE_SUSPENDED`,
//! `KILL_ON_JOB_CLOSE`, nested jobs, commit-limit IOCP, PID reuse) and Named Pipe SID DACL.
#![cfg(windows)]

use std::collections::BTreeMap;
use std::mem::{size_of, zeroed};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use tempfile::TempDir;
use tinycorgi_core::ipc::windows_pipe::{
    accept_verified, bind_listener, connect_verified, current_user_sid_string, default_pipe_path,
    normalize_pipe_path,
};
use tinycorgi_core::ipc::{IpcError, read_frame, write_frame};
use tinycorgi_core::platform::windows::WindowsBackend;
use tinycorgi_core::platform::{
    ContainedChild, ContainmentSpec, PlatformBackend, PlatformError, PreparedCommand, StdioPolicy,
};
use tinycorgi_protocol::{
    CapabilityLevel, ClientMsg, ContainmentHandle, DaemonMsg, Fingerprint, IngressOrigin, LeaseId,
    MAX_IPC_FRAME_BYTES, Priority,
};
use tokio::io::AsyncWriteExt;
use windows_sys::Win32::Foundation::{LocalFree, STILL_ACTIVE};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, GetSecurityInfo, SE_KERNEL_OBJECT,
};
use windows_sys::Win32::Security::{
    ACCESS_ALLOWED_ACE, ACL, ACL_SIZE_INFORMATION, AclSizeInformation, DACL_SECURITY_INFORMATION,
    GetAce, GetAclInformation, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, PSID,
};
use windows_sys::Win32::System::Console::{
    CTRL_BREAK_EVENT, GetConsoleProcessList, SetConsoleCtrlHandler,
};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
    SetInformationJobObject,
};
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_CONSOLE, CREATE_SUSPENDED, DETACHED_PROCESS, GetExitCodeProcess, OpenProcess,
    OpenThread, PROCESS_QUERY_LIMITED_INFORMATION, ResumeThread, THREAD_SUSPEND_RESUME,
};

fn process_alive_win32(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    // SAFETY: `OpenProcess` safely probes PID existence.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if raw.is_null() {
        return false;
    }
    // SAFETY: valid owned handle closed on drop.
    let owned = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let mut exit_code: u32 = 0;
    // SAFETY: reads active/exited state cleanly.
    if unsafe { GetExitCodeProcess(owned.as_raw_handle().cast(), &raw mut exit_code) } == 0 {
        return false;
    }
    exit_code == u32::try_from(STILL_ACTIVE).unwrap_or(259)
}

async fn wait_for_pid_dead(pid: u32, timeout_ms: u64) -> bool {
    let steps = (timeout_ms / 25).max(1);
    for _ in 0..steps {
        if !process_alive_win32(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    !process_alive_win32(pid)
}

async fn wait_for_nonempty_file(path: &Path, timeout_ms: u64) -> String {
    let steps = (timeout_ms / 25).max(1);
    for _ in 0..steps {
        if let Ok(content) = std::fs::read_to_string(path)
            && !content.trim().is_empty()
        {
            return content;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {}", path.display());
}

fn encode_wide(s: &str) -> Vec<u16> {
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn sid_to_string(sid: PSID) -> String {
    let mut wide: *mut u16 = std::ptr::null_mut();
    // SAFETY: `sid` is a valid Win32 SID inside the ACE.
    if unsafe { ConvertSidToStringSidW(sid, &raw mut wide) } == 0 || wide.is_null() {
        return String::new();
    }
    let mut len = 0usize;
    // SAFETY: NUL-terminated UTF-16 returned by `ConvertSidToStringSidW`.
    let out = unsafe {
        while *wide.add(len) != 0 {
            len += 1;
        }
        String::from_utf16_lossy(std::slice::from_raw_parts(wide, len))
    };
    // SAFETY: allocated by `ConvertSidToStringSidW`.
    unsafe {
        let _ = LocalFree(wide.cast());
    }
    out
}

async fn dispatch_job_test_helper(mode: &str) {
    let exe = std::env::current_exe().expect("current exe");
    match mode {
        "sleep_loop" => std::thread::sleep(Duration::from_secs(30)),
        "spawn_grandchild" => spawn_fixture_descendant(&exe, "spawn_detached_leaf", None),
        "spawn_detached_leaf" => {
            let root = std::env::var("TINYCORGI_TEST_ROOT_PID").expect("fixture root pid");
            spawn_fixture_descendant(&exe, "sleep_loop", Some(root));
        }
        "shim_owner" => {
            let pid_file = std::env::var("TINYCORGI_PID_FILE").expect("pid file");
            let mut env_overrides = BTreeMap::new();
            env_overrides.insert(
                "TINYCORGI_WIN_HELPER".to_string(),
                "spawn_grandchild".to_string(),
            );
            env_overrides.insert("TINYCORGI_PID_FILE".to_string(), pid_file);
            let cmd = PreparedCommand {
                program: exe,
                args: vec![
                    "--exact".to_string(),
                    "windows_job_object_kills_nested_grandchildren_on_shim_termination".to_string(),
                ],
                cwd: std::env::current_dir().expect("cwd"),
                env_overrides,
                stdio: StdioPolicy::Inherit,
            };
            let spec = ContainmentSpec {
                lease_id: LeaseId::try_new(format!("tc_w3_shim_{}", std::process::id()))
                    .expect("lease"),
                memory_high_mb: None,
                memory_max_mb: None,
                memory_swap_max_mb: None,
                cpu_weight: 50,
            };
            let mut child = WindowsBackend::new()
                .spawn_contained(cmd, spec)
                .await
                .expect("shim_owner spawn_contained");
            let _ = child.wait().await;
        }
        "alloc_mb" => {
            let mb: usize = std::env::var("TINYCORGI_TEST_ALLOC_MB")
                .expect("alloc mb")
                .parse()
                .expect("usize");
            let mut buf = vec![0u8; mb * 1024 * 1024];
            for i in (0..buf.len()).step_by(4096) {
                buf[i] = 0x5A;
            }
            std::hint::black_box(&buf);
            std::thread::sleep(Duration::from_secs(2));
        }
        "graceful_break" => run_console_break_helper(false),
        "ignore_break" => run_console_break_helper(true),
        _ => {}
    }
}

fn spawn_fixture_descendant(exe: &Path, mode: &str, root_pid: Option<String>) {
    let mut command = std::process::Command::new(exe);
    command
        .args([
            "--exact",
            "windows_job_object_kills_nested_grandchildren_on_shim_termination",
        ])
        .env("TINYCORGI_WIN_HELPER", mode)
        .env("TINYCORGI_TEST_ROOT_PID", std::process::id().to_string());
    if root_pid.is_some() {
        command.creation_flags(DETACHED_PROCESS);
    }
    let mut child = command
        .spawn()
        .expect("spawn containment fixture descendant");
    if let Some(root_pid) = root_pid {
        let pid_file = std::env::var_os("TINYCORGI_PID_FILE").expect("pid file");
        std::fs::write(
            pid_file,
            format!("{root_pid}|{}|{}", std::process::id(), child.id()),
        )
        .expect("write fixture PIDs");
    }
    let _ = child.wait();
}

/// Marker file written from the console control handler, configured before installing it.
static BREAK_MARKER_PATH: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

unsafe extern "system" fn exit_on_break_handler(ctrl_type: u32) -> i32 {
    if ctrl_type == CTRL_BREAK_EVENT
        && let Some(path) = BREAK_MARKER_PATH.get()
    {
        let _ = std::fs::write(path, "ctrl-break");
    }
    std::process::exit(0);
}

unsafe extern "system" fn ignore_break_handler(_ctrl_type: u32) -> i32 {
    1
}

/// Console control helper: `ignores_break` keeps running so the hard-kill escalation is observable.
fn run_console_break_helper(ignores_break: bool) -> ! {
    let marker = PathBuf::from(
        std::env::var_os("TINYCORGI_BREAK_MARKER").expect("TINYCORGI_BREAK_MARKER must be set"),
    );
    let _ = BREAK_MARKER_PATH.set(marker.clone());
    // SAFETY: installs a process-wide handler for this helper process only.
    let installed = if ignores_break {
        unsafe { SetConsoleCtrlHandler(Some(ignore_break_handler), 1) }
    } else {
        unsafe { SetConsoleCtrlHandler(Some(exit_on_break_handler), 1) }
    };
    assert_ne!(installed, 0, "SetConsoleCtrlHandler failed");
    // Signal readiness so the parent never delivers `CTRL_BREAK_EVENT` before the handler exists.
    std::fs::write(break_ready_path(&marker), "ready").expect("write ready marker");
    loop {
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Readiness marker polled by the parent before it requests graceful cancellation.
fn break_ready_path(marker: &Path) -> PathBuf {
    marker.with_extension("ready")
}

/// Hosts the subprocess modes used by the console-control-cancellation tests.
#[test]
fn windows_containment_helper_entrypoint() {
    if let Ok(mode) = std::env::var("TINYCORGI_WIN_HELPER") {
        std::thread::sleep(Duration::from_millis(0));
        // The helper body is synchronous; the dispatcher only awaits for modes that spawn children.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("helper runtime");
        rt.block_on(dispatch_job_test_helper(&mode));
    }
}

/// Returns `true` when this process shares a console, which is required for `CTRL_BREAK_EVENT`.
fn caller_shares_console() -> bool {
    let mut pids = [0u32; 8];
    // SAFETY: the buffer is valid for the supplied element count.
    let count =
        unsafe { GetConsoleProcessList(pids.as_mut_ptr(), u32::try_from(pids.len()).unwrap_or(0)) };
    count > 0
}

async fn verify_win32_commit_cap_and_pid_guard(backend: &WindowsBackend, workdir: &Path) {
    let exe = std::env::current_exe().expect("current exe");
    let mut env_alloc = BTreeMap::new();
    env_alloc.insert("TINYCORGI_WIN_HELPER".to_string(), "alloc_mb".to_string());
    env_alloc.insert("TINYCORGI_TEST_ALLOC_MB".to_string(), "128".to_string());
    let alloc_cmd = PreparedCommand {
        program: exe.clone(),
        args: vec![
            "--exact".to_string(),
            "windows_job_object_kills_nested_grandchildren_on_shim_termination".to_string(),
        ],
        cwd: workdir.to_path_buf(),
        env_overrides: env_alloc,
        stdio: StdioPolicy::Piped,
    };
    let alloc_spec = ContainmentSpec {
        lease_id: LeaseId::try_new(format!("tc_w3_oom_{}", std::process::id())).expect("lease"),
        memory_high_mb: None,
        memory_max_mb: Some(32),
        memory_swap_max_mb: None,
        cpu_weight: 50,
    };
    let mut oom_child = backend
        .spawn_contained(alloc_cmd, alloc_spec)
        .await
        .expect("spawn alloc_mb");
    let (summary, stats) = oom_child.wait().await.expect("wait alloc_mb");
    assert!(
        stats.win32_job_memory_limit_hit || summary.oom_killed,
        "expected Win32 Job commit limit hit; summary={summary:?}, stats={stats:?}"
    );
    assert!(
        stats.peak_mb.is_some_and(|pk| pk >= 16),
        "expected PeakJobMemoryUsed >= 16 MB, got {:?}",
        stats.peak_mb
    );

    let mut unrelated = std::process::Command::new(exe)
        .args([
            "--exact",
            "windows_job_object_kills_nested_grandchildren_on_shim_termination",
        ])
        .env("TINYCORGI_WIN_HELPER", "sleep_loop")
        .spawn()
        .expect("spawn unrelated sleeper");
    let bogus = ContainmentHandle::Win32Job {
        job_name: format!("Local\\tinycorgi-missing-{}", std::process::id()),
        root_pid: unrelated.id(),
        start_time_100ns: u64::MAX - 9,
    };
    let res = backend
        .terminate_handle(&bogus, Duration::from_millis(50))
        .await;
    assert!(
        matches!(res, Err(PlatformError::HandleMismatch { .. })),
        "expected HandleMismatch for reused/mismatched PID, got {res:?}"
    );
    assert!(process_alive_win32(unrelated.id()));
    let _ = unrelated.kill();
    let _ = unrelated.wait();
}

#[tokio::test]
async fn windows_job_object_kills_nested_grandchildren_on_shim_termination() {
    if let Ok(mode) = std::env::var("TINYCORGI_WIN_HELPER") {
        dispatch_job_test_helper(&mode).await;
        return;
    }

    let backend = WindowsBackend::new();
    let caps = backend.probe_capabilities().await;
    assert_eq!(caps.level, CapabilityLevel::L3Contain);
    assert_eq!(caps.os_family, "windows");
    assert!(caps.has_atomic_tree_kill);
    assert!(caps.memory_limit_is_commit_based);
    assert!(!caps.has_kernel_memory_high);

    let sample = backend.sample_host_pressure().await.expect("pressure");
    assert!(sample.mem_total_mb > 1000);
    assert!(sample.windows_commit_pct.is_some());

    let tmp = TempDir::new().expect("tempdir");
    let pid_file = tmp.path().join("pids.txt");
    let exe = std::env::current_exe().expect("current exe");
    let mut shim = std::process::Command::new(exe)
        .args([
            "--exact",
            "windows_job_object_kills_nested_grandchildren_on_shim_termination",
        ])
        .env("TINYCORGI_WIN_HELPER", "shim_owner")
        .env("TINYCORGI_PID_FILE", &pid_file)
        .spawn()
        .expect("spawn shim_owner");

    let raw_pids = wait_for_nonempty_file(&pid_file, 5000).await;
    let pids: Vec<u32> = raw_pids
        .trim()
        .split('|')
        .map(|pid| pid.parse().expect("valid fixture PID"))
        .collect();
    assert_eq!(pids.len(), 3, "fixture built a three-level workload tree");
    assert!(pids.iter().copied().all(process_alive_win32));

    shim.kill().expect("force-terminate the shim owner");
    shim.wait().expect("reap the shim owner");
    for pid in pids {
        assert!(
            wait_for_pid_dead(pid, 3000).await,
            "PID {pid} must die when the Win32 Job handle closes"
        );
    }

    verify_win32_commit_cap_and_pid_guard(&backend, tmp.path()).await;
}

async fn run_nested_helper(mode: &str) {
    let exe = std::env::current_exe().expect("current exe");
    if mode == "quick_exit" {
        println!("nested-ok");
        return;
    }
    if mode == "run_inner" {
        let mut env_inner = BTreeMap::new();
        env_inner.insert(
            "TINYCORGI_WIN_NESTED_HELPER".to_string(),
            "quick_exit".to_string(),
        );
        let cmd = PreparedCommand {
            program: exe,
            args: vec![
                "--exact".to_string(),
                "windows_nested_job_works_inside_parent_job_object".to_string(),
                // `libtest` discards captured stdout for passing tests; without `--nocapture` the
                // inner marker never reaches the pipe and the parent cannot assert on it.
                "--nocapture".to_string(),
            ],
            cwd: std::env::current_dir().expect("cwd"),
            env_overrides: env_inner,
            stdio: StdioPolicy::Piped,
        };
        let spec = ContainmentSpec {
            lease_id: LeaseId::try_new(format!("tc_w3_nested_{}", std::process::id()))
                .expect("lease"),
            memory_high_mb: None,
            memory_max_mb: None,
            memory_swap_max_mb: None,
            cpu_weight: 50,
        };
        let mut child = WindowsBackend::new()
            .spawn_contained(cmd, spec)
            .await
            .expect("nested Job spawn_contained inside parent job must succeed");
        let mut stdout = child.take_stdout().expect("stdout");
        let mut stderr = child.take_stderr().expect("stderr");
        // Drain both pipes while the child runs, otherwise a chatty inner harness can fill the
        // pipe buffer and deadlock the child before it exits.
        let stdout_reader = tokio::spawn(async move {
            let mut out = String::new();
            tokio::io::AsyncReadExt::read_to_string(&mut stdout, &mut out)
                .await
                .map(|_| out)
        });
        let stderr_reader = tokio::spawn(async move {
            let mut err = String::new();
            tokio::io::AsyncReadExt::read_to_string(&mut stderr, &mut err)
                .await
                .map(|_| err)
        });
        let (summary, _) = child.wait().await.expect("wait inner");
        let out = stdout_reader
            .await
            .expect("stdout reader task")
            .expect("read inner stdout");
        let err = stderr_reader
            .await
            .expect("stderr reader task")
            .expect("read inner stderr");
        assert_eq!(summary.exit_code, Some(0), "inner stderr: {err}");
        assert!(
            out.contains("nested-ok"),
            "unexpected inner stdout: {out:?} (stderr: {err:?})"
        );
    }
}

fn resume_pid_threads(pid: u32) {
    // SAFETY: snapshots thread table cleanly; wrapped in OwnedHandle.
    let raw_snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    assert!(!raw_snap.is_null());
    // SAFETY: valid owned snapshot handle.
    let _snap = unsafe { OwnedHandle::from_raw_handle(raw_snap.cast()) };
    let mut entry: THREADENTRY32 = unsafe { zeroed() };
    entry.dwSize = u32::try_from(size_of::<THREADENTRY32>()).unwrap_or(0);
    // SAFETY: `dwSize` initialized before calling `Thread32First`.
    if unsafe { Thread32First(raw_snap, &raw mut entry) } != 0 {
        loop {
            if entry.th32OwnerProcessID == pid {
                // SAFETY: opens main suspended thread for resume.
                let t = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
                if !t.is_null() {
                    // SAFETY: valid thread handle closed on drop.
                    let _th = unsafe { OwnedHandle::from_raw_handle(t.cast()) };
                    // SAFETY: resumes suspended thread.
                    unsafe {
                        ResumeThread(t);
                    }
                }
            }
            // SAFETY: `dwSize` set cleanly.
            if unsafe { Thread32Next(raw_snap, &raw mut entry) } == 0 {
                break;
            }
        }
    }
}

#[tokio::test]
async fn windows_nested_job_works_inside_parent_job_object() {
    if let Ok(mode) = std::env::var("TINYCORGI_WIN_NESTED_HELPER") {
        run_nested_helper(&mode).await;
        return;
    }

    let parent_name = encode_wide(&format!(r"Local\tinycorgi-parent-{}", std::process::id()));
    // SAFETY: valid UTF-16 job object name.
    let raw_parent = unsafe { CreateJobObjectW(std::ptr::null(), parent_name.as_ptr()) };
    assert!(
        !raw_parent.is_null(),
        "CreateJobObjectW outer parent failed"
    );
    // SAFETY: owned kernel handle.
    let parent_job = unsafe { OwnedHandle::from_raw_handle(raw_parent.cast()) };

    let mut ext: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    ext.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: valid Job limit configuration without BREAKAWAY_OK.
    let set_ok = unsafe {
        SetInformationJobObject(
            parent_job.as_raw_handle().cast(),
            JobObjectExtendedLimitInformation,
            (&raw const ext).cast(),
            u32::try_from(size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()).unwrap_or(0),
        )
    };
    assert_ne!(set_ok, 0);

    let exe = std::env::current_exe().expect("current exe");
    let mut middle = std::process::Command::new(exe)
        .args([
            "--exact",
            "windows_nested_job_works_inside_parent_job_object",
        ])
        .env("TINYCORGI_WIN_NESTED_HELPER", "run_inner")
        .creation_flags(CREATE_SUSPENDED)
        .spawn()
        .expect("spawn middle");

    // SAFETY: assigns suspended middle process into restrictive parent job before execution.
    let assigned = unsafe {
        AssignProcessToJobObject(
            parent_job.as_raw_handle().cast(),
            middle.as_raw_handle().cast(),
        )
    };
    assert_ne!(assigned, 0, "AssignProcessToJobObject outer parent failed");
    resume_pid_threads(middle.id());

    let status = middle.wait().expect("wait middle");
    assert!(
        status.success(),
        "nested Job Object inside parent Job failed with {status}"
    );
}

fn assert_pipe_dacl_restricted(pipe_handle: std::os::windows::io::RawHandle, user_sid: &str) {
    let mut dacl_ptr: *mut ACL = std::ptr::null_mut();
    let mut owner_sid: PSID = std::ptr::null_mut();
    let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
    // SAFETY: reads owner and DACL from an open Named Pipe handle.
    let sec_rc = unsafe {
        GetSecurityInfo(
            pipe_handle.cast(),
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &raw mut owner_sid,
            std::ptr::null_mut(),
            &raw mut dacl_ptr,
            std::ptr::null_mut(),
            &raw mut sd,
        )
    };
    assert_eq!(
        sec_rc, 0,
        "GetSecurityInfo(owner and DACL) failed: {sec_rc}"
    );
    assert!(!owner_sid.is_null(), "pipe must have an owner SID");
    assert_eq!(
        sid_to_string(owner_sid),
        user_sid,
        "pipe owner must be the creating user"
    );
    assert!(
        !dacl_ptr.is_null(),
        "pipe must have an explicit non-NULL DACL"
    );

    let mut acl_info: ACL_SIZE_INFORMATION = unsafe { zeroed() };
    // SAFETY: queries ACE count safely.
    let info_ok = unsafe {
        GetAclInformation(
            dacl_ptr,
            (&raw mut acl_info).cast(),
            u32::try_from(size_of::<ACL_SIZE_INFORMATION>()).unwrap_or(0),
            AclSizeInformation,
        )
    };
    assert_ne!(info_ok, 0);
    assert_eq!(
        acl_info.AceCount, 2,
        "expected 2 ACEs (CurrentUser + SYSTEM)"
    );

    let mut sids = Vec::new();
    for i in 0..acl_info.AceCount {
        let mut ace_ptr: *mut core::ffi::c_void = std::ptr::null_mut();
        // SAFETY: reads ith ACE entry within bounds.
        if unsafe { GetAce(dacl_ptr, i, &raw mut ace_ptr) } != 0 && !ace_ptr.is_null() {
            // SAFETY: valid ACCESS_ALLOWED_ACE returned by `GetAce`.
            let ace = unsafe { &*(ace_ptr.cast::<ACCESS_ALLOWED_ACE>()) };
            let sid_ptr: PSID = (&raw const ace.SidStart) as PSID;
            sids.push(sid_to_string(sid_ptr));
        }
    }
    // SAFETY: frees SD allocated by `GetSecurityInfo`.
    unsafe {
        let _ = LocalFree(sd.cast());
    }
    assert!(
        sids.contains(&user_sid.to_string()) && sids.contains(&"S-1-5-18".to_string()),
        "DACL SIDs must contain current user ({user_sid}) and SYSTEM, got {sids:?}"
    );
    assert!(!sids.contains(&"S-1-1-0".to_string()));
}

#[tokio::test]
async fn windows_named_pipe_rejects_remote_and_enforces_dacl() {
    let default_pipe = default_pipe_path();
    let user_sid = current_user_sid_string().expect("current user sid");
    assert!(
        default_pipe
            .to_string_lossy()
            .ends_with(&format!("tinycorgi-{user_sid}"))
    );

    let normalized = normalize_pipe_path(Path::new(r"C:\tmp\some_daemon.sock"));
    assert!(normalized.starts_with(r"\\.\pipe\tinycorgi-"));

    let test_pipe = PathBuf::from(format!(
        r"\\.\pipe\tinycorgi-test-acl-{}",
        std::process::id()
    ));
    let mut listener = bind_listener(&test_pipe).expect("bind secured pipe");

    let srv_task = tokio::spawn(async move {
        let mut srv = accept_verified(&mut listener).await.expect("accept client");
        let msg: ClientMsg = read_frame(&mut srv).await.expect("read lease request");
        assert!(matches!(msg, ClientMsg::LeaseRequest { .. }));
        write_frame(
            &mut srv,
            &DaemonMsg::Rejected {
                reason: "ok-roundtrip".to_string(),
                exit_code_suggestion: 0,
                agent_hint: String::new(),
                diagnosis_id: None,
                budget: None,
            },
        )
        .await
        .expect("write response");

        let mut srv2 = accept_verified(&mut listener).await.expect("accept second");
        let err = read_frame::<_, ClientMsg>(&mut srv2)
            .await
            .expect_err("must reject > 1 MiB frame");
        assert!(matches!(err, IpcError::FrameTooLarge { .. }));
    });

    let mut client = connect_verified(&test_pipe)
        .await
        .expect("connect verified pipe");
    assert_pipe_dacl_restricted(client.as_raw_handle(), &user_sid);

    write_frame(
        &mut client,
        &ClientMsg::LeaseRequest {
            fingerprint: Fingerprint {
                repo_id: "win_repo".to_string(),
                runner: "cargo".to_string(),
                subcommand: "test".to_string(),
                normalized_target: "all".to_string(),
            },
            session_id: "win_s1".to_string(),
            worktree_path: "C:\\repo".to_string(),
            git_tree_hash: None,
            raw_command: vec!["cargo".to_string(), "test".to_string()],
            priority: Priority::Normal,
            explicit_workers: None,
            max_workers_cap: 4,
            memory_mb_hint: None,
            deadline_sec: None,
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            client_start_time: 0,
            retried: false,
        },
    )
    .await
    .expect("write lease req");

    let reply: DaemonMsg = read_frame(&mut client).await.expect("read reply");
    assert!(matches!(reply, DaemonMsg::Rejected { .. }));
    drop(client);

    let mut client2 = connect_verified(&test_pipe)
        .await
        .expect("connect second pipe client");
    let too_big = u32::try_from(MAX_IPC_FRAME_BYTES + 1).expect("fits u32");
    client2
        .write_all(&too_big.to_be_bytes())
        .await
        .expect("write header");
    let _ = client2.shutdown().await;
    drop(client2);

    srv_task.await.expect("pipe server task");
}

/// Distinguishes helper leases so two simultaneously live helpers never share a Job Object name.
static HELPER_SEQ: AtomicU32 = AtomicU32::new(0);

/// Spawns the integration-test binary itself as a containment helper subprocess.
async fn spawn_helper(
    backend: &WindowsBackend,
    mode: &str,
    marker: Option<&Path>,
) -> ContainedChild {
    let exe = std::env::current_exe().expect("current exe");
    let mut env_overrides = BTreeMap::new();
    env_overrides.insert("TINYCORGI_WIN_HELPER".to_string(), mode.to_string());
    if let Some(marker) = marker {
        env_overrides.insert(
            "TINYCORGI_BREAK_MARKER".to_string(),
            marker.display().to_string(),
        );
    }
    let cmd = PreparedCommand {
        program: exe,
        args: vec![
            "--exact".to_string(),
            "windows_containment_helper_entrypoint".to_string(),
        ],
        cwd: std::env::current_dir().expect("cwd"),
        env_overrides,
        stdio: StdioPolicy::Piped,
    };
    let spec = ContainmentSpec {
        // Live helpers must never share a Job Object name: `CreateJobObjectW` would reopen the
        // existing job and its completion port association would be rejected.
        lease_id: LeaseId::try_new(format!(
            "tc_w2_{mode}_{}_{}",
            std::process::id(),
            HELPER_SEQ.fetch_add(1, Ordering::Relaxed)
        ))
        .expect("lease"),
        memory_high_mb: None,
        memory_max_mb: None,
        memory_swap_max_mb: None,
        cpu_weight: 20,
    };
    backend
        .spawn_contained(cmd, spec)
        .await
        .unwrap_or_else(|err| panic!("spawn containment helper ({mode}): {err}"))
}

#[tokio::test]
async fn windows_cancel_sends_ctrl_break_then_escalates_to_hard_kill() {
    const CONSOLE_FIXTURE: &str = "TINYCORGI_WIN_CONSOLE_FIXTURE";
    if !caller_shares_console() {
        assert!(
            std::env::var_os(CONSOLE_FIXTURE).is_none(),
            "dedicated console was unavailable"
        );
        let mut command = tokio::process::Command::new(std::env::current_exe().expect("test exe"));
        command
            .creation_flags(CREATE_NEW_CONSOLE)
            .kill_on_drop(true)
            .args([
                "--exact",
                "windows_cancel_sends_ctrl_break_then_escalates_to_hard_kill",
                "--nocapture",
            ])
            .env(CONSOLE_FIXTURE, "1");
        let output = tokio::time::timeout(Duration::from_secs(30), command.output())
            .await
            .expect("console fixture timed out")
            .expect("launch test in dedicated console");
        assert!(
            output.status.success(),
            "console fixture failed: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let backend = WindowsBackend::new();
    let tmp = TempDir::new().expect("tempdir");

    // A workload handling CTRL_BREAK exits before the daemon needs to hard-kill the Job.
    {
        let marker = tmp.path().join("ctrl-break.txt");
        let mut graceful = spawn_helper(&backend, "graceful_break", Some(&marker)).await;
        let _ = wait_for_nonempty_file(&break_ready_path(&marker), 10_000).await;
        backend
            .terminate_handle(graceful.handle(), Duration::from_secs(10))
            .await
            .expect("graceful terminate must succeed");
        let (summary, _) = graceful.wait().await.expect("wait graceful helper");
        assert_eq!(
            summary.exit_code,
            Some(0),
            "a workload that handles CTRL_BREAK must be allowed to exit on its own"
        );
        assert_eq!(
            std::fs::read_to_string(&marker).expect("marker written by the CTRL_BREAK handler"),
            "ctrl-break",
            "graceful cancellation must deliver CTRL_BREAK to the workload process group"
        );
    }

    // Escalation half: a workload that ignores CTRL_BREAK is hard-killed after the grace window.
    let stubborn_marker = tmp.path().join("stubborn.txt");
    let mut stubborn = spawn_helper(&backend, "ignore_break", Some(&stubborn_marker)).await;
    let _ = wait_for_nonempty_file(&break_ready_path(&stubborn_marker), 10_000).await;
    let stubborn_pid = stubborn.pid().expect("stubborn pid");
    let grace = Duration::from_millis(300);
    let started = std::time::Instant::now();
    backend
        .terminate_handle(stubborn.handle(), grace)
        .await
        .expect("hard-kill escalation must succeed");
    let elapsed = started.elapsed();
    assert!(
        wait_for_pid_dead(stubborn_pid, 3000).await,
        "terminate_handle must not return while the Job Object still holds processes"
    );
    assert!(
        elapsed >= Duration::from_millis(250),
        "a workload ignoring CTRL_BREAK must get the full grace window, waited only {elapsed:?}"
    );
    let (summary, _) = stubborn.wait().await.expect("wait stubborn helper");
    assert_ne!(
        summary.exit_code,
        Some(0),
        "an ignored CTRL_BREAK must end in a forced Job termination"
    );

    // Force half: `Duration::ZERO` skips the graceful step (daemon-side forced reclaim).
    let forced_marker = tmp.path().join("forced.txt");
    let mut forced = spawn_helper(&backend, "ignore_break", Some(&forced_marker)).await;
    let _ = wait_for_nonempty_file(&break_ready_path(&forced_marker), 10_000).await;
    let forced_pid = forced.pid().expect("forced pid");
    let started = std::time::Instant::now();
    backend
        .terminate_handle(forced.handle(), Duration::ZERO)
        .await
        .expect("zero-grace terminate must succeed");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "zero-grace termination must not wait for a graceful window"
    );
    assert!(
        wait_for_pid_dead(forced_pid, 3000).await,
        "zero-grace termination must reap the workload"
    );
    let _ = forced.wait().await;
}

#[tokio::test]
async fn windows_dropping_contained_child_releases_job_handles() {
    let backend = WindowsBackend::new();
    let tmp = TempDir::new().expect("tempdir");
    let marker = tmp.path().join("dropped.txt");
    let child = spawn_helper(&backend, "ignore_break", Some(&marker)).await;
    let pid = child.pid().expect("root pid");
    let _ = wait_for_nonempty_file(&break_ready_path(&marker), 10_000).await;
    assert!(process_alive_win32(pid));

    // Dropping must stop the telemetry thread and close the Job handle so `KILL_ON_JOB_CLOSE`
    // reaps the workload; a leaked handle would keep the Job alive and orphan the process.
    drop(child);
    assert!(
        wait_for_pid_dead(pid, 3000).await,
        "dropping the contained child must close the Job handle and reap its processes"
    );
}

#[test]
fn windows_pipe_path_normalization_handles_unicode_endpoints() {
    let unicode_endpoint = Path::new(r"C:\Users\тест\репозиторий\разработка\sock");
    let normalized = normalize_pipe_path(unicode_endpoint);
    assert!(
        normalized.starts_with(r"\\.\pipe\tinycorgi-"),
        "unicode endpoints must map into the pipe namespace, got {normalized}"
    );
    assert_eq!(
        normalized,
        normalize_pipe_path(unicode_endpoint),
        "pipe name derivation must be deterministic"
    );
    assert_ne!(
        normalized,
        normalize_pipe_path(Path::new(r"C:\Users\test\repo\dev\sock"))
    );

    // Byte index 9 lands inside a multi-byte character: a byte-slice prefix check would panic.
    let boundary_endpoint = Path::new("abcdefghü");
    assert!(normalize_pipe_path(boundary_endpoint).starts_with(r"\\.\pipe\tinycorgi-"));

    // Already-namespaced pipe names pass through verbatim (prefix compared case-insensitively).
    assert_eq!(
        normalize_pipe_path(Path::new(r"\\.\PIPE\тини-корги")),
        r"\\.\PIPE\тини-корги"
    );
}

#[tokio::test]
async fn windows_pipe_supports_unicode_endpoint_names() {
    let pipe = PathBuf::from(format!(r"\\.\pipe\tinycorgi-юникод-{}", std::process::id()));
    let mut listener = bind_listener(&pipe).expect("bind unicode pipe");
    let accept = tokio::spawn(async move { accept_verified(&mut listener).await });

    let client = connect_verified(&pipe)
        .await
        .expect("connect to unicode pipe");
    let server = accept
        .await
        .expect("accept task")
        .expect("accept unicode pipe client");
    drop(server);
    drop(client);
}

#[tokio::test]
async fn windows_busy_pipe_connect_retries_without_blocking_the_runtime() {
    let pipe = PathBuf::from(format!(
        r"\\.\pipe\tinycorgi-test-busy-{}",
        std::process::id()
    ));
    let mut listener = bind_listener(&pipe).expect("bind busy-test pipe");
    // The first client occupies the only published instance; nothing else can connect until the
    // listener accepts and pre-creates the next instance, so further connects report ERROR_PIPE_BUSY.
    let first_client = connect_verified(&pipe).await.expect("first client");

    let ticks = Arc::new(AtomicU32::new(0));
    let ticker = tokio::spawn({
        let ticks = Arc::clone(&ticks);
        async move {
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(10)).await;
                ticks.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let cancelled = tokio::time::timeout(Duration::from_millis(150), connect_verified(&pipe)).await;
    ticker.abort();
    assert!(
        cancelled.is_err(),
        "a busy-pipe connect attempt must be cancellable while it waits"
    );
    assert!(
        ticks.load(Ordering::SeqCst) >= 5,
        "busy-pipe retries must yield the async runtime instead of blocking it ({} ticks)",
        ticks.load(Ordering::SeqCst)
    );

    // A missing pipe must still fail immediately rather than occupy the busy retry window.
    let missing = PathBuf::from(format!(
        r"\\.\pipe\tinycorgi-test-missing-{}",
        std::process::id()
    ));
    let started = std::time::Instant::now();
    let err = connect_verified(&missing)
        .await
        .expect_err("missing pipe must fail");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "missing pipe must fail fast, took {:?}: {err:?}",
        started.elapsed()
    );

    // Accepting the pending client publishes the next instance, so a later connect succeeds.
    let server = tokio::time::timeout(Duration::from_secs(2), accept_verified(&mut listener))
        .await
        .expect("accept must complete for the already-connected first client")
        .expect("accept first client");
    let second_client = connect_verified(&pipe)
        .await
        .expect("second client must connect after the listener publishes another instance");
    drop(server);
    drop(second_client);
    drop(first_client);
}
