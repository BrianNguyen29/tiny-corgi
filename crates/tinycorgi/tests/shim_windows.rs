//! Windows end-to-end tests for `.exe` hard-link shims, `PATHEXT` resolution, and the
//! fail-closed `cmd.exe` path used for `.cmd`/`.bat` runners.
#![cfg(windows)]

use std::fs;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use tinycorgi_core::ipc::{connect_local_verified, send_and_recv};
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HostStatusSnapshot, LeaseId};
use windows_sys::Win32::System::Console::{
    CTRL_C_EVENT, GenerateConsoleCtrlEvent, SetConsoleCtrlHandler,
};
use windows_sys::Win32::System::JobObjects::{IsProcessInJob, OpenJobObjectW};
use windows_sys::Win32::System::SystemServices::JOB_OBJECT_QUERY;
use windows_sys::Win32::System::Threading::{CREATE_NEW_CONSOLE, ExitProcess, GetCurrentProcess};

const CONSOLE_FIXTURE: &str = "TINYCORGI_WINDOWS_SHIM_CONSOLE_FIXTURE";
const CONSOLE_READY: &str = "TINYCORGI_WINDOWS_SHIM_CONSOLE_READY";
const BATCH_FIXTURE: &str = "TINYCORGI_WINDOWS_BATCH_FIXTURE";
const BATCH_MARKER: &str = "TINYCORGI_WINDOWS_BATCH_MARKER";
const BATCH_RELEASE: &str = "TINYCORGI_WINDOWS_BATCH_RELEASE";
const ARGV0_FIXTURE: &str = "TINYCORGI_WINDOWS_ARGV0_FIXTURE";

fn tinycorgi() -> Command {
    Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
}

fn tempdir() -> tempfile::TempDir {
    let bin = Path::new(env!("CARGO_BIN_EXE_tinycorgi"));
    tempfile::tempdir_in(bin.parent().expect("target binary parent"))
        .expect("same-volume shim fixture")
}

#[tokio::test]
async fn shim_windows_ctrl_c_preserves_runner_exit_code() {
    let test_exe = std::env::current_exe().expect("test binary");
    match std::env::var(CONSOLE_FIXTURE).as_deref() {
        Ok("worker") => wait_for_console_interrupt().await,
        Ok("controller") => exercise_console_passthrough(&test_exe).await,
        _ => {
            let mut command = Command::new(&test_exe);
            command
                .args(["--exact", "shim_windows_ctrl_c_preserves_runner_exit_code"])
                .env(CONSOLE_FIXTURE, "controller")
                .creation_flags(CREATE_NEW_CONSOLE);
            let output = tokio::time::timeout(
                Duration::from_secs(20),
                tokio::process::Command::from(command)
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .expect("dedicated console finished")
            .expect("launch dedicated console");
            assert!(
                output.status.success(),
                "console test failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

async fn wait_for_console_interrupt() {
    // SAFETY: the handler is a static function used only in this worker process.
    assert_ne!(
        unsafe { SetConsoleCtrlHandler(Some(exit_on_console_interrupt), 1) },
        0
    );
    let marker = std::env::var_os(CONSOLE_READY).expect("worker readiness path");
    fs::write(marker, b"ready").expect("worker readiness");
    tokio::time::sleep(Duration::from_secs(10)).await;
    panic!("runner did not receive Ctrl+C");
}

extern "system" fn exit_on_console_interrupt(event: u32) -> i32 {
    if event == CTRL_C_EVENT {
        // SAFETY: only the fixture runner exits. The controller owns a separate process.
        unsafe { ExitProcess(42) }
    }
    0
}

extern "system" fn keep_console_controller_alive(event: u32) -> i32 {
    i32::from(event == CTRL_C_EVENT)
}

async fn exercise_console_passthrough(test_exe: &Path) {
    let sandbox = tempdir();
    let shims = sandbox.path().join("shims");
    let real = sandbox.path().join("real");
    let ready = sandbox.path().join("ready");
    fs::create_dir(&real).expect("runner directory");
    fs::copy(test_exe, real.join("pytest.exe")).expect("runner binary");
    install(&shims);
    // SAFETY: the controller runs in the new console and keeps this handler for its lifetime.
    assert_ne!(
        unsafe { SetConsoleCtrlHandler(Some(keep_console_controller_alive), 1) },
        0
    );
    let (owner_pid, owner_start) = lease_owner_env();
    let mut child = tokio::process::Command::new(shim(&shims, "pytest"))
        .args(["--exact", "shim_windows_ctrl_c_preserves_runner_exit_code"])
        .env(
            "PATH",
            std::env::join_paths([&shims, &real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_LEASE", "tc_console_fixture")
        .env("TINYCORGI_LEASE_OWNER_PID", owner_pid)
        .env("TINYCORGI_LEASE_OWNER_START", owner_start)
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .env(CONSOLE_FIXTURE, "worker")
        .env(CONSOLE_READY, &ready)
        .kill_on_drop(true)
        .spawn()
        .expect("launch runner via shim");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ready.is_file() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("runner ready");
    // SAFETY: group zero addresses only processes attached to this fixture's dedicated console.
    assert_ne!(unsafe { GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0) }, 0);
    let status = tokio::time::timeout(Duration::from_secs(1), child.wait())
        .await
        .expect("shim returned within a second")
        .expect("wait for shim");
    assert_eq!(status.code(), Some(42));
}

#[test]
fn shim_windows_preserves_runner_filename_case() {
    if std::env::var_os(ARGV0_FIXTURE).is_some() {
        let argv0 = std::env::args_os().next().expect("argv0");
        assert_eq!(
            Path::new(&argv0).file_name().and_then(|name| name.to_str()),
            Some("Pytest.eXe")
        );
        return;
    }

    let sandbox = tempdir();
    let shims = sandbox.path().join("shims");
    let real = sandbox.path().join("real");
    fs::create_dir(&real).expect("runner directory");
    fs::copy(
        std::env::current_exe().expect("test binary"),
        real.join("Pytest.eXe"),
    )
    .expect("runner binary");
    install(&shims);

    let (owner_pid, owner_start) = lease_owner_env();
    let output = Command::new(shim(&shims, "pytest"))
        .args(["--exact", "shim_windows_preserves_runner_filename_case"])
        .env(
            "PATH",
            std::env::join_paths([&shims, &real]).expect("fixture PATH"),
        )
        .env("PATHEXT", ".EXE;.CMD")
        .env("TINYCORGI_LEASE", "tc_filename_fixture")
        .env("TINYCORGI_LEASE_OWNER_PID", owner_pid)
        .env("TINYCORGI_LEASE_OWNER_START", owner_start)
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .env(ARGV0_FIXTURE, "1")
        .output()
        .expect("launch runner via shim");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

fn install(dir: &Path) {
    for _ in 0..2 {
        let output = tinycorgi()
            .args(["shim", "install", "--dir"])
            .arg(dir)
            .env("XDG_CONFIG_HOME", dir.join("config"))
            .output()
            .expect("install shims");
        assert!(
            output.status.success(),
            "install failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn shim(dir: &Path, runner: &str) -> PathBuf {
    dir.join(format!("{runner}.exe"))
}

/// Identity of this live test process as the managing ancestor of a nested shim command.
fn lease_owner_env() -> (String, String) {
    let pid = std::process::id();
    let start = tinycorgi_core::platform::process_start_time(pid).expect("test start time");
    (pid.to_string(), start.to_string())
}

fn shim_command(shims: &Path, real: &Path, cwd: &Path, args: &[&str], lease: &str) -> Output {
    let (owner_pid, owner_start) = lease_owner_env();
    let mut command = Command::new(shim(shims, "pytest"));
    command
        .args(args)
        .current_dir(cwd)
        .env(
            "PATH",
            std::env::join_paths([shims, real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", cwd.join("missing.socket"))
        .env("TINYCORGI_LEASE", lease)
        .env_remove("TINYCORGI_SHIM_DEPTH");
    if !lease.is_empty() {
        command
            .env("TINYCORGI_LEASE_OWNER_PID", owner_pid)
            .env("TINYCORGI_LEASE_OWNER_START", owner_start);
    }
    command.output().expect("run linked pytest")
}

/// Writes the batch runner fixture used by the `PATHEXT` tests.
fn batch_runner(real: &Path) {
    fs::write(
        real.join("pytest.cmd"),
        "@echo off\r\n\
         echo lease=%TINYCORGI_LEASE%\r\n\
         echo one=[%~1]\r\n\
         echo two=[%~2]\r\n\
         exit /b 42\r\n",
    )
    .expect("write batch runner");
}

#[test]
fn shim_windows_exe_links_keep_ownership_across_status_and_uninstall() {
    let sandbox = tempdir();
    let dir = sandbox.path().join("shims");
    install(&dir);
    let status = tinycorgi()
        .args(["shim", "status", "--dir"])
        .arg(&dir)
        .output()
        .expect("status");
    assert!(status.status.success());
    assert_eq!(
        String::from_utf8_lossy(&status.stdout),
        "cargo.exe\tinstalled\ncargo-nextest.exe\tinstalled\ngo.exe\tinstalled\njest.exe\tinstalled\npytest.exe\tinstalled\nvitest.exe\tinstalled\nnpm.exe\tinstalled\npnpm.exe\tinstalled\nyarn.exe\tinstalled\nbun.exe\tinstalled\nuv.exe\tinstalled\nmake.exe\tinstalled\npython.exe\tmissing\npython3.exe\tmissing\n"
    );
    fs::remove_file(shim(&dir, "pytest")).expect("replace pytest link");
    fs::write(shim(&dir, "pytest"), b"foreign runner").expect("foreign pytest");
    let status = tinycorgi()
        .args(["shim", "status", "--dir"])
        .arg(&dir)
        .output()
        .expect("status after foreign file");
    assert!(status.status.success());
    assert!(
        String::from_utf8_lossy(&status.stdout).contains("pytest.exe\tother"),
        "a foreign pytest.exe is not ours: {}",
        String::from_utf8_lossy(&status.stdout)
    );
    for _ in 0..2 {
        let output = tinycorgi()
            .args(["shim", "uninstall", "--dir"])
            .arg(&dir)
            .output()
            .expect("uninstall");
        assert!(output.status.success());
    }
    assert_eq!(
        fs::read(shim(&dir, "pytest")).expect("foreign runner preserved"),
        b"foreign runner"
    );
    assert!(!shim(&dir, "cargo").exists());
    assert!(!shim(&dir, "cargo-nextest").exists());
    assert!(!shim(&dir, "vitest").exists());
}

#[test]
fn shim_windows_install_refuses_to_replace_a_foreign_exe() {
    let sandbox = tempdir();
    let occupied = shim(sandbox.path(), "cargo");
    fs::write(&occupied, b"existing executable").expect("create existing file");
    let output = tinycorgi()
        .args(["shim", "install", "--dir"])
        .arg(sandbox.path())
        .output()
        .expect("install over foreign file");
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("already exists"));
    assert_eq!(
        fs::read(&occupied).expect("preserved file"),
        b"existing executable"
    );
    assert!(!shim(sandbox.path(), "pytest").exists());
}

#[test]
fn shim_windows_pathext_resolves_cmd_wrapper_and_forwards_inherited_lease() {
    let sandbox = tempdir();
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    batch_runner(&real);
    let output = shim_command(
        &shims,
        &real,
        root,
        &["--maxfail=1", "tests with space"],
        "tc_parent",
    );
    assert_eq!(output.status.code(), Some(42));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "lease=tc_parent\r\none=[--maxfail=1]\r\ntwo=[tests with space]\r\n"
    );
    assert!(
        output.stderr.is_empty(),
        "nested lease pass-through stays silent: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn shim_windows_cmd_wrapper_fails_closed_on_ambiguous_arguments() {
    let sandbox = tempdir();
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    batch_runner(&real);
    for argument in ["100%", "wow!", "say \"hi\""] {
        let output = shim_command(&shims, &real, root, &[argument], "tc_parent");
        assert_eq!(
            output.status.code(),
            Some(127),
            "{argument} must not reach cmd.exe"
        );
        assert!(
            output.stdout.is_empty(),
            "the batch runner never ran for {argument}"
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("refusing to run"),
            "stderr for {argument}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn shim_windows_batch_query_passes_through_without_a_lease() {
    let sandbox = tempdir();
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    batch_runner(&real);
    let output = Command::new(shim(&shims, "pytest"))
        .arg("--version")
        .current_dir(root)
        .env(
            "PATH",
            std::env::join_paths([&shims, &real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", root.join("missing.socket"))
        .env("TINYCORGI_DISABLE_AUTOSTART", "1")
        .env_remove("TINYCORGI_LEASE")
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .output()
        .expect("run batch query");
    assert_eq!(output.status.code(), Some(42));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "lease=\r\none=[--version]\r\ntwo=[]\r\n"
    );
    assert!(
        output.stderr.is_empty(),
        "query passthrough never requests a lease: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn shim_windows_managed_batch_rejects_ambiguous_arguments_before_a_shell() {
    let sandbox = tempdir();
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    batch_runner(&real);
    let output = Command::new(shim(&shims, "pytest"))
        .arg("100%")
        .current_dir(root)
        .env(
            "PATH",
            std::env::join_paths([&shims, &real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", root.join("missing.socket"))
        .env("TINYCORGI_DISABLE_AUTOSTART", "1")
        .env_remove("TINYCORGI_LEASE")
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .output()
        .expect("run ambiguous managed batch command");
    assert_eq!(output.status.code(), Some(127));
    assert!(
        output.stdout.is_empty(),
        "the batch runner never started: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("refusing to run"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn open_named_job(lease: &str) -> Option<OwnedHandle> {
    let name: Vec<u16> = format!("Local\\tinycorgi-{lease}")
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY: `name` is NUL-terminated UTF-16 and a non-null result is an owned kernel handle.
    let raw = unsafe { OpenJobObjectW(JOB_OBJECT_QUERY, 0, name.as_ptr()) };
    if raw.is_null() {
        return None;
    }
    // SAFETY: `raw` is a valid, non-null kernel handle owned exclusively here.
    Some(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
}

fn process_is_in_named_job(lease: &str) -> bool {
    let Some(job) = open_named_job(lease) else {
        return false;
    };
    let mut in_job = 0;
    // SAFETY: the process and Job Object handles stay valid for the duration of the call.
    let checked = unsafe {
        IsProcessInJob(
            GetCurrentProcess(),
            job.as_raw_handle().cast(),
            &raw mut in_job,
        )
    };
    checked != 0 && in_job != 0
}

async fn wait_for_file(path: &Path) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(content) = fs::read_to_string(path)
                && !content.is_empty()
            {
                break content;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()))
}

async fn daemon_status(endpoint: &Path) -> anyhow::Result<HostStatusSnapshot> {
    let mut stream = connect_local_verified(endpoint).await?;
    match send_and_recv(
        &mut stream,
        &ClientMsg::QueryStatus {
            session_filter: None,
        },
    )
    .await?
    {
        DaemonMsg::StatusSnapshot(snapshot) => Ok(snapshot),
        response => anyhow::bail!("unexpected response: {response:?}"),
    }
}

async fn start_daemon(endpoint: &Path, config: &Path, db: &Path) -> tokio::process::Child {
    let daemon = tokio::process::Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .arg("daemon")
        .arg("--socket")
        .arg(endpoint)
        .arg("--config")
        .arg(config)
        .arg("--db")
        .arg(db)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn Windows daemon");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if tokio::time::timeout(Duration::from_millis(250), daemon_status(endpoint))
                .await
                .is_ok_and(|reply| reply.is_ok())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon responds over Named Pipe");
    daemon
}

/// Writes a managed batch runner that emits stdout, enters the test worker, and exits 42.
fn managed_batch_runner(real: &Path, test_exe: &Path) {
    fs::write(
        real.join("pytest.cmd"),
        format!(
            "@echo off\r\n\
             if \"%~1\"==\"--help\" (echo unexpected>\"%~dp0probe-before-grant.txt\" & exit /b 88)\r\n\
             echo managed-batch-stdout\r\n\
             echo managed-batch-args=[%*]\r\n\
             \"{}\" --exact shim_windows_managed_batch_runs_inside_named_job_object\r\n\
             exit /b 42\r\n",
            test_exe.display()
        ),
    )
    .expect("write managed batch runner");
}

struct ManagedBatch {
    daemon: tokio::process::Child,
    child: tokio::process::Child,
    endpoint: PathBuf,
    marker: PathBuf,
    release: PathBuf,
}

async fn start_managed_batch(root: &Path) -> ManagedBatch {
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("batch runner directory");
    install(&shims);
    managed_batch_runner(&real, &std::env::current_exe().expect("test binary"));
    let marker = root.join("batch.marker");
    let release = root.join("batch.release");
    let config = root.join("config.toml");
    let xdg = root.join("xdg");
    fs::create_dir_all(xdg.join("tinycorgi")).expect("shim config directory");
    let policy = "[host]\n\
                  memory_reserve_mb = 256\n\
                  unknown_job_mb = 256\n\
                  [policy]\n\
                  on_daemon_unavailable = 'fail'\n\
                  kill_grace_sec = 1\n";
    fs::write(&config, policy).expect("daemon config");
    fs::write(xdg.join("tinycorgi/config.toml"), policy).expect("shim config");
    let endpoint = root.join("managed-batch.pipe");
    let db = root.join("state.db");
    let daemon = start_daemon(&endpoint, &config, &db).await;
    let child = tokio::process::Command::new(shim(&shims, "pytest"))
        .args(["--maxfail=1", "tests with space"])
        .current_dir(root)
        .env(
            "PATH",
            std::env::join_paths([&shims, &real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", &endpoint)
        .env("XDG_CONFIG_HOME", &xdg)
        .env("TINYCORGI_DISABLE_AUTOSTART", "1")
        .env(BATCH_FIXTURE, "worker")
        .env(BATCH_MARKER, &marker)
        .env(BATCH_RELEASE, &release)
        .env_remove("TINYCORGI_LEASE")
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("launch managed batch shim");
    ManagedBatch {
        daemon,
        child,
        endpoint,
        marker,
        release,
    }
}

fn parse_batch_marker(info: &str) -> (String, u32, u32, u8) {
    let mut fields = info.split_whitespace();
    let lease = fields.next().expect("lease ID").to_owned();
    let workers = fields
        .next()
        .expect("worker count")
        .parse()
        .expect("workers");
    let pid = fields
        .next()
        .expect("worker PID")
        .parse()
        .expect("worker PID");
    let in_job = fields
        .next()
        .expect("job membership")
        .parse()
        .expect("job membership");
    (lease, workers, pid, in_job)
}

async fn wait_for_batch_cleanup(pid: u32, lease: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while tinycorgi_core::platform::process_start_time(pid).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("contained batch process cleaned up");
    tokio::time::timeout(Duration::from_secs(5), async {
        while open_named_job(lease).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("named Job Object cleaned up");
}

#[tokio::test]
async fn shim_windows_managed_batch_runs_inside_named_job_object() {
    if std::env::var(BATCH_FIXTURE).as_deref() == Ok("worker") {
        run_batch_worker().await;
        return;
    }
    let sandbox = tempdir();
    let mut batch = start_managed_batch(sandbox.path()).await;
    let info = wait_for_file(&batch.marker).await;
    let (lease, workers, pid, in_job) = parse_batch_marker(&info);
    assert!(
        LeaseId::try_new(lease.clone()).is_ok(),
        "daemon granted a valid lease: {lease}"
    );
    assert!(workers >= 1, "managed batch receives a worker allocation");
    assert_eq!(in_job, 1, "batch descendant is inside the named Job Object");
    let snapshot = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = daemon_status(&batch.endpoint).await.expect("daemon status");
            if snapshot
                .running
                .iter()
                .any(|job| job.lease_id.as_str() == lease)
            {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("granted lease is running");
    assert!(
        snapshot
            .running
            .iter()
            .any(|job| job.lease_id.as_str() == lease),
        "granted lease is running: {snapshot:?}"
    );
    fs::write(&batch.release, b"release").expect("release batch worker");
    let output = tokio::time::timeout(Duration::from_secs(10), batch.child.wait_with_output())
        .await
        .expect("managed batch exits")
        .expect("managed batch status");
    assert_eq!(
        output.status.code(),
        Some(42),
        "batch exit code is preserved"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("managed-batch-stdout")
            && stdout.contains("managed-batch-args=[")
            && stdout.contains("--maxfail=1")
            && stdout.contains("tests with space"),
        "batch stdout and argv are preserved: {stdout}"
    );
    assert!(!sandbox.path().join("real/probe-before-grant.txt").exists());
    wait_for_batch_cleanup(pid, &lease).await;
    batch
        .daemon
        .kill()
        .await
        .expect("stop managed batch daemon");
}

async fn run_batch_worker() {
    let lease = std::env::var("TINYCORGI_LEASE").expect("managed batch lease");
    let workers = std::env::var("TINYCORGI_WORKERS").expect("managed batch workers");
    let marker = std::env::var_os(BATCH_MARKER).expect("batch marker");
    let release = std::env::var_os(BATCH_RELEASE).expect("batch release");
    fs::write(
        marker,
        format!(
            "{lease} {workers} {} {}",
            std::process::id(),
            u8::from(process_is_in_named_job(&lease))
        ),
    )
    .expect("write batch worker marker");
    tokio::time::timeout(Duration::from_secs(20), async {
        while !Path::new(&release).exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("batch worker released");
}
