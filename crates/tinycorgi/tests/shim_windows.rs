//! Windows end-to-end tests for `.exe` hard-link shims, `PATHEXT` resolution, and the
//! fail-closed `cmd.exe` path used for `.cmd`/`.bat` runners.
#![cfg(windows)]

use std::fs;
use std::os::windows::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use windows_sys::Win32::System::Console::{
    CTRL_C_EVENT, GenerateConsoleCtrlEvent, SetConsoleCtrlHandler,
};
use windows_sys::Win32::System::Threading::{CREATE_NEW_CONSOLE, ExitProcess};

const CONSOLE_FIXTURE: &str = "TINYCORGI_WINDOWS_SHIM_CONSOLE_FIXTURE";
const CONSOLE_READY: &str = "TINYCORGI_WINDOWS_SHIM_CONSOLE_READY";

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
    let mut child = tokio::process::Command::new(shim(&shims, "pytest"))
        .args(["--exact", "shim_windows_ctrl_c_preserves_runner_exit_code"])
        .env(
            "PATH",
            std::env::join_paths([&shims, &real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_LEASE", "tc_console_fixture")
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

fn shim_command(shims: &Path, real: &Path, cwd: &Path, args: &[&str], lease: &str) -> Output {
    Command::new(shim(shims, "pytest"))
        .args(args)
        .current_dir(cwd)
        .env(
            "PATH",
            std::env::join_paths([shims, real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", cwd.join("missing.socket"))
        .env("TINYCORGI_LEASE", lease)
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .output()
        .expect("run linked pytest")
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
