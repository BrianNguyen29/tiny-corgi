//! Windows end-to-end tests for `.exe` hard-link shims, `PATHEXT` resolution, and the
//! fail-closed `cmd.exe` path used for `.cmd`/`.bat` runners.
#![cfg(windows)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn tinycorgi() -> Command {
    Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
}

fn tempdir() -> tempfile::TempDir {
    let bin = Path::new(env!("CARGO_BIN_EXE_tinycorgi"));
    tempfile::tempdir_in(bin.parent().expect("target binary parent"))
        .expect("same-volume shim fixture")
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
