//! End-to-end tests for opt-in Unix shim installation and forwarding.

#![cfg(unix)]

use std::fs;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;

fn install(dir: &Path) {
    for _ in 0..2 {
        assert!(
            Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
                .args(["shim", "install", "--dir"])
                .arg(dir)
                .env("XDG_CONFIG_HOME", dir.join("config"))
                .output()
                .expect("install shims")
                .status
                .success()
        );
    }
}

fn executable(path: &Path, script: &str) {
    fs::write(path, script).expect("write fixture runner");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod fixture");
}

/// Marks this test process as the live managing ancestor for a nested shim command.
fn inherit_lease(command: &mut Command, lease: &str) {
    let pid = std::process::id();
    let start = tinycorgi_core::platform::process_start_time(pid).expect("test start time");
    command
        .env("TINYCORGI_LEASE", lease)
        .env("TINYCORGI_LEASE_OWNER_PID", pid.to_string())
        .env("TINYCORGI_LEASE_OWNER_START", start.to_string());
}

#[test]
fn shim_nested_lease_never_double_requests_daemon() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    executable(
        &real.join("cargo"),
        "#!/bin/sh\nprintf '%s:%s' \"$TINYCORGI_LEASE\" \"$2\"\nexit 42\n",
    );
    let mut command = Command::new(shims.join("cargo"));
    command
        .args(["test", "argument with spaces"])
        .env(
            "PATH",
            std::env::join_paths([shims.clone(), real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", root.join("missing.sock"))
        .env_remove("TINYCORGI_SHIM_DEPTH");
    inherit_lease(&mut command, "tc_parent");
    let output = command.output().expect("run linked cargo");
    assert_eq!(output.status.code(), Some(42));
    assert_eq!(output.stdout, b"tc_parent:argument with spaces");
    assert_eq!(output.stderr, b"");
}

#[test]
fn nested_direct_runner_inherits_workers_without_overriding_explicit_flags() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runners");
    install(&shims);
    executable(
        &real.join("go"),
        "#!/bin/sh\nprintf '%s\\n' \"$TINYCORGI_LEASE\" \"$@\"\nexit 42\n",
    );
    for (args, expected) in [
        (
            vec!["test", "./...", "-args", "-test.v"],
            "tc_parent\ntest\n-p\n3\n./...\n-parallel\n3\n-args\n-test.v\n",
        ),
        (
            vec!["test", "-p=5", "./..."],
            "tc_parent\ntest\n-p=5\n./...\n",
        ),
        (vec!["version"], "tc_parent\nversion\n"),
    ] {
        let mut command = Command::new(shims.join("go"));
        command
            .args(args)
            .env(
                "PATH",
                std::env::join_paths([&shims, &real]).expect("fixture PATH"),
            )
            .env("TINYCORGI_SOCKET", root.join("missing.sock"))
            .env("TINYCORGI_WORKERS", "3")
            .env_remove("TINYCORGI_SHIM_DEPTH")
            .env_remove("GOFLAGS");
        inherit_lease(&mut command, "tc_parent");
        let output = command.output().expect("run nested Go shim");
        assert_eq!(output.status.code(), Some(42));
        assert_eq!(output.stdout, expected.as_bytes());
        assert_eq!(output.stderr, b"");
    }
}

#[test]
fn nested_pytest_bounds_explicit_auto_without_injecting_xdist() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runners");
    install(&shims);
    executable(
        &real.join("pytest"),
        "#!/bin/sh\nprintf '%s\\n' \"${PYTEST_XDIST_AUTO_NUM_WORKERS-unset}\" \"$@\"\n",
    );
    for (args, expected) in [
        (vec!["tests"], "unset\ntests\n"),
        (vec!["-n", "auto", "tests"], "3\n-n\nauto\ntests\n"),
    ] {
        let mut command = Command::new(shims.join("pytest"));
        command
            .args(args)
            .env(
                "PATH",
                std::env::join_paths([&shims, &real]).expect("fixture PATH"),
            )
            .env("TINYCORGI_SOCKET", root.join("missing.sock"))
            .env("TINYCORGI_WORKERS", "3")
            .env_remove("TINYCORGI_SHIM_DEPTH")
            .env_remove("PYTEST_XDIST_AUTO_NUM_WORKERS");
        inherit_lease(&mut command, "tc_parent");
        let output = command.output().expect("run nested Pytest shim");
        assert!(output.status.success());
        assert_eq!(output.stdout, expected.as_bytes());
        assert_eq!(output.stderr, b"");
    }
}

#[test]
fn entrypoint_shim_passes_through_queries_and_nested_commands() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let shims = sandbox.path().join("shims");
    let real = sandbox.path().join("real");
    fs::create_dir(&real).expect("real runners");
    install(&shims);
    executable(
        &real.join("npm"),
        "#!/bin/sh\nprintf '%s:%s:%s' \"$TINYCORGI_LEASE\" \"$1\" \"$2\"\nexit 19\n",
    );
    for (args, lease, expected) in [
        (["--version", ""], "", ":--version:"),
        (["install", "package"], "", ":install:package"),
        (["run", "test"], "tc_parent", "tc_parent:run:test"),
    ] {
        let mut command = Command::new(shims.join("npm"));
        command
            .args(args)
            .env(
                "PATH",
                std::env::join_paths([&shims, &real]).expect("fixture PATH"),
            )
            .env("TINYCORGI_SOCKET", sandbox.path().join("missing.sock"))
            .env("TINYCORGI_DISABLE_AUTOSTART", "1")
            .env_remove("TINYCORGI_SHIM_DEPTH");
        inherit_lease(&mut command, lease);
        let output = command.output().expect("invoke npm shim");
        assert_eq!(output.status.code(), Some(19));
        assert_eq!(output.stdout, expected.as_bytes());
        assert_eq!(output.stderr, b"");
    }
}

#[test]
fn stale_inherited_lease_does_not_bypass_shim_scheduling() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    executable(
        &real.join("cargo"),
        "#!/bin/sh\nprintf '%s' \"$TINYCORGI_LEASE\"\nexit 42\n",
    );
    let config = root.join("config");
    fs::create_dir_all(config.join("tinycorgi")).expect("config directory");
    fs::write(
        config.join("tinycorgi/config.toml"),
        "[policy]\non_daemon_unavailable = 'fail'\n",
    )
    .expect("fail-closed config");
    let output = Command::new(shims.join("cargo"))
        .args(["test"])
        .env(
            "PATH",
            std::env::join_paths([shims.clone(), real]).expect("fixture PATH"),
        )
        .env("TINYCORGI_SOCKET", root.join("missing.sock"))
        .env("TINYCORGI_DISABLE_AUTOSTART", "1")
        .env("XDG_CONFIG_HOME", &config)
        .env("HOME", root)
        .env("TINYCORGI_LEASE", "tc_stale_env")
        .env_remove("TINYCORGI_LEASE_OWNER_PID")
        .env_remove("TINYCORGI_LEASE_OWNER_START")
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .output()
        .expect("run stale shim");
    assert_eq!(
        output.status.code(),
        Some(1),
        "stale env must not bypass scheduling: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("fail-closed"),
        "missing fail-closed diagnostic: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
#[test]
fn host_config_controls_python_shim_installation() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let config = sandbox.path().join("config");
    fs::create_dir_all(config.join("tinycorgi")).expect("config directory");
    fs::write(
        config.join("tinycorgi/config.toml"),
        "[shims]\ndirect = []\nentrypoints = []\npython = true\n",
    )
    .expect("host config");
    let shims = sandbox.path().join("shims");
    let output = Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .args(["shim", "install", "--dir"])
        .arg(&shims)
        .env("XDG_CONFIG_HOME", config)
        .output()
        .expect("install interpreter shims");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(shims.join("python").is_symlink());
    assert!(shims.join("python3").is_symlink());
    assert!(!shims.join("cargo").exists());
    assert!(!shims.join("npm").exists());
}

#[test]
fn shim_blocks_cwd_hijacking_and_recursive_depth() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let root = sandbox.path();
    let shims = root.join("shims");
    let alias = root.join("alias");
    let real = root.join("real");
    fs::create_dir(&alias).expect("alias directory");
    fs::create_dir(&real).expect("real runner directory");
    install(&shims);
    symlink(shims.join("cargo"), alias.join("cargo")).expect("alias shim");
    executable(&root.join("cargo"), "#!/bin/sh\nexit 99\n");
    executable(
        &real.join("cargo"),
        "#!/bin/sh\nprintf '%s' \"$2\"\nexit 17\n",
    );
    let command = || {
        let mut cmd = Command::new(shims.join("cargo"));
        let path = std::env::join_paths([
            PathBuf::new(),
            ".".into(),
            alias.clone(),
            shims.clone(),
            real.clone(),
        ])
        .expect("fixture PATH");
        cmd.current_dir(root)
            .env("PATH", path)
            .env_remove("TINYCORGI_LEASE");
        cmd
    };
    let output = command()
        .arg("--version")
        .arg(std::ffi::OsString::from_vec(vec![0xff, b'x']))
        .env_remove("TINYCORGI_SHIM_DEPTH")
        .output()
        .expect("version passthrough");
    assert_eq!(output.status.code(), Some(17));
    assert_eq!(output.stdout, &[0xff, b'x']);
    let recursion = command()
        .arg("--version")
        .env("TINYCORGI_SHIM_DEPTH", "4")
        .output()
        .expect("bounded shim");
    assert_eq!(recursion.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&recursion.stderr).contains("recursion limit"));
    let invalid = command()
        .arg("--version")
        .env("TINYCORGI_SHIM_DEPTH", "300")
        .output()
        .expect("invalid recursion depth");
    assert_eq!(invalid.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("invalid shim recursion depth"));
}

#[test]
fn shim_status_and_uninstall_leave_foreign_links_and_files_alone() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let dir = sandbox.path().join("shims");
    let command = |verb: &str| {
        Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
            .args(["shim", verb, "--dir"])
            .arg(&dir)
            .output()
            .expect("run shim command")
    };
    assert!(command("status").status.success());
    assert!(!dir.exists());
    install(&dir);
    fs::remove_file(dir.join("cargo")).expect("replace cargo link");
    let foreign = sandbox.path().join("foreign");
    symlink(&foreign, dir.join("cargo")).expect("foreign dangling link");
    fs::remove_file(dir.join("pytest")).expect("replace pytest link");
    fs::write(dir.join("pytest"), "existing file").expect("existing file");
    let status = command("status");
    assert!(status.status.success());
    assert_eq!(
        status.stdout,
        b"cargo\tother\ncargo-nextest\tinstalled\ngo\tinstalled\njest\tinstalled\npytest\tother\nvitest\tinstalled\nnpm\tinstalled\npnpm\tinstalled\nyarn\tinstalled\nbun\tinstalled\nuv\tinstalled\nmake\tinstalled\npython\tmissing\npython3\tmissing\n"
    );
    assert!(command("uninstall").status.success());
    assert!(command("uninstall").status.success());
    assert_eq!(
        dir.join("cargo")
            .read_link()
            .expect("foreign link preserved"),
        foreign
    );
    assert_eq!(
        fs::read(dir.join("pytest")).expect("foreign file preserved"),
        b"existing file"
    );
    assert!(!dir.join("vitest").exists());
    assert!(!dir.join("cargo-nextest").exists());
}

#[test]
fn shim_install_preserves_existing_files() {
    let sandbox = tempfile::TempDir::new().expect("sandbox");
    let occupied = sandbox.path().join("cargo");
    fs::write(&occupied, "existing executable").expect("create existing file");
    let output = Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .args(["shim", "install", "--dir"])
        .arg(sandbox.path())
        .output()
        .expect("run install");
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("already exists"));
    assert_eq!(
        fs::read_to_string(&occupied).expect("preserved file"),
        "existing executable"
    );
    assert!(!sandbox.path().join("pytest").exists());
}
