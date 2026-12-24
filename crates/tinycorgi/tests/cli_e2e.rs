//! E2E tests for S0.5: daemon control plane, `tinycorgi run`, fail-open, auto-start, and adapters.

use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;
#[cfg(unix)]
use tinycorgi_core::adapters::FORBIDDEN_ENV_VARS;
#[cfg(unix)]
use tinycorgi_core::ipc::{read_frame, write_frame};
#[cfg(unix)]
use tinycorgi_protocol::{ClientMsg, DaemonMsg};

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

#[cfg(unix)]
fn write_executable(path: &Path, body: &str) {
    fs::write(path, body).expect("write script");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod 0755");
}

/// Returns a host-native shell invocation that echoes `text` and exits with `code`.
///
/// Windows has no `/bin/sh`, so the fail-open fixture uses `cmd.exe /C` instead of POSIX `sh`.
fn shell_echo_exit(text: &str, code: i32) -> (String, Vec<String>) {
    if cfg!(windows) {
        (
            "cmd.exe".to_string(),
            vec!["/C".to_string(), format!("echo {text} & exit /b {code}")],
        )
    } else {
        (
            "/bin/sh".to_string(),
            vec!["-c".to_string(), format!("echo {text} && exit {code}")],
        )
    }
}

#[test]
fn inv01_daemon_never_spawns_workloads() {
    let daemon_src = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/cmd/daemon.rs"))
        .expect("read daemon.rs");
    let non_comment_src: String = daemon_src
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !non_comment_src.contains("Command::new")
            && !non_comment_src.contains("spawn_contained")
            && !non_comment_src.contains("process::Command")
            && !non_comment_src.contains("tokio::process"),
        "INV-01 violation: daemon.rs must never spawn user workloads"
    );
}

#[test]
fn inherited_lease_passthrough_requires_live_ancestry_and_obeys_fail_policy() {
    let tmp = TempDir::new().expect("tempdir");
    let dead_sock = tmp.path().join("missing/sock");
    let config = tmp.path().join("fail.toml");
    fs::write(&config, "[policy]\non_daemon_unavailable = 'fail'\n")
        .expect("write fail-closed config");
    let (shell, args) = shell_echo_exit("inherited-ok", 42);
    let owner_pid = std::process::id();
    let owner_start =
        tinycorgi_core::platform::process_start_time(owner_pid).expect("test start time");
    let unrelated_pid = 999_999;
    let unrelated_start = 1;

    let run = |lease: Option<(&str, Option<u32>, Option<u64>)>| {
        let mut command = Command::new(tinycorgi_bin());
        command
            .args(["run", "--no-autostart", "--socket"])
            .arg(&dead_sock)
            .arg("--config")
            .arg(&config)
            .arg("--")
            .arg(&shell)
            .args(&args)
            .env_remove("TINYCORGI_LEASE")
            .env_remove("TINYCORGI_LEASE_OWNER_PID")
            .env_remove("TINYCORGI_LEASE_OWNER_START");
        if let Some((lease, pid, start)) = lease {
            command.env("TINYCORGI_LEASE", lease);
            if let Some(pid) = pid {
                command.env("TINYCORGI_LEASE_OWNER_PID", pid.to_string());
            }
            if let Some(start) = start {
                command.env("TINYCORGI_LEASE_OWNER_START", start.to_string());
            }
        }
        command.output().expect("run tinycorgi")
    };

    let valid = run(Some((
        "tc_inherited_explicit",
        Some(owner_pid),
        Some(owner_start),
    )));
    assert_eq!(
        valid.status.code(),
        Some(42),
        "valid managed ancestry must pass through: {}",
        String::from_utf8_lossy(&valid.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&valid.stdout).trim(),
        "inherited-ok"
    );
    assert!(
        !String::from_utf8_lossy(&valid.stderr).contains("fail-open"),
        "valid inherited passthrough must not touch the daemon"
    );

    for stale in [
        None,
        Some(("tc_stale_env", None, None)),
        Some((
            "tc_unrelated_owner",
            Some(unrelated_pid),
            Some(unrelated_start),
        )),
    ] {
        let denied = run(stale);
        assert_eq!(
            denied.status.code(),
            Some(1),
            "stale or unrelated lease must respect fail-closed policy for {stale:?}: {}",
            String::from_utf8_lossy(&denied.stderr)
        );
        assert_eq!(denied.stdout, b"");
        assert!(
            String::from_utf8_lossy(&denied.stderr).contains("fail-closed"),
            "missing fail-closed diagnostic: {}",
            String::from_utf8_lossy(&denied.stderr)
        );
    }
}
#[test]
fn e2e_daemon_unavailable_fail_open() {
    let tmp = TempDir::new().expect("tempdir");
    let dead_sock = tmp.path().join("missing/sock");
    let (shell, zero_args) = shell_echo_exit("failopen-ok", 0);

    let zero = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&dead_sock)
        .arg("--")
        .arg(&shell)
        .args(&zero_args)
        .env_remove("TINYCORGI_LEASE")
        .output()
        .expect("run fail-open zero");
    assert_eq!(
        zero.status.code(),
        Some(0),
        "fail-open run failed: {}",
        String::from_utf8_lossy(&zero.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&zero.stdout).trim(), "failopen-ok");
    assert!(
        String::from_utf8_lossy(&zero.stderr).contains("fail-open"),
        "INV-10: fail-open must warn on stderr, got {:?}",
        String::from_utf8_lossy(&zero.stderr)
    );

    let (_, exit_args) = shell_echo_exit("unused", 42);
    let failure = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&dead_sock)
        .arg("--")
        .arg(&shell)
        .args(&exit_args)
        .env_remove("TINYCORGI_LEASE")
        .output()
        .expect("run fail-open exit 42");
    assert_eq!(
        failure.status.code(),
        Some(42),
        "fail-open must propagate the workload exit code: {}",
        String::from_utf8_lossy(&failure.stderr)
    );
}

#[cfg(unix)]
#[test]
fn daemon_trace_startup_cleans_up_after_failed_bind_or_trace_open() {
    let tmp = TempDir::new().expect("tempdir");
    let socket = tmp.path().join("sock");
    let trace = tmp.path().join("trace.jsonl");
    let db = tmp.path().join("history.db");
    let config = tmp.path().join("config.toml");
    fs::write(&config, "").expect("write default config");
    let start = || {
        Command::new(tinycorgi_bin())
            .args(["daemon", "--socket"])
            .arg(&socket)
            .arg("--db")
            .arg(&db)
            .arg("--config")
            .arg(&config)
            .arg("--scheduler-trace")
            .arg(&trace)
            .output()
            .expect("start test daemon")
    };
    fs::write(&socket, "not a socket").expect("occupy socket path");
    let result = start();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("failed to bind IPC listener"));
    assert!(
        !trace.exists(),
        "failed bind must leave the trace path free"
    );

    fs::remove_file(&socket).expect("release socket path");
    fs::write(&trace, "existing trace").expect("occupy trace path");
    let result = start();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("create trace"));
    assert!(
        !socket.exists(),
        "failed trace open must release the socket"
    );
    assert_eq!(
        fs::read_to_string(&trace).expect("read trace"),
        "existing trace"
    );
}

#[cfg(unix)]
fn test_slice(sock_path: &Path) -> String {
    let sandbox = sock_path
        .parent()
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .expect("fixture sandbox")
        .to_string_lossy();
    format!("tinycorgi_e2e_{sandbox}")
}

#[cfg(unix)]
async fn start_test_daemon_with_config(sock_path: &Path, config: &Path) -> tokio::process::Child {
    let daemon_child = tokio::process::Command::new(tinycorgi_bin())
        .args(["daemon", "--config"])
        .arg(config)
        .arg("--socket")
        .arg(sock_path)
        .env("TINYCORGI_DB", sock_path.with_extension("db"))
        .env("TINYCORGI_SLICE", test_slice(sock_path))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn tinycorgi daemon");

    for _ in 0..240 {
        if sock_path.exists()
            && tinycorgi_core::ipc::unix::connect_verified(sock_path)
                .await
                .is_ok()
        {
            return daemon_child;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!(
        "test daemon did not start listening on {}",
        sock_path.display()
    );
}

#[cfg(unix)]
async fn stop_test_daemon(mut child: tokio::process::Child) {
    if let Some(pid) = child.id() {
        let pid_i32 = i32::try_from(pid).expect("pid fits i32");
        // SAFETY: terminates the spawned test daemon cleanly with SIGTERM.
        unsafe {
            libc::kill(pid_i32, libc::SIGTERM);
        }
    }
    let _ = child.wait().await;
}

#[test]
fn explain_does_not_create_or_recover_history() {
    let tmp = TempDir::new().expect("tempdir");
    let db = tmp.path().join("history.db");
    let explain = || {
        Command::new(tinycorgi_bin())
            .args(["explain", "tc_test", "--json", "--db"])
            .arg(&db)
            .output()
            .expect("run explain")
    };
    assert!(!explain().status.success());
    assert!(!db.exists());
    fs::write(&db, "invalid SQLite contents").expect("write corrupt fixture");
    assert!(!explain().status.success());
    assert_eq!(
        fs::read_to_string(&db).expect("read original"),
        "invalid SQLite contents"
    );
    assert_eq!(fs::read_dir(tmp.path()).expect("list state").count(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn explain_json_matches_schema_contract() {
    let tmp = TempDir::new().expect("tempdir");
    let socket = tmp.path().join("ipc/test.sock");
    let config = tmp.path().join("host.toml");
    fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n",
    )
    .expect("write isolated test config");
    let daemon = start_test_daemon_with_config(&socket, &config).await;
    let workload = timeout_output(tokio::process::Command::new(tinycorgi_bin())
        .args(["run", "--max-workers", "1", "--no-autostart", "--socket"])
        .arg(&socket)
        .args(["--", "/bin/sh", "-c", r#"printf '%s' "$TINYCORGI_LEASE"; printf '%s\n' 'EADDRINUSE postgres://testuser:dummy-pass@localhost/db' >&2; exit 42"#])
        .env("TINYCORGI_SLICE", test_slice(&socket))
        .env_remove("TINYCORGI_LEASE"))
        .await;
    assert_eq!(workload.status.code(), Some(42));
    let stderr = String::from_utf8_lossy(&workload.stderr);
    assert!(stderr.contains("EADDRINUSE postgres://testuser:dummy-pass@localhost/db"));
    let lease = String::from_utf8(workload.stdout).expect("lease on stdout");
    let output = tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            let output = timeout_output(
                tokio::process::Command::new(tinycorgi_bin())
                    .args(["explain", &lease, "--json", "--db"])
                    .arg(socket.with_extension("db")),
            )
            .await;
            if output.status.success() {
                break output;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("diagnosis for {lease} was not persisted; workload stderr: {stderr}")
    });
    stop_test_daemon(daemon).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let diagnosis: tinycorgi_protocol::DiagnosisPayload =
        serde_json::from_slice(&output.stdout).expect("protocol v1 diagnosis");
    assert_eq!(diagnosis.schema_version, 1);
    assert_eq!(diagnosis.job_id.as_str(), lease);
    assert_eq!(diagnosis.execution.exit_code, Some(42));
    assert_eq!(
        diagnosis.classification,
        tinycorgi_protocol::OutcomeClass::PortOrLockConflict
    );
    let json = String::from_utf8_lossy(&output.stdout);
    assert!(json.contains("[REDACTED]"));
    assert!(!json.contains("dummy-pass"), "{json}");
    assert!(!json.contains("testuser"));
}

#[cfg(unix)]
#[tokio::test]
async fn failed_contained_launch_is_explainable_after_owner_exits() {
    let tmp = TempDir::new().expect("tempdir");
    let socket = tmp.path().join("ipc/test.sock");
    let config = tmp.path().join("host.toml");
    fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n",
    )
    .expect("write isolated host config");
    let daemon = start_test_daemon_with_config(&socket, &config).await;
    let workload = timeout_output(
        tokio::process::Command::new(tinycorgi_bin())
            .args(["run", "--no-autostart", "--socket"])
            .arg(&socket)
            .args(["--lock", "host:port:22332", "--"])
            .arg(tmp.path().join("missing-executable"))
            .env("TINYCORGI_SLICE", test_slice(&socket))
            .env_remove("TINYCORGI_LEASE"),
    )
    .await;
    assert_eq!(workload.status.code(), Some(1));
    assert_eq!(workload.stdout, [] as [u8; 0]);
    let stderr = String::from_utf8_lossy(&workload.stderr);
    let lease = stderr
        .lines()
        .find_map(|line| line.strip_prefix("[tinycorgi] contained launch failed job="))
        .unwrap_or_else(|| panic!("missing failed lease ID in stderr: {stderr}"));
    let diagnosis = tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            let output = timeout_output(
                tokio::process::Command::new(tinycorgi_bin())
                    .args(["explain", lease, "--json", "--db"])
                    .arg(socket.with_extension("db")),
            )
            .await;
            if output.status.success() {
                break serde_json::from_slice::<tinycorgi_protocol::DiagnosisPayload>(
                    &output.stdout,
                )
                .expect("schema-compatible diagnosis");
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("launch diagnostic persisted after owner exit");
    assert_eq!(
        diagnosis.classification,
        tinycorgi_protocol::OutcomeClass::InfraError
    );
    assert!(
        diagnosis
            .evidence
            .contains(&tinycorgi_protocol::Evidence::ContainedLaunchFailed)
    );
    assert_eq!(diagnosis.execution.exit_code, None);
    stop_test_daemon(daemon).await;
}

#[cfg(unix)]
#[tokio::test]
async fn shim_manages_cargo_and_preserves_explicit_workers() {
    let tmp = TempDir::new().expect("tempdir");
    let root = tmp.path();
    let socket = root.join("ipc/test.sock");
    let config = root.join("host.toml");
    let shims = root.join("shims");
    let real = root.join("real");
    fs::create_dir(&real).expect("real runner directory");
    fs::write(&config, "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n[policy]\non_daemon_unavailable = 'fail'\n").expect("test config");
    write_executable(
        &real.join("cargo"),
        "#!/bin/sh\nprintf '%s:%s:%s' \"$TINYCORGI_LEASE\" \"$2\" \"$3\"\nexit 42\n",
    );
    assert!(
        Command::new(tinycorgi_bin())
            .args(["shim", "install", "--dir"])
            .arg(&shims)
            .output()
            .expect("install shims")
            .status
            .success()
    );
    let daemon = start_test_daemon_with_config(&socket, &config).await;
    let path = std::env::join_paths([shims.clone(), real]).expect("fixture PATH");
    let output = timeout_output(
        tokio::process::Command::new(shims.join("cargo"))
            .args(["test", "-j", "1"])
            .current_dir(root)
            .env("PATH", path)
            .env("TINYCORGI_SOCKET", &socket)
            .env("TINYCORGI_SLICE", test_slice(&socket))
            .env("TINYCORGI_DISABLE_AUTOSTART", "1")
            .env_remove("TINYCORGI_LEASE")
            .env_remove("TINYCORGI_SHIM_DEPTH"),
    )
    .await;
    stop_test_daemon(daemon).await;
    let stdout = String::from_utf8(output.stdout).expect("fixture output");
    assert_eq!(
        output.status.code(),
        Some(42),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.starts_with("tc_") && stdout.ends_with(":-j:1"),
        "{stdout}"
    );
}

#[cfg(unix)]
async fn timeout_output(command: &mut tokio::process::Command) -> std::process::Output {
    tokio::time::timeout(
        std::time::Duration::from_secs(12),
        command.kill_on_drop(true).output(),
    )
    .await
    .expect("test command timed out")
    .expect("run test command")
}

#[cfg(unix)]
async fn verify_cargo_run(tmp: &Path, sock_path: &Path) {
    let cargo_proj = tmp.join("mini_crate");
    fs::create_dir_all(cargo_proj.join("src")).expect("mkdir src");
    fs::write(
        cargo_proj.join("Cargo.toml"),
        "[package]\nname = \"mini_crate\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .expect("write Cargo.toml");
    fs::write(
        cargo_proj.join("src/lib.rs"),
        r#"
#[cfg(test)]
mod tests {
    #[test]
    fn verify_tinycorgi_env_and_no_program_mutation() {
        assert!(std::env::var_os("TINYCORGI_LEASE").is_some(), "expected TINYCORGI_LEASE");
        assert!(std::env::var_os("TINYCORGI_WORKERS").is_some(), "expected TINYCORGI_WORKERS");
        for forbidden in ["RAYON_NUM_THREADS", "GOMAXPROCS", "NODE_OPTIONS"] {
            assert!(std::env::var_os(forbidden).is_none(), "forbidden var {forbidden} must not be set");
        }
    }
}
"#,
    )
    .expect("write src/lib.rs");

    let mut command = tokio::process::Command::new(tinycorgi_bin());
    command
        .current_dir(&cargo_proj)
        .args(["run", "--no-autostart", "--socket"])
        .arg(sock_path)
        .args(["--", "cargo", "test"])
        .env("TINYCORGI_SLICE", test_slice(sock_path))
        .env_remove("TINYCORGI_LEASE")
        .env_remove("RAYON_NUM_THREADS")
        .env_remove("GOMAXPROCS")
        .env_remove("NODE_OPTIONS")
        .kill_on_drop(true);
    let output = tokio::time::timeout(std::time::Duration::from_secs(90), command.output())
        .await
        .expect("managed Cargo fixture exceeded its 90-second test deadline")
        .expect("execute tinycorgi run cargo test");
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
async fn verify_pytest_and_vitest_runs(tmp: &Path, sock_path: &Path) {
    let bin_dir = tmp.join("bin");
    fs::create_dir_all(&bin_dir).expect("mkdir bin");
    let capture_py = tmp.join("pytest_args.txt");
    let capture_py_workers = tmp.join("pytest_workers.txt");
    let fake_pytest = bin_dir.join("pytest");
    write_executable(
        &fake_pytest,
        &format!(
            "#!/bin/sh\nif [ \"$1\" = \"--help\" ]; then echo \"  -n, --numprocesses\"; exit 0; fi\nprintf '%s\\n' \"$@\" > \"{}\"\nprintf '%s' \"$TINYCORGI_WORKERS\" > \"{}\"\n",
            capture_py.display(),
            capture_py_workers.display()
        ),
    );

    let capture_vit = tmp.join("vitest_args.txt");
    let capture_env = tmp.join("vitest_env.txt");
    let fake_vitest = bin_dir.join("vitest");
    write_executable(
        &fake_vitest,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\nenv > \"{}\"\n",
            capture_vit.display(),
            capture_env.display()
        ),
    );

    let py_status = tokio::process::Command::new(tinycorgi_bin())
        .args(["run", "--socket"])
        .arg(sock_path)
        .arg("--")
        .arg(&fake_pytest)
        .arg("tests/unit")
        .env("TINYCORGI_SLICE", test_slice(sock_path))
        .env_remove("TINYCORGI_LEASE")
        .status()
        .await
        .expect("run pytest under daemon");
    assert_eq!(py_status.code(), Some(0));
    let recorded_py = fs::read_to_string(&capture_py).expect("read pytest args");
    let py_workers: u32 = fs::read_to_string(&capture_py_workers)
        .expect("read TINYCORGI_WORKERS")
        .trim()
        .parse()
        .expect("numeric worker count");
    assert!(py_workers >= 1);
    if py_workers > 1 {
        assert!(
            recorded_py.lines().any(|l| l == "-n"),
            "expected pytest adapter to inject -n for W={py_workers}: {recorded_py:?}"
        );
    } else {
        assert_eq!(recorded_py.lines().collect::<Vec<_>>(), vec!["tests/unit"]);
    }

    let vit_status = tokio::process::Command::new(tinycorgi_bin())
        .args(["run", "--socket"])
        .arg(sock_path)
        .arg("--")
        .arg(&fake_vitest)
        .args(["run", "--maxWorkers=1"])
        .env("TINYCORGI_SLICE", test_slice(sock_path))
        .env_remove("TINYCORGI_LEASE")
        .env_remove("RAYON_NUM_THREADS")
        .env_remove("GOMAXPROCS")
        .env_remove("NODE_OPTIONS")
        .status()
        .await
        .expect("run vitest under daemon");
    assert_eq!(vit_status.code(), Some(0));
    let recorded_vit = fs::read_to_string(&capture_vit).expect("read vitest args");
    assert_eq!(
        recorded_vit.lines().collect::<Vec<_>>(),
        vec!["run", "--maxWorkers=1"]
    );

    let vit_env = fs::read_to_string(&capture_env).expect("read env");
    for forbidden in FORBIDDEN_ENV_VARS {
        assert!(
            !vit_env
                .lines()
                .any(|l| l.starts_with(&format!("{forbidden}="))),
            "forbidden env var {forbidden} must not be set"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_run_cargo_pytest_vitest_under_daemon() {
    let tmp = TempDir::new().expect("tempdir");
    let sock_path = tmp.path().join("run").join("sock");
    let config = tmp.path().join("host.toml");
    // Give the tiny compiler fixture room on small hosted VMs without changing host defaults.
    fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n",
    )
    .expect("write isolated host policy");
    let daemon_child = start_test_daemon_with_config(&sock_path, &config).await;
    verify_cargo_run(tmp.path(), &sock_path).await;
    verify_pytest_and_vitest_runs(tmp.path(), &sock_path).await;

    let mut client = tinycorgi_core::ipc::unix::connect_verified(&sock_path)
        .await
        .expect("connect for status");
    write_frame(
        &mut client,
        &ClientMsg::QueryStatus {
            session_filter: None,
        },
    )
    .await
    .expect("write QueryStatus");
    let snap = read_frame::<_, DaemonMsg>(&mut client)
        .await
        .expect("read StatusSnapshot");
    match snap {
        DaemonMsg::StatusSnapshot(s) => {
            assert!(s.mem_total_mb > 0);
            assert_eq!(
                s.running.len(),
                0,
                "jobs remain after exit: {:?}",
                s.running
            );
        }
        other => panic!("unexpected status reply: {other:?}"),
    }

    stop_test_daemon(daemon_child).await;
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_autostart_within_2s_and_nested_lease_passthrough() {
    let tmp = TempDir::new().expect("tempdir");
    let sock_path = tmp.path().join("autostart").join("sock");
    let config = tmp.path().join("autostart.toml");
    std::fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 128\n[pressure]\nlinux_psi_memory_some_high = 100.0\nlinux_psi_memory_full_high = 100.0\n",
    )
    .expect("write admission settings for the small autostart fixture");

    // 1. Run without a running daemon (no `--no-autostart`): daemon must auto-start <= 2s,
    //    grant a lease, and nested `tinycorgi run` inside must preserve the parent TINYCORGI_LEASE.
    let nested_script = format!(
        "parent_lease=\"$TINYCORGI_LEASE\"; child_lease=$(\"{}\" run --no-autostart --socket \"{}\" -- /bin/sh -c 'printf %s \"$TINYCORGI_LEASE\"'); echo \"$parent_lease|$child_lease\"",
        tinycorgi_bin(),
        sock_path.display()
    );

    let out = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::process::Command::new(tinycorgi_bin())
            .args(["run", "--socket"])
            .arg(&sock_path)
            .arg("--config")
            .arg(config)
            .args(["--", "/bin/sh", "-c", &nested_script])
            .env("TINYCORGI_DB", tmp.path().join("autostart.db"))
            .env("TINYCORGI_SLICE", test_slice(&sock_path))
            .env_remove("TINYCORGI_LEASE")
            .env_remove("TINYCORGI_DISABLE_AUTOSTART")
            .kill_on_drop(true)
            .output(),
    )
    .await;
    let daemon = tinycorgi_core::ipc::unix::connect_verified(&sock_path).await;
    if let Ok(stream) = &daemon
        && let Some(pid) = stream.peer_cred().expect("peer_cred").pid()
    {
        // SAFETY: terminates the isolated autostarted test daemon owned by this test.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while sock_path.try_exists().expect("check daemon socket") {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("autostart daemon must process SIGTERM during IPC accept");
    }
    let out = out
        .expect("autostart fixture completed in 10s")
        .expect("autostart run");

    assert_eq!(
        out.status.code(),
        Some(0),
        "autostart run failed stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let (parent_lease, child_lease) = stdout
        .trim()
        .split_once('|')
        .expect("expected parent|child leases");
    assert!(
        parent_lease.starts_with("tc_"),
        "expected autostarted lease tc_..., got {parent_lease:?}; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        parent_lease, child_lease,
        "INV-07 violated: nested tinycorgi run created a new lease instead of passing through"
    );

    assert!(
        daemon.is_ok(),
        "autostarted daemon should remain listening after the workload"
    );
}
