//! E2E tests for `S1.4`/Phase `A1`: `tinycorgi doctor [--json] [--config PATH] [--socket PATH]`.
//!
//! The default report must be produced without starting the daemon, writing configuration, or
//! executing any binary discovered on `PATH`. The explicit smoke test below uses isolated temporary
//! state and asserts the daemon/lease cleanup lifecycle separately.

use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::Value;
use tempfile::TempDir;

#[test]
fn preset_cli_reads_host_policy_and_prints_runner_examples_without_writes() {
    let sandbox = TempDir::new().expect("preset sandbox");
    let config = sandbox.path().join("config.toml");
    let policy = b"[host]\nmemory_reserve_mb = 128\ndefault_max_workers = 1\n";
    fs::write(&config, policy).expect("preset config");
    let invoke = |json| {
        let mut cmd = Command::new(tinycorgi_bin());
        cmd.arg("preset")
            .arg("--config")
            .arg(&config)
            .current_dir(sandbox.path());
        if json {
            cmd.arg("--json");
        }
        let output = cmd.output().expect("run preset");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    let report: Value = serde_json::from_slice(&invoke(true)).expect("preset JSON");
    assert_eq!(report["schema"], "tinycorgi.preset");
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["reserve_mib"], 128);
    assert!(report["runner_paths"].get("cargo").is_some());
    let profiles = report["profiles"].as_array().expect("profile list");
    assert_eq!(profiles.len(), 3);
    for profile in profiles {
        if let Some(workers) = profile["workers_per_command"].as_u64() {
            assert_eq!(workers, 1);
            assert_ne!(
                profile["commands"]
                    .as_array()
                    .expect("runner examples")
                    .len(),
                0
            );
        } else {
            assert_eq!(profile["commands"], serde_json::json!([]));
        }
    }
    let text = String::from_utf8(invoke(false)).expect("preset text");
    assert!(text.contains("tinycorgi presets"));
    assert_eq!(fs::read(&config).expect("read original policy"), policy);
    assert_eq!(
        fs::read_dir(sandbox.path())
            .expect("inspect sandbox")
            .count(),
        1
    );
}

#[test]
fn preset_modes_return_versioned_profiles() {
    let sandbox = TempDir::new().expect("preset modes sandbox");
    let config = sandbox.path().join("config.toml");
    fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 128\ndefault_max_workers = 1\n",
    )
    .expect("preset config");
    for mode in ["safe", "balanced", "interactive", "performance", "ci"] {
        let output = Command::new(tinycorgi_bin())
            .args(["preset", "--mode", mode, "--config"])
            .arg(&config)
            .arg("--json")
            .current_dir(sandbox.path())
            .output()
            .expect("run preset mode");
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = serde_json::from_slice(&output.stdout).expect("preset JSON");
        assert_eq!(report["schema"], "tinycorgi.preset");
        assert_eq!(report["mode"], mode);
        assert_eq!(report["schema_version"], 1);
        assert_eq!(report["profiles"].as_array().map(Vec::len), Some(3));
    }
}

#[test]
fn doctor_smoke_runs_isolated_lease_and_cleanup() {
    let sandbox = TempDir::new().expect("smoke sandbox");
    let output = doctor_command(sandbox.path())
        .args(["--smoke", "--json"])
        .env_remove("TINYCORGI_DB")
        .env("TINYCORGI_LEASE", "tc_inherited")
        .env(
            "TINYCORGI_BENCH_JOB_TRACE",
            sandbox.path().join("outer.json"),
        )
        .env("TMPDIR", sandbox.path())
        .env("TMP", sandbox.path())
        .env("TEMP", sandbox.path())
        .output()
        .expect("spawn doctor smoke");
    assert!(
        output.status.success(),
        "doctor smoke failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).expect("smoke JSON");
    assert_eq!(report["schema"], "tinycorgi.doctor.smoke");
    assert_eq!(report["version"], 1);
    assert_eq!(report["status"], "passed");
    assert_eq!(report["daemon_ready"], true);
    assert_eq!(report["lease_verified"], true);
    assert_eq!(
        report["degraded"],
        report["capability_level"] != "L3 Contain"
    );
    assert_eq!(report["workload_exit"], 0);
    assert_eq!(report["cleanup_verified"], true);
    assert_eq!(
        fs::read_dir(sandbox.path())
            .expect("inspect smoke sandbox")
            .count(),
        0,
        "smoke state must be temporary and removed with the sandbox"
    );
}

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

/// Builds a hermetic `tinycorgi doctor` invocation: the host config search path points into the
/// sandbox and an inherited `TINYCORGI_SOCKET` override is dropped so no developer daemon leaks in.
fn doctor_command(sandbox: &Path) -> Command {
    let mut command = Command::new(tinycorgi_bin());
    command.arg("doctor");
    command.env("XDG_CONFIG_HOME", sandbox.join("config"));
    command.env_remove("TINYCORGI_SOCKET");
    command
}

fn run_json(sandbox: &Path, current_dir: Option<&Path>, extra_args: &[&str]) -> Value {
    let mut command = doctor_command(sandbox);
    command.arg("--json");
    command.args(extra_args);
    if let Some(dir) = current_dir {
        command.current_dir(dir);
    }
    let output = command.output().expect("spawn tinycorgi doctor");
    assert!(
        output.status.success(),
        "`tinycorgi doctor --json` failed with {:?}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("`doctor --json` must emit one JSON document")
}

fn find_check<'a>(report: &'a Value, id: &str) -> &'a Value {
    report["checks"]
        .as_array()
        .expect("`checks` must be an array")
        .iter()
        .find(|check| check["id"] == id)
        .unwrap_or_else(|| panic!("report is missing the `{id}` check"))
}

/// Asserts the versioned `A1.1`/`A1.2` JSON contract, field by field.
fn assert_schema_valid(report: &Value) {
    assert_report_header(report);
    assert_platform_block(report);
    assert_host_block(report);
    assert_cgroup_block(report);
    assert_workspace_ipc_shim_blocks(report);
    assert_checks_block(report);
}

fn assert_report_header(report: &Value) {
    assert_eq!(report["schema"], "tinycorgi.doctor");
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["tool"]["name"], "tinycorgi");
    assert!(report["tool"]["version"].is_string());
    assert!(report["tool"]["protocol_version"].is_u64());

    let status = report["status"].as_str().expect("status string");
    assert!(
        ["ready", "degraded", "unsupported"].contains(&status),
        "unexpected overall status {status}"
    );
}

fn assert_platform_block(report: &Value) {
    let platform = &report["platform"];
    let level = platform["capability_level"]
        .as_str()
        .expect("capability_level string");
    assert!(
        ["l0_observe", "l1_supervise", "l2_shape", "l3_contain"].contains(&level),
        "unexpected capability level {level}"
    );
    assert_ne!(platform["capability_label"].as_str().unwrap_or(""), "");
    assert!(platform["os_name"].is_string());
    assert!(platform["os_family"].is_string());
    assert!(platform["architecture"].is_string());
    assert!(platform["is_wsl"].is_boolean());
    assert!(platform["kernel"].is_null() || platform["kernel"].is_string());
    for flag in [
        "has_kernel_memory_high",
        "has_kernel_memory_max",
        "memory_limit_is_commit_based",
        "has_psi_pressure",
        "has_atomic_tree_kill",
    ] {
        assert!(platform["capabilities"][flag].is_boolean(), "{flag} flag");
    }
    assert!(platform["capabilities"]["degradation_reasons"].is_array());
}

fn assert_host_block(report: &Value) {
    let host = &report["host"];
    let physical_total = host["physical"]["total_memory_mb"]
        .as_u64()
        .expect("physical total MB");
    assert!(physical_total > 0, "a live host must report physical RAM");
    assert!(host["physical"]["available_memory_mb"].is_u64());
    assert!(host["physical"]["logical_cores"].as_u64().unwrap_or(0) >= 1);

    let effective_total = host["effective"]["total_memory_mb"]
        .as_u64()
        .expect("effective total MB");
    assert!(
        effective_total <= physical_total,
        "effective RAM must never exceed physical RAM"
    );
    assert!(
        host["effective"]["available_memory_mb"]
            .as_u64()
            .unwrap_or(0)
            <= effective_total,
        "effective available RAM must not exceed the effective total"
    );
    assert!(host["effective"]["cpu_cores"].is_null() || host["effective"]["cpu_cores"].is_f64());

    let budget = &host["budget"];
    assert!(budget["safety_reserve_mb"].as_u64().unwrap_or(0) >= 1);
    let managed_pct = budget["max_managed_memory_pct"].as_u64().expect("pct");
    assert!((1..=95).contains(&managed_pct), "pct {managed_pct}");
    assert_eq!(
        budget["max_managed_pool_mb"].as_u64().unwrap_or(u64::MAX),
        effective_total * managed_pct / 100,
        "managed pool must derive from the effective RAM and the validated host policy"
    );
    assert!(budget["worker_cap"].as_u64().unwrap_or(0) >= 1);

    assert!(host["swap"].is_null() || host["swap"]["used_mb"].is_u64());
    assert!(
        host["pressure"]["psi_memory_some_avg10"].is_null()
            || host["pressure"]["psi_memory_some_avg10"].is_f64()
    );
    assert!(
        host["pressure"]["windows_commit_pct"].is_null()
            || host["pressure"]["windows_commit_pct"].is_u64()
    );
    assert!(host["cgroup_limits"].is_object());
}

fn assert_cgroup_block(report: &Value) {
    if !cfg!(target_os = "linux") {
        assert!(
            report["cgroup"].is_null(),
            "non-Linux hosts have no cgroup v2 hierarchy to report"
        );
        return;
    }

    let cgroup = &report["cgroup"];
    assert!(
        cgroup.is_object(),
        "Linux must always report cgroup v2 status (A1.2)"
    );
    assert_eq!(cgroup["version"], "v2");
    assert!(cgroup["mounted"].is_boolean());
    for controller in ["memory", "cpu", "pids"] {
        assert!(
            cgroup["controllers"]["required"][controller].is_boolean(),
            "required controller {controller}"
        );
    }
    assert!(cgroup["controllers"]["required"]["all_present"].is_boolean());
    assert!(
        cgroup["controllers"]["optional"]["io"].is_boolean(),
        "the io controller is tracked separately from the required set"
    );
    assert!(cgroup["memory_peak_supported"].is_boolean());
    assert!(cgroup["cgroup_kill_supported"].is_boolean());
    for resource in ["memory", "cpu", "io"] {
        assert!(cgroup["psi"][resource].is_boolean(), "psi {resource}");
    }
    assert!(
        cgroup["effective_limits"]["memory_max_mb"].is_null()
            || cgroup["effective_limits"]["memory_max_mb"].is_u64()
    );
    assert!(
        cgroup["effective_limits"]["cpu_quota_cores"].is_null()
            || cgroup["effective_limits"]["cpu_quota_cores"].is_f64()
    );
}

fn assert_workspace_ipc_shim_blocks(report: &Value) {
    let workspace = &report["workspace"];
    assert!(workspace["cwd"].is_string());
    assert!(workspace["filesystem"].is_string());
    assert!(workspace["windows_mount"].is_null() || workspace["windows_mount"].is_string());

    let ipc = &report["ipc"];
    assert_ne!(ipc["transport"].as_str().unwrap_or(""), "");
    assert!(ipc["endpoint"].is_string());
    assert!(
        ["reachable", "missing", "unavailable"].contains(&ipc["status"].as_str().unwrap_or("")),
        "unexpected ipc status {:?}",
        ipc["status"]
    );
    assert!(ipc["transport_verified"].is_boolean());
    assert!(ipc["daemon"].is_null() || ipc["daemon"]["headroom_mb"].is_u64());

    let shims = &report["shims"];
    assert!(shims["directory"].is_null() || shims["directory"].is_string());
    assert!(shims["on_path"].is_boolean());
    assert!(shims["first_in_path"].is_boolean());
    assert!(shims["active_shims"].is_u64());
    let runners = shims["runners"].as_array().expect("runners array");
    assert!(!runners.is_empty(), "configured runners must be reported");
    for runner in runners {
        assert!(runner["name"].is_string());
        assert!(["direct", "entrypoint"].contains(&runner["kind"].as_str().unwrap_or("")));
        assert!(runner["path"].is_null() || runner["path"].is_string());
    }
}

fn assert_checks_block(report: &Value) {
    let checks = report["checks"].as_array().expect("checks array");
    assert_ne!(checks.len(), 0);
    for check in checks {
        assert!(check["id"].is_string());
        assert!(
            ["ok", "warn", "fail"].contains(&check["status"].as_str().unwrap_or("")),
            "unexpected check status {:?}",
            check["status"]
        );
        assert!(check["summary"].is_string());
        assert!(check["fix"].is_null() || check["fix"].is_string());
    }

    // Actionable limitations (`A1.3`) must carry a fix in the JSON payload.
    let warn_or_fail = checks
        .iter()
        .filter(|check| check["status"] != "ok")
        .count();
    let with_fix = checks
        .iter()
        .filter(|check| check["fix"].is_string())
        .count();
    assert!(
        warn_or_fail <= with_fix * 2,
        "most non-ok checks should carry a concrete fix ({warn_or_fail} non-ok, {with_fix} fixes)"
    );
}

#[test]
fn doctor_json_schema_valid_on_linux_and_windows() {
    let sandbox = TempDir::new().expect("tempdir");
    let socket = sandbox.path().join("absent").join("sock");
    let socket_arg = socket.to_str().expect("utf-8 socket path");

    let report = run_json(sandbox.path(), None, &["--socket", socket_arg]);

    assert_schema_valid(&report);
    assert_eq!(
        report["ipc"]["status"], "missing",
        "a nonexistent endpoint must be classified as missing, not unavailable"
    );
    assert!(
        !socket.exists(),
        "`tinycorgi doctor` must never start the daemon or create its endpoint"
    );
    assert!(
        !sandbox.path().join("config").exists(),
        "`tinycorgi doctor` must not create configuration files"
    );
}

#[test]
fn doctor_locates_runner_without_executing_it() {
    let sandbox = TempDir::new().expect("runner test sandbox");
    let socket = sandbox.path().join("absent.sock");
    let (runner_name, script) = if cfg!(windows) {
        ("cargo.cmd", "@echo ran>runner-executed.txt\r\n")
    } else {
        ("cargo", "#!/bin/sh\nprintf ran >runner-executed.txt\n")
    };
    let runner = sandbox.path().join(runner_name);
    fs::write(&runner, script).expect("write runner fixture");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&runner, fs::Permissions::from_mode(0o700))
            .expect("mark fixture executable");
    }
    let output = doctor_command(sandbox.path())
        .args(["--json", "--socket"])
        .arg(socket)
        .env("PATH", sandbox.path())
        .current_dir(sandbox.path())
        .output()
        .expect("run doctor with isolated PATH");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).expect("doctor report");
    let cargo = report["shims"]["runners"]
        .as_array()
        .expect("runners list")
        .iter()
        .find(|record| record["name"] == "cargo")
        .expect("cargo runner");
    assert_eq!(
        cargo["path"].as_str().map(Path::new),
        Some(runner.as_path())
    );
    assert!(!sandbox.path().join("runner-executed.txt").exists());
}

#[test]
fn doctor_text_report_is_human_readable() {
    let sandbox = TempDir::new().expect("tempdir");
    let socket = sandbox.path().join("absent").join("sock");
    let socket_arg = socket.to_str().expect("utf-8 socket path");

    let output = doctor_command(sandbox.path())
        .arg("--socket")
        .arg(socket_arg)
        .output()
        .expect("spawn tinycorgi doctor");
    assert!(
        output.status.success(),
        "text report failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let text = String::from_utf8(output.stdout).expect("text report must be UTF-8");
    for section in [
        "OS / Kernel",
        "Capability Level",
        "Host Memory",
        "Effective Memory",
        "Host Budget",
        "Pressure",
        "Workspace",
        "Local IPC",
        "PATH Shims",
        "Checks",
        "Status:",
    ] {
        assert!(text.contains(section), "text report is missing {section}");
    }
    assert!(
        text.contains("[ok]") || text.contains("[warn]") || text.contains("[fail]"),
        "text report must render per-check status tags"
    );
    assert!(
        !socket.exists(),
        "text mode must not start the daemon either"
    );
}

#[test]
fn doctor_uses_explicit_validated_config_budget() {
    let sandbox = TempDir::new().expect("tempdir");
    let socket = sandbox.path().join("absent").join("sock");
    let socket_arg = socket.to_str().expect("utf-8 socket path");
    let config_path = sandbox.path().join("config.toml");
    let config_body = "[host]\nmemory_reserve_mb = 1536\nmax_managed_memory_pct = 50\n\
default_max_workers = 3\n";
    fs::write(&config_path, config_body).expect("write config");

    let report = run_json(
        sandbox.path(),
        None,
        &[
            "--config",
            config_path.to_str().expect("utf-8 config path"),
            "--socket",
            socket_arg,
        ],
    );

    assert_schema_valid(&report);
    let budget = &report["host"]["budget"];
    assert_eq!(budget["safety_reserve_mb"], 1536);
    assert_eq!(budget["max_managed_memory_pct"], 50);
    assert_eq!(budget["worker_cap"], 3);
    assert_eq!(
        fs::read_to_string(&config_path).expect("re-read config"),
        config_body,
        "`--config` is read-only and must never be rewritten"
    );
}

#[test]
fn doctor_rejects_unreadable_config_path() {
    let sandbox = TempDir::new().expect("tempdir");
    let missing = sandbox.path().join("missing.toml");

    let output = doctor_command(sandbox.path())
        .arg("--json")
        .arg("--config")
        .arg(&missing)
        .output()
        .expect("spawn tinycorgi doctor");

    assert!(
        !output.status.success(),
        "an unreadable `--config` path must fail the diagnostic instead of guessing"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("config"),
        "stderr should name the configuration failure: {stderr}"
    );
}

/// Returns an existing WSL2 Windows drive mount (`/mnt/<letter>`) when this Linux host has one.
#[cfg(target_os = "linux")]
fn windows_drive_mount() -> Option<std::path::PathBuf> {
    let is_wsl = ["/proc/sys/kernel/osrelease", "/proc/version"]
        .iter()
        .any(|path| {
            fs::read_to_string(path)
                .is_ok_and(|release| release.to_ascii_lowercase().contains("microsoft"))
        });
    if !is_wsl {
        return None;
    }
    let mut candidates: Vec<std::path::PathBuf> = fs::read_dir("/mnt")
        .ok()?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            let is_drive = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    let mut chars = name.chars();
                    matches!((chars.next(), chars.next()), (Some(letter), None) if letter.is_ascii_alphabetic())
                });
            is_drive && path.is_dir()
        })
        .collect();
    candidates.sort();
    candidates.into_iter().next()
}

#[test]
fn doctor_warns_on_wsl2_mnt_c_path() {
    let sandbox = TempDir::new().expect("tempdir");
    let socket = sandbox.path().join("absent").join("sock");
    let socket_arg = socket.to_str().expect("utf-8 socket path");

    #[cfg(target_os = "linux")]
    {
        if let Some(mount) = windows_drive_mount() {
            let report = run_json(sandbox.path(), Some(&mount), &["--socket", socket_arg]);
            assert_schema_valid(&report);
            assert_eq!(
                report["platform"]["is_wsl"], true,
                "/mnt/<drive> only exists inside WSL2"
            );
            assert_eq!(
                report["workspace"]["windows_mount"].as_str(),
                mount.to_str(),
                "the workspace must be attributed to the Windows drive mount it runs from"
            );
            assert_eq!(report["workspace"]["filesystem"], "windows_mount");
            let check = find_check(&report, "workspace_filesystem");
            assert_eq!(check["status"], "warn");
            let fix = check["fix"].as_str().expect("a warn must ship a fix");
            assert!(
                fix.to_lowercase().contains("linux filesystem"),
                "the fix must point at the native Linux filesystem: {fix}"
            );
        } else {
            // Native Linux without a Windows drive mount: no DrvFs warning may be emitted.
            let report = run_json(sandbox.path(), None, &["--socket", socket_arg]);
            assert_schema_valid(&report);
            assert!(report["workspace"]["windows_mount"].is_null());
            assert_eq!(find_check(&report, "workspace_filesystem")["status"], "ok");
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        // Native Windows paths are NTFS, which is fast; no DrvFs-style warning may be emitted.
        let report = run_json(sandbox.path(), None, &["--socket", socket_arg]);
        assert_schema_valid(&report);
        assert!(report["workspace"]["windows_mount"].is_null());
        assert_eq!(find_check(&report, "workspace_filesystem")["status"], "ok");
    }
}

#[test]
fn smoke_setup_error_returns_structured_failure() {
    let sandbox = TempDir::new().expect("sandbox");
    let invalid = sandbox.path().join("file");
    fs::write(&invalid, b"occupied").expect("fixture");
    let output = doctor_command(sandbox.path())
        .args(["--smoke", "--json"])
        .env("TMPDIR", &invalid)
        .env("TMP", &invalid)
        .env("TEMP", &invalid)
        .output()
        .expect("smoke");
    assert_eq!(output.status.code(), Some(3));
    let report: Value = serde_json::from_slice(&output.stdout).expect("failure JSON");
    assert_eq!(report["status"], "failed");
    assert_eq!(report["daemon_ready"], false);
    assert_eq!(report["lease_verified"], false);
    assert!(report["workload_exit"].is_null());
    assert_eq!(report["cleanup_verified"], false);
}

#[test]
fn fail_open_zero_exit_has_no_managed_trace() {
    let sandbox = TempDir::new().expect("sandbox");
    let trace = sandbox.path().join("trace.json");
    let config = sandbox.path().join("config.toml");
    fs::write(&config, "[policy]\non_daemon_unavailable = 'run'\n").expect("config");
    let output = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--config"])
        .arg(config)
        .arg("--socket")
        .arg(sandbox.path().join("missing.sock"))
        .args(["--", tinycorgi_bin(), "--version"])
        .env_remove("TINYCORGI_LEASE")
        .env("TINYCORGI_BENCH_JOB_TRACE", &trace)
        .output()
        .expect("fail-open client");
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("fail-open"));
    assert!(!trace.exists());
}

#[cfg(target_os = "linux")]
#[test]
fn smoke_reports_lower_capability_without_user_bus() {
    let sandbox = TempDir::new().expect("sandbox");
    let output = doctor_command(sandbox.path())
        .args(["--smoke", "--json"])
        .env(
            "DBUS_SESSION_BUS_ADDRESS",
            format!("unix:path={}/missing", sandbox.path().display()),
        )
        .output()
        .expect("smoke without systemd");
    let report: Value = serde_json::from_slice(&output.stdout).expect("smoke JSON");
    assert!(output.status.success(), "{report}");
    assert_eq!(report["degraded"], true);
    assert_eq!(report["lease_verified"], true);
    assert_eq!(report["cleanup_verified"], true);
}
