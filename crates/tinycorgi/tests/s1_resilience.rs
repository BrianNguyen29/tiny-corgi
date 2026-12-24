//! Phase 1 `S1.1`/`S1.5` resilience integration tests:
//! - Daemon crash + executor auto-reconnect & `Reannounce` preserving locks and running jobs
//! - `S1.5` fault injection: `SIGKILL` daemon at 3s while 3 jobs run, restart at 4s (`0` interrupted)
//! - Missed heartbeats (> timeout) reaping full cgroup/process-group tree (`0` orphans)
//! - Startup Reconciliation Window queuing and unclaimed orphan scope reaping
//! - `SIGINT`/`SIGTERM` forwarding killing all contained descendants

#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tempfile::TempDir;

#[path = "support/timing.rs"]
mod timing;
use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_protocol::{
    ClientMsg, ContainmentHandle, DaemonMsg, Fingerprint, HostStatusSnapshot, IngressOrigin,
    LeaseId, LockKey, Priority,
};
use tokio::process::{Child, Command};

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

/// Fully scoped form of a `repo:` lock requested from this test's working directory (`S2.3`).
fn repo_lock(resource: &str) -> String {
    let cwd = std::env::current_dir().expect("test working directory");
    format!(
        "repo:{}:{resource}",
        tinycorgi_core::fingerprint::resolve_repo_id(&cwd)
    )
}

/// Reports whether the daemon holds this test's scoped `repo:build` lock.
fn holds_build_lock(snapshot: &HostStatusSnapshot) -> bool {
    snapshot
        .locks
        .iter()
        .any(|lock| lock.lock.as_str() == repo_lock("build"))
}

async fn start_daemon_with_env(sock: &Path, slice: &str, extra_env: &[(&str, &str)]) -> Child {
    start_daemon_with_policy(sock, slice, extra_env, "").await
}

async fn start_daemon_with_policy(
    sock: &Path,
    slice: &str,
    extra_env: &[(&str, &str)],
    policy: &str,
) -> Child {
    let mut cmd = Command::new(tinycorgi_bin());
    let config = sock.with_extension("toml");
    fs::write(&config, format!("[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n[policy]\nkill_grace_sec = 1\n{policy}\n[pressure]\nlinux_psi_memory_some_high = 100.0\nlinux_psi_memory_full_high = 100.0\n"))
        .expect("write test policy");
    cmd.args(["daemon", "--socket"])
        .arg(sock)
        .arg("--config")
        .arg(config)
        .kill_on_drop(true)
        .env("TINYCORGI_SLICE", slice)
        .env("TINYCORGI_DB", sock.with_extension("db"));
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn tinycorgi daemon");

    for _ in 0..240 {
        if sock.exists()
            && tinycorgi_core::ipc::unix::connect_verified(sock)
                .await
                .is_ok()
        {
            return child;
        }
        assert!(
            child.try_wait().expect("poll daemon").is_none(),
            "daemon exited before binding {}",
            sock.display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("daemon failed to bind socket {} within 6s", sock.display());
}

async fn query_status(sock: &Path) -> Option<HostStatusSnapshot> {
    let mut stream = tinycorgi_core::ipc::unix::connect_verified(sock)
        .await
        .ok()?;
    write_frame(
        &mut stream,
        &ClientMsg::QueryStatus {
            session_filter: None,
        },
    )
    .await
    .ok()?;
    match read_frame::<_, DaemonMsg>(&mut stream).await.ok()? {
        DaemonMsg::StatusSnapshot(snap) => Some(snap),
        _ => None,
    }
}

async fn shutdown_daemon(mut child: Child) {
    if let Some(pid) = child.id()
        && let Ok(raw) = i32::try_from(pid)
    {
        // SAFETY: sending SIGTERM to our test daemon child PID to trigger graceful shutdown.
        unsafe {
            libc::kill(raw, libc::SIGTERM);
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn wait_for_file(path: &Path, timeout_ms: u64) -> String {
    let steps = (timeout_ms / 25).max(1);
    for _ in 0..steps {
        if let Ok(content) = fs::read_to_string(path)
            && !content.trim().is_empty()
        {
            return content;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for non-empty file {}", path.display());
}

fn process_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    let proc_stat = PathBuf::from(format!("/proc/{pid}/stat"));
    if let Ok(raw) = fs::read_to_string(&proc_stat) {
        if let Some(state) = tinycorgi_core::platform::linux::parse_proc_stat_state(&raw) {
            return state != 'Z' && state != 'X';
        }
        return true;
    }
    // Fallback `kill(pid, 0)` in case `/proc` isn't available.
    // SAFETY: signal 0 probes existence only without signal delivery.
    unsafe { libc::kill(pid, 0) == 0 }
}

async fn wait_pid_dead(pid: i32, timeout_ms: u64) -> bool {
    let steps = (timeout_ms / 25).max(1);
    for _ in 0..steps {
        if !process_alive(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    !process_alive(pid)
}

#[tokio::test]
async fn daemon_crash_and_reannounce_preserves_running_jobs() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_s1_reannounce_{}", std::process::id());
    let started_file = tmp.path().join("job1.started");
    let allow_finish = tmp.path().join("job1.allow_finish");
    let finished_file = tmp.path().join("job1.finished");
    let job2_done = tmp.path().join("job2.done");

    let daemon_env = [
        ("TINYCORGI_HEARTBEAT_TIMEOUT_MS", "5000"),
        ("TINYCORGI_RECONCILE_WINDOW_MS", "4000"),
        ("TINYCORGI_ORPHAN_RECLAIM_MS", "8000"),
    ];
    let mut daemon1 = start_daemon_with_env(&sock, &slice, &daemon_env).await;

    let job1_script = format!(
        "echo started > '{}'; while [ ! -f '{}' ]; do sleep 0.05; done; echo done > '{}'",
        started_file.display(),
        allow_finish.display(),
        finished_file.display()
    );
    let mut job1 = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--lock", "repo:build", "--", "/bin/sh", "-c", &job1_script])
        .env("TINYCORGI_SLICE", &slice)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "100")
        .env_remove("TINYCORGI_LEASE")
        .spawn()
        .expect("spawn job1");

    wait_for_file(&started_file, 5000).await;

    // Confirm daemon1 tracks job1 & lock before crashing it.
    let snap1 = query_status(&sock).await.expect("status from daemon1");
    assert_eq!(snap1.running.len(), 1);
    assert!(holds_build_lock(&snap1));

    // Hard-kill daemon1 (SIGKILL) while job1 is running.
    daemon1.kill().await.expect("sigkill daemon1");
    let _ = daemon1.wait().await;
    assert!(
        job1.try_wait().expect("try_wait job1").is_none(),
        "job1 must keep running when daemon crashes"
    );

    // Start daemon2 on the same socket and slice.
    let daemon2 = start_daemon_with_env(&sock, &slice, &daemon_env).await;

    // Poll until job1 reconnects + Reannounces its lease and lock on daemon2.
    let mut restored = false;
    for _ in 0..80 {
        if let Some(snap2) = query_status(&sock).await
            && snap2.running.len() == 1
            && holds_build_lock(&snap2)
        {
            restored = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        restored,
        "daemon2 must restore job1 running lease and repo:build lock via Reannounce"
    );

    // Start job2 requesting the same lock: must queue behind reannounced job1!
    let job2_script = format!(
        "if [ ! -f '{}' ]; then exit 99; fi; echo second-ok > '{}'",
        finished_file.display(),
        job2_done.display()
    );
    let mut job2 = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--lock", "repo:build", "--", "/bin/sh", "-c", &job2_script])
        .env("TINYCORGI_SLICE", &slice)
        .env_remove("TINYCORGI_LEASE")
        .spawn()
        .expect("spawn job2");

    let mut saw_queued = false;
    for _ in 0..40 {
        if let Some(snap) = query_status(&sock).await
            && !snap.queued.is_empty()
        {
            saw_queued = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        saw_queued,
        "job2 requesting locked repo:build must queue behind reannounced job1"
    );
    assert!(
        job2.try_wait().expect("try_wait job2").is_none(),
        "job2 must remain queued until job1 finishes"
    );

    // Release job1 cleanly, then assert both finish with exit code 0 in order.
    fs::write(&allow_finish, "go").expect("write allow_finish");
    let st1 = tokio::time::timeout(Duration::from_secs(5), job1.wait())
        .await
        .expect("job1 exit")
        .expect("job1 wait");
    assert_eq!(st1.code(), Some(0));

    let st2 = tokio::time::timeout(Duration::from_secs(5), job2.wait())
        .await
        .expect("job2 exit")
        .expect("job2 wait");
    assert_eq!(st2.code(), Some(0));
    assert_eq!(wait_for_file(&job2_done, 2000).await.trim(), "second-ok");

    shutdown_daemon(daemon2).await;
}

#[tokio::test]
async fn lost_heartbeat_triggers_scope_reclaim() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_s1_hb_lost_{}", std::process::id());
    let pid_files =
        ["root.pid", "child.pid", "leaf.pid", "detached.pid"].map(|name| tmp.path().join(name));

    let daemon =
        start_daemon_with_env(&sock, &slice, &[("TINYCORGI_HEARTBEAT_TIMEOUT_MS", "500")]).await;

    let script = r#"
        set -e
        trap '' TERM
        echo $$ > "$1"
        /bin/sh -c 'sleep 15 & echo $! > "$1"; wait' nested "$3" &
        echo $! > "$2"
        setsid /bin/sh -c 'sleep 15 & echo $! > "$1"' detached "$4"
        wait
    "#;
    let mut client = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args([
            "--lock",
            "repo:hb_test",
            "--",
            "/bin/sh",
            "-c",
            script,
            "orphan-fixture",
        ])
        .args(&pid_files)
        .env("TINYCORGI_SLICE", &slice)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn managed job");

    let pids = read_orphan_fixture_pids(&pid_files).await;

    // Kill ONLY the client executor CLI so heartbeats cease immediately.
    client.kill().await.expect("sigkill executor client");
    let _ = client.wait().await;

    // A contender must not start during the first workload's TERM-resistant grace period.
    let probe = "for pid; do case $(ps -o stat= -p \"$pid\") in ''|Z*) ;; *) exit 97 ;; esac; done";
    let mut contender = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args([
            "--lock",
            "repo:hb_test",
            "--",
            "/bin/sh",
            "-c",
            probe,
            "lock-contender",
        ])
        .args(pids.iter().map(i32::to_string))
        .env("TINYCORGI_SLICE", &slice)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "100")
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn same-lock contender");
    let status = tokio::time::timeout(Duration::from_secs(6), contender.wait())
        .await
        .expect("contender completes after reclaim")
        .expect("contender exit status");
    assert_eq!(
        status.code(),
        Some(0),
        "same-lock workload ran before the old containment was empty"
    );

    let mut cleared = false;
    for _ in 0..80 {
        if let Some(snap) = query_status(&sock).await
            && snap.running.is_empty()
            && snap.locks.is_empty()
        {
            cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        cleared,
        "daemon must release lease and lock after missed heartbeat timeout"
    );
    for pid in pids {
        assert!(
            wait_pid_dead(pid, 3000).await,
            "workload PID {pid} must be reaped (0 orphan)"
        );
    }

    shutdown_daemon(daemon).await;
}

async fn read_orphan_fixture_pids(files: &[PathBuf; 4]) -> [i32; 4] {
    let mut pids = [0; 4];
    for (file, pid) in files.iter().zip(&mut pids) {
        *pid = wait_for_file(file, 5000)
            .await
            .trim()
            .parse()
            .expect("valid fixture PID");
        assert!(
            process_alive(*pid),
            "fixture PID {pid} must be alive before fault injection"
        );
    }
    let session = |pid| {
        let raw = fs::read_to_string(format!("/proc/{pid}/stat")).expect("fixture process stat");
        raw.rsplit_once(") ")
            .expect("stat fields")
            .1
            .split_whitespace()
            .nth(3)
            .expect("session ID field")
            .parse::<i32>()
            .expect("numeric session ID")
    };
    assert_ne!(
        session(pids[0]),
        session(pids[3]),
        "detached descendant has its own session"
    );
    pids
}

async fn send_dummy_lease_request(stream: &mut tokio::net::UnixStream, worktree: &Path) {
    write_frame(
        stream,
        &ClientMsg::LeaseRequest {
            fingerprint: Fingerprint {
                repo_id: "r1".to_string(),
                runner: "generic".to_string(),
                subcommand: "exec".to_string(),
                normalized_target: "default".to_string(),
            },
            session_id: "s1_reconcile_waiter".to_string(),
            worktree_path: worktree.to_string_lossy().into_owned(),
            git_tree_hash: None,
            raw_command: vec!["true".to_string()],
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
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
    .expect("send queued lease request");
}

#[tokio::test]
async fn startup_reconciliation_reaps_unclaimed_orphan_scope() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_s1_reconcile_{}", std::process::id());
    let orphan_pid_file = tmp.path().join("orphan.pid");
    let orphan_grand_file = tmp.path().join("orphan_grand.pid");

    let mut daemon1 = start_daemon_with_env(&sock, &slice, &[]).await;
    let script = format!(
        "echo $$ > '{}'; sleep 30 & echo $! > '{}'; wait",
        orphan_pid_file.display(),
        orphan_grand_file.display()
    );
    let mut client1 = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--", "/bin/sh", "-c", &script])
        .env("TINYCORGI_SLICE", &slice)
        .env_remove("TINYCORGI_LEASE")
        .spawn()
        .expect("spawn client1");

    let orphan_root_pid: i32 = wait_for_file(&orphan_pid_file, 5000)
        .await
        .trim()
        .parse()
        .expect("valid orphan root pid");
    let orphan_grand_pid: i32 = wait_for_file(&orphan_grand_file, 5000)
        .await
        .trim()
        .parse()
        .expect("valid orphan grand pid");

    // Crash BOTH daemon1 and client1 so no client exists to Reannounce the live scope.
    daemon1.kill().await.expect("sigkill daemon1");
    let _ = daemon1.wait().await;
    client1.kill().await.expect("sigkill client1");
    let _ = client1.wait().await;
    assert!(
        process_alive(orphan_root_pid),
        "orphan workload should still be alive before daemon2 reconciles"
    );

    let daemon2 = start_daemon_with_env(
        &sock,
        &slice,
        &[
            ("TINYCORGI_RECONCILE_WINDOW_MS", "500"),
            ("TINYCORGI_ORPHAN_RECLAIM_MS", "700"),
        ],
    )
    .await;

    // Submit a new LeaseRequest immediately during the reconciliation window.
    let mut stream = tinycorgi_core::ipc::unix::connect_verified(&sock)
        .await
        .expect("connect to daemon2");
    send_dummy_lease_request(&mut stream, tmp.path()).await;

    let mut saw_reconcile_queue = false;
    let mut got_granted = false;
    for _ in 0..40 {
        match read_frame::<_, DaemonMsg>(&mut stream)
            .await
            .expect("read msg during reconciliation")
        {
            DaemonMsg::Queued { reason, .. } => {
                if reason.contains("reconciling") {
                    saw_reconcile_queue = true;
                }
            }
            DaemonMsg::Granted { .. } => {
                got_granted = true;
                break;
            }
            other => panic!("unexpected msg during reconciliation: {other:?}"),
        }
    }
    assert!(
        saw_reconcile_queue && got_granted,
        "expected Queued(reconciling) then Granted after reconciliation window (queued={saw_reconcile_queue}, granted={got_granted})"
    );

    // Unclaimed orphan scope must be reaped after TINYCORGI_ORPHAN_RECLAIM_MS=700ms.
    assert!(
        wait_pid_dead(orphan_root_pid, 3000).await,
        "unclaimed orphan root PID {orphan_root_pid} must be reaped after orphan reclaim window"
    );
    assert!(
        wait_pid_dead(orphan_grand_pid, 3000).await,
        "unclaimed orphan grandchild PID {orphan_grand_pid} must be reaped"
    );

    shutdown_daemon(daemon2).await;
}

#[tokio::test]
async fn signal_forwarding_terminates_contained_descendants() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_s1_sigfwd_{}", std::process::id());
    let grand_pid_file = tmp.path().join("grand.pid");

    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;

    let script = format!("sleep 30 & echo $! > '{}'; wait", grand_pid_file.display());
    let mut cli = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--", "/bin/sh", "-c", &script])
        .env("TINYCORGI_SLICE", &slice)
        .env_remove("TINYCORGI_LEASE")
        .spawn()
        .expect("spawn managed cli");

    let grand_pid: i32 = wait_for_file(&grand_pid_file, 5000)
        .await
        .trim()
        .parse()
        .expect("valid grand pid");
    assert!(process_alive(grand_pid));

    let cli_pid = i32::try_from(cli.id().expect("cli pid")).expect("cli pid i32");
    // A fixture may write its marker before the shim reaches its signal select loop.
    tokio::time::timeout(Duration::from_secs(2), async {
        let path = format!("/proc/{cli_pid}/status");
        loop {
            let status = fs::read_to_string(&path).expect("read live shim status");
            let caught = status
                .lines()
                .find_map(|line| line.strip_prefix("SigCgt:"))
                .and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok());
            if caught.is_some_and(|mask| mask & (1 << (libc::SIGTERM - 1)) != 0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("shim registers its SIGTERM handler");
    // SAFETY: sends SIGTERM to our test CLI child to verify executor signal forwarding.
    unsafe {
        libc::kill(cli_pid, libc::SIGTERM);
    }

    let status = tokio::time::timeout(Duration::from_secs(5), cli.wait())
        .await
        .expect("cli should exit after SIGTERM forwarding")
        .expect("wait cli");
    assert!(
        status.code().is_some(),
        "shim should forward SIGTERM and report a workload exit, got {status}"
    );

    assert!(
        wait_pid_dead(grand_pid, 3000).await,
        "grandchild PID {grand_pid} must die when tinycorgi run receives SIGTERM"
    );

    // Daemon status must also clear after forwarded termination.
    let mut cleared = false;
    for _ in 0..40 {
        if let Some(snap) = query_status(&sock).await
            && snap.running.is_empty()
        {
            cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        cleared,
        "daemon running list must clear after signal forwarding"
    );

    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn cancel_remote_job_terminates_tree_cleanly() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let ready = tmp.path().join("ready");
    let slice = format!("tinycorgi_cancel_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    let session = "cancel_tree_owner_α";
    let mut job = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args([
            "--lock",
            "host:cancel_tree_test",
            "--",
            "/bin/sh",
            "-c",
            "sleep 30 & printf '%s %s %s\\n' \"$TINYCORGI_LEASE\" \"$$\" \"$!\" > \"$1\"; wait",
            "fixture",
        ])
        .arg(&ready)
        .env("TINYCORGI_SESSION", session)
        .env("TINYCORGI_SESSION_ID", "legacy_session")
        .env("TINYCORGI_SLICE", &slice)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn managed job");

    let payload = wait_for_file(&ready, 5000).await;
    let fields: Vec<_> = payload.split_whitespace().collect();
    let [lease, root, descendant] = fields.as_slice() else {
        panic!("missing lease or process IDs: {payload}");
    };
    let root = root.parse().expect("root PID");
    let descendant = descendant.parse().expect("descendant PID");
    assert!(process_alive(root) && process_alive(descendant));

    for (requester, expected) in [("different_session", false), (session, true)] {
        let response = Command::new(tinycorgi_bin())
            .args(["status", "--session", "--json", "--socket"])
            .arg(&sock)
            .env("TINYCORGI_SESSION", requester)
            .output()
            .await
            .expect("session status");
        assert!(response.status.success());
        let scoped: HostStatusSnapshot =
            serde_json::from_slice(&response.stdout).expect("status JSON");
        assert_eq!(scoped.running.len(), usize::from(expected));
        assert_eq!(scoped.locks.len(), usize::from(expected));
        let verification = Command::new(tinycorgi_bin())
            .args(["agent", "verify", "custom", "--json", "--socket"])
            .arg(&sock)
            .env("TINYCORGI_SESSION", requester)
            .output()
            .await
            .expect("session verification");
        assert_eq!(verification.status.success(), expected);
        let evidence: serde_json::Value =
            serde_json::from_slice(&verification.stdout).expect("verification JSON");
        assert_eq!(evidence["session_verified"], expected);
        assert_eq!(evidence["leases"][0].as_str(), expected.then_some(*lease));
        if expected {
            assert_eq!(scoped.running[0].lease_id.as_str(), *lease);
            assert_eq!(scoped.running[0].session_id.as_str(), session);
        }
        let result = Command::new(tinycorgi_bin())
            .args(["cancel", lease, "--socket"])
            .arg(&sock)
            .env("TINYCORGI_SESSION", requester)
            .kill_on_drop(true)
            .output()
            .await
            .expect("cancel request");
        assert_eq!(
            result.status.success(),
            expected,
            "{}",
            String::from_utf8_lossy(&result.stderr),
        );
    }

    let status = tokio::time::timeout(Duration::from_secs(8), job.wait())
        .await
        .expect("cancelled job finishes")
        .expect("get job status");
    assert!(!status.success());
    assert!(wait_pid_dead(root, 3000).await);
    assert!(wait_pid_dead(descendant, 3000).await);
    let status = query_status(&sock)
        .await
        .expect("status after cancellation");
    assert!(status.running.is_empty() && status.locks.is_empty());
    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn successful_root_exit_reaps_surviving_descendants_before_returning() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let pid_file = tmp.path().join("descendant.pid");
    let slice = format!("tinycorgi_finish_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(tinycorgi_bin())
            .args(["run", "--no-autostart", "--socket"])
            .arg(&sock)
            .args([
                "--lock",
                "repo:finish",
                "--",
                "/bin/sh",
                "-c",
                "sleep 8 </dev/null >/dev/null 2>&1 & echo $! > \"$1\"; exit 0",
                "fixture",
            ])
            .arg(&pid_file)
            .env("TINYCORGI_SLICE", &slice)
            .env_remove("TINYCORGI_LEASE")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("client exits promptly")
    .expect("client output");
    assert_eq!(
        output.status.code(),
        Some(0),
        "root exit code must survive cleanup"
    );
    let pid = wait_for_file(&pid_file, 1000)
        .await
        .trim()
        .parse()
        .expect("descendant PID");
    assert!(
        !process_alive(pid),
        "descendant {pid} still runs after root exit"
    );
    let locks = query_status(&sock).await.expect("status").locks;
    assert_eq!(locks.len(), 0, "locks remain after cleanup: {locks:?}");
    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn missing_initial_lease_reply_fails_open_with_original_exit_code() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("silent.sock");
    let listener = tinycorgi_core::ipc::unix::bind_listener(&sock).expect("test socket");
    let mut command = Command::new(tinycorgi_bin());
    command
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--", "/bin/sh", "-c", "exit 37"])
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true);
    let mut child = tokio::spawn(async move { command.output().await.expect("client output") });
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .expect("client connects")
        .expect("test accept");
    assert!(matches!(
        read_frame::<_, ClientMsg>(&mut stream)
            .await
            .expect("request"),
        ClientMsg::LeaseRequest { .. }
    ));
    let output = tokio::time::timeout(Duration::from_secs(3), &mut child)
        .await
        .expect("client times out and runs the command")
        .expect("client task");
    assert_eq!(output.status.code(), Some(37));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unmanaged fail-open"));
}

#[tokio::test]
async fn stalled_daemon_does_not_hold_the_original_exit_code() {
    let tmp = timing::timing_tempdir().expect("timing fixture directory");
    let sock = tmp.path().join("daemon.sock");
    let started = tmp.path().join("started");
    let finish = tmp.path().join("finish");
    let slice = format!("tinycorgi_stalled_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    let mut client = Command::new(tinycorgi_bin());
    client.args(["run", "--no-autostart", "--socket"]).arg(&sock)
        .args(["--", "/bin/sh", "-c",
            "echo ready > \"$1\"; for unused in $(seq 1 80); do [ ! -f \"$2\" ] || exit 37; sleep .1; done; exit 98", "fixture"])
        .arg(&started).arg(&finish)
        .env("TINYCORGI_SLICE", &slice)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "50")
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true);
    let mut client = client.spawn().expect("spawn client");
    wait_for_file(&started, 3500).await;
    let daemon_pid = i32::try_from(daemon.id().expect("daemon PID")).expect("PID fits i32");
    // SAFETY: this PID belongs to our own daemon child, which has not been reaped.
    assert_eq!(
        unsafe { libc::kill(daemon_pid, libc::SIGSTOP) },
        0,
        "stop test daemon"
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    fs::write(finish, "go").expect("allow workload to finish");
    // Leave room for containment cleanup and the bounded report attempt while the daemon is stopped.
    let result = tokio::time::timeout(Duration::from_secs(6), client.wait()).await;
    // SAFETY: resumes the same stopped daemon child.
    assert_eq!(
        unsafe { libc::kill(daemon_pid, libc::SIGCONT) },
        0,
        "resume test daemon"
    );
    shutdown_daemon(daemon).await;
    assert_eq!(
        result
            .expect("client cannot wait indefinitely for a report")
            .expect("client exit status")
            .code(),
        Some(37)
    );
}

async fn request_fixture_lease(
    sock: &Path,
    fp: &Fingerprint,
    worktree: &Path,
    locks: Vec<LockKey>,
) -> (tokio::net::UnixStream, LeaseId, u64) {
    let mut stream = tinycorgi_core::ipc::unix::connect_verified(sock)
        .await
        .expect("connect to daemon");
    write_frame(
        &mut stream,
        &ClientMsg::LeaseRequest {
            fingerprint: fp.clone(),
            session_id: "s1_store_test".to_string(),
            worktree_path: worktree.to_string_lossy().into_owned(),
            git_tree_hash: None,
            raw_command: vec!["cargo".to_string(), "test".to_string()],
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_mb_hint: None,
            deadline_sec: None,
            locks,
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            client_start_time: tinycorgi_core::platform::process_start_time(std::process::id())
                .expect("fixture owns the lease"),
            retried: false,
        },
    )
    .await
    .expect("send LeaseRequest");

    let (lease_id, reservation_mb) = loop {
        match read_frame::<_, DaemonMsg>(&mut stream)
            .await
            .expect("read lease decision")
        {
            DaemonMsg::Granted {
                lease_id,
                reservation_mb,
                ..
            } => break (lease_id, reservation_mb),
            DaemonMsg::Queued { .. } => {}
            other => panic!("unexpected lease msg: {other:?}"),
        }
    };

    (stream, lease_id, reservation_mb)
}

fn fixture_report(lease_id: LeaseId, peak_mb: Option<u64>) -> ClientMsg {
    ClientMsg::Report {
        lease_id,
        duration_ms: 150,
        exit_code: Some(0),
        signal: None,
        peak_mb,
        cgroup_peak_mb: None,
        cpu_usage_usec: None,
        reclaim_confirmed: None,
        launch_failed: false,
        client_cancelled: false,
        deadline_cpu: None,
        verified_git_tree_hash: None,
        cgroup_oom_kills: 0,
        cgroup_memory_high_events: 0,
        win32_job_memory_limit_hit: false,
        matched_log_patterns: Vec::new(),
        stderr_tail: String::new(),
        stdout_tail: String::new(),
    }
}

async fn run_synthetic_lease_sample(
    sock: &Path,
    fp: &Fingerprint,
    worktree: &Path,
    peak_mb: Option<u64>,
) -> u64 {
    let (mut stream, lease_id, reservation_mb) =
        request_fixture_lease(sock, fp, worktree, Vec::new()).await;
    // This fixture records telemetry only. The maximum Linux PID is below i32::MAX.
    write_frame(
        &mut stream,
        &ClientMsg::Attached {
            lease_id: lease_id.clone(),
            handle: ContainmentHandle::ProcessGroup {
                pgid: i32::MAX as u32,
                root_pid: i32::MAX as u32,
                start_time_ticks: 1,
            },
        },
    )
    .await
    .expect("mark the fixture containment empty");
    write_frame(&mut stream, &fixture_report(lease_id, peak_mb))
        .await
        .expect("send Report");

    let diag = read_frame::<_, DaemonMsg>(&mut stream)
        .await
        .expect("read DiagnosisResult");
    assert!(matches!(diag, DaemonMsg::DiagnosisResult { .. }));
    reservation_mb
}

#[tokio::test]
async fn report_without_attachment_retains_lock_until_tree_is_reaped() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_lost_attach_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    let fp = Fingerprint {
        repo_id: "lost_attach".into(),
        runner: "generic".into(),
        subcommand: "exec".into(),
        normalized_target: "default".into(),
    };
    let lock = LockKey::try_new("repo:lost_attach").expect("lock");
    let (mut reporting, lease_id, _) =
        request_fixture_lease(&sock, &fp, tmp.path(), vec![lock]).await;
    let pid_file = tmp.path().join("descendant.pid");
    let release = tmp.path().join("release-root");
    let mut root = Command::new("/bin/sh")
        .args(["-c", "sleep 20 </dev/null >/dev/null 2>&1 & echo $! > \"$1\"; while [ ! -e \"$2\" ]; do sleep .02; done", "fixture"])
        .arg(&pid_file).arg(&release).process_group(0).kill_on_drop(true)
        .spawn().expect("spawn fixture group");
    let root_pid = root.id().expect("root PID");
    let start_time_ticks =
        tinycorgi_core::platform::process_start_time(root_pid).expect("fixture root is live");
    let descendant = wait_for_file(&pid_file, 1000)
        .await
        .trim()
        .parse()
        .expect("descendant PID");
    fs::write(&release, "go").expect("release root");
    assert!(root.wait().await.expect("root exit").success());
    assert!(process_alive(descendant));

    write_frame(&mut reporting, &fixture_report(lease_id.clone(), None))
        .await
        .expect("send completion before attachment");
    assert!(
        tokio::time::timeout(
            Duration::from_millis(200),
            read_frame::<_, DaemonMsg>(&mut reporting)
        )
        .await
        .is_err(),
        "report alone must not release the lease"
    );
    assert_eq!(
        query_status(&sock).await.expect("status").locks[0].lease_id,
        lease_id
    );
    assert!(process_alive(descendant));

    let mut attaching = tinycorgi_core::ipc::unix::connect_verified(&sock)
        .await
        .expect("attach connection");
    write_frame(
        &mut attaching,
        &ClientMsg::Attached {
            lease_id,
            handle: ContainmentHandle::ProcessGroup {
                pgid: root_pid,
                root_pid,
                start_time_ticks,
            },
        },
    )
    .await
    .expect("deliver attachment");
    let diagnosis = tokio::time::timeout(
        Duration::from_secs(3),
        read_frame::<_, DaemonMsg>(&mut reporting),
    )
    .await
    .expect("completion after cleanup")
    .expect("diagnosis");
    assert!(matches!(diagnosis, DaemonMsg::DiagnosisResult { .. }));
    assert!(!process_alive(descendant));
    let locks = query_status(&sock).await.expect("final status").locks;
    assert_eq!(locks.len(), 0, "locks remain after cleanup: {locks:?}");
    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn estimator_loads_historical_p90_across_daemon_restart() {
    let tmp = TempDir::new().expect("tempdir");
    let sock1 = tmp.path().join("daemon1.sock");
    let sock2 = tmp.path().join("daemon2.sock");
    let db_path = tmp.path().join("store/state.db");
    let slice = format!("tinycorgi_s1_store_{}", std::process::id());
    let db_str = db_path.to_string_lossy().into_owned();

    let fp = Fingerprint {
        repo_id: "repo_store_restart".to_string(),
        runner: "cargo".to_string(),
        subcommand: "test".to_string(),
        normalized_target: "unit".to_string(),
    };

    // Start daemon #1 with empty DB: first request must use cargo W=1 cold-start prior (~1080 MB).
    let daemon1 = start_daemon_with_env(&sock1, &slice, &[("TINYCORGI_DB", &db_str)]).await;
    let res1 = run_synthetic_lease_sample(&sock1, &fp, tmp.path(), Some(120)).await;
    assert!(
        res1 >= 1000,
        "expected cargo W=1 cold-start prior >= 1000 MB, got {res1} MB"
    );
    let _ = run_synthetic_lease_sample(&sock1, &fp, tmp.path(), Some(115)).await;
    let _ = run_synthetic_lease_sample(&sock1, &fp, tmp.path(), Some(125)).await;
    shutdown_daemon(daemon1).await;

    // Start daemon #2 pointing at the exact same SQLite WAL DB: must preload empirical p90!
    let daemon2 = start_daemon_with_env(&sock2, &slice, &[("TINYCORGI_DB", &db_str)]).await;
    let res_restarted = run_synthetic_lease_sample(&sock2, &fp, tmp.path(), Some(120)).await;
    assert!(
        res_restarted < 300,
        "expected daemon2 to load historical ~120 MB p90 (< 300 MB reservation), got {res_restarted} MB"
    );
    shutdown_daemon(daemon2).await;

    // Verify stored diagnostics and history remain readable in SQLite after restart cycle.
    let store = tinycorgi_core::store::HistoryStore::open_or_recover(&db_path)
        .expect("reopen history store")
        .store;
    let samples = store
        .load_samples_for_fingerprint(&fp, 100)
        .expect("load stored samples");
    assert_eq!(samples.len(), 4);
    let latest_diag = store
        .get_latest_diagnosis()
        .expect("query latest diag")
        .expect("persisted diagnosis exists");
    assert_eq!(
        latest_diag.classification,
        tinycorgi_protocol::OutcomeClass::Passed
    );
}

#[tokio::test]
async fn bench_job_trace_records_completed_success_and_failure_jobs() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_bench_trace_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;

    for (name, script, expected_exit) in [("success", "exit 0", 0), ("failure", "exit 3", 3)] {
        let trace_path = tmp.path().join(format!("{name}.trace.json"));
        let lock = format!("repo:bench_trace_{name}");
        let status = tokio::time::timeout(
            Duration::from_secs(60),
            Command::new(tinycorgi_bin())
                .args(["run", "--no-autostart", "--socket"])
                .arg(&sock)
                .args(["--lock", &lock, "--"])
                .args(["/bin/sh", "-c", script])
                .env("TINYCORGI_SLICE", &slice)
                .env("TINYCORGI_BENCH_JOB_TRACE", &trace_path)
                .env_remove("TINYCORGI_LEASE")
                .status(),
        )
        .await
        .unwrap_or_else(|_| panic!("{name} job was not admitted within 60s"))
        .expect("run managed job");
        assert_eq!(
            status.code(),
            Some(expected_exit),
            "{name} job must preserve its original exit code"
        );

        let raw = fs::read_to_string(&trace_path)
            .unwrap_or_else(|error| panic!("{name} trace file missing: {error}"));
        let trace: serde_json::Value =
            serde_json::from_str(&raw).expect("trace must be one JSON object");
        let offsets: Vec<u64> = [
            "request_ms",
            "grant_ms",
            "workload_started_ms",
            "workload_exited_ms",
            "client_finished_ms",
        ]
        .iter()
        .map(|key| {
            trace[*key]
                .as_u64()
                .unwrap_or_else(|| panic!("{name} trace missing {key}: {trace}"))
        })
        .collect();
        assert!(
            offsets.windows(2).all(|pair| pair[0] <= pair[1]),
            "{name} trace offsets must be monotonic from one origin: {offsets:?}"
        );
        assert!(
            trace["allocated_workers"]
                .as_u64()
                .is_some_and(|workers| workers >= 1),
            "{name} trace must record granted workers: {trace}"
        );
        assert!(
            trace["lease_id"]
                .as_str()
                .is_some_and(|lease_id| !lease_id.is_empty()),
            "{name} trace must record the granted lease id: {trace}"
        );
        assert!(
            trace["queue_reasons"].as_array().is_some(),
            "{name} trace must record queue reasons as an array: {trace}"
        );
        assert!(
            trace["memory_high_events"].is_u64() && trace["oom_kills"].is_u64(),
            "{name} trace must record kernel counters: {trace}"
        );
        assert_eq!(
            trace["exit_code"].as_i64(),
            Some(i64::from(expected_exit)),
            "{name} trace exit code must match the process exit code"
        );
    }

    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn bench_job_trace_records_queue_reason_for_queued_job() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_bench_trace_queue_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    let ready = tmp.path().join("holder.ready");
    let release = tmp.path().join("holder.release");
    let lock = "repo:bench_trace_queue";

    let holder_script = format!(
        "echo started > '{}'; while [ ! -f '{}' ]; do sleep 0.02; done",
        ready.display(),
        release.display()
    );
    let mut holder = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--lock", lock, "--", "/bin/sh", "-c", &holder_script])
        .env("TINYCORGI_SLICE", &slice)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn lock holder");
    wait_for_file(&ready, 5000).await;

    let waiter_trace = tmp.path().join("waiter.trace.json");
    let mut waiter = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--lock", lock, "--", "/bin/sh", "-c", "exit 0"])
        .env("TINYCORGI_SLICE", &slice)
        .env("TINYCORGI_BENCH_JOB_TRACE", &waiter_trace)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn queued waiter");

    let mut saw_queued = false;
    for _ in 0..160 {
        let snapshot = tokio::time::timeout(Duration::from_millis(250), query_status(&sock))
            .await
            .ok()
            .flatten();
        if snapshot.is_some_and(|status| !status.queued.is_empty()) {
            saw_queued = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    fs::write(&release, "go").expect("release holder lock");
    assert!(saw_queued, "waiter must reach the daemon queue");

    let holder_status = tokio::time::timeout(Duration::from_secs(5), holder.wait())
        .await
        .expect("holder exit")
        .expect("holder wait");
    assert_eq!(holder_status.code(), Some(0));
    let waiter_status = tokio::time::timeout(Duration::from_secs(5), waiter.wait())
        .await
        .expect("waiter exit")
        .expect("waiter wait");
    assert_eq!(waiter_status.code(), Some(0));

    let raw = fs::read_to_string(&waiter_trace).expect("waiter trace file");
    let trace: serde_json::Value = serde_json::from_str(&raw).expect("valid waiter trace json");
    let reasons = trace["queue_reasons"]
        .as_array()
        .expect("queue_reasons must be an array");
    assert!(
        !reasons.is_empty(),
        "queued waiter must record at least one queue reason: {trace}"
    );
    assert!(
        reasons
            .iter()
            .all(|reason| reason.as_str().is_some_and(|text| !text.is_empty())),
        "queue reasons must be non-empty strings: {trace}"
    );
    let request_ms = trace["request_ms"].as_u64().expect("request_ms");
    let grant_ms = trace["grant_ms"].as_u64().expect("grant_ms");
    assert!(
        grant_ms > request_ms,
        "queued waiter must record the real queue wait: {trace}"
    );

    shutdown_daemon(daemon).await;
}

/// Waits until `path` holds exactly `expected` (trimmed), or panics after `timeout_ms`.
async fn wait_for_file_content(path: &Path, expected: &str, timeout_ms: u64) {
    let steps = (timeout_ms / 25).max(1);
    for _ in 0..steps {
        if let Ok(content) = fs::read_to_string(path)
            && content.trim() == expected
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let seen = fs::read_to_string(path).unwrap_or_default();
    panic!(
        "timed out waiting for {} to contain {expected:?} (saw {:?})",
        path.display(),
        seen.trim()
    );
}

fn spawn_fixture_job(
    sock: &Path,
    slice: &str,
    idx: u32,
    sleep_secs: &str,
    started_file: &Path,
    done_file: &Path,
) -> Child {
    let script = format!(
        "printf 'started %s\\n' \"$S15_SLEEP\" > '{}'; sleep \"$S15_SLEEP\"; printf 'done %s\\n' \"$S15_SLEEP\" > '{}'",
        started_file.display(),
        done_file.display()
    );
    Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(sock)
        .args([
            "--lock",
            &format!("repo:s15r_job_{idx}"),
            "--",
            "/bin/sh",
            "-c",
            &script,
        ])
        .env("TINYCORGI_SESSION_ID", format!("s15_restart_{idx}"))
        .env("TINYCORGI_SLICE", slice)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "100")
        .env("S15_SLEEP", sleep_secs)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|error| panic!("spawn fixture job{idx}: {error}"))
}

/// Warms each fixture fingerprint with a zero-length run (same argv, so the same fingerprint) and
/// then spawns the real ~10s run, keeping all three jobs admissible concurrently: a cold-start
/// request would instead serialize behind the single warm-up probe slot.
async fn warm_and_spawn_three_jobs(
    sock: &Path,
    slice: &str,
    tmp: &Path,
) -> (Vec<(Child, PathBuf)>, Vec<PathBuf>) {
    let markers = (1..=3)
        .map(|idx| {
            (
                idx,
                tmp.join(format!("job{idx}.started")),
                tmp.join(format!("job{idx}.done")),
            )
        })
        .collect::<Vec<_>>();
    for (idx, started, done) in &markers {
        let mut warm = spawn_fixture_job(sock, slice, *idx, "0", started, done);
        let warm_status = tokio::time::timeout(Duration::from_secs(15), warm.wait())
            .await
            .unwrap_or_else(|_| panic!("warm-up run for job{idx} timed out"))
            .expect("wait warm-up run");
        assert_eq!(warm_status.code(), Some(0), "warm-up run for job{idx}");
    }
    markers
        .into_iter()
        .map(|(idx, started, done)| {
            let child = spawn_fixture_job(sock, slice, idx, "10", &started, &done);
            ((child, done), started)
        })
        .unzip()
}

/// Polls until three leases are tracked, optionally requiring an exact set of lease IDs.
async fn wait_for_tracked_leases(
    sock: &Path,
    expected: Option<&BTreeSet<LeaseId>>,
) -> HostStatusSnapshot {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(snapshot) = query_status(sock).await
                && snapshot.running.len() == 3
                && expected.is_none_or(|ids| {
                    snapshot
                        .running
                        .iter()
                        .all(|job| ids.contains(&job.lease_id))
                })
            {
                return snapshot;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for three tracked leases with IDs {expected:?}"))
}

fn assert_jobs_still_running(jobs: &mut [(Child, PathBuf)], context: &str) {
    for (idx, (job, _)) in jobs.iter_mut().enumerate() {
        assert!(
            job.try_wait().expect("poll fixture job").is_none(),
            "job{} must still be running {context}",
            idx + 1
        );
    }
}

#[tokio::test]
async fn impossible_cli_request_reports_the_budget_without_launching() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("budget.sock");
    let slice = format!("tinycorgi_budget_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(tinycorgi_bin())
            .args(["run", "--no-autostart", "--socket"])
            .arg(&sock)
            .args(["--", "cargo", "build", "-j", "1000000"])
            .env_remove("TINYCORGI_LEASE")
            .current_dir(tmp.path())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("request must not wait for drain")
    .expect("CLI");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(78), "{stderr}");
    let id = stderr
        .lines()
        .find_map(|line| line.strip_prefix("[tinycorgi] diagnosis job="))
        .expect("rejection prints diagnostic ID");
    let result = Command::new(tinycorgi_bin())
        .args(["explain", id, "--json", "--db"])
        .arg(sock.with_extension("db"))
        .output()
        .await
        .expect("explain budget");
    let json: serde_json::Value = serde_json::from_slice(&result.stdout).expect("budget diagnosis");
    assert_eq!(json["classification"], "InfraError");
    let evidence = &json["evidence"][0];
    assert_eq!(evidence["kind"], "InfeasibleMemory");
    let budget = &evidence["budget"];
    assert!(
        budget["needed_mb"].as_u64().expect("need")
            > budget["ceiling_mb"].as_u64().expect("ceiling")
    );
    assert_eq!(json["execution"]["allocated_workers"], 0);
    assert_eq!(json["execution"]["explicit_workers"], 1_000_000);
    assert_eq!(
        json["recommended_action"]["suggested_workers"],
        budget["suggested_workers"]
    );
    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn rejected_shim_explains_expired_admission_without_starting_a_job() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = TempDir::new().expect("tempdir");
    let root = tmp.path();
    let sock = root.join("queue.sock");
    let slice = format!("tinycorgi_reject_{}", std::process::id());
    let daemon = start_daemon_with_policy(&sock, &slice, &[], "agent_max_queue_wait_sec = 5").await;
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(root)
            .status()
            .await
            .expect("git init")
            .success()
    );
    fs::write(root.join(".tinycorgi.toml"), "schema_version = 1\n[[profile]]\nname = 'wait-for-build'\nrunner = 'cargo'\nlocks = ['host:fixture:admission']\n").expect("repo profile");
    let bin = root.join("bin");
    let shims = root.join("shims");
    fs::create_dir(&bin).expect("create real runner directory");
    let cargo = bin.join("cargo");
    fs::write(&cargo, "#!/bin/sh\nprintf started > contender\n").expect("write fake Cargo");
    fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).expect("chmod fake Cargo");
    assert!(
        Command::new(tinycorgi_bin())
            .args(["shim", "install", "--dir"])
            .arg(&shims)
            .output()
            .await
            .expect("install shim")
            .status
            .success()
    );

    let mut holder = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args([
            "--lock",
            "host:fixture:admission",
            "--",
            "/bin/sh",
            "-c",
            "printf %s \"$TINYCORGI_LEASE\" > holder; exec sleep 15",
        ])
        .current_dir(root)
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("start lock holder");
    let lease_id = wait_for_file(&root.join("holder"), 7_000).await;
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        Command::new(shims.join("cargo"))
            .arg("test")
            .env(
                "PATH",
                std::env::join_paths([shims.as_path(), bin.as_path(), Path::new("/usr/bin")])
                    .expect("PATH"),
            )
            .env("TINYCORGI_SOCKET", &sock)
            .env("XDG_CONFIG_HOME", root)
            .env_remove("TINYCORGI_SHIM_DEPTH")
            .env("TINYCORGI_SESSION_ID", "admission_contender")
            .env_remove("TINYCORGI_LEASE")
            .current_dir(root)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("shim rejected within deadline")
    .expect("shim output");
    assert_eq!(output.status.code(), Some(75));
    assert_eq!(output.stdout, b"");
    assert!(!root.join("contender").exists());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("lock 'host:fixture:admission' held"),
        "{stderr}"
    );
    let id = stderr
        .lines()
        .find_map(|line| line.strip_prefix("[tinycorgi] diagnosis job="))
        .expect("rejection prints diagnostic ID");
    assert_admission_diagnosis(&sock, id).await;
    let live = query_status(&sock).await.expect("status after rejection");
    assert_eq!(live.running.len(), 1);
    assert_eq!(live.locks.len(), 1);
    assert_eq!(live.locks[0].lease_id.as_str(), lease_id);
    let _ = holder.kill().await;
    shutdown_daemon(daemon).await;
}

async fn assert_admission_diagnosis(sock: &Path, id: &str) {
    assert!(id.starts_with("ta_"));
    let result = Command::new(tinycorgi_bin())
        .args(["explain", id, "--json", "--db"])
        .arg(sock.with_extension("db"))
        .output()
        .await
        .expect("explain admission");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let json: serde_json::Value = serde_json::from_slice(&result.stdout).expect("diagnosis schema");
    assert_eq!(json["job_id"], id);
    assert_eq!(json["classification"], "Timeout");
    assert_eq!(json["execution"]["allocated_workers"], 0);
    assert_eq!(json["execution"]["reservation_mb"], 0);
    assert!(json["execution"]["exit_code"].is_null());
    assert_eq!(json["evidence"][0]["kind"], "AdmissionWaitExpired");
}

#[tokio::test]
async fn flaky_candidate_requires_a_clean_tree_and_a_previous_test_failure() {
    let tmp = TempDir::new().expect("tempdir");
    let checkout = tmp.path().join("checkout");
    fs::create_dir(&checkout).expect("create Git fixture");
    fs::write(checkout.join("job.sh"), "exit \"$FIXTURE_STATUS\"\n").expect("write workload");
    for args in [
        &["init", "-q"][..],
        &["add", "job.sh"][..],
        &[
            "-c",
            "user.name=fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "fixture",
        ][..],
    ] {
        assert!(
            Command::new("git")
                .args(args)
                .current_dir(&checkout)
                .status()
                .await
                .expect("Git fixture setup")
                .success()
        );
    }
    let sock = tmp.path().join("flaky.sock");
    let slice = format!("tinycorgi_flaky_{}", std::process::id());
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    for (code, dirty, expected) in [
        (1, false, false),
        (0, true, false),
        (0, false, true),
        (0, false, false),
    ] {
        let scratch = checkout.join("untracked-source");
        if dirty {
            fs::write(&scratch, "uncommitted source").expect("create dirty fixture");
        }
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            Command::new(tinycorgi_bin())
                .args(["run", "--no-autostart", "--socket"])
                .arg(&sock)
                .args(["--max-workers", "1", "--", "/bin/sh", "job.sh"])
                .current_dir(&checkout)
                .env_remove("TINYCORGI_LEASE")
                .env("FIXTURE_STATUS", code.to_string())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("fixture completes")
        .expect("fixture status");
        assert_eq!(
            output.status.code(),
            Some(code),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"");
        let store = tinycorgi_core::store::HistoryStore::open_read_only(&sock.with_extension("db"))
            .expect("open readonly history");
        let diagnosis = store
            .get_latest_diagnosis()
            .expect("latest job")
            .expect("diagnosis record");
        assert_eq!(diagnosis.flaky_candidate, expected);
        assert!(!diagnosis.retried);
        if dirty {
            fs::remove_file(scratch).expect("restore clean fixture");
        }
    }
    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn captured_pytest_worker_crash_preserves_stdout_and_distinguishes_disconnect() {
    use std::os::unix::fs::PermissionsExt as _;
    use tinycorgi_protocol::OutcomeClass;

    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("xdist.sock");
    let slice = format!("tinycorgi_xdist_report_{}", std::process::id());
    let pytest = tmp.path().join("pytest");
    fs::write(
        &pytest,
        "#!/bin/sh\nprintf '%s\\n' \"$FIXTURE_LOG\"\nexit 1\n",
    )
    .expect("write fixture");
    fs::set_permissions(&pytest, fs::Permissions::from_mode(0o755)).expect("chmod fixture");
    let daemon = start_daemon_with_env(&sock, &slice, &[]).await;
    for (message, expected) in [
        (
            "[gw0] node down: Not properly terminated",
            OutcomeClass::TestFailure,
        ),
        (
            "worker 'gw0' crashed while running 'test_worker.py::test_exit'",
            OutcomeClass::RunnerWorkerCrashHang,
        ),
    ] {
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            Command::new(tinycorgi_bin())
                .args(["run", "--no-autostart", "--socket"])
                .arg(&sock)
                .args(["--config"])
                .arg(sock.with_extension("toml"))
                .args(["--max-workers", "1", "--"])
                .arg(&pytest)
                .args(["-n", "1"])
                .env("TINYCORGI_SLICE", &slice)
                .env("FIXTURE_LOG", message)
                .env_remove("TINYCORGI_LEASE")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("fixture completes")
        .expect("fixture output");
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, format!("{message}\n").into_bytes());
        let store = tinycorgi_core::store::HistoryStore::open_read_only(&sock.with_extension("db"))
            .expect("open readonly history");
        let diagnosis = store
            .get_latest_diagnosis()
            .expect("latest job")
            .expect("diagnosis record");
        assert_eq!(diagnosis.classification, expected);
    }
    shutdown_daemon(daemon).await;
}

#[tokio::test]
async fn repo_deadline_keeps_elapsed_budget_and_lock_across_restart() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("deadline.sock");
    let slice = format!("tinycorgi_deadline_restart_{}", std::process::id());
    let daemon_env = [
        ("TINYCORGI_RECONCILE_WINDOW_MS", "500"),
        ("TINYCORGI_ORPHAN_RECLAIM_MS", "20000"),
    ];
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(tmp.path())
            .status()
            .await
            .expect("initialize deadline fixture repository")
            .success()
    );
    fs::write(tmp.path().join(".tinycorgi.toml"),
        "schema_version = 1\n[[profile]]\nname = 'short-build'\nrunner = 'cargo'\nargs_match = ['test']\ndeadline_sec = 12\nlocks = ['repo:deadline']\n")
        .expect("write repo deadline and lock");
    let cargo = tmp.path().join("cargo");
    fs::write(&cargo, "#!/bin/sh\nsleep 30 &\nchild=$!\nprintf '%s %s %s\\n' \"$TINYCORGI_LEASE\" \"$$\" \"$child\" > \"$DEADLINE_MARKER\"\nwait \"$child\"\n")
        .expect("write contained deadline fixture");
    fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).expect("chmod fixture");
    let marker = tmp.path().join("started");
    let mut old_daemon = start_daemon_with_env(&sock, &slice, &daemon_env).await;
    let mut client = Command::new(tinycorgi_bin())
        .args(["run", "--no-autostart", "--socket"])
        .arg(&sock)
        .args(["--"])
        .arg(&cargo)
        .args(["test", "-j1"])
        .current_dir(tmp.path())
        .env("TINYCORGI_SLICE", &slice)
        .env("DEADLINE_MARKER", &marker)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "400")
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("run scoped deadline fixture");
    let started = wait_for_file(&marker, 8_000).await;
    let workload_start = tokio::time::Instant::now();
    let mut fields = started.split_whitespace();
    let lease_id = LeaseId::try_new(fields.next().expect("lease ID")).expect("valid lease ID");
    let pids: Vec<i32> = fields
        .map(|field| field.parse().expect("process ID"))
        .collect();
    assert_eq!(pids.len(), 2);
    assert!(pids.iter().copied().all(process_alive));

    tokio::time::sleep_until(workload_start + Duration::from_secs(6)).await;
    old_daemon.kill().await.expect("stop only the old daemon");
    let daemon = start_daemon_with_env(&sock, &slice, &daemon_env).await;
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if query_status(&sock).await.is_some_and(|status| {
                status.locks.iter().any(|held| {
                    held.lease_id == lease_id && held.lock.as_str().ends_with(":deadline")
                })
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon restores the same repo lock");
    let exit = tokio::time::timeout_at(workload_start + Duration::from_secs(16), client.wait())
        .await
        .expect("client exits by the original deadline plus cleanup grace")
        .expect("client exit status");
    assert!(!exit.success());
    assert!(pids.into_iter().all(|pid| !process_alive(pid)));
    assert_idle_timeout_diagnosis(&sock, &lease_id).await;
    let drained = query_status(&sock)
        .await
        .expect("daemon status after cleanup");
    assert_eq!(drained.locks, [] as [tinycorgi_protocol::HeldLockView; 0]);
    shutdown_daemon(daemon).await;
}

async fn assert_idle_timeout_diagnosis(sock: &Path, lease_id: &LeaseId) {
    let explanation = Command::new(tinycorgi_bin())
        .args(["explain", lease_id.as_str(), "--json", "--db"])
        .arg(sock.with_extension("db"))
        .output()
        .await
        .expect("read deadline diagnosis");
    assert!(
        explanation.status.success(),
        "{}",
        String::from_utf8_lossy(&explanation.stderr)
    );
    let diagnosis: tinycorgi_protocol::DiagnosisPayload =
        serde_json::from_slice(&explanation.stdout).expect("deadline diagnosis JSON");
    assert_eq!(
        diagnosis.classification,
        tinycorgi_protocol::OutcomeClass::Timeout
    );
    if tinycorgi_core::platform::current_backend()
        .probe_capabilities()
        .await
        .level
        == tinycorgi_protocol::CapabilityLevel::L3Contain
    {
        assert!(
            diagnosis.evidence.iter().any(|item| matches!(item,
                tinycorgi_protocol::Evidence::DeadlineCpu { window }
                if window.usage_us <= window.elapsed_us / 100
                    && window.stall_us.is_none_or(|stall| stall <= window.elapsed_us / 100)
            )),
            "expected idle CPU evidence: {:?}",
            diagnosis.evidence
        );
    }
}

/// `S1.5-R` / `TEST_MATRIX` `daemon_restart`: three distinct ~10s real fixture jobs run under one
/// Linux daemon, the daemon only is `SIGKILL`ed at ~3s, a fresh daemon binds the same slice at ~4s,
/// and all three clients must reconnect, reannounce the *same* lease IDs (proving the new daemon
/// rebuilt its `Running` table and `Locks` from `ClientMsg::Reannounce`), keep running, and exit `0`.
#[tokio::test]
async fn daemon_restart_reannounces_three_running_jobs_with_same_lease_ids() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("daemon.sock");
    let slice = format!("tinycorgi_s15_restart_{}", std::process::id());
    let daemon_env = [
        // Daemon2 must not reap leases that are mid-reannounce, and the crash gap is only ~1s.
        ("TINYCORGI_HEARTBEAT_TIMEOUT_MS", "5000"),
        ("TINYCORGI_RECONCILE_WINDOW_MS", "2000"),
        ("TINYCORGI_ORPHAN_RECLAIM_MS", "30000"),
    ];
    let mut daemon1 = start_daemon_with_env(&sock, &slice, &daemon_env).await;

    let (mut jobs, started_files) = warm_and_spawn_three_jobs(&sock, &slice, tmp.path()).await;
    let started_at = tokio::time::Instant::now();
    for started_file in &started_files {
        wait_for_file_content(started_file, "started 10", 8000).await;
    }

    // Workload started => `Attached` => all three leases are lifecycle `Running` in daemon1.
    let initial = wait_for_tracked_leases(&sock, None).await;
    let original_ids: BTreeSet<LeaseId> = initial
        .running
        .iter()
        .map(|job| job.lease_id.clone())
        .collect();
    assert_eq!(
        original_ids.len(),
        3,
        "three distinct leases must be running"
    );
    assert_eq!(
        initial.locks.len(),
        3,
        "each fixture job holds its own lock"
    );

    tokio::time::sleep_until(started_at + Duration::from_secs(3)).await;
    daemon1.kill().await.expect("SIGKILL the daemon only");
    let _ = daemon1.wait().await;
    assert_jobs_still_running(&mut jobs, "when only the daemon dies");

    tokio::time::sleep_until(started_at + Duration::from_secs(4)).await;
    let daemon2 = start_daemon_with_env(&sock, &slice, &daemon_env).await;
    let reannounced = wait_for_tracked_leases(&sock, Some(&original_ids)).await;
    for held in &initial.locks {
        let restored = reannounced
            .locks
            .iter()
            .find(|candidate| candidate.lock == held.lock)
            .unwrap_or_else(|| panic!("lock {} must survive the restart", held.lock));
        assert_eq!(
            restored.lease_id, held.lease_id,
            "lock {} must stay with its reannounced lease",
            held.lock
        );
    }
    assert_jobs_still_running(&mut jobs, "after Reannounce");

    for (idx, (job, done_file)) in jobs.iter_mut().enumerate() {
        let status = tokio::time::timeout(Duration::from_secs(20), job.wait())
            .await
            .unwrap_or_else(|_| panic!("job{} did not finish after the daemon restart", idx + 1))
            .expect("wait fixture job");
        assert_eq!(
            status.code(),
            Some(0),
            "job{} must complete successfully across the daemon restart",
            idx + 1
        );
        wait_for_file_content(done_file, "done 10", 2000).await;
    }

    let mut drained = false;
    for _ in 0..100 {
        if let Some(snapshot) = query_status(&sock).await
            && snapshot.running.is_empty()
            && snapshot.locks.is_empty()
        {
            drained = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        drained,
        "daemon2 must release all reannounced leases and locks after completion"
    );
    shutdown_daemon(daemon2).await;
}
