//! Windows CLI recovery and cancellation through the native Named Pipe and Job Object backend.
#![cfg(windows)]

use std::path::Path;
use std::time::Duration;

use tempfile::TempDir;
use tinycorgi_core::ipc::{connect_local_verified, send_and_recv};
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HostStatusSnapshot};
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

const FIXTURE_ENV: &str = "TINYCORGI_TEST_WINDOWS_RECOVERY_FIXTURE";
const SESSION: &str = "windows_recovery_session";

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tinycorgi"));
    command
        .kill_on_drop(true)
        .env_remove("TINYCORGI_LEASE")
        .env_remove("TINYCORGI_SESSION");
    command
}

async fn status(endpoint: &Path) -> anyhow::Result<HostStatusSnapshot> {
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

async fn start_daemon(endpoint: &Path, config: &Path, db: &Path, reconcile_ms: &str) -> Child {
    let daemon = cli()
        .arg("daemon")
        .arg("--socket")
        .arg(endpoint)
        .arg("--config")
        .arg(config)
        .arg("--db")
        .arg(db)
        .env("TINYCORGI_RECONCILE_WINDOW_MS", reconcile_ms)
        .spawn()
        .expect("spawn Windows daemon");
    timeout(Duration::from_secs(5), async {
        loop {
            if timeout(Duration::from_millis(250), status(endpoint))
                .await
                .is_ok_and(|reply| reply.is_ok())
            {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon responds over Named Pipe");
    daemon
}

async fn wait_for_file(path: &Path) -> String {
    timeout(Duration::from_secs(6), async {
        loop {
            if let Ok(content) = std::fs::read_to_string(path)
                && !content.is_empty()
            {
                break content;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("workload writes marker")
}

fn workload_command(endpoint: &Path, config: &Path, marker: &Path, mode: &str) -> Command {
    let mut command = cli();
    command
        .arg("run")
        .arg("--no-autostart")
        .arg("--socket")
        .arg(endpoint)
        .arg("--config")
        .arg(config)
        .env(FIXTURE_ENV, mode)
        .env("TINYCORGI_TEST_WINDOWS_MARKER", marker)
        .env("TINYCORGI_SESSION_ID", SESSION)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "700");
    command
}

fn spawn_fixture(command: &mut Command) -> Child {
    command
        .arg("--")
        .arg(std::env::current_exe().expect("current test binary"))
        .args([
            "--exact",
            "windows_restart_then_cancel_keeps_exclusive_lease",
        ])
        .spawn()
        .expect("spawn managed client")
}

fn start_workload(endpoint: &Path, config: &Path, marker: &Path, mode: &str) -> Child {
    spawn_fixture(
        workload_command(endpoint, config, marker, mode).args(["--lock", "repo:windows_recovery"]),
    )
}

async fn run_fixture(mode: &str) {
    if mode == "descendant" {
        sleep(Duration::from_secs(20)).await;
        return;
    }
    let marker = std::env::var_os("TINYCORGI_TEST_WINDOWS_MARKER").expect("fixture marker");
    let lease = std::env::var("TINYCORGI_LEASE").expect("workload runs under a lease");
    let mut descendant = (mode == "hold").then(|| {
        Command::new(std::env::current_exe().expect("fixture executable"))
            .args([
                "--exact",
                "windows_restart_then_cancel_keeps_exclusive_lease",
            ])
            .env(FIXTURE_ENV, "descendant")
            .kill_on_drop(true)
            .spawn()
            .expect("start descendant in the inherited Job Object")
    });
    let descendant_pid = descendant.as_ref().and_then(Child::id).unwrap_or(0);
    std::fs::write(
        marker,
        format!("{lease} {} {descendant_pid}", std::process::id()),
    )
    .expect("write marker");
    if let Some(child) = &mut descendant {
        child.wait().await.expect("wait for descendant");
    } else if mode == "warm" {
        sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::test]
async fn windows_restart_then_cancel_keeps_exclusive_lease() {
    if let Ok(mode) = std::env::var(FIXTURE_ENV) {
        run_fixture(&mode).await;
        return;
    }

    let tmp = TempDir::new().expect("tempdir");
    let endpoint = tmp.path().join("test.sock");
    let config = tmp.path().join("config.toml");
    let db = tmp.path().join("state.db");
    let first_marker = tmp.path().join("first.started");
    let second_marker = tmp.path().join("second.started");
    std::fs::write(&config, "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n[policy]\non_daemon_unavailable = 'fail'\nkill_grace_sec = 1\n").expect("test host policy");
    let mut daemon = start_daemon(&endpoint, &config, &db, "0").await;
    let mut first = start_workload(&endpoint, &config, &first_marker, "hold");
    let first_info = wait_for_file(&first_marker).await;
    let mut marker_fields = first_info.split_whitespace();
    let lease_id = marker_fields.next().expect("lease ID");
    let identities: Vec<_> = marker_fields
        .map(|field| {
            let pid = field.parse().expect("fixture PID");
            (
                pid,
                tinycorgi_core::platform::process_start_time(pid)
                    .expect("fixture process is alive"),
            )
        })
        .collect();
    assert_eq!(identities.len(), 2, "root and descendant were started");

    daemon.kill().await.expect("terminate only the old daemon");
    for &(pid, identity) in &identities {
        assert_eq!(
            tinycorgi_core::platform::process_start_time(pid),
            Some(identity)
        );
    }
    let mut daemon = start_daemon(&endpoint, &config, &db, "1500").await;
    let mut second = start_workload(&endpoint, &config, &second_marker, "quick");
    timeout(Duration::from_secs(6), async {
        loop {
            let snapshot = status(&endpoint).await.expect("status after restart");
            let restored = snapshot
                .locks
                .iter()
                .any(|lock| lock.lease_id.as_str() == lease_id);
            if restored && !snapshot.queued.is_empty() {
                break;
            }
            assert!(
                !second_marker.exists(),
                "competing job ran before reannounce"
            );
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("first lock is restored and contender remains queued");
    assert!(!second_marker.exists());

    assert_session_status(&endpoint, lease_id).await;
    let rejected = request_cancel(&endpoint, lease_id, "different_session").await;
    assert_eq!(rejected.status.code(), Some(1));
    let accepted = request_cancel(&endpoint, lease_id, SESSION).await;
    assert!(
        accepted.status.success(),
        "{}",
        String::from_utf8_lossy(&accepted.stderr)
    );

    let first_status = timeout(Duration::from_secs(10), first.wait())
        .await
        .expect("cancelled client exits")
        .expect("first client status");
    assert!(
        !first_status.success(),
        "cancelled workload returned success"
    );
    for (pid, identity) in identities {
        assert_ne!(
            tinycorgi_core::platform::process_start_time(pid),
            Some(identity)
        );
    }
    let second_status = timeout(Duration::from_secs(8), second.wait())
        .await
        .expect("queued client exits")
        .expect("second client status");
    assert!(second_status.success());
    assert!(second_marker.is_file());
    daemon.kill().await.expect("stop test daemon");
}

async fn request_cancel(endpoint: &Path, lease_id: &str, session: &str) -> std::process::Output {
    cli()
        .args(["cancel", lease_id, "--socket"])
        .arg(endpoint)
        .env("TINYCORGI_SESSION", session)
        .env("TINYCORGI_SESSION_ID", "legacy_session")
        .output()
        .await
        .expect("request cancellation")
}

async fn assert_session_status(endpoint: &Path, lease_id: &str) {
    for (session, count) in [(SESSION, 1), ("different_session", 0)] {
        let output = cli()
            .args(["status", "--session", "--json", "--socket"])
            .arg(endpoint)
            .env("TINYCORGI_SESSION", session)
            .output()
            .await
            .expect("query session status");
        assert!(output.status.success());
        let scope: HostStatusSnapshot =
            serde_json::from_slice(&output.stdout).expect("status JSON");
        assert_eq!(scope.running.len(), count);
        assert_eq!(scope.locks.len(), count);
        assert_eq!(scope.queued.len(), count);
        if count == 1 {
            assert_eq!(scope.running[0].lease_id.as_str(), lease_id);
        }
    }
}

async fn git(cwd: &Path, args: &[&str]) {
    let output = Command::new("git")
        .kill_on_drop(true)
        .current_dir(cwd)
        .args(args)
        .output()
        .await
        .expect("run Git for worktree fixture");
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn windows_repo_hints_cannot_raise_host_limits() {
    let tmp = TempDir::new().expect("tempdir");
    let root = tmp.path();
    git(root, &["init", "-q"]).await;
    let config = root.join("config.toml");
    let endpoint = root.join("clamp.sock");
    let db = root.join("history.db");
    std::fs::write(&config, "[host]\nmemory_reserve_mb = 256\nmax_managed_memory_pct = 5\nunknown_job_mb = 256\ndefault_max_workers = 1\n[policy]\non_daemon_unavailable = 'fail'\ndefault_deadline_sec = 10\nkill_grace_sec = 1\n").expect("host limits");
    std::fs::write(root.join(".tinycorgi.toml"), "schema_version = 1\n[[profile]]\nname = 'large-hint'\nrunner = 'generic'\nmax_workers = 128\nmemory_mb_hint = 999999\ndeadline_sec = 999999\nlocks = ['repo:clamp-fixture']\n").expect("oversized repo hints");
    let mut daemon = start_daemon(&endpoint, &config, &db, "0").await;
    let marker = root.join("hold.started");
    let mut client =
        spawn_fixture(workload_command(&endpoint, &config, &marker, "hold").current_dir(root));
    let info = wait_for_file(&marker).await;
    let lease = info.split_whitespace().next().expect("lease ID");
    let snapshot = status(&endpoint).await.expect("active lease status");
    let job = snapshot
        .running
        .iter()
        .find(|job| job.lease_id.as_str() == lease)
        .expect("fixture running");
    assert_eq!(job.allocated_workers, 1);
    let pool_mb = snapshot.mem_total_mb / 20;
    assert!((pool_mb.saturating_sub(2)..=pool_mb).contains(&job.reservation_mb));
    assert!(snapshot.locks.iter().any(
        |lock| lock.lease_id == job.lease_id && lock.lock.as_str().ends_with(":clamp-fixture")
    ));
    assert!(
        !timeout(Duration::from_secs(14), client.wait())
            .await
            .expect("cannot exceed host deadline")
            .expect("client exit")
            .success()
    );
    let explain = cli()
        .args(["explain", lease, "--json", "--db"])
        .arg(&db)
        .output()
        .await
        .expect("read native timeout diagnosis");
    assert!(
        explain.status.success(),
        "{}",
        String::from_utf8_lossy(&explain.stderr)
    );
    let diagnosis: tinycorgi_protocol::DiagnosisPayload =
        serde_json::from_slice(&explain.stdout).expect("timeout diagnosis schema");
    assert_eq!(
        diagnosis.classification,
        tinycorgi_protocol::OutcomeClass::Timeout
    );
    assert!(
        diagnosis.evidence.iter().any(|item| matches!(item,
            tinycorgi_protocol::Evidence::DeadlineCpu { window }
            if window.usage_us <= window.elapsed_us / 20 && window.stall_us.is_none()
        )),
        "expected low CPU use from the Job Object, got {:?}",
        diagnosis.evidence
    );
    assert_eq!(
        status(&endpoint).await.expect("final status").locks.len(),
        0
    );
    daemon.kill().await.expect("stop clamping fixture daemon");
}

async fn make_worktrees(root: &Path) -> [std::path::PathBuf; 3] {
    let repo = root.join("repo");
    let sibling = root.join("sibling");
    let other = root.join("other");
    for dir in [&repo, &other] {
        std::fs::create_dir(dir).expect("fixture checkout directory");
        git(dir, &["init", "-q"]).await;
        git(
            dir,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--allow-empty",
                "-qm",
                "fixture",
            ],
        )
        .await;
    }
    git(
        &repo,
        &[
            "worktree",
            "add",
            "--detach",
            sibling.to_str().expect("fixture path"),
            "HEAD",
        ],
    )
    .await;
    [repo, sibling, other]
}

async fn wait_for_scoped_contenders(endpoint: &Path, lease: &str, count: usize) {
    timeout(Duration::from_secs(6), async {
        loop {
            if status(endpoint).await.is_ok_and(|snapshot| {
                snapshot.queued.len() == count
                    && snapshot
                        .locks
                        .iter()
                        .filter(|held| held.lease_id.as_str() == lease)
                        .count()
                        == 3
            }) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("all three competing scopes wait on the holder");
}

async fn warm_lock_fixture(endpoint: &Path, config: &Path, repo: &Path) {
    let marker = repo.join("warm.started");
    let mut client =
        spawn_fixture(workload_command(endpoint, config, &marker, "warm").current_dir(repo));
    assert!(
        timeout(Duration::from_secs(6), client.wait())
            .await
            .expect("warmup completes")
            .expect("warmup exit status")
            .success()
    );
    assert!(marker.exists());
}

#[tokio::test]
async fn windows_worktree_repo_and_host_locks_follow_distinct_scopes() {
    let tmp = TempDir::new().expect("tempdir");
    let [repo, sibling, other] = make_worktrees(tmp.path()).await;
    let endpoint = tmp.path().join("scopes.sock");
    let config = tmp.path().join("config.toml");
    let db = tmp.path().join("state.db");
    std::fs::write(&config, "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n[policy]\non_daemon_unavailable = 'fail'\nkill_grace_sec = 1\n").expect("host policy");
    let mut daemon = start_daemon(&endpoint, &config, &db, "0").await;
    warm_lock_fixture(&endpoint, &config, &repo).await;
    warm_lock_fixture(&endpoint, &config, &other).await;
    let holder_marker = tmp.path().join("holder.started");
    let mut holder = spawn_fixture(
        workload_command(&endpoint, &config, &holder_marker, "hold")
            .current_dir(&repo)
            .args([
                "--lock",
                "worktree:build",
                "--lock",
                "repo:db",
                "--lock",
                "host:port:22333",
            ]),
    );
    let info = wait_for_file(&holder_marker).await;
    let lease = info.split_whitespace().next().expect("holder lease");

    for (label, cwd, lock) in [
        ("sibling-worktree", &sibling, "worktree:build"),
        ("other-repo", &other, "repo:db"),
    ] {
        let marker = tmp.path().join(format!("{label}.started"));
        let mut client = spawn_fixture(
            workload_command(&endpoint, &config, &marker, "quick")
                .current_dir(cwd)
                .args(["--lock", lock]),
        );
        assert!(
            timeout(Duration::from_secs(6), client.wait())
                .await
                .expect("isolated job finishes")
                .expect("isolated job exit")
                .success()
        );
        assert!(marker.exists());
    }
    let mut contenders = Vec::new();
    for (label, cwd, lock) in [
        ("same-worktree", &repo, "worktree:build"),
        ("same-repo", &sibling, "repo:db"),
        ("same-host", &other, "host:port:22333"),
    ] {
        let marker = tmp.path().join(format!("{label}.started"));
        let client = spawn_fixture(
            workload_command(&endpoint, &config, &marker, "quick")
                .current_dir(cwd)
                .args(["--lock", lock])
                .env("TINYCORGI_SESSION_ID", label),
        );
        contenders.push((client, marker));
    }
    wait_for_scoped_contenders(&endpoint, lease, contenders.len()).await;
    assert!(contenders.iter().all(|(_, marker)| !marker.exists()));
    let cancel = cli()
        .args(["cancel", lease, "--socket"])
        .arg(&endpoint)
        .env("TINYCORGI_SESSION_ID", SESSION)
        .output()
        .await
        .expect("cancel holder");
    assert!(
        cancel.status.success(),
        "{}",
        String::from_utf8_lossy(&cancel.stderr)
    );
    assert!(
        !timeout(Duration::from_secs(8), holder.wait())
            .await
            .expect("holder exits")
            .expect("holder status")
            .success()
    );
    for (mut client, marker) in contenders {
        assert!(
            timeout(Duration::from_secs(8), client.wait())
                .await
                .expect("released contender exits")
                .expect("contender status")
                .success()
        );
        assert!(marker.exists());
    }
    let snapshot = status(&endpoint).await.expect("final status");
    assert_eq!(snapshot.locks.len(), 0);
    daemon
        .kill()
        .await
        .expect("stop scoped-lock fixture daemon");
}
