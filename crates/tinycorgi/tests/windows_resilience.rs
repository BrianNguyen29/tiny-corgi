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
    command.kill_on_drop(true).env_remove("TINYCORGI_LEASE");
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

fn start_workload(endpoint: &Path, config: &Path, marker: &Path, mode: &str) -> Child {
    cli()
        .arg("run")
        .arg("--no-autostart")
        .arg("--socket")
        .arg(endpoint)
        .arg("--config")
        .arg(config)
        .args(["--lock", "repo:windows_recovery", "--"])
        .arg(std::env::current_exe().expect("current test binary"))
        .args([
            "--exact",
            "windows_restart_then_cancel_keeps_exclusive_lease",
        ])
        .env(FIXTURE_ENV, mode)
        .env("TINYCORGI_TEST_WINDOWS_MARKER", marker)
        .env("TINYCORGI_SESSION_ID", SESSION)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "700")
        .spawn()
        .expect("spawn managed client")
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

    let cancel = |session: &str| {
        let mut command = cli();
        command
            .args(["cancel", lease_id, "--socket"])
            .arg(&endpoint)
            .env("TINYCORGI_SESSION_ID", session);
        command
    };
    let rejected = cancel("different_session")
        .output()
        .await
        .expect("request across sessions");
    assert_eq!(rejected.status.code(), Some(1));
    let accepted = cancel(SESSION)
        .output()
        .await
        .expect("request cancellation as owner");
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
