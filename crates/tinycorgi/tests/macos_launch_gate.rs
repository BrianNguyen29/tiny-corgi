//! Exercise Darwin attachment and cleanup through the normal CLI/IPC path.

#![cfg(target_os = "macos")]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use tinycorgi_core::ipc::unix::{accept_verified, bind_listener};
use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_core::platform::process_start_time;
use tinycorgi_protocol::{ClientMsg, ContainmentHandle, DaemonMsg, LeaseId, Priority};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn macos_client_sigkill_before_attachment_ack_never_launches_workload() {
    let fixture = tempfile::tempdir_in("/tmp").expect("create private fixture");
    let socket = fixture.path().join("sock");
    let marker = fixture.path().join("started");
    let config = fixture.path().join("config.toml");
    std::fs::write(&config, "[policy]\non_daemon_unavailable='fail'\n")
        .expect("write fixture config");
    let listener = bind_listener(&socket).expect("bind fixture socket");
    let mut client = Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .args(["run", "--config"])
        .arg(&config)
        .args(["--", "/bin/sh", "-c", "printf started > \"$1\"", "fixture"])
        .arg(&marker)
        .current_dir(fixture.path())
        .env("TINYCORGI_SOCKET", socket)
        .env("TINYCORGI_DISABLE_AUTOSTART", "1")
        .env("TINYCORGI_SESSION", "macos-launch-test")
        .env_remove("TINYCORGI_LEASE")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("start CLI fixture");
    let (root_pid, started) = timeout(Duration::from_secs(6), async {
        let (mut stream, _) = accept_verified(&listener).await.expect("accept local CLI");
        let request = read_frame::<_, ClientMsg>(&mut stream)
            .await
            .expect("lease request");
        assert!(matches!(request, ClientMsg::LeaseRequest { .. }));
        let lease_id = LeaseId::try_new("darwin-gate-fixture").expect("valid lease ID");
        write_frame(
            &mut stream,
            &DaemonMsg::Granted {
                lease_id: lease_id.clone(),
                allocated_workers: 1,
                reservation_mb: 128,
                memory_high_mb: None,
                memory_max_mb: None,
                cpu_weight: Priority::Normal.linux_cpu_weight(),
                deadline_sec: 20,
                degraded_mode: false,
            },
        )
        .await
        .expect("grant fixture lease");
        let attached = read_frame::<_, ClientMsg>(&mut stream)
            .await
            .expect("pre-exec attachment");
        let ClientMsg::Attached {
            lease_id: attached_id,
            handle:
                ContainmentHandle::ProcessGroup {
                    root_pid,
                    start_time_ticks,
                    ..
                },
        } = attached
        else {
            panic!("unexpected attachment {attached:?}");
        };
        assert_eq!(attached_id, lease_id);
        let heartbeat = read_frame::<_, ClientMsg>(&mut stream)
            .await
            .expect("attachment barrier");
        assert!(matches!(heartbeat, ClientMsg::Heartbeat { lease_id: id, .. } if id == lease_id));
        assert_eq!(process_start_time(root_pid), Some(start_time_ticks));
        assert!(!marker.exists());
        client
            .kill()
            .await
            .expect("SIGKILL the CLI before acknowledging attachment");
        (root_pid, start_time_ticks)
    })
    .await
    .expect("CLI fixture reached the pre-exec barrier");
    timeout(Duration::from_secs(5), async {
        while process_start_time(root_pid) == Some(started) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("unreleased child exited and was reaped");
    assert!(!marker.exists(), "workload ran without acknowledgment");
}

#[test]
fn macos_escaped_workload_fixture() {
    use std::os::unix::process::CommandExt;

    let Some(directory) = std::env::var_os("TINYCORGI_TEST_ESCAPED_FIXTURE").map(PathBuf::from)
    else {
        return;
    };
    let mut escape = std::process::Command::new("/bin/sleep");
    escape
        .arg("25")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: setsid is async-signal-safe and changes only the just-forked fixture process.
    unsafe {
        escape.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = escape.spawn().expect("start descendant in a new session");
    let started = process_start_time(child.id()).expect("escaped process start time");
    std::fs::write(
        directory.join("ready.tmp"),
        format!("{} {started}", child.id()),
    )
    .expect("write identity");
    std::fs::rename(directory.join("ready.tmp"), directory.join("ready"))
        .expect("publish identity");
    let deadline = Instant::now() + Duration::from_secs(20);
    while !directory.join("release-root").exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    // Leave the live descendant for containment cleanup after this root exits.
    assert!(child.try_wait().expect("escaped process status").is_none());
}

#[tokio::test]
async fn macos_reaps_observed_escaped_descendant_after_client_death() {
    let fixture = tempfile::tempdir_in("/tmp").expect("create private fixture");
    let directory = fixture.path();
    let config = directory.join("config.toml");
    std::fs::write(&config, "[host]\nmemory_reserve_mb=256\nunknown_job_mb=128\n[policy]\non_daemon_unavailable='fail'\n")
        .expect("write fixture config");
    let socket = directory.join("sock");
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tinycorgi"));
        command
            .current_dir(directory)
            .env("TINYCORGI_SOCKET", &socket)
            .env("TINYCORGI_DB", directory.join("history.sqlite3"))
            .env("TINYCORGI_DISABLE_AUTOSTART", "1")
            .env_remove("TINYCORGI_LEASE")
            .kill_on_drop(true);
        command
    };
    let mut daemon = command()
        .args(["daemon", "--config"])
        .arg(&config)
        .env("TINYCORGI_HEARTBEAT_TIMEOUT_MS", "2000")
        .spawn()
        .expect("start daemon");
    wait_for_file(&socket).await;
    let mut client = command()
        .args(["run", "--config"])
        .arg(&config)
        .args(["--max-workers", "1", "--lock", "repo:escaped-fixture", "--"])
        .arg(std::env::current_exe().expect("fixture executable"))
        .args(["--exact", "macos_escaped_workload_fixture", "--nocapture"])
        .env("TINYCORGI_SESSION", "darwin-escaping-client")
        .env("TINYCORGI_TEST_ESCAPED_FIXTURE", directory)
        .spawn()
        .expect("start managed fixture");
    let ready = directory.join("ready");
    wait_for_file(&ready).await;
    let identity = std::fs::read_to_string(&ready).expect("read escaped identity");
    let (pid, started) = identity.split_once(' ').expect("PID and start time");
    assert_eq!(
        process_start_time(pid.parse().expect("PID")),
        Some(started.parse().expect("start time"))
    );

    let mut control = Command::new("/bin/sleep")
        .arg("20")
        .kill_on_drop(true)
        .spawn()
        .expect("start unrelated process with the same UID");
    let marker = directory.join("contender-finished");
    let mut contender = command().args(["run", "--config"]).arg(&config)
        .args(["--max-workers", "1", "--lock", "repo:escaped-fixture", "--", "/bin/sh", "-c",
            "state=$(/bin/ps -o state= -p \"$1\"); case \"$state\" in ''|Z*) touch \"$2\";; *) exit 42;; esac", "fixture"])
        .arg(pid).arg(&marker)
        .env("TINYCORGI_SESSION", "darwin-contending-client")
        .spawn().expect("start contender for the same lock");
    // Allow several daemon-side observations while the escaped child still has its parent.
    sleep(Duration::from_secs(1)).await;
    assert!(contender.try_wait().expect("contender status").is_none());
    client
        .kill()
        .await
        .expect("kill the attached client without its cleanup");
    std::fs::write(directory.join("release-root"), "").expect("let the workload parent exit");
    let outcome = timeout(Duration::from_secs(12), contender.wait())
        .await
        .expect("daemon reclaimed lease and granted the same lock")
        .expect("contender exited");
    assert!(
        outcome.success() && marker.exists(),
        "contender ran before escaped cleanup: {outcome}"
    );
    assert!(
        control
            .try_wait()
            .expect("check unrelated process")
            .is_none()
    );
    control.kill().await.expect("stop control process");
    daemon.kill().await.expect("stop fixture daemon");
}

async fn wait_for_file(path: &Path) {
    timeout(Duration::from_secs(6), async {
        while !path.exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("fixture did not publish {}", path.display()));
}
