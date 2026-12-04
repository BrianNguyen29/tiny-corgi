//! Exercise the Darwin pre-exec gate through the normal CLI/IPC path.

#![cfg(target_os = "macos")]

use std::process::Stdio;
use std::time::Duration;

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
