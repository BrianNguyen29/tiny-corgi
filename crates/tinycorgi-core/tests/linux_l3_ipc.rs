//! Integration tests for Linux L3 (`systemd --user` scope + `pre_exec` sync pipe) and UDS IPC.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::time::Duration;

use tempfile::TempDir;
use tinycorgi_core::ipc::unix::{accept_verified, bind_listener, connect_verified};
use tinycorgi_core::ipc::{IpcError, read_frame, write_frame};
use tinycorgi_core::platform::linux::LinuxBackend;
use tinycorgi_core::platform::{ContainmentSpec, PlatformBackend, PreparedCommand, StdioPolicy};
use tinycorgi_protocol::{
    CapabilityLevel, ClientMsg, ContainmentHandle, DaemonMsg, Fingerprint, IngressOrigin, LeaseId,
    MAX_IPC_FRAME_BYTES, Priority,
};
use tokio::io::AsyncWriteExt;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_probe_detects_l3_on_wsl2() {
    let backend = LinuxBackend::new();
    let caps = backend.probe_capabilities().await;
    assert_eq!(
        caps.level,
        CapabilityLevel::L3Contain,
        "expected L3Contain on systemd+cgroup2 WSL2/Linux, got reasons: {:?}",
        caps.degradation_reasons
    );
    assert!(caps.has_kernel_memory_high);
    assert!(caps.has_kernel_memory_max);
    assert!(caps.has_psi_pressure);
    assert!(caps.has_atomic_tree_kill);
    assert!(!caps.memory_limit_is_commit_based);

    let sample = backend
        .sample_host_pressure()
        .await
        .expect("should read /proc/meminfo and /proc/pressure/memory");
    assert!(sample.mem_total_mb > 1000);
    assert!(sample.logical_cores >= 1);
    assert!(sample.psi_memory_some_avg10.is_some());

    // Also verify a transient scope enforces both MemoryHigh and MemoryMax on the kernel cgroup.
    let cmd = PreparedCommand {
        program: PathBuf::from("/bin/sh"),
        args: vec![
            "-c".to_string(),
            "cg=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup); cat \"$cg/memory.high\" \"$cg/memory.max\"".to_string(),
        ],
        cwd: std::env::current_dir().expect("cwd"),
        env_overrides: BTreeMap::new(),
        stdio: StdioPolicy::Piped,
    };
    let spec = ContainmentSpec {
        lease_id: LeaseId::try_new(format!("tc_s04_probe_{}", std::process::id()))
            .expect("lease id"),
        memory_high_mb: Some(32),
        memory_max_mb: Some(64),
        memory_swap_max_mb: None,
        cpu_weight: 50,
    };
    let mut child = backend
        .spawn_contained(cmd, spec)
        .await
        .expect("spawn_contained with MemoryHigh+MemoryMax must succeed");
    let mut stdout = child.take_stdout().expect("piped stdout");
    let (summary, _stats) = child.wait().await.expect("wait");
    assert_eq!(summary.exit_code, Some(0));
    let mut out = String::new();
    tokio::io::AsyncReadExt::read_to_string(&mut stdout, &mut out)
        .await
        .expect("read stdout");
    assert!(
        out.contains("33554432"),
        "expected MemoryHigh=32M in {out:?}"
    );
    assert!(
        out.contains("67108864"),
        "expected MemoryMax=64M in {out:?}"
    );
}

#[tokio::test]
async fn linux_memory_high_comparison_under_equal_hard_and_swap_caps() {
    const FIXTURE: &str = "TINYCORGI_TEST_HIGH_COMPARISON";
    if std::env::var_os(FIXTURE).is_some() {
        let mut memory = vec![0u8; 40 * 1024 * 1024];
        for page in memory.iter_mut().step_by(4096) {
            *page = 1;
        }
        tokio::time::sleep(Duration::from_millis(350)).await;
        std::hint::black_box(&memory);
        return;
    }

    let backend = LinuxBackend::new();
    let exe = std::env::current_exe().expect("test executable");
    let mut outcomes = Vec::new();
    for (label, memory_high_mb) in [("limited", Some(32)), ("unlimited", None)] {
        let cmd = PreparedCommand {
            program: exe.clone(),
            args: vec![
                "--exact".into(),
                "linux_memory_high_comparison_under_equal_hard_and_swap_caps".into(),
            ],
            cwd: std::env::current_dir().expect("cwd"),
            env_overrides: BTreeMap::from([(FIXTURE.into(), "1".into())]),
            stdio: StdioPolicy::Piped,
        };
        let spec = ContainmentSpec {
            lease_id: LeaseId::try_new(format!("tc_high_{}_{}", std::process::id(), label))
                .expect("lease ID"),
            memory_high_mb,
            memory_max_mb: Some(96),
            memory_swap_max_mb: Some(0),
            cpu_weight: 50,
        };
        let started = std::time::Instant::now();
        let mut child = backend
            .spawn_contained(cmd, spec)
            .await
            .expect("contained memory fixture");
        let (timed_out, exit_code, stats) =
            if let Ok(result) = tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
                let (summary, stats) = result.expect("wait for contained fixture");
                (false, summary.exit_code, stats)
            } else {
                backend
                    .terminate_handle(child.handle(), Duration::from_secs(1))
                    .await
                    .expect("reap timeout fixture");
                let (_, stats) = tokio::time::timeout(Duration::from_secs(3), child.wait())
                    .await
                    .expect("reap child process")
                    .expect("collect telemetry after timeout");
                (true, None, stats)
            };
        eprintln!(
            "{label} elapsed={:?} timeout={timed_out} exit={exit_code:?} high_events={} oom_kills={} peak_mib={:?}",
            started.elapsed(),
            stats.cgroup_memory_high_events,
            stats.cgroup_oom_kills,
            stats.peak_mb
        );
        if !timed_out || memory_high_mb.is_none() {
            assert_eq!(exit_code, Some(0));
        }
        assert_eq!(stats.cgroup_oom_kills, 0);
        outcomes.push(stats.cgroup_memory_high_events);
    }
    assert!(
        outcomes[0] > 0,
        "low MemoryHigh produced no observed events"
    );
    assert_eq!(
        outcomes[1], 0,
        "without MemoryHigh the scope must see no high events"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_cgroup_oom_kills_child_shim_survives() {
    if let Ok(raw_mb) = std::env::var("TINYCORGI_TEST_ALLOC_MB") {
        let mb: usize = raw_mb.parse().expect("valid MB");
        let mut mem = vec![0u8; mb * 1024 * 1024];
        for i in (0..mem.len()).step_by(4096) {
            mem[i] = 0xAB;
        }
        std::hint::black_box(&mem);
        std::thread::sleep(Duration::from_secs(2));
        return;
    }

    let backend = LinuxBackend::new();
    let caps = backend.probe_capabilities().await;
    assert_eq!(
        caps.level,
        CapabilityLevel::L3Contain,
        "test requires L3Contain cgroup v2 scope support: {:?}",
        caps.degradation_reasons
    );

    let exe = std::env::current_exe().expect("current test exe");
    let mut env_overrides = BTreeMap::new();
    env_overrides.insert("TINYCORGI_TEST_ALLOC_MB".to_string(), "128".to_string());

    let cmd = PreparedCommand {
        program: exe,
        args: vec![
            "--exact".to_string(),
            "linux_cgroup_oom_kills_child_shim_survives".to_string(),
        ],
        cwd: std::env::current_dir().expect("cwd"),
        env_overrides,
        stdio: StdioPolicy::Piped,
    };

    let spec = ContainmentSpec {
        lease_id: LeaseId::try_new(format!("tc_s04_oom_{}", std::process::id()))
            .expect("valid lease id"),
        memory_high_mb: None,
        memory_max_mb: Some(32),
        memory_swap_max_mb: Some(0),
        cpu_weight: 50,
    };

    let mut child = backend
        .spawn_contained(cmd, spec)
        .await
        .expect("spawn_contained must succeed under L3");

    match child.handle() {
        ContainmentHandle::SystemdScope { unit_name, .. } => {
            assert!(unit_name.starts_with("tinycorgi-tc_s04_oom_"));
        }
        other => panic!("expected SystemdScope handle, got {other:?}"),
    }

    // Wait for child to hit 32 MB cgroup MemoryMax while shim stays outside and alive.
    let (summary, stats) = child.wait().await.expect("wait should succeed");
    assert!(
        summary.oom_killed,
        "expected child to be OOM-killed inside 32 MB cgroup scope; summary={summary:?}, stats={stats:?}"
    );
    assert!(
        stats.cgroup_oom_kills >= 1,
        "expected cgroup memory.events oom_kill >= 1, got {stats:?}"
    );
    assert!(
        stats.peak_mb.is_some_and(|pk| pk >= 16),
        "expected captured memory.peak >= 16 MB, got {:?}",
        stats.peak_mb
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_terminate_handle_reaps_descendants() {
    let backend = LinuxBackend::new();
    if backend.probe_capabilities().await.level != CapabilityLevel::L3Contain {
        return;
    }

    let pid_file = TempDir::new().expect("tempdir");
    let grand_pid_path = pid_file.path().join("grand.pid");
    // Ignore SIGTERM across execve so only atomic cgroup.kill / SIGKILL after grace terminates the tree.
    let script = format!(
        "trap '' TERM; sleep 30 & pid=$!; echo \"$pid\" > {}; wait",
        grand_pid_path.display()
    );
    let cmd = PreparedCommand {
        program: PathBuf::from("/bin/sh"),
        args: vec!["-c".to_string(), script],
        cwd: pid_file.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdio: StdioPolicy::Piped,
    };
    let spec = ContainmentSpec {
        lease_id: LeaseId::try_new(format!("tc_s04_term_{}", std::process::id()))
            .expect("lease id"),
        memory_high_mb: None,
        memory_max_mb: Some(128),
        memory_swap_max_mb: None,
        cpu_weight: 50,
    };

    let mut child = backend
        .spawn_contained(cmd, spec)
        .await
        .expect("spawn_contained should start");

    for _ in 0..50 {
        if grand_pid_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let grand_pid: i32 = std::fs::read_to_string(&grand_pid_path)
        .expect("grand.pid created")
        .trim()
        .parse()
        .expect("valid grand pid");

    backend
        .terminate_handle(child.handle(), Duration::from_millis(150))
        .await
        .expect("terminate_handle must succeed");

    let (summary, _stats) = child.wait().await.expect("wait after terminate");
    assert_ne!(summary.exit_code, Some(0));

    // Wait briefly for init/subreaper (`systemd --user`) to reap any already-exited zombie.
    let proc_dir = PathBuf::from(format!("/proc/{grand_pid}"));
    let mut still_running = false;
    for _ in 0..25 {
        let Ok(stat) = std::fs::read_to_string(proc_dir.join("stat")) else {
            still_running = false;
            break;
        };
        let state = tinycorgi_core::platform::linux::parse_proc_stat_state(&stat);
        still_running = state != Some('Z') && state != Some('X');
        if !still_running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !still_running,
        "grandchild PID {grand_pid} must be terminated (stat={:?})",
        std::fs::read_to_string(proc_dir.join("stat"))
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn pid_reuse_guard_prevents_killing_unrelated_process() {
    use tinycorgi_core::platform::PlatformError;
    use tinycorgi_core::platform::fallback::FallbackBackend;
    use tinycorgi_protocol::ContainmentHandle;

    let mut unrelated = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .expect("spawn unrelated sleeper");
    let unrelated_pid = unrelated.id();

    let wrong_pg_handle = ContainmentHandle::ProcessGroup {
        pgid: unrelated_pid,
        root_pid: unrelated_pid,
        start_time_ticks: u64::MAX - 7,
    };
    let pg_res = FallbackBackend::new()
        .terminate_handle(&wrong_pg_handle, Duration::from_millis(50))
        .await;
    assert!(
        matches!(pg_res, Err(PlatformError::HandleMismatch { .. })),
        "ProcessGroup terminate must reject mismatched start_time_ticks, got {pg_res:?}"
    );
    assert!(
        unrelated.try_wait().expect("try_wait").is_none(),
        "unrelated process must remain alive after HandleMismatch"
    );
    let _ = unrelated.kill();
    let _ = unrelated.wait();

    // Verify Linux L3 SystemdScope also enforces start_time_ticks mismatch guard.
    let backend = LinuxBackend::new();
    if backend.probe_capabilities().await.level != CapabilityLevel::L3Contain {
        return;
    }
    let tmp = TempDir::new().expect("tempdir");
    let cmd = PreparedCommand {
        program: PathBuf::from("/bin/sleep"),
        args: vec!["30".to_string()],
        cwd: tmp.path().to_path_buf(),
        env_overrides: BTreeMap::new(),
        stdio: StdioPolicy::Piped,
    };
    let spec = ContainmentSpec {
        lease_id: LeaseId::try_new(format!("tc_s11_reuse_{}", std::process::id()))
            .expect("lease id"),
        memory_high_mb: None,
        memory_max_mb: Some(128),
        memory_swap_max_mb: None,
        cpu_weight: 50,
    };
    let mut contained = backend
        .spawn_contained(cmd, spec)
        .await
        .expect("spawn contained sleep");

    let mismatched_scope = match contained.handle().clone() {
        ContainmentHandle::SystemdScope {
            unit_name,
            cgroup_path,
            root_pid,
            start_time_ticks,
        } => ContainmentHandle::SystemdScope {
            unit_name,
            cgroup_path,
            root_pid,
            start_time_ticks: start_time_ticks.saturating_add(1),
        },
        other => panic!("expected SystemdScope, got {other:?}"),
    };

    let scope_res = backend
        .terminate_handle(&mismatched_scope, Duration::from_millis(50))
        .await;
    assert!(
        matches!(scope_res, Err(PlatformError::HandleMismatch { .. })),
        "SystemdScope terminate must reject mismatched start_time_ticks, got {scope_res:?}"
    );

    // Cleanly terminate using the real handle.
    backend
        .terminate_handle(contained.handle(), Duration::from_millis(100))
        .await
        .expect("real handle terminate succeeds");
    let _ = contained.wait().await;
}

fn sample_lease_request() -> ClientMsg {
    ClientMsg::LeaseRequest {
        fingerprint: Fingerprint {
            repo_id: "r1".to_string(),
            runner: "cargo".to_string(),
            subcommand: "test".to_string(),
            normalized_target: "--workspace".to_string(),
        },
        session_id: "test-session".to_string(),
        worktree_path: "/tmp/repo".to_string(),
        git_tree_hash: None,
        raw_command: vec!["cargo".to_string(), "test".to_string()],
        priority: Priority::Normal,
        explicit_workers: None,
        max_workers_cap: 4,
        memory_mb_hint: None,
        deadline_sec: None,
        locks: vec![],
        origin: IngressOrigin::CliRun,
        client_pid: std::process::id(),
        client_start_time: 1,
        retried: false,
    }
}

#[tokio::test]
async fn ipc_rejects_oversized_frame_and_checks_permissions() {
    let dir = TempDir::new().expect("tempdir");
    let sock_dir = dir.path().join("sockdir");
    let sock_path = sock_dir.join("sock");

    let listener = bind_listener(&sock_path).expect("bind_listener must succeed");

    let dir_mode = std::fs::symlink_metadata(&sock_dir)
        .expect("dir meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(dir_mode, 0o700, "socket dir must be 0700");

    let sock_mode = std::fs::symlink_metadata(&sock_path)
        .expect("sock meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(sock_mode, 0o600, "socket file must be 0600");

    let server_sock = sock_path.clone();
    let server_task = tokio::spawn(async move {
        // 1. Valid client request/reply
        let (mut stream, peer) = accept_verified(&listener)
            .await
            .expect("peer cred UID check should pass");
        assert_eq!(peer.uid, tinycorgi_core::ipc::unix::current_euid());

        let msg: ClientMsg = read_frame(&mut stream).await.expect("valid ClientMsg");
        assert!(matches!(msg, ClientMsg::LeaseRequest { .. }));

        write_frame(
            &mut stream,
            &DaemonMsg::Rejected {
                reason: "ok".to_string(),
                exit_code_suggestion: 75,
                agent_hint: "retry".to_string(),
                diagnosis_id: None,
                budget: None,
            },
        )
        .await
        .expect("reply should write");

        // 2. Oversized length prefix (> 1 MiB) must be rejected before allocation
        let (mut bad_stream, _) = accept_verified(&listener).await.expect("peer cred ok");
        let err = read_frame::<_, ClientMsg>(&mut bad_stream)
            .await
            .expect_err("oversized header must fail");
        assert!(matches!(
            err,
            IpcError::FrameTooLarge { len, .. } if len == MAX_IPC_FRAME_BYTES + 1
        ));
        drop(server_sock);
    });

    let mut client = connect_verified(&sock_path)
        .await
        .expect("connect_verified should succeed");
    write_frame(&mut client, &sample_lease_request())
        .await
        .expect("client frame should write");
    let reply: DaemonMsg = read_frame(&mut client).await.expect("reply should decode");
    assert!(matches!(
        reply,
        DaemonMsg::Rejected {
            exit_code_suggestion: 75,
            ..
        }
    ));

    // Send an oversized length header directly
    let mut raw_client = connect_verified(&sock_path)
        .await
        .expect("second connect_verified should succeed");
    let bad_len = u32::try_from(MAX_IPC_FRAME_BYTES + 1).expect("fits in u32");
    raw_client
        .write_all(&bad_len.to_be_bytes())
        .await
        .expect("header bytes should write");
    drop(raw_client);

    server_task
        .await
        .expect("server task should finish cleanly");

    // Verify client rejects tampered permissions (0644 socket or symlink dir)
    std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o644))
        .expect("chmod 0644");
    let perm_err = connect_verified(&sock_path)
        .await
        .expect_err("world/group-readable socket must be rejected");
    assert!(matches!(perm_err, IpcError::UnsafePermissions { .. }));

    // Verify symlink parent dir rejection
    let real_parent = dir.path().join("real");
    std::fs::create_dir(&real_parent).expect("create real dir");
    let link_parent = dir.path().join("linkdir");
    symlink(&real_parent, &link_parent).expect("symlink");
    let sym_sock: PathBuf = link_parent.join("sock");
    let sym_err = bind_listener(&sym_sock).expect_err("symlink socket parent must fail");
    assert!(matches!(sym_err, IpcError::UnsafePermissions { .. }));
}
