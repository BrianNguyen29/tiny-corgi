//! Regression coverage for a supervised scheduler actor failure (`INV-01`, `INV-10`).
//!
//! This test-only module drives the real scheduler actor and authenticated IPC handler. It is kept
//! beside `daemon.rs` instead of inside it because `inv01_daemon_never_spawns_workloads` scans the
//! production daemon source for process-spawning identifiers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_core::locks::normalize_lock_keys;
use tinycorgi_core::platform::{PlatformBackend, current_backend, process_start_time};
use tinycorgi_core::scheduler::HostPressureSample;
use tinycorgi_protocol::{
    ClientMsg, ContainmentHandle, DaemonMsg, Fingerprint, HostConfig, HostStatusSnapshot,
    IngressOrigin, LeaseId, LockKey, OutcomeClass, Priority, ReannouncedLease, SessionId,
};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::timeout;

use super::{DaemonTelemetry, accept_loop_unix, run_scheduler_actor, supervise_actor};

const WAIT: Duration = Duration::from_secs(5);

struct InprocDaemon {
    socket: PathBuf,
    actor_abort: AbortHandle,
    supervisor: Option<JoinHandle<anyhow::Result<()>>>,
}

impl InprocDaemon {
    async fn start(socket: PathBuf) -> anyhow::Result<Self> {
        let listener = tinycorgi_core::ipc::unix::bind_listener(&socket)?;
        let (tx, rx) = mpsc::channel(128);
        let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
        let pressure = backend.sample_host_pressure().await?;
        let actor = tokio::spawn(run_scheduler_actor(
            rx,
            test_config(),
            Arc::clone(&backend),
            pressure,
            Vec::new(),
            HashMap::new(),
            None,
            DaemonTelemetry {
                scheduler_trace: None,
                reservation_shadow: None,
                shadow_trace: None,
            },
        ));
        let actor_abort = actor.abort_handle();
        let supervisor = tokio::spawn(async move {
            supervise_actor(accept_loop_unix(&listener, &tx), &tx, actor).await
        });
        Ok(Self {
            socket,
            actor_abort,
            supervisor: Some(supervisor),
        })
    }

    async fn fail_actor(mut self) -> anyhow::Result<()> {
        self.actor_abort.abort();
        let supervisor = self.supervisor.take().expect("daemon supervisor is live");
        timeout(WAIT, supervisor)
            .await
            .expect("daemon supervisor must react to actor failure")
            .expect("daemon supervisor task")
    }

    async fn stop(mut self) {
        self.actor_abort.abort();
        if let Some(supervisor) = self.supervisor.take() {
            let _ = supervisor.await;
        }
        let _ = std::fs::remove_file(&self.socket);
    }
}

fn test_config() -> HostConfig {
    let mut cfg = HostConfig::default();
    cfg.host.memory_reserve_mb = 256;
    cfg.host.unknown_job_mb = 128;
    cfg.host.default_max_workers = 2;
    cfg.policy.default_deadline_sec = 120;
    cfg.policy.kill_grace_sec = 1;
    cfg.pressure.linux_psi_memory_some_high = 100.0;
    cfg.pressure.linux_psi_memory_full_high = 100.0;
    cfg
}

async fn connect(socket: &Path) -> UnixStream {
    for _ in 0..200 {
        if let Ok(stream) = tinycorgi_core::ipc::unix::connect_verified(socket).await {
            return stream;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "daemon socket {} did not accept a connection",
        socket.display()
    );
}

async fn status(socket: &Path) -> HostStatusSnapshot {
    let mut stream = connect(socket).await;
    write_frame(
        &mut stream,
        &ClientMsg::QueryStatus {
            session_filter: None,
        },
    )
    .await
    .expect("send status query");
    match read_frame::<_, DaemonMsg>(&mut stream)
        .await
        .expect("read status reply")
    {
        DaemonMsg::StatusSnapshot(snapshot) => snapshot,
        other => panic!("unexpected status reply: {other:?}"),
    }
}

async fn wait_for(
    socket: &Path,
    description: &str,
    predicate: impl Fn(&HostStatusSnapshot) -> bool,
) -> HostStatusSnapshot {
    for _ in 0..200 {
        let snapshot = status(socket).await;
        if predicate(&snapshot) {
            return snapshot;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {description}");
}

async fn lease_with_live_group(
    socket: &Path,
    fingerprint: &Fingerprint,
    worktree: &Path,
    lock: &LockKey,
    session: &str,
) -> (UnixStream, LeaseId, u32, u64, Child, ContainmentHandle) {
    let mut stream = connect(socket).await;
    write_frame(
        &mut stream,
        &ClientMsg::LeaseRequest {
            fingerprint: fingerprint.clone(),
            session_id: session.to_string(),
            worktree_path: worktree.to_string_lossy().into_owned(),
            git_tree_hash: None,
            raw_command: vec!["/bin/sleep".to_string(), "60".to_string()],
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_mb_hint: None,
            deadline_sec: Some(120),
            locks: vec![lock.clone()],
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            client_start_time: process_start_time(std::process::id())
                .expect("test process has a start time"),
            retried: false,
        },
    )
    .await
    .expect("send lease request");

    let (lease_id, allocated_workers, reservation_mb) = loop {
        match read_frame::<_, DaemonMsg>(&mut stream)
            .await
            .expect("read lease reply")
        {
            DaemonMsg::Granted {
                lease_id,
                allocated_workers,
                reservation_mb,
                ..
            } => break (lease_id, allocated_workers, reservation_mb),
            DaemonMsg::Queued { .. } => {}
            other => panic!("unexpected lease reply: {other:?}"),
        }
    };

    let workload = Command::new("/bin/sleep")
        .arg("60")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn workload process group");
    let root_pid = workload.id().expect("workload PID");
    let handle = ContainmentHandle::ProcessGroup {
        pgid: root_pid,
        root_pid,
        start_time_ticks: process_start_time(root_pid).expect("workload start time"),
    };
    write_frame(
        &mut stream,
        &ClientMsg::Attached {
            lease_id: lease_id.clone(),
            handle: handle.clone(),
        },
    )
    .await
    .expect("attach workload containment");
    (
        stream,
        lease_id,
        allocated_workers,
        reservation_mb,
        workload,
        handle,
    )
}

async fn reannounce(
    socket: &Path,
    fingerprint: &Fingerprint,
    lease_id: &LeaseId,
    lock: &LockKey,
    handle: &ContainmentHandle,
    allocated_workers: u32,
    reservation_mb: u64,
) -> UnixStream {
    let mut stream = connect(socket).await;
    write_frame(
        &mut stream,
        &ClientMsg::Reannounce {
            active_leases: vec![ReannouncedLease {
                lease_id: lease_id.clone(),
                fingerprint: fingerprint.clone(),
                session_id: SessionId::try_new("s_actor_failure").expect("session id"),
                reservation_mb,
                allocated_workers,
                locks: vec![lock.clone()],
                handle: handle.clone(),
                started_at_unix_s: 0,
                deadline_sec: Some(120),
                retried: false,
            }],
        },
    )
    .await
    .expect("send reannounce");
    match read_frame::<_, DaemonMsg>(&mut stream)
        .await
        .expect("read reannounce ack")
    {
        DaemonMsg::HeartbeatAck {
            should_cancel: false,
            ..
        } => stream,
        other => panic!("reannounce rejected: {other:?}"),
    }
}

async fn request_same_lock(
    socket: &Path,
    fingerprint: &Fingerprint,
    worktree: &Path,
    lock: &LockKey,
) -> UnixStream {
    let mut stream = connect(socket).await;
    write_frame(
        &mut stream,
        &ClientMsg::LeaseRequest {
            fingerprint: fingerprint.clone(),
            session_id: "s_actor_contender".to_string(),
            worktree_path: worktree.to_string_lossy().into_owned(),
            git_tree_hash: None,
            raw_command: vec!["/bin/true".to_string()],
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_mb_hint: None,
            deadline_sec: Some(120),
            locks: vec![lock.clone()],
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            client_start_time: process_start_time(std::process::id())
                .expect("test process has a start time"),
            retried: false,
        },
    )
    .await
    .expect("send contender lease request");
    match read_frame::<_, DaemonMsg>(&mut stream)
        .await
        .expect("read contender queue reply")
    {
        DaemonMsg::Queued { .. } => stream,
        other => panic!("contender must queue behind the reannounced lock: {other:?}"),
    }
}

async fn wait_for_grant(stream: &mut UnixStream) -> LeaseId {
    loop {
        match read_frame::<_, DaemonMsg>(stream)
            .await
            .expect("read contender lease reply")
        {
            DaemonMsg::Granted { lease_id, .. } => return lease_id,
            DaemonMsg::Queued { .. } => {}
            other => panic!("unexpected contender reply: {other:?}"),
        }
    }
}

fn pass_report(lease_id: LeaseId) -> ClientMsg {
    ClientMsg::Report {
        lease_id,
        duration_ms: 10,
        exit_code: Some(0),
        signal: None,
        peak_mb: None,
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

fn actor_failure_inputs() -> (tempfile::TempDir, PathBuf, Fingerprint, LockKey) {
    let tmp = tempfile::Builder::new()
        .prefix("tc-actor-failure-")
        .tempdir_in("/dev/shm")
        .expect("tmpfs fixture directory");
    let socket = tmp.path().join("daemon.sock");
    let fingerprint = Fingerprint {
        repo_id: "repo_actor_failure".to_string(),
        runner: "generic".to_string(),
        subcommand: "exec".to_string(),
        normalized_target: "default".to_string(),
    };
    let lock = normalize_lock_keys(
        &[LockKey::try_new("repo:build").expect("lock key")],
        &fingerprint.repo_id,
        tmp.path(),
    )
    .remove(0);
    (tmp, socket, fingerprint, lock)
}

async fn fail_actor_and_assert_closed(
    daemon: InprocDaemon,
    socket: &Path,
    job: &mut UnixStream,
    lease_id: &LeaseId,
    workload: &mut Child,
) {
    let error = daemon
        .fail_actor()
        .await
        .expect_err("an aborted actor must fail the supervised daemon");
    assert_eq!(error.to_string(), "scheduler actor task failed");
    assert!(
        tinycorgi_core::ipc::unix::connect_verified(socket)
            .await
            .is_err(),
        "failed daemon must close its IPC listener"
    );
    assert!(
        workload.try_wait().expect("poll workload").is_none(),
        "actor failure must not stop the managed workload"
    );

    let heartbeat = ClientMsg::Heartbeat {
        lease_id: lease_id.clone(),
        usage_mb: 1,
        cpu_pct: 0.0,
    };
    let _ = timeout(WAIT, write_frame(job, &heartbeat)).await;
    let closed = timeout(WAIT, read_frame::<_, DaemonMsg>(job)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "the old client IPC stream must close when the actor stops: {closed:?}"
    );
}

async fn complete_contender(socket: &Path, mut contender: UnixStream, lease_id: LeaseId) {
    let mut contender_workload = Command::new("/bin/sleep")
        .arg("60")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn contender workload process group");
    let root_pid = contender_workload.id().expect("contender workload PID");
    let contender_handle = ContainmentHandle::ProcessGroup {
        pgid: root_pid,
        root_pid,
        start_time_ticks: process_start_time(root_pid).expect("contender start time"),
    };
    write_frame(
        &mut contender,
        &ClientMsg::Attached {
            lease_id: lease_id.clone(),
            handle: contender_handle,
        },
    )
    .await
    .expect("attach contender workload");
    contender_workload
        .kill()
        .await
        .expect("stop contender workload");
    write_frame(&mut contender, &pass_report(lease_id))
        .await
        .expect("report contender complete");
    let diagnosis = timeout(WAIT, read_frame::<_, DaemonMsg>(&mut contender))
        .await
        .expect("contender report reply")
        .expect("read contender diagnosis");
    match diagnosis {
        DaemonMsg::DiagnosisResult { diagnosis, .. } => {
            assert_eq!(diagnosis.classification, OutcomeClass::Passed);
        }
        other => panic!("unexpected contender report reply: {other:?}"),
    }
    wait_for(socket, "contender releases the lock", |snapshot| {
        snapshot.running.is_empty() && snapshot.locks.is_empty()
    })
    .await;
}

#[tokio::test]
async fn actor_failure_closes_ipc_and_reannounce_keeps_lock_until_scope_empty() {
    let (tmp, socket, fingerprint, lock) = actor_failure_inputs();
    let daemon = InprocDaemon::start(socket.clone())
        .await
        .expect("start in-process daemon");
    let (mut job, lease_id, allocated_workers, reservation_mb, mut workload, handle) =
        lease_with_live_group(&socket, &fingerprint, tmp.path(), &lock, "s_actor_failure").await;
    wait_for(&socket, "original lease holds the lock", |snapshot| {
        snapshot.running.iter().any(|job| job.lease_id == lease_id)
            && snapshot
                .locks
                .iter()
                .any(|held| held.lease_id == lease_id && held.lock == lock)
    })
    .await;
    fail_actor_and_assert_closed(daemon, &socket, &mut job, &lease_id, &mut workload).await;

    let daemon = InprocDaemon::start(socket.clone())
        .await
        .expect("restart in-process daemon");
    let mut reannounced = reannounce(
        &socket,
        &fingerprint,
        &lease_id,
        &lock,
        &handle,
        allocated_workers,
        reservation_mb,
    )
    .await;
    wait_for(&socket, "reannounced lease restores its lock", |snapshot| {
        snapshot.running.iter().any(|job| job.lease_id == lease_id)
            && snapshot
                .locks
                .iter()
                .any(|held| held.lease_id == lease_id && held.lock == lock)
    })
    .await;

    let mut contender = request_same_lock(&socket, &fingerprint, tmp.path(), &lock).await;
    let snapshot = wait_for(
        &socket,
        "contender queues behind the restored lock",
        |snapshot| {
            snapshot.running.iter().any(|job| job.lease_id == lease_id)
                && snapshot
                    .queued
                    .iter()
                    .any(|queued| queued.session_id.as_str() == "s_actor_contender")
        },
    )
    .await;
    assert!(
        snapshot.locks.iter().all(|held| held.lease_id == lease_id),
        "the contender must not acquire the lock while the original scope is live"
    );
    assert!(
        workload
            .try_wait()
            .expect("poll original workload")
            .is_none()
    );

    write_frame(&mut reannounced, &pass_report(lease_id.clone()))
        .await
        .expect("report the reannounced lease complete");
    let contender_lease = timeout(WAIT, wait_for_grant(&mut contender))
        .await
        .expect("contender grant after cleanup");
    let exit = workload
        .try_wait()
        .expect("inspect workload at contender grant")
        .expect("managed workload has exited before contender grant");
    let diagnosis = timeout(WAIT, read_frame::<_, DaemonMsg>(&mut reannounced))
        .await
        .expect("reannounced lease report reply")
        .expect("read reannounced lease diagnosis");
    assert!(matches!(diagnosis, DaemonMsg::DiagnosisResult { .. }));
    assert!(
        !exit.success(),
        "the daemon must stop the workload before granting the contender"
    );
    complete_contender(&socket, contender, contender_lease).await;
    daemon.stop().await;
}

async fn granted_actor() -> (super::DaemonActor, LeaseId) {
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let pressure = backend.sample_host_pressure().await.expect("host sample");
    let mut actor = super::new_actor(
        test_config(),
        backend,
        pressure,
        vec![],
        HashMap::new(),
        None,
        DaemonTelemetry {
            scheduler_trace: None,
            reservation_shadow: None,
            shadow_trace: None,
        },
    );
    let (tmp, _, fingerprint, lock) = actor_failure_inputs();
    let (wait_tx, mut rx) = mpsc::channel(8);
    actor.enqueue_request(super::EnqueuePayload {
        fingerprint,
        session_id: "s_cleanup".into(),
        worktree_path: tmp.path().display().to_string(),
        git_tree_hash: None,
        raw_command: vec![],
        priority: Priority::Normal,
        explicit_workers: Some(1),
        max_workers_cap: 1,
        memory_mb_hint: None,
        deadline_sec: None,
        locks: vec![lock],
        origin: IngressOrigin::CliRun,
        client_identity: None,
        retried: false,
        wait_tx,
    });
    let DaemonMsg::Granted { lease_id, .. } = rx.try_recv().expect("lease reply") else {
        panic!("expected grant")
    };
    (actor, lease_id)
}

#[tokio::test]
async fn queued_attach_precedes_empty_discovery_even_when_join_wins() {
    let (mut actor, lease_id) = granted_actor().await;
    let mut child = Command::new("/bin/sleep")
        .arg("60")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .expect("child");
    let pid = child.id().expect("pid");
    let handle = ContainmentHandle::ProcessGroup {
        pgid: pid,
        root_pid: pid,
        start_time_ticks: process_start_time(pid).expect("identity"),
    };
    actor.abandon_grant(&lease_id);
    let discovery = actor
        .cleanup_tasks
        .join_next_with_id()
        .await
        .expect("discovery");
    assert!(matches!(discovery, Ok((_, Ok(())))));
    let (tx, mut rx) = mpsc::channel(4);
    tx.try_send(super::ActorCommand::Tick)
        .expect("enqueue tick");
    tx.try_send(super::ActorCommand::Attach {
        lease_id: lease_id.clone(),
        handle,
    })
    .expect("enqueue attach");
    assert!(actor.handle_cleanup_result(discovery, &mut rx));
    assert_eq!(
        actor.status_snapshot(None).locks.len(),
        1,
        "lock released before attached scope was checked"
    );
    let confirmed = timeout(WAIT, actor.cleanup_tasks.join_next_with_id())
        .await
        .expect("termination timeout")
        .expect("handle cleanup");
    assert!(child.try_wait().expect("poll").is_some());
    assert!(actor.handle_cleanup_result(confirmed, &mut rx));
    assert_eq!(actor.status_snapshot(None).locks, Vec::new());
}

#[tokio::test]
async fn failed_discovery_preserves_grace_and_lock_until_retry() {
    let (mut actor, lease_id) = granted_actor().await;
    actor.trigger_termination(&lease_id, "lost owner", true);
    let (id, _) = actor
        .cleanup_tasks
        .join_next_with_id()
        .await
        .expect("discovery")
        .expect("task");
    let (_, mut rx) = mpsc::channel(1);
    let error = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    assert!(actor.handle_cleanup_result(Ok((id, Err(error.into()))), &mut rx));
    let snapshot = actor.status_snapshot(None);
    let view = snapshot.running[0]
        .cleanup
        .as_ref()
        .expect("cleanup visible");
    assert_eq!(view.failures, 1);
    assert!(view.retry_in_sec.is_some());
    let cleanup = &actor.cleanups[&lease_id];
    assert_eq!(cleanup.grace, Duration::from_secs(1));
    assert_eq!(actor.status_snapshot(None).locks.len(), 1);
    actor.start_due_cleanups(cleanup.retry_at.expect("scheduled retry"));
    let result = actor
        .cleanup_tasks
        .join_next_with_id()
        .await
        .expect("retry");
    assert!(actor.handle_cleanup_result(result, &mut rx));
    assert_eq!(actor.status_snapshot(None).locks, Vec::new());
}

#[tokio::test]
async fn repeated_identity_mismatch_stalls_without_unlocking() {
    let (mut actor, lease_id) = granted_actor().await;
    actor.trigger_termination(&lease_id, "lost owner", true);
    let (_, mut rx) = mpsc::channel(1);
    for attempt in 1..=3 {
        let (id, _) = actor
            .cleanup_tasks
            .join_next_with_id()
            .await
            .expect("scheduled task")
            .expect("cleanup join");
        let mismatch = tinycorgi_core::platform::PlatformError::HandleMismatch {
            expected: 1,
            actual: 2,
        };
        assert!(actor.handle_cleanup_result(Ok((id, Err(mismatch))), &mut rx));
        let snapshot = actor.status_snapshot(None);
        let view = snapshot.running[0]
            .cleanup
            .as_ref()
            .expect("visible cleanup");
        assert_eq!(view.stalled, attempt == 3);
        assert!(view.handle_mismatch);
        assert_eq!(snapshot.locks.len(), 1);
        let retry = actor.cleanups[&lease_id].retry_at.expect("next retry");
        actor.start_due_cleanups(retry);
    }
    let confirmed = actor
        .cleanup_tasks
        .join_next_with_id()
        .await
        .expect("confirmation");
    assert!(actor.handle_cleanup_result(confirmed, &mut rx));
    assert_eq!(actor.status_snapshot(None).locks, Vec::new());
}

fn empty_telemetry() -> DaemonTelemetry {
    DaemonTelemetry {
        scheduler_trace: None,
        reservation_shadow: None,
        shadow_trace: None,
    }
}

fn roomy_host_pressure() -> HostPressureSample {
    HostPressureSample {
        mem_total_mb: 16 * 1024,
        mem_available_mb: 8 * 1024,
        logical_cores: 8,
        psi_memory_some_avg10: None,
        psi_memory_full_avg10: None,
        windows_commit_pct: None,
        mac_pressure_level: None,
    }
}

fn admission_payload(
    fingerprint: Fingerprint,
    worktree: &Path,
    wait_tx: mpsc::Sender<DaemonMsg>,
) -> super::EnqueuePayload {
    super::EnqueuePayload {
        fingerprint,
        session_id: "s_admission".into(),
        worktree_path: worktree.display().to_string(),
        git_tree_hash: None,
        raw_command: vec!["true".into()],
        priority: Priority::Normal,
        explicit_workers: Some(1),
        max_workers_cap: 1,
        memory_mb_hint: None,
        deadline_sec: Some(120),
        locks: Vec::new(),
        origin: IngressOrigin::CliRun,
        client_identity: None,
        retried: false,
        wait_tx,
    }
}

#[tokio::test]
async fn rejected_admission_is_sent_while_sqlite_write_is_blocked() {
    let (tmp, _, fingerprint, _) = actor_failure_inputs();
    let db_path = tmp.path().join("admission.db");
    let store_init = super::init_store_and_worker(&db_path, 1);
    let tx = store_init.tx.expect("store worker started");
    let worker = store_init.worker.expect("store worker handle");

    let lock_conn = rusqlite::Connection::open(&db_path).expect("open lock connection");
    lock_conn
        .busy_timeout(Duration::from_secs(2))
        .expect("set busy timeout");
    for _ in 0..100 {
        if lock_conn.execute_batch("BEGIN IMMEDIATE;").is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !lock_conn.is_autocommit(),
        "test must hold a SQLite write transaction"
    );

    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let pressure = HostPressureSample {
        mem_total_mb: 1024,
        mem_available_mb: 1024,
        logical_cores: 4,
        psi_memory_some_avg10: None,
        psi_memory_full_avg10: None,
        windows_commit_pct: None,
        mac_pressure_level: None,
    };
    let mut cfg = test_config();
    cfg.host.max_managed_memory_pct = 10;
    let mut actor = super::new_actor(
        cfg,
        backend,
        pressure,
        Vec::new(),
        HashMap::new(),
        Some(tx),
        empty_telemetry(),
    );
    actor.last_pressure_at = actor.now_monotonic();
    let (wait_tx, mut wait_rx) = mpsc::channel(8);
    actor.enqueue_request(admission_payload(fingerprint, tmp.path(), wait_tx));
    let reply = timeout(Duration::from_millis(750), wait_rx.recv())
        .await
        .expect("rejection must not wait for SQLite")
        .expect("rejection reply");
    let diagnosis_id = match reply {
        DaemonMsg::Rejected {
            budget: Some(_),
            exit_code_suggestion: 78,
            diagnosis_id: Some(id),
            ..
        } => id,
        other => panic!("expected immediate infeasible rejection: {other:?}"),
    };
    assert!(diagnosis_id.as_str().starts_with("ta_"));

    lock_conn.execute_batch("ROLLBACK;").expect("release lock");
    drop(lock_conn);
    drop(actor);
    tokio::task::spawn_blocking(move || worker.join().expect("persist worker exits"))
        .await
        .expect("join persist worker");

    let conn = rusqlite::Connection::open(&db_path).expect("open persisted db");
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM job_diagnostics WHERE job_id = ?1",
            [diagnosis_id.as_str()],
            |row| row.get(0),
        )
        .expect("query admission diagnosis");
    assert_eq!(count, 1, "admission diagnosis was not persisted");
}

#[tokio::test]
async fn stale_pressure_holds_new_leases_until_fresh_sample_arrives() {
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let mut actor = super::new_actor(
        test_config(),
        backend,
        roomy_host_pressure(),
        Vec::new(),
        HashMap::new(),
        None,
        empty_telemetry(),
    );
    actor.last_pressure_at = Duration::ZERO;
    actor.started_at =
        tokio::time::Instant::now() - super::MAX_PRESSURE_SAMPLE_AGE - Duration::from_secs(1);
    let (tmp, _, fingerprint, _) = actor_failure_inputs();
    let (wait_tx, mut wait_rx) = mpsc::channel(8);
    actor.enqueue_request(admission_payload(fingerprint, tmp.path(), wait_tx));
    match wait_rx.try_recv().expect("first admission reply") {
        DaemonMsg::Queued { .. } => {}
        other => panic!("stale pressure must not grant a lease: {other:?}"),
    }
    assert!(actor.status_snapshot(None).pressure_throttled);

    super::dispatch_actor_command(&mut actor, super::ActorCommand::Tick);
    while let Ok(reply) = wait_rx.try_recv() {
        assert!(
            !matches!(reply, DaemonMsg::Granted { .. }),
            "stale pressure granted a lease on tick: {reply:?}"
        );
    }

    super::dispatch_actor_command(
        &mut actor,
        super::ActorCommand::PressureSample(roomy_host_pressure()),
    );
    match wait_rx.try_recv().expect("grant after fresh sample") {
        DaemonMsg::Granted { .. } => {}
        other => panic!("fresh sample must release stale hold: {other:?}"),
    }
    assert!(!actor.status_snapshot(None).pressure_throttled);
}

#[tokio::test]
async fn consecutive_pressure_probe_failures_enter_and_recover_from_hold() {
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let mut actor = super::new_actor(
        test_config(),
        backend,
        roomy_host_pressure(),
        Vec::new(),
        HashMap::new(),
        None,
        empty_telemetry(),
    );
    actor.last_pressure_at = actor.now_monotonic();
    for _ in 1..super::MAX_CONSECUTIVE_PRESSURE_FAILURES {
        super::dispatch_actor_command(&mut actor, super::ActorCommand::PressureProbeFailed);
        assert!(
            !actor.status_snapshot(None).pressure_throttled,
            "hold entered before failure threshold"
        );
    }
    super::dispatch_actor_command(&mut actor, super::ActorCommand::PressureProbeFailed);
    assert!(actor.status_snapshot(None).pressure_throttled);

    super::dispatch_actor_command(
        &mut actor,
        super::ActorCommand::PressureSample(roomy_host_pressure()),
    );
    assert!(!actor.status_snapshot(None).pressure_throttled);
    assert_eq!(actor.pressure_probe_failures, 0);
}
