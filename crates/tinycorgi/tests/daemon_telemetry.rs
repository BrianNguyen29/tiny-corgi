//! End-to-end coverage for persisted execution measurements and efficiency stats.
#![cfg(unix)]

use std::path::Path;
use std::time::Duration;

use tempfile::TempDir;
use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_core::platform::process_start_time;
use tinycorgi_core::scheduler::ratchet_reservation_mb;
use tinycorgi_protocol::{
    ClientMsg, ContainmentHandle, DaemonMsg, Fingerprint, IngressOrigin, LeaseId, OutcomeClass,
    Priority,
};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);
const TEST_CONFIG: &str = "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 128\n\
    default_max_workers = 2\n[pressure]\nlinux_psi_memory_some_high = 100.0\n\
    linux_psi_memory_full_high = 100.0\n[policy]\ndefault_deadline_sec = 120\nkill_grace_sec = 1\n";

#[derive(Clone, Copy)]
enum PeakSpec {
    None,
    AboveGrant(u64),
    AboveUsage(u64),
}

#[derive(Clone, Copy)]
struct ReportSpec {
    usage_above_grant_mb: Option<u64>,
    peak: PeakSpec,
    cpu_usage_usec: Option<u64>,
    reclaim_confirmed: Option<bool>,
    legacy_wire: bool,
}

struct CaseResult {
    lease: String,
    granted_mb: u64,
    final_reservation_mb: u64,
    peak_mb: Option<u64>,
}

async fn connect(socket: &Path) -> UnixStream {
    tinycorgi_core::ipc::unix::connect_verified(socket)
        .await
        .expect("connect to daemon socket")
}

async fn start_daemon(socket: &Path, config: &Path, db: &Path, slice: &str) -> Child {
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .args(["daemon", "--socket"])
        .arg(socket)
        .arg("--config")
        .arg(config)
        .arg("--db")
        .arg(db)
        .env("TINYCORGI_SLICE", slice)
        .env_remove("TINYCORGI_SOCKET")
        .env_remove("TINYCORGI_DB")
        .env_remove("TINYCORGI_LEASE")
        .kill_on_drop(true)
        .spawn()
        .expect("spawn tinycorgi daemon");
    for _ in 0..240 {
        if socket.exists()
            && tinycorgi_core::ipc::unix::connect_verified(socket)
                .await
                .is_ok()
        {
            return daemon;
        }
        if let Some(status) = daemon.try_wait().expect("poll test daemon") {
            panic!("test daemon exited before listening: {status}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("test daemon did not listen on {}", socket.display());
}

async fn stop_daemon(mut daemon: Child) {
    if let Some(pid) = daemon.id() {
        let pid = i32::try_from(pid).expect("pid fits i32");
        // SAFETY: terminates the isolated test daemon spawned above with SIGTERM.
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
    }
    if timeout(Duration::from_secs(5), daemon.wait())
        .await
        .is_err()
    {
        let _ = daemon.kill().await;
        let _ = daemon.wait().await;
    }
}

async fn request_lease(
    stream: &mut UnixStream,
    worktree: &Path,
    fingerprint: &Fingerprint,
) -> (LeaseId, u64) {
    write_frame(
        stream,
        &ClientMsg::LeaseRequest {
            fingerprint: fingerprint.clone(),
            session_id: "s_telemetry".to_string(),
            worktree_path: worktree.to_string_lossy().into_owned(),
            git_tree_hash: None,
            raw_command: vec!["cargo".to_string(), "test".to_string()],
            priority: Priority::Normal,
            explicit_workers: Some(1),
            max_workers_cap: 1,
            memory_mb_hint: Some(64),
            deadline_sec: Some(120),
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            client_start_time: process_start_time(std::process::id())
                .expect("test process has a start time"),
            retried: false,
        },
    )
    .await
    .expect("send lease request");
    loop {
        match timeout(WAIT, read_frame::<_, DaemonMsg>(stream))
            .await
            .expect("lease reply timeout")
            .expect("read lease reply")
        {
            DaemonMsg::Granted {
                lease_id,
                reservation_mb,
                ..
            } => return (lease_id, reservation_mb),
            DaemonMsg::Queued { .. } => {}
            other => panic!("unexpected lease reply: {other:?}"),
        }
    }
}

async fn attach_workload(stream: &mut UnixStream, lease_id: &LeaseId) -> Child {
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
        stream,
        &ClientMsg::Attached {
            lease_id: lease_id.clone(),
            handle,
        },
    )
    .await
    .expect("attach workload containment");
    workload
}

async fn send_heartbeat(stream: &mut UnixStream, lease_id: &LeaseId, usage_mb: u64) {
    write_frame(
        stream,
        &ClientMsg::Heartbeat {
            lease_id: lease_id.clone(),
            usage_mb,
            cpu_pct: 0.0,
        },
    )
    .await
    .expect("send heartbeat");
    match timeout(WAIT, read_frame::<_, DaemonMsg>(stream))
        .await
        .expect("heartbeat reply timeout")
        .expect("read heartbeat reply")
    {
        DaemonMsg::HeartbeatAck {
            should_cancel: false,
            ..
        } => {}
        other => panic!("unexpected heartbeat reply: {other:?}"),
    }
}

fn build_report(lease_id: &LeaseId, spec: &ReportSpec, peak_mb: Option<u64>) -> ClientMsg {
    ClientMsg::Report {
        lease_id: lease_id.clone(),
        duration_ms: 25,
        exit_code: Some(0),
        signal: None,
        peak_mb,
        cgroup_peak_mb: None,
        cpu_usage_usec: spec.cpu_usage_usec,
        reclaim_confirmed: spec.reclaim_confirmed,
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

async fn send_report(stream: &mut UnixStream, report: &ClientMsg, legacy_wire: bool) {
    if legacy_wire {
        let mut legacy = serde_json::to_value(report).expect("encode legacy report");
        let fields = legacy.as_object_mut().expect("report object");
        fields.remove("cpu_usage_usec");
        fields.remove("reclaim_confirmed");
        write_frame(stream, &legacy)
            .await
            .expect("send legacy report");
    } else {
        write_frame(stream, report).await.expect("send report");
    }
}

async fn expect_diagnosis(
    stream: &mut UnixStream,
    lease_id: &LeaseId,
    granted_mb: u64,
    final_reservation_mb: u64,
    spec: &ReportSpec,
) {
    match timeout(WAIT, read_frame::<_, DaemonMsg>(stream))
        .await
        .expect("report reply timeout")
        .expect("read report reply")
    {
        DaemonMsg::DiagnosisResult { diagnosis, .. } => {
            assert_eq!(&diagnosis.job_id, lease_id);
            assert_eq!(diagnosis.classification, OutcomeClass::Passed);
            assert_eq!(diagnosis.execution.reservation_mb, final_reservation_mb);
            let measurements = diagnosis
                .execution
                .measurements
                .as_ref()
                .expect("granted reservation is always persisted");
            assert_eq!(measurements.granted_mb, Some(granted_mb));
            assert_eq!(measurements.cpu_usage_usec, spec.cpu_usage_usec);
            assert_eq!(measurements.reclaim_confirmed, spec.reclaim_confirmed);
        }
        other => panic!("unexpected report reply: {other:?}"),
    }
}

async fn report_case(
    socket: &Path,
    worktree: &Path,
    fingerprint: &Fingerprint,
    spec: ReportSpec,
) -> CaseResult {
    let mut stream = connect(socket).await;
    let (lease_id, granted_mb) = request_lease(&mut stream, worktree, fingerprint).await;
    let mut workload = attach_workload(&mut stream, &lease_id).await;
    let usage_mb = spec
        .usage_above_grant_mb
        .map(|delta| granted_mb.saturating_add(delta));
    let final_reservation_mb = if let Some(usage_mb) = usage_mb {
        send_heartbeat(&mut stream, &lease_id, usage_mb).await;
        ratchet_reservation_mb(granted_mb, usage_mb)
    } else {
        granted_mb
    };
    let peak_mb = match spec.peak {
        PeakSpec::None => None,
        PeakSpec::AboveGrant(delta) => Some(granted_mb.saturating_add(delta)),
        PeakSpec::AboveUsage(delta) => Some(
            usage_mb
                .expect("usage-relative peak requires a heartbeat")
                .saturating_add(delta),
        ),
    };
    if let (Some(usage), Some(peak)) = (usage_mb, peak_mb) {
        assert!(
            peak >= usage,
            "measured peak must cover observed heartbeat usage"
        );
    }
    let report = build_report(&lease_id, &spec, peak_mb);
    send_report(&mut stream, &report, spec.legacy_wire).await;
    expect_diagnosis(
        &mut stream,
        &lease_id,
        granted_mb,
        final_reservation_mb,
        &spec,
    )
    .await;
    let _ = timeout(Duration::from_secs(5), workload.wait()).await;
    CaseResult {
        lease: lease_id.as_str().to_string(),
        granted_mb,
        final_reservation_mb,
        peak_mb,
    }
}

async fn explain_json(db: &Path, lease: &str) -> serde_json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .args(["explain", lease, "--json", "--db"])
        .arg(db)
        .output()
        .await
        .expect("run explain");
    assert!(
        output.status.success(),
        "explain {lease} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("explain JSON")
}

async fn stats_json(db: &Path) -> serde_json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_tinycorgi"))
        .args(["stats", "--db"])
        .arg(db)
        .args(["--since", "24h", "--efficiency", "--json"])
        .output()
        .await
        .expect("run stats");
    assert!(
        output.status.success(),
        "stats failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("stats JSON")
}

fn test_fingerprint() -> Fingerprint {
    Fingerprint {
        repo_id: "repo_telemetry".to_string(),
        runner: "cargo".to_string(),
        subcommand: "test".to_string(),
        normalized_target: "default".to_string(),
    }
}

async fn run_cases(
    socket: &Path,
    worktree: &Path,
    fingerprint: &Fingerprint,
) -> (CaseResult, CaseResult, CaseResult) {
    let full = report_case(
        socket,
        worktree,
        fingerprint,
        ReportSpec {
            usage_above_grant_mb: Some(1_024),
            peak: PeakSpec::AboveUsage(64),
            cpu_usage_usec: Some(1_234_567),
            reclaim_confirmed: Some(true),
            legacy_wire: false,
        },
    )
    .await;
    assert!(
        full.final_reservation_mb > full.granted_mb,
        "heartbeat must ratchet the final reservation"
    );
    let legacy = report_case(
        socket,
        worktree,
        fingerprint,
        ReportSpec {
            usage_above_grant_mb: None,
            peak: PeakSpec::AboveGrant(64),
            cpu_usage_usec: None,
            reclaim_confirmed: None,
            legacy_wire: true,
        },
    )
    .await;
    let zero = report_case(
        socket,
        worktree,
        fingerprint,
        ReportSpec {
            usage_above_grant_mb: None,
            peak: PeakSpec::None,
            cpu_usage_usec: Some(0),
            reclaim_confirmed: Some(false),
            legacy_wire: false,
        },
    )
    .await;
    (full, legacy, zero)
}

async fn assert_full_explain(db: &Path, full: &CaseResult) {
    let json = explain_json(db, &full.lease).await;
    let peak = full.peak_mb.expect("full peak");
    assert!(
        peak < full.final_reservation_mb,
        "full peak is under reservation"
    );
    assert_eq!(
        json["execution"]["reservation_mb"],
        serde_json::json!(full.final_reservation_mb)
    );
    assert_eq!(json["execution"]["peak_mb"], serde_json::json!(peak));
    assert_eq!(
        json["execution"]["measurements"]["granted_mb"],
        serde_json::json!(full.granted_mb)
    );
    assert_eq!(
        json["execution"]["measurements"]["cpu_usage_usec"],
        serde_json::json!(1_234_567)
    );
    assert_eq!(
        json["execution"]["measurements"]["reclaim_confirmed"],
        serde_json::json!(true)
    );
}

async fn assert_legacy_explain(db: &Path, legacy: &CaseResult) {
    let json = explain_json(db, &legacy.lease).await;
    let peak = legacy.peak_mb.expect("legacy peak");
    assert!(
        peak > legacy.final_reservation_mb,
        "legacy peak is over reservation"
    );
    let measurements = json["execution"]["measurements"]
        .as_object()
        .expect("legacy measurements object");
    assert_eq!(
        measurements.get("granted_mb"),
        Some(&serde_json::json!(legacy.granted_mb))
    );
    assert!(!measurements.contains_key("cpu_usage_usec"));
    assert!(!measurements.contains_key("reclaim_confirmed"));
    assert_eq!(json["execution"]["peak_mb"], serde_json::json!(peak));
}

async fn assert_zero_explain(db: &Path, zero: &CaseResult) {
    let json = explain_json(db, &zero.lease).await;
    assert_eq!(
        json["execution"]["measurements"]["granted_mb"],
        serde_json::json!(zero.granted_mb)
    );
    assert_eq!(
        json["execution"]["measurements"]["cpu_usage_usec"],
        serde_json::json!(0)
    );
    assert_eq!(
        json["execution"]["measurements"]["reclaim_confirmed"],
        serde_json::json!(false)
    );
    assert!(json["execution"].get("peak_mb").is_none());
}

async fn assert_stats(db: &Path, full: &CaseResult, legacy: &CaseResult) {
    let stats = stats_json(db).await;
    assert_eq!(stats["runs"], serde_json::json!(3));
    assert_eq!(stats["passed"], serde_json::json!(3));
    assert_eq!(stats["measured_peaks"], serde_json::json!(2));
    let efficiency = &stats["efficiency"];
    assert_eq!(efficiency["forecast_samples"], serde_json::json!(2));
    assert_eq!(efficiency["reservation_samples"], serde_json::json!(2));
    assert_eq!(efficiency["cpu_samples"], serde_json::json!(2));
    assert_eq!(efficiency["reclaim_samples"], serde_json::json!(2));
    assert_eq!(efficiency["reclaim_confirmed"], serde_json::json!(1));
    assert_eq!(efficiency["worker_samples"], serde_json::json!(3));
    assert_eq!(efficiency["mean_workers"], serde_json::json!(1.0));
    assert_eq!(efficiency["cancelled"], serde_json::json!(0));
    // A startup queue notice can supply a reason, but these jobs request no locks.
    let reasons = efficiency["queue_reason_samples"]
        .as_u64()
        .expect("queue_reason_samples is an integer");
    assert_eq!(
        efficiency["lock_waits"],
        serde_json::json!((reasons > 0).then_some(0))
    );
    assert_eq!(efficiency["fail_open_runs"], serde_json::Value::Null);
    assert_eq!(efficiency["over_reservation"], serde_json::json!(1));
    assert_eq!(
        efficiency["mean_cpu_usage_usec"].as_f64(),
        Some(1_234_567.0 / 2.0)
    );
    let full_peak = full.peak_mb.expect("full peak");
    let legacy_peak = legacy.peak_mb.expect("legacy peak");
    let expected_error = ((full_peak.abs_diff(full.granted_mb)
        + legacy_peak.abs_diff(legacy.granted_mb)) as f64)
        / 2.0;
    assert_eq!(
        efficiency["mean_absolute_grant_error_mb"].as_f64(),
        Some(expected_error)
    );
    let expected_ratio = f64::midpoint(
        full_peak as f64 / full.final_reservation_mb as f64,
        legacy_peak as f64 / legacy.final_reservation_mb as f64,
    );
    assert_eq!(efficiency["underestimated"], 2);
    assert_eq!(efficiency["overestimated"], 0);
    assert!(
        (efficiency["mean_peak_to_reserved"]
            .as_f64()
            .expect("mean peak to reserved")
            - expected_ratio)
            .abs()
            < 1e-9
    );
}

#[tokio::test]
async fn daemon_persists_measurements_and_stats_keep_missing_samples() {
    let tmp = TempDir::new().expect("tempdir");
    let socket = tmp.path().join("daemon.sock");
    let db = tmp.path().join("history.db");
    let config = tmp.path().join("host.toml");
    std::fs::write(&config, TEST_CONFIG).expect("write test config");
    let slice = format!("tinycorgi_telemetry_{}", std::process::id());
    let daemon = start_daemon(&socket, &config, &db, &slice).await;
    let fingerprint = test_fingerprint();
    let (full, legacy, zero) = run_cases(&socket, tmp.path(), &fingerprint).await;
    stop_daemon(daemon).await;

    assert_full_explain(&db, &full).await;
    assert_legacy_explain(&db, &legacy).await;
    assert_zero_explain(&db, &zero).await;
    assert_stats(&db, &full, &legacy).await;
}
