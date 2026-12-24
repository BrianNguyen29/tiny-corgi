//! Opt-in single retry for `OomKilled.EnvironmentalPressure` (`docs/DIAGNOSTICS.md` §5).
//!
//! A scripted IPC peer stands in for the daemon so the client's retry contract is observable
//! without a real cgroup OOM: the peer grants the original lease, classifies the first run as
//! environmental pressure, and then answers the retry request the client is allowed to send.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::{SystemTime, UNIX_EPOCH};

use tempfile::TempDir;

#[path = "support/timing.rs"]
mod timing;
use tinycorgi_core::ipc::{read_frame, write_frame};
#[cfg(target_os = "linux")]
use tinycorgi_core::store::{HistoryStore, RecordedRun};
use tinycorgi_protocol::{
    ClientMsg, DaemonMsg, DiagnosisPayload, ExecutionSummary, Fingerprint, IngressOrigin, LeaseId,
    OutcomeClass, RecommendedAction, RecommendedActionType, SessionId,
};
#[cfg(target_os = "linux")]
use tinycorgi_protocol::{ContainmentHandle, HostStatusSnapshot, LockKey};

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

/// Lease replies and report classifications the scripted peer hands out in order.
#[derive(Default)]
struct Script {
    grants: Vec<DaemonMsg>,
    classifications: Vec<OutcomeClass>,
    withhold_retry_permission: bool,
}

/// Everything the scripted peer observed, in the order the client sent it.
#[derive(Default)]
struct Observed {
    requests: Vec<ClientMsg>,
    reports: Vec<ClientMsg>,
}

struct ScriptedDaemon {
    socket: PathBuf,
    observed: Arc<Mutex<Observed>>,
}

impl ScriptedDaemon {
    fn start(dir: &Path, script: Script) -> Self {
        let socket = dir.join("ipc/scripted.sock");
        let listener =
            tinycorgi_core::ipc::unix::bind_listener(&socket).expect("bind scripted ipc");
        let observed = Arc::new(Mutex::new(Observed::default()));
        let script = Arc::new(Mutex::new(script));
        let shared = Arc::clone(&observed);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve(stream, Arc::clone(&script), Arc::clone(&shared)));
            }
        });
        Self { socket, observed }
    }

    fn requests(&self) -> Vec<ClientMsg> {
        self.observed
            .lock()
            .expect("observed lock")
            .requests
            .clone()
    }

    fn lease_requests(&self) -> Vec<ClientMsg> {
        self.requests()
            .into_iter()
            .filter(|msg| matches!(msg, ClientMsg::LeaseRequest { .. }))
            .collect()
    }

    fn reports(&self) -> Vec<ClientMsg> {
        self.observed.lock().expect("observed lock").reports.clone()
    }
}

async fn serve(
    mut stream: tokio::net::UnixStream,
    script: Arc<Mutex<Script>>,
    observed: Arc<Mutex<Observed>>,
) {
    loop {
        let Ok(msg) = read_frame::<_, ClientMsg>(&mut stream).await else {
            return;
        };
        let reply = match &msg {
            ClientMsg::LeaseRequest { .. } => {
                observed
                    .lock()
                    .expect("observed lock")
                    .requests
                    .push(msg.clone());
                let mut script = script.lock().expect("script lock");
                if script.grants.is_empty() {
                    Some(DaemonMsg::Rejected {
                        reason: "scripted daemon has no further grant".to_string(),
                        exit_code_suggestion: 75,
                        agent_hint: String::new(),
                        diagnosis_id: None,
                        budget: None,
                    })
                } else {
                    Some(script.grants.remove(0))
                }
            }
            ClientMsg::Reannounce { .. } | ClientMsg::Heartbeat { .. } => {
                Some(DaemonMsg::HeartbeatAck {
                    should_cancel: false,
                    cancel_reason: None,
                })
            }
            ClientMsg::Report { lease_id, .. } => {
                observed
                    .lock()
                    .expect("observed lock")
                    .reports
                    .push(msg.clone());
                let mut script = script.lock().expect("script lock");
                let classification = if script.classifications.is_empty() {
                    OutcomeClass::Passed
                } else {
                    script.classifications.remove(0)
                };
                Some(DaemonMsg::DiagnosisResult {
                    diagnosis: Box::new(diagnosis_for(lease_id, classification)),
                    retry_allowed: !script.withhold_retry_permission
                        && classification == OutcomeClass::OomKilledEnvironmentalPressure,
                })
            }
            _ => None,
        };
        if let Some(reply) = reply
            && (write_frame(&mut stream, &reply).await.is_err()
                || matches!(reply, DaemonMsg::DiagnosisResult { .. }))
        {
            // The production daemon closes the connection after answering Report.
            return;
        }
    }
}

fn diagnosis_for(lease_id: &LeaseId, classification: OutcomeClass) -> DiagnosisPayload {
    DiagnosisPayload {
        schema_version: 1,
        job_id: lease_id.clone(),
        session_id: SessionId::try_new("scripted_session").expect("session"),
        fingerprint: Fingerprint {
            repo_id: "scripted_repo".to_string(),
            runner: "cargo".to_string(),
            subcommand: "test".to_string(),
            normalized_target: "default".to_string(),
        },
        execution: ExecutionSummary {
            queue_ms: None,
            queue_reason: None,
            peak_mb: None,
            command: vec!["cargo".to_string(), "test".to_string()],
            cwd: "/tmp/scripted".to_string(),
            allocated_workers: 4,
            explicit_workers: None,
            forecast_mb: None,
            reservation_mb: 1024,
            memory_high_mb: None,
            memory_max_mb: None,
            measurements: None,
            duration_ms: 5,
            exit_code: Some(137),
            signal: None,
        },
        classification,
        retried: false,
        flaky_candidate: false,
        evidence: vec![tinycorgi_protocol::Evidence::CgroupOomKill {
            count: 1,
            memory_high_events: 2,
            memory_max_mb: Some(1024),
        }],
        recommended_action: RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: String::new(),
        },
    }
}

/// Returns a lease ID that is unique per process and call so containment scopes never collide.
fn scripted_lease() -> LeaseId {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    LeaseId::try_new(format!("tc_script{}_{n}", std::process::id())).expect("lease id")
}

fn granted(lease: LeaseId, workers: u32, deadline_sec: u64) -> DaemonMsg {
    DaemonMsg::Granted {
        lease_id: lease,
        allocated_workers: workers,
        reservation_mb: 512,
        memory_high_mb: Some(768),
        memory_max_mb: Some(1024),
        cpu_weight: 100,
        deadline_sec,
        degraded_mode: false,
    }
}

/// Writes a fake `cargo` that records its argv and fails only on the first invocation.
fn write_fake_cargo(runner_dir: &Path, state_dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let bin = runner_dir.join("bin/cargo");
    let argv_log = state_dir.join("argv.log");
    let count_file = state_dir.join("runs.count");
    fs::create_dir_all(bin.parent().expect("bin parent")).expect("create bin dir");
    fs::write(
        &bin,
        "#!/bin/sh\n\
         echo \"$@\" >> \"$TINYCORGI_TEST_ARGV\"\n\
         runs=0\n\
         [ -f \"$TINYCORGI_TEST_COUNT\" ] && runs=$(cat \"$TINYCORGI_TEST_COUNT\")\n\
         runs=$((runs + 1))\n\
         echo \"$runs\" > \"$TINYCORGI_TEST_COUNT\"\n\
         [ \"$runs\" -eq 1 ] && exit 137\n\
         exit 0\n",
    )
    .expect("write fake cargo");
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).expect("chmod fake cargo");
    (bin, argv_log, count_file)
}

fn write_config(path: &Path, retry_on: &[&str]) {
    let retry_list = retry_on
        .iter()
        .map(|class| format!("\"{class}\""))
        .collect::<Vec<_>>()
        .join(", ");
    fs::write(
        path,
        format!(
            "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\ndefault_max_workers = 8\n\
             \n[policy]\ndefault_deadline_sec = 120\nkill_grace_sec = 1\nretry_on = [{retry_list}]\n"
        ),
    )
    .expect("write host config");
}

struct Fixture {
    daemon: ScriptedDaemon,
    _state_dir: TempDir,
    _runner_dir: TempDir,
    config: PathBuf,
    cargo: PathBuf,
    argv_log: PathBuf,
    count_file: PathBuf,
    trace: PathBuf,
}

fn fixture(retry_on: &[&str], script: Script) -> Fixture {
    let state_dir = timing::timing_tempdir().expect("timing fixture directory");
    // The state directory may live on tmpfs mounted with `noexec`.
    let runner_dir = TempDir::new().expect("runner fixture directory");
    let daemon = ScriptedDaemon::start(state_dir.path(), script);
    let config = state_dir.path().join("host.toml");
    write_config(&config, retry_on);
    let (cargo, argv_log, count_file) = write_fake_cargo(runner_dir.path(), state_dir.path());
    Fixture {
        trace: state_dir.path().join("job-trace.json"),
        daemon,
        _state_dir: state_dir,
        _runner_dir: runner_dir,
        config,
        cargo,
        argv_log,
        count_file,
    }
}

fn managed_command(fixture: &Fixture) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(tinycorgi_bin());
    command
        .arg("run")
        .arg("--no-autostart")
        .arg("--socket")
        .arg(&fixture.daemon.socket)
        .arg("--config")
        .arg(&fixture.config)
        .arg("--")
        .arg(&fixture.cargo)
        .arg("test")
        .env_remove("TINYCORGI_LEASE")
        .env("TINYCORGI_BENCH_JOB_TRACE", &fixture.trace)
        .env("TINYCORGI_TEST_ARGV", &fixture.argv_log)
        .env("TINYCORGI_TEST_COUNT", &fixture.count_file)
        .env("TINYCORGI_CLIENT_HEARTBEAT_MS", "50")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    command
}

async fn run_managed(fixture: &Fixture) -> std::process::Output {
    managed_command(fixture)
        .output()
        .await
        .expect("run managed command")
}

fn argv_lines(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

fn lease_fields(msg: &ClientMsg) -> (&str, Option<u32>, u32, Option<u64>, bool) {
    let ClientMsg::LeaseRequest {
        session_id,
        explicit_workers,
        max_workers_cap,
        deadline_sec,
        retried,
        ..
    } = msg
    else {
        panic!("expected a lease request");
    };
    (
        session_id.as_str(),
        *explicit_workers,
        *max_workers_cap,
        *deadline_sec,
        *retried,
    )
}

#[tokio::test]
async fn empty_policy_default_never_retries() {
    let mut script = Script::default();
    script.grants.push(granted(scripted_lease(), 4, 120));
    script
        .classifications
        .push(OutcomeClass::OomKilledEnvironmentalPressure);
    let fixture = fixture(&[], script);

    let output = run_managed(&fixture).await;

    assert_eq!(output.status.code(), Some(137));
    assert_eq!(fixture.daemon.lease_requests().len(), 1);
    assert_eq!(argv_lines(&fixture.argv_log).len(), 1);
    assert!(
        !String::from_utf8_lossy(&output.stderr).contains("retrying once"),
        "a policy without retry_on must stay silent about retries"
    );
}

#[tokio::test]
async fn environmental_diagnosis_without_daemon_permission_does_not_retry() {
    let script = Script {
        grants: vec![granted(scripted_lease(), 4, 120)],
        classifications: vec![OutcomeClass::OomKilledEnvironmentalPressure],
        withhold_retry_permission: true,
    };
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);
    let output = run_managed(&fixture).await;

    assert_eq!(output.status.code(), Some(137));
    assert_eq!(fixture.daemon.lease_requests().len(), 1);
    assert_eq!(argv_lines(&fixture.argv_log).len(), 1);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("outcome=OomKilled.EnvironmentalPressure"),
        "{stderr}"
    );
    assert!(!stderr.contains("retrying once"), "{stderr}");
}

#[tokio::test]
async fn environmental_pressure_retries_once_with_half_the_workers() {
    let mut script = Script::default();
    script.grants.push(granted(scripted_lease(), 4, 120));
    script.grants.push(granted(scripted_lease(), 2, 110));
    script
        .classifications
        .push(OutcomeClass::OomKilledEnvironmentalPressure);
    script.classifications.push(OutcomeClass::Passed);
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);

    let output = run_managed(&fixture).await;

    let stderr = String::from_utf8_lossy(&output.stderr);
    let requests = fixture.daemon.lease_requests();
    assert_eq!(requests.len(), 2, "exactly one retry request: {stderr}");

    let (session, explicit, cap, deadline, retried) = lease_fields(&requests[0]);
    assert_eq!(explicit, None);
    assert_eq!(cap, 8);
    assert_eq!(deadline, None);
    assert!(!retried);

    let (retry_session, retry_explicit, retry_cap, retry_deadline, retry_retried) =
        lease_fields(&requests[1]);
    assert_eq!(
        retry_session, session,
        "the retry keeps the original session"
    );
    assert_eq!(retry_explicit, None);
    assert_eq!(retry_cap, 2, "W_retry = max(1, floor(W / 2))");
    let retry_deadline = retry_deadline.expect("the retry sends an explicit runtime limit");
    assert!(
        (110..=115).contains(&retry_deadline),
        "the retry limit is the remaining budget minus the queue reserve, got {retry_deadline}"
    );
    assert!(retry_retried, "the daemon must record retried provenance");
    assert_eq!(fixture.daemon.reports().len(), 2, "both attempts report");

    let argv = argv_lines(&fixture.argv_log);
    assert_eq!(argv.len(), 2, "the retry really runs: {argv:?}");
    assert!(argv[0].contains("-j 4"), "original shaping: {}", argv[0]);
    assert!(argv[1].contains("-j 2"), "retry shaping: {}", argv[1]);

    assert_eq!(
        output.status.code(),
        Some(0),
        "the retry's exit code wins: {stderr}"
    );
    assert!(stderr.contains("retrying once"), "{stderr}");

    // The benchmark contract keeps the first attempt at the configured path; the retry lands
    // beside it so a trace consumer still reads one artifact per configured job.
    let first_trace = read_trace(&fixture.trace);
    assert_eq!(first_trace["allocated_workers"], 4);
    assert_eq!(first_trace["exit_code"], 137);
    let mut retry_name = fixture.trace.clone().into_os_string();
    retry_name.push(".retry");
    let retry_trace = read_trace(&PathBuf::from(retry_name));
    assert_eq!(retry_trace["allocated_workers"], 2);
    assert_eq!(retry_trace["exit_code"], 0);
}

#[tokio::test]
async fn signal_to_the_client_cancels_without_retrying_an_oom_diagnosis() {
    let script = Script {
        grants: vec![granted(scripted_lease(), 4, 120)],
        classifications: vec![OutcomeClass::OomKilledEnvironmentalPressure],
        ..Script::default()
    };
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);
    let program = fs::read_to_string(&fixture.cargo).expect("read fixture runner");
    fs::write(
        &fixture.cargo,
        program.replace("[ \"$runs\" -eq 1 ] && exit 137", "exec sleep 60"),
    )
    .expect("keep the first attempt alive until the signal");
    let child = managed_command(&fixture)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn managed client");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !fixture.count_file.exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("first workload started");
    let pid = child.id().expect("client pid");
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("signal client")
            .success()
    );
    let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .expect("client cancels the workload")
        .expect("wait for managed client");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("outcome=OomKilled.EnvironmentalPressure"),
        "{stderr}"
    );
    assert!(!stderr.contains("retrying once"), "{stderr}");
    assert_eq!(fixture.daemon.lease_requests().len(), 1);
    assert_eq!(argv_lines(&fixture.argv_log).len(), 1);
}

#[tokio::test]
async fn signal_cancels_the_retry_while_waiting_for_its_grant() {
    let script = Script {
        grants: vec![
            granted(scripted_lease(), 4, 120),
            DaemonMsg::Queued {
                position: 1,
                reason: "fixture withholding the retry grant".to_owned(),
                reason_group: None,
                estimated_wait_sec: None,
                headroom_mb: 512,
                queue_remaining_ms: None,
            },
        ],
        classifications: vec![OutcomeClass::OomKilledEnvironmentalPressure],
        ..Script::default()
    };
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);
    let child = managed_command(&fixture)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn managed client");
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture.daemon.lease_requests().len() < 2 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("retry request reached the daemon");
    let pid = child.id().expect("client pid");
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("signal client")
            .success()
    );
    let output = tokio::time::timeout(Duration::from_secs(3), child.wait_with_output())
        .await
        .expect("client leaves the queue before its five-second retry limit")
        .expect("wait for managed client");
    assert_eq!(output.status.code(), Some(137));
    assert_eq!(fixture.daemon.lease_requests().len(), 2);
    assert_eq!(argv_lines(&fixture.argv_log).len(), 1);
}

#[tokio::test]
async fn retry_cannot_run_past_the_original_deadline_without_daemon_cancellation() {
    let mut script = Script::default();
    // Reserve more than the retry's 5 s queue allowance and 10 s execution minimum so
    // slow fixture startup cannot accidentally turn this into a test of retry eligibility.
    script.grants.push(granted(scripted_lease(), 4, 22));
    script.grants.push(granted(scripted_lease(), 2, 10));
    script
        .classifications
        .push(OutcomeClass::OomKilledEnvironmentalPressure);
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);
    let program = fs::read_to_string(&fixture.cargo).expect("read fixture runner");
    fs::write(
        &fixture.cargo,
        program.replace("exit 0\n", "exec sleep 180\n"),
    )
    .expect("stall only the second attempt");

    // This watchdog bounds the test on a loaded host. The diagnostic and two invocations below
    // establish that the client's earlier deadline actually fired.
    let output = tokio::time::timeout(Duration::from_secs(90), run_managed(&fixture))
        .await
        .expect("client enforces the deadline without a daemon cancellation");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_ne!(output.status.code(), Some(0));
    assert!(stderr.contains("original deadline exceeded"), "{stderr}");
    assert_eq!(fixture.daemon.lease_requests().len(), 2);
    assert_eq!(argv_lines(&fixture.argv_log).len(), 2);
}

fn read_trace(path: &Path) -> serde_json::Value {
    let raw = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("trace {} missing: {error}", path.display()));
    serde_json::from_str(&raw).expect("trace is one JSON object")
}

#[tokio::test]
async fn memory_regression_classification_never_retries() {
    let mut script = Script::default();
    script.grants.push(granted(scripted_lease(), 4, 120));
    script
        .classifications
        .push(OutcomeClass::OomKilledSuspectedMemoryRegression);
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);

    let output = run_managed(&fixture).await;

    assert_eq!(output.status.code(), Some(137));
    assert_eq!(fixture.daemon.lease_requests().len(), 1);
    assert_eq!(argv_lines(&fixture.argv_log).len(), 1);
}

#[tokio::test]
async fn rejected_retry_preserves_the_original_exit_without_a_duplicate_run() {
    let mut script = Script::default();
    script.grants.push(granted(scripted_lease(), 4, 120));
    script
        .classifications
        .push(OutcomeClass::OomKilledEnvironmentalPressure);
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);

    let output = run_managed(&fixture).await;

    assert_eq!(
        output.status.code(),
        Some(137),
        "a refused retry keeps the original outcome"
    );
    assert_eq!(fixture.daemon.lease_requests().len(), 2);
    assert_eq!(
        argv_lines(&fixture.argv_log).len(),
        1,
        "a refused retry must never launch the workload"
    );
}

#[tokio::test]
async fn retry_grant_beyond_the_original_budget_never_starts_a_workload() {
    let mut script = Script::default();
    script.grants.push(granted(scripted_lease(), 4, 120));
    // The peer grants a lease that outlives the original deadline the caller already paid for.
    script.grants.push(granted(scripted_lease(), 2, 600));
    script
        .classifications
        .push(OutcomeClass::OomKilledEnvironmentalPressure);
    let fixture = fixture(&["OomKilled.EnvironmentalPressure"], script);

    let output = run_managed(&fixture).await;

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(137),
        "an over-budget retry keeps the original outcome: {stderr}"
    );
    assert_eq!(argv_lines(&fixture.argv_log).len(), 1);
    assert!(
        stderr.contains("exceeds the original deadline budget"),
        "{stderr}"
    );
}

/// Starts an isolated real daemon; dropping the child kills it.
async fn start_real_daemon(dir: &Path, slice: &str) -> (tokio::process::Child, PathBuf, PathBuf) {
    let socket = dir.join("ipc/retry.sock");
    fs::create_dir_all(dir.join("ipc")).expect("create IPC and DB directory");
    let log = dir.join("daemon.stderr");
    let config = dir.join("host.toml");
    fs::write(
        &config,
        "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\n",
    )
    .expect("write host config");
    let db = socket.with_extension("db");
    let mut child = tokio::process::Command::new(tinycorgi_bin())
        .arg("daemon")
        .arg("--config")
        .arg(&config)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg(&db)
        .env("TINYCORGI_SLICE", slice)
        .kill_on_drop(true)
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).expect("create daemon log"))
        .spawn()
        .expect("spawn daemon");
    for _ in 0..240 {
        if tinycorgi_core::ipc::unix::connect_verified(&socket)
            .await
            .is_ok()
        {
            return (child, socket, db);
        }
        if let Some(status) = child.try_wait().expect("check daemon status") {
            panic!(
                "daemon exited with {status}: {}",
                fs::read_to_string(&log).unwrap_or_default()
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "daemon did not start listening on {}: {}",
        socket.display(),
        fs::read_to_string(&log).unwrap_or_default()
    );
}

async fn request_retry_lease(socket: &Path, worktree: &Path) -> LeaseId {
    let mut stream = tinycorgi_core::ipc::unix::connect_verified(socket)
        .await
        .expect("connect to daemon");
    write_frame(
        &mut stream,
        &ClientMsg::LeaseRequest {
            fingerprint: Fingerprint {
                repo_id: "r_retry".to_string(),
                runner: "cargo".to_string(),
                subcommand: "test".to_string(),
                normalized_target: "default".to_string(),
            },
            session_id: "s_retry_provenance".to_string(),
            worktree_path: worktree.to_string_lossy().into_owned(),
            git_tree_hash: None,
            raw_command: vec!["cargo".to_string(), "test".to_string()],
            priority: tinycorgi_protocol::Priority::Normal,
            explicit_workers: None,
            max_workers_cap: 2,
            memory_mb_hint: None,
            deadline_sec: Some(60),
            locks: Vec::new(),
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            // Without a client identity the daemon may reclaim the unattached lease immediately.
            client_start_time: 0,
            retried: true,
        },
    )
    .await
    .expect("send retry lease request");
    let lease_id = match read_frame::<_, DaemonMsg>(&mut stream).await {
        Ok(DaemonMsg::Granted {
            lease_id,
            allocated_workers,
            ..
        }) => {
            assert!(allocated_workers <= 2, "the retry worker cap is honored");
            lease_id
        }
        other => panic!("expected a grant, got {other:?}"),
    };
    write_frame(
        &mut stream,
        &ClientMsg::Report {
            lease_id: lease_id.clone(),
            duration_ms: 1,
            exit_code: None,
            signal: None,
            peak_mb: None,
            cgroup_peak_mb: None,
            cpu_usage_usec: None,
            reclaim_confirmed: None,
            launch_failed: true,
            client_cancelled: false,
            deadline_cpu: None,
            verified_git_tree_hash: None,
            cgroup_oom_kills: 0,
            cgroup_memory_high_events: 0,
            win32_job_memory_limit_hit: false,
            matched_log_patterns: Vec::new(),
            stderr_tail: String::new(),
            stdout_tail: String::new(),
        },
    )
    .await
    .expect("report the retry lease as never launched");
    lease_id
}

async fn explain_json(db: &Path, lease_id: &LeaseId) -> serde_json::Value {
    for _ in 0..200 {
        let output = Command::new(tinycorgi_bin())
            .args(["explain", lease_id.as_str(), "--json", "--db"])
            .arg(db)
            .output()
            .expect("run explain");
        if output.status.success() {
            return serde_json::from_slice(&output.stdout).expect("diagnosis JSON");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("diagnosis for {lease_id} never persisted");
}

#[cfg(target_os = "linux")]
const STORE_FAILURE_WAIT: Duration = Duration::from_secs(5);

#[cfg(target_os = "linux")]
fn seed_environmental_oom_baseline(db: &Path, fingerprint: &Fingerprint) {
    let mut store = HistoryStore::open_or_recover(db)
        .expect("open seeded history store")
        .store;
    let recorded_at_unix_s = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after UNIX epoch")
            .as_secs(),
    )
    .expect("timestamp fits i64");
    for index in 0..3 {
        let lease_id = format!("tc_seed_{index}");
        store
            .record_run(&RecordedRun {
                lease_id: &lease_id,
                fingerprint,
                session_id: "s_store_failure_seed",
                allocated_workers: 4,
                peak_mb: 1_000,
                duration_ms: 10,
                outcome_class: OutcomeClass::Passed,
                diagnosis: None,
                recorded_at_unix_s,
            })
            .expect("seed environmental OOM baseline");
    }
}

#[cfg(target_os = "linux")]
fn set_run_history_write_failure(db: &Path, enabled: bool) {
    let connection = rusqlite::Connection::open(db).expect("open trigger connection");
    connection
        .busy_timeout(Duration::from_secs(3))
        .expect("set trigger busy timeout");
    if enabled {
        connection
            .execute_batch(
                "CREATE TRIGGER tinycorgi_test_fail_run_history
                 BEFORE INSERT ON run_history
                 BEGIN
                     SELECT RAISE(ABORT, 'tinycorgi test SQLite write failure');
                 END;",
            )
            .expect("install failing run_history trigger");
    } else {
        connection
            .execute_batch("DROP TRIGGER tinycorgi_test_fail_run_history;")
            .expect("remove failing run_history trigger");
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct ReportOutcome {
    lease_id: LeaseId,
    diagnosis: Box<DiagnosisPayload>,
    retry_allowed: bool,
}

#[cfg(target_os = "linux")]
async fn status_snapshot(socket: &Path) -> HostStatusSnapshot {
    let mut stream = tinycorgi_core::ipc::unix::connect_verified(socket)
        .await
        .expect("connect for status");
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

#[cfg(target_os = "linux")]
fn environmental_oom_report(lease_id: LeaseId) -> ClientMsg {
    ClientMsg::Report {
        lease_id,
        duration_ms: 25,
        exit_code: Some(137),
        signal: None,
        peak_mb: Some(100),
        cgroup_peak_mb: None,
        cpu_usage_usec: None,
        reclaim_confirmed: None,
        launch_failed: false,
        client_cancelled: false,
        deadline_cpu: None,
        verified_git_tree_hash: None,
        cgroup_oom_kills: 1,
        cgroup_memory_high_events: 0,
        win32_job_memory_limit_hit: false,
        matched_log_patterns: Vec::new(),
        stderr_tail: String::new(),
        stdout_tail: String::new(),
    }
}

/// Reports a completed environmental OOM with a live process-group scope and a held lock.
#[cfg(target_os = "linux")]
async fn report_environmental_oom(
    socket: &Path,
    fingerprint: &Fingerprint,
    lock: &LockKey,
    session: &str,
) -> ReportOutcome {
    let mut stream = tinycorgi_core::ipc::unix::connect_verified(socket)
        .await
        .expect("connect for lease");
    write_frame(
        &mut stream,
        &ClientMsg::LeaseRequest {
            fingerprint: fingerprint.clone(),
            session_id: session.to_string(),
            worktree_path: socket
                .parent()
                .expect("socket parent")
                .to_string_lossy()
                .into_owned(),
            git_tree_hash: None,
            raw_command: vec!["cargo".to_string(), "test".to_string()],
            priority: tinycorgi_protocol::Priority::Normal,
            explicit_workers: Some(4),
            max_workers_cap: 4,
            memory_mb_hint: None,
            deadline_sec: Some(60),
            locks: vec![lock.clone()],
            origin: IngressOrigin::CliRun,
            client_pid: std::process::id(),
            client_start_time: tinycorgi_core::platform::process_start_time(std::process::id())
                .expect("test process start time"),
            retried: false,
        },
    )
    .await
    .expect("send lease request");
    let lease_id = loop {
        match read_frame::<_, DaemonMsg>(&mut stream)
            .await
            .expect("read lease reply")
        {
            DaemonMsg::Granted { lease_id, .. } => break lease_id,
            DaemonMsg::Queued { .. } => {}
            other => panic!("unexpected lease reply: {other:?}"),
        }
    };

    let mut workload = tokio::process::Command::new("/bin/sleep")
        .arg("60")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn contained workload");
    let root_pid = workload.id().expect("workload PID");
    write_frame(
        &mut stream,
        &ClientMsg::Attached {
            lease_id: lease_id.clone(),
            handle: ContainmentHandle::ProcessGroup {
                pgid: root_pid,
                root_pid,
                start_time_ticks: tinycorgi_core::platform::process_start_time(root_pid)
                    .expect("workload start time"),
            },
        },
    )
    .await
    .expect("attach workload containment");
    write_frame(&mut stream, &environmental_oom_report(lease_id.clone()))
        .await
        .expect("report environmental OOM");
    let (diagnosis, retry_allowed) =
        match tokio::time::timeout(STORE_FAILURE_WAIT, read_frame::<_, DaemonMsg>(&mut stream))
            .await
            .expect("diagnosis reply before timeout")
            .expect("read diagnosis reply")
        {
            DaemonMsg::DiagnosisResult {
                diagnosis,
                retry_allowed,
            } => (diagnosis, retry_allowed),
            other => panic!("unexpected diagnosis reply: {other:?}"),
        };
    let exit = tokio::time::timeout(STORE_FAILURE_WAIT, workload.wait())
        .await
        .expect("contained workload reaped")
        .expect("wait for contained workload");
    assert!(
        !exit.success(),
        "the daemon must terminate the live scope before releasing the lock"
    );
    let snapshot = status_snapshot(socket).await;
    assert!(
        snapshot.running.is_empty(),
        "completed lease remains running: {snapshot:?}"
    );
    assert!(
        snapshot.locks.is_empty(),
        "completed lease retains locks: {snapshot:?}"
    );
    ReportOutcome {
        lease_id,
        diagnosis,
        retry_allowed,
    }
}

/// A SQLite write failure must return the best-effort diagnosis without retry authority.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn sqlite_write_failure_blocks_retry_permission_and_releases_locks() {
    let tmp = timing::timing_tempdir().expect("timing fixture directory");
    let dir = tmp.path();
    let fingerprint = Fingerprint {
        repo_id: "r_store_failure".to_string(),
        runner: "cargo".to_string(),
        subcommand: "test".to_string(),
        normalized_target: "default".to_string(),
    };
    let db = dir.join("ipc/retry.db");
    fs::create_dir_all(dir.join("ipc")).expect("create IPC and DB directory");
    seed_environmental_oom_baseline(&db, &fingerprint);
    let (_daemon, socket, db) = start_real_daemon(dir, "tinycorgi_store_failure").await;
    let lock = LockKey::try_new("host:store-failure").expect("lock key");

    set_run_history_write_failure(&db, true);
    let failed = report_environmental_oom(&socket, &fingerprint, &lock, "s_store_failure").await;
    assert_eq!(
        failed.diagnosis.classification,
        OutcomeClass::OomKilledEnvironmentalPressure
    );
    assert!(
        failed
            .diagnosis
            .evidence
            .iter()
            .any(|evidence| matches!(evidence, tinycorgi_protocol::Evidence::CgroupOomKill { .. })),
        "the report must retain its OOM evidence: {failed:?}"
    );
    assert!(
        !failed.retry_allowed,
        "a diagnosis that was not persisted must not authorize a retry"
    );
    let store = HistoryStore::open_read_only(&db).expect("open read-only store");
    assert!(
        store
            .get_diagnosis(failed.lease_id.as_str())
            .expect("query failed diagnosis")
            .is_none(),
        "the failed write must not become a durable diagnosis"
    );
    drop(store);

    set_run_history_write_failure(&db, false);
    let persisted =
        report_environmental_oom(&socket, &fingerprint, &lock, "s_store_failure_retry").await;
    assert_eq!(
        persisted.diagnosis.classification,
        OutcomeClass::OomKilledEnvironmentalPressure
    );
    assert!(
        persisted.retry_allowed,
        "a persisted environmental OOM must authorize the opt-in retry"
    );
    let store = HistoryStore::open_read_only(&db).expect("open recovered read-only store");
    let stored = store
        .get_diagnosis(persisted.lease_id.as_str())
        .expect("query persisted diagnosis")
        .expect("the second diagnosis must be durable");
    assert_eq!(
        stored.classification,
        OutcomeClass::OomKilledEnvironmentalPressure
    );
}

/// Real daemon, real store: the retry flag must survive into the persisted diagnosis.
#[tokio::test]
async fn daemon_persists_retried_provenance_for_a_retry_lease() {
    let tmp = TempDir::new().expect("tempdir");
    let (_daemon, socket, db) = start_real_daemon(tmp.path(), "tinycorgi_retry_provenance").await;
    let lease_id = request_retry_lease(&socket, tmp.path()).await;

    let explained = tokio::time::timeout(Duration::from_secs(10), explain_json(&db, &lease_id))
        .await
        .expect("retry diagnosis persisted");

    assert_eq!(
        explained["retried"],
        serde_json::json!(true),
        "the second attempt's provenance must be queryable: {explained}"
    );
}
