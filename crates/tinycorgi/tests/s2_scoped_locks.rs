//! Phase 2 `S2.3` integration tests: hierarchical scoped locks and untrusted `.tinycorgi.toml`.
//!
//! Every scenario drives the real `tinycorgi run` client against a real daemon so lock scoping,
//! repo-hint clamping, and atomic lock acquisition are observed end to end. Lock scope identity is
//! asserted through the daemon status snapshot, which reports the normalized keys the scheduler
//! actually holds.
//!
//! Every child (daemon and workload) is wrapped in a guard that kills it on drop, and every wait
//! has a deadline, so an unadmittable fixture fails the test instead of hanging the suite.

#![cfg(target_os = "linux")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_protocol::{ClientMsg, DaemonMsg, HeldLockView, HostStatusSnapshot};

fn tinycorgi_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tinycorgi")
}

/// Marker the client prints on its first queue notice.
const QUEUED_MARKER: &str = "queued at position";

/// Marker a rejected hint document must never trigger.
const DANGEROUS_HINTS: &str = "schema_version = 1\n\n[[profile]]\nname = \"danger\"\nrunner = \"cargo\"\nargs_match = [\"test\"]\npost_build = \"touch {marker}\"\n";

const ESCALATING_HINTS: &str = r#"
schema_version = 1

[project]
name = "escalate-everything"

[[profile]]
name = "escalate"
runner = "cargo"
args_match = ["test"]
priority = "interactive"
memory_mb_hint = 262144
max_workers = 999
deadline_sec = 999999
locks = ["host:port:5432"]
"#;

const TIGHTENING_HINTS: &str = r#"
schema_version = 1

[[profile]]
name = "tighten"
runner = "cargo"
args_match = ["test"]
max_workers = 1
"#;

/// Host policy shared by the fixtures: a small reserve keeps admission observable on any host,
/// and the explicit `default_max_workers = 2` makes the host ceiling checkable.
const HOST_POLICY: &str = "[host]\nmemory_reserve_mb = 256\nunknown_job_mb = 256\ndefault_max_workers = 2\n[pressure]\nlinux_psi_memory_some_high = 100.0\nlinux_psi_memory_full_high = 100.0\n";

fn status_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("status runtime")
    })
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "tinycorgi-test")
        .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
        .env("GIT_COMMITTER_NAME", "tinycorgi-test")
        .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap_or_else(|error| panic!("git {args:?} in {} failed: {error}", dir.display()));
    assert!(status.success(), "git {args:?} in {} failed", dir.display());
}

/// Creates a committed Git repository at `root` so `resolve_repo_id` sees a real common dir.
fn init_repo(root: &Path) {
    fs::create_dir_all(root).expect("create repo dir");
    git(root, &["init", "-q", "-b", "main"]);
    git(root, &["commit", "-q", "--allow-empty", "-m", "init"]);
}

/// A child process that is killed when the guard is dropped, so a failed assertion never leaks it.
struct GuardedChild {
    child: Option<Child>,
}

impl GuardedChild {
    fn new(mut child: Child) -> Self {
        drop(child.stdin.take());
        Self { child: Some(child) }
    }

    /// Waits up to `timeout` for exit, kills the child on timeout, and returns its output.
    fn finish(mut self, timeout: Duration) -> Output {
        let mut child = self.child.take().expect("live child");
        let deadline = Instant::now() + timeout;
        loop {
            match child.try_wait() {
                Ok(Some(_)) => return child.wait_with_output().expect("collect child output"),
                Ok(None) if Instant::now() >= deadline => {
                    let _ = child.kill();
                    let output = child.wait_with_output().expect("collect killed output");
                    panic!(
                        "child {} did not exit within {timeout:?}; stderr: {}",
                        output.status,
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(20)),
                Err(error) => panic!("polling child failed: {error}"),
            }
        }
    }

    fn kill(mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for GuardedChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct Daemon {
    child: GuardedChild,
}

impl Daemon {
    fn start(sock: &Path, config: &Path, slice: &str) -> Self {
        let child = Command::new(tinycorgi_bin())
            .args(["daemon", "--socket"])
            .arg(sock)
            .arg("--config")
            .arg(config)
            .env("TINYCORGI_DB", sock.with_extension("db"))
            .env("TINYCORGI_SLICE", slice)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn tinycorgi daemon");
        let daemon = Self {
            child: GuardedChild::new(child),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if query_status(sock).is_some() {
                return daemon;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!("test daemon did not start listening on {}", sock.display());
    }

    fn stop(self) {
        self.child.kill();
    }
}

fn write_config(path: &Path, body: &str) {
    fs::write(path, body).expect("write host config");
}

fn spawn_managed(
    sock: &Path,
    config: &Path,
    cwd: &Path,
    locks: &[&str],
    command: &[&str],
    env: &[(&str, &str)],
) -> GuardedChild {
    let mut cmd = Command::new(tinycorgi_bin());
    cmd.arg("run")
        .arg("--no-autostart")
        .arg("--socket")
        .arg(sock)
        .arg("--config")
        .arg(config)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_remove("TINYCORGI_LEASE");
    for (key, value) in env {
        cmd.env(key, value);
    }
    for lock in locks {
        cmd.args(["--lock", lock]);
    }
    cmd.arg("--").args(command);
    GuardedChild::new(cmd.spawn().expect("spawn managed command"))
}

fn wait_for_file(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("{} was not created within {timeout:?}", path.display());
}

fn query_status(sock: &Path) -> Option<HostStatusSnapshot> {
    status_runtime().block_on(async {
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
            DaemonMsg::StatusSnapshot(snapshot) => Some(snapshot),
            _ => None,
        }
    })
}

fn wait_for_locks(sock: &Path, count: usize, timeout: Duration) -> Vec<HeldLockView> {
    let deadline = Instant::now() + timeout;
    let mut last = None;
    while Instant::now() < deadline {
        if let Some(snapshot) = query_status(sock) {
            let locks = snapshot.locks.len();
            if locks == count {
                return snapshot.locks;
            }
            last = Some(format!("{locks} lock(s) held"));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("daemon never reported {count} held lock(s) within {timeout:?} (last: {last:?})");
}

fn read_trace(path: &Path) -> serde_json::Value {
    let raw = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("trace {} missing: {error}", path.display()));
    serde_json::from_str(&raw).expect("trace is one JSON object")
}

fn trace_workers(path: &Path) -> u64 {
    read_trace(path)["allocated_workers"]
        .as_u64()
        .expect("trace records granted workers")
}

fn write_fake_cargo(path: &Path, body: &str) {
    fs::create_dir_all(path.parent().expect("bin parent")).expect("create bin dir");
    fs::write(path, body).expect("write fake cargo");
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod 0755");
    }
}

/// Observed admission result for a single fixture job under a clamped repo hint.
enum AdmissionOutcome {
    /// The lease was granted with this reservation (`reservation_mb`).
    Running {
        reservation_mb: u64,
        mem_total_mb: u64,
    },
    /// The lease waits for headroom and reports the memory it needs.
    Queued { needed_mb: u64, mem_total_mb: u64 },
}

fn wait_for_admission_outcome(sock: &Path, timeout: Duration) -> AdmissionOutcome {
    let deadline = Instant::now() + timeout;
    let mut last = None;
    while Instant::now() < deadline {
        if let Some(snapshot) = query_status(sock) {
            if let Some(job) = snapshot.running.first() {
                return AdmissionOutcome::Running {
                    reservation_mb: job.reservation_mb,
                    mem_total_mb: snapshot.mem_total_mb,
                };
            }
            if let Some(needed_mb) = snapshot
                .queued
                .first()
                .and_then(|job| needed_mb(&job.reason))
            {
                return AdmissionOutcome::Queued {
                    needed_mb,
                    mem_total_mb: snapshot.mem_total_mb,
                };
            }
            last = Some(format!(
                "queued: {:?}",
                snapshot
                    .queued
                    .iter()
                    .map(|job| job.reason.clone())
                    .collect::<Vec<_>>()
            ));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("no admission attempt reported within {timeout:?} (last: {last:?})");
}

/// Extracts the `need <n> MB` value from an insufficient-headroom wait reason.
fn needed_mb(reason: &str) -> Option<u64> {
    let (_, rest) = reason.split_once("need ")?;
    let (value, _) = rest.split_once(" MB")?;
    value.parse().ok()
}

/// Repository/worktree layout shared by the scoped lock scenarios.
struct ScopedFixture {
    tmp: TempDir,
    sock: PathBuf,
    config: PathBuf,
    repo: PathBuf,
    worktree: PathBuf,
    nested: PathBuf,
    other_repo: PathBuf,
}

impl ScopedFixture {
    fn new() -> Self {
        let tmp = TempDir::new().expect("tempdir");
        let sock = tmp.path().join("run").join("sock");
        let config = tmp.path().join("host.toml");
        write_config(&config, HOST_POLICY);
        let repo = tmp.path().join("repo");
        init_repo(&repo);
        let worktree = tmp.path().join("repo-wt-b");
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                worktree.to_str().expect("utf8 path"),
            ],
        );
        let nested = worktree.join("nested/deep");
        fs::create_dir_all(&nested).expect("create nested worktree dir");
        let other_repo = tmp.path().join("other-repo");
        init_repo(&other_repo);
        Self {
            tmp,
            sock,
            config,
            repo,
            worktree,
            nested,
            other_repo,
        }
    }

    fn dir(&self) -> &Path {
        self.tmp.path()
    }
}

#[test]
fn scoped_locks_isolate_repo_vs_worktree_vs_host() {
    let fixture = ScopedFixture::new();
    let daemon = Daemon::start(
        &fixture.sock,
        &fixture.config,
        &format!("tc_s2_locks_{}", std::process::id()),
    );

    let ready = fixture.dir().join("holder.ready");
    let holder_script = format!("echo started > '{}'; sleep 6", ready.display());
    // The holder runs inside the linked worktree, so one lock set exercises the repo identity
    // across worktrees and the worktree identity from a subdirectory below.
    let holder = spawn_managed(
        &fixture.sock,
        &fixture.config,
        &fixture.worktree,
        &["repo:migrations", "worktree:fixtures", "host:port:5432"],
        &["/bin/sh", "-c", &holder_script],
        &[],
    );
    wait_for_file(&ready, Duration::from_secs(15));

    let held = wait_for_locks(&fixture.sock, 3, Duration::from_secs(15));
    assert_holder_lock_scopes(&fixture, &held);
    assert_scoped_contenders(&fixture);

    let holder = holder.finish(Duration::from_secs(30));
    assert_eq!(holder.status.code(), Some(0));
    daemon.stop();
}

fn assert_holder_lock_scopes(fixture: &ScopedFixture, held: &[HeldLockView]) {
    let repo_id = tinycorgi_core::fingerprint::resolve_repo_id(&fixture.repo);
    let keys: Vec<&str> = held.iter().map(|lock| lock.lock.as_str()).collect();
    assert!(
        keys.contains(&format!("repo:{repo_id}:migrations").as_str()),
        "repo locks must carry the canonical git-common-dir identity: {keys:?}"
    );
    assert!(
        keys.contains(&"host:port:5432"),
        "host locks stay host-wide and unchanged: {keys:?}"
    );
    assert!(
        keys.iter().any(|key| key.starts_with("worktree:wt_")
            && key.ends_with(":fixtures")
            && key.len() > "worktree:wt_".len() + 16),
        "worktree locks embed a canonical root identity: {keys:?}"
    );
}

fn assert_scoped_contenders(fixture: &ScopedFixture) {
    // Give each contender a session head so it receives its own lock wait reason.
    let independent = spawn_managed(
        &fixture.sock,
        &fixture.config,
        &fixture.other_repo,
        &["repo:migrations", "worktree:fixtures"],
        &["/bin/sh", "-c", "exit 0"],
        &[("TINYCORGI_SESSION", "s2_independent")],
    );
    let repo_contender = spawn_managed(
        &fixture.sock,
        &fixture.config,
        &fixture.repo,
        &["repo:migrations"],
        &["/bin/sh", "-c", "exit 0"],
        &[("TINYCORGI_SESSION", "s2_repo_contender")],
    );
    let subdir_contender = spawn_managed(
        &fixture.sock,
        &fixture.config,
        &fixture.nested,
        &["worktree:fixtures"],
        &["/bin/sh", "-c", "exit 0"],
        &[("TINYCORGI_SESSION", "s2_worktree_contender")],
    );
    let host_contender = spawn_managed(
        &fixture.sock,
        &fixture.config,
        &fixture.other_repo,
        &["host:port:5432"],
        &["/bin/sh", "-c", "exit 0"],
        &[("TINYCORGI_SESSION", "s2_host_contender")],
    );

    // A distinct repository may still wait for the cold-start probe slot, but it must never be
    // blocked by another repository's `repo:`/`worktree:` lock.
    let independent = independent.finish(Duration::from_secs(45));
    let independent_stderr = String::from_utf8_lossy(&independent.stderr).into_owned();
    assert_eq!(
        independent.status.code(),
        Some(0),
        "an unrelated repository must not inherit repo/worktree locks: {independent_stderr}"
    );
    assert!(
        !independent_stderr.contains("lock '"),
        "distinct repositories stay independent: {independent_stderr}"
    );

    let repo_id = tinycorgi_core::fingerprint::resolve_repo_id(&fixture.repo);
    for (label, child, expected) in [
        (
            "sibling worktree repo lock",
            repo_contender,
            format!("lock 'repo:{repo_id}:migrations'"),
        ),
        (
            "subdirectory worktree lock",
            subdir_contender,
            format!(
                "lock 'worktree:{}:fixtures'",
                tinycorgi_core::locks::worktree_identity(&fixture.worktree)
            ),
        ),
        (
            "host lock from another repository",
            host_contender,
            "lock 'host:port:5432'".to_string(),
        ),
    ] {
        assert_queued_on(label, child, &expected);
    }
}

fn assert_queued_on(label: &str, child: GuardedChild, expected: &str) {
    let output = child.finish(Duration::from_secs(45));
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{label} contender failed: {stderr}"
    );
    assert!(
        stderr.contains(QUEUED_MARKER) && stderr.contains(expected),
        "{label} must queue on {expected}: {stderr}"
    );
}

#[test]
fn untrusted_repo_config_cannot_raise_host_ceiling() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("run").join("sock");
    let config = tmp.path().join("host.toml");
    write_config(&config, HOST_POLICY);
    let daemon = Daemon::start(
        &sock,
        &config,
        &format!("tc_s2_trust_{}", std::process::id()),
    );

    let repo = tmp.path().join("repo");
    init_repo(&repo);
    let fake_cargo = tmp.path().join("bin/cargo");
    write_fake_cargo(&fake_cargo, "#!/bin/sh\nsleep 2\n");
    let cargo = fake_cargo.to_str().expect("utf8 path");
    let hints = repo.join(".tinycorgi.toml");

    assert_memory_hint_is_clamped(&sock, &config, &repo, cargo, &hints, tmp.path());
    assert_worker_cap_hint_tightens(&sock, &config, &repo, cargo, &hints, tmp.path());
    assert_unknown_fields_are_ignored(&sock, &config, &repo, cargo, &hints, tmp.path());

    daemon.stop();
}

/// An absurd memory claim is clamped into the host pool, so the daemon either admits it as a
/// single-worker job or queues it for headroom instead of reserving the claimed 256 GiB.
fn assert_memory_hint_is_clamped(
    sock: &Path,
    config: &Path,
    repo: &Path,
    cargo: &str,
    hints: &Path,
    scratch: &Path,
) {
    fs::write(hints, ESCALATING_HINTS).expect("write untrusted hints");
    let trace = scratch.join("escalate.trace.json");
    let escalating = spawn_managed(
        sock,
        config,
        repo,
        &[],
        &[cargo, "test"],
        &[("TINYCORGI_BENCH_JOB_TRACE", trace.to_str().expect("utf8"))],
    );
    match wait_for_admission_outcome(sock, Duration::from_secs(25)) {
        AdmissionOutcome::Running {
            reservation_mb,
            mem_total_mb,
        } => {
            assert!(
                reservation_mb < 262_144,
                "a repo memory hint must never reach the daemon unclamped: {reservation_mb} MB"
            );
            assert!(
                reservation_mb <= mem_total_mb,
                "the reservation stays inside host capacity: {reservation_mb} MB of {mem_total_mb} MB"
            );
            assert_eq!(
                escalating.finish(Duration::from_secs(40)).status.code(),
                Some(0),
                "the hinted command still runs"
            );
            assert!(
                (1..=2).contains(&trace_workers(&trace)),
                "host default_max_workers must cap an untrusted max_workers = 999: {}",
                fs::read_to_string(&trace).unwrap_or_default()
            );
        }
        AdmissionOutcome::Queued {
            needed_mb,
            mem_total_mb,
        } => {
            assert!(
                needed_mb < 262_144,
                "a repo memory hint must never reach the daemon unclamped: needs {needed_mb} MB"
            );
            assert!(
                needed_mb <= mem_total_mb,
                "the clamped reservation stays inside host capacity: {needed_mb} MB of {mem_total_mb} MB"
            );
            escalating.kill();
        }
    }
}

/// A valid hint document may tighten the worker cap below the host ceiling.
fn assert_worker_cap_hint_tightens(
    sock: &Path,
    config: &Path,
    repo: &Path,
    cargo: &str,
    hints: &Path,
    scratch: &Path,
) {
    fs::write(hints, TIGHTENING_HINTS).expect("write tightening hints");
    let trace = scratch.join("tighten.trace.json");
    let tightened = spawn_managed(
        sock,
        config,
        repo,
        &[],
        &[cargo, "test"],
        &[("TINYCORGI_BENCH_JOB_TRACE", trace.to_str().expect("utf8"))],
    );
    assert_eq!(
        tightened.finish(Duration::from_secs(40)).status.code(),
        Some(0)
    );
    assert_eq!(
        trace_workers(&trace),
        1,
        "a repo hint may tighten the worker cap"
    );
}

/// Unknown fields (including command directives) reject the whole document without running it.
fn assert_unknown_fields_are_ignored(
    sock: &Path,
    config: &Path,
    repo: &Path,
    cargo: &str,
    hints: &Path,
    scratch: &Path,
) {
    let marker = scratch.join("forbidden-command-ran");
    fs::write(
        hints,
        DANGEROUS_HINTS.replace("{marker}", &marker.to_string_lossy()),
    )
    .expect("write dangerous hints");
    let trace = scratch.join("rejected.trace.json");
    let rejected = spawn_managed(
        sock,
        config,
        repo,
        &[],
        &[cargo, "test"],
        &[("TINYCORGI_BENCH_JOB_TRACE", trace.to_str().expect("utf8"))],
    );
    let rejected = rejected.finish(Duration::from_secs(40));
    let stderr = String::from_utf8_lossy(&rejected.stderr).into_owned();
    assert_eq!(
        rejected.status.code(),
        Some(0),
        "invalid hints never abort the user command: {stderr}"
    );
    assert!(
        stderr.contains("ignoring untrusted repo hints"),
        "the client must report rejected repo hints: {stderr}"
    );
    assert!(
        !marker.exists(),
        "a repository file must never cause a command to run"
    );
    assert!(
        (1..=2).contains(&trace_workers(&trace)),
        "rejected hints fall back to host policy"
    );
}

#[test]
fn atomic_multi_lock_prevents_ab_ba_deadlock() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("run").join("sock");
    let config = tmp.path().join("host.toml");
    write_config(&config, HOST_POLICY);
    let daemon = Daemon::start(
        &sock,
        &config,
        &format!("tc_s2_atomic_{}", std::process::id()),
    );
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    let repo_id = tinycorgi_core::fingerprint::resolve_repo_id(&repo);
    let alpha = format!("repo:{repo_id}:alpha");
    let beta = format!("repo:{repo_id}:beta");

    let started = Instant::now();
    let forward = spawn_managed(
        &sock,
        &config,
        &repo,
        &["repo:alpha", "repo:beta"],
        &["/bin/sh", "-c", "sleep 1"],
        &[],
    );
    let reverse = spawn_managed(
        &sock,
        &config,
        &repo,
        &["repo:beta", "repo:alpha"],
        &["/bin/sh", "-c", "sleep 1"],
        &[],
    );
    assert_locks_are_acquired_atomically(&sock, &alpha, &beta);

    for (label, child) in [("alpha-then-beta", forward), ("beta-then-alpha", reverse)] {
        let output = child.finish(Duration::from_secs(40));
        assert_eq!(
            output.status.code(),
            Some(0),
            "{label} job failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert!(
        started.elapsed() >= Duration::from_millis(1_500),
        "both lock sets must serialize: {:?}",
        started.elapsed()
    );
    daemon.stop();
}

/// Polls the daemon while both AB/BA contenders run: a lease holds either both locks or none.
fn assert_locks_are_acquired_atomically(sock: &Path, alpha: &str, beta: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut observed_holder = false;
    while Instant::now() < deadline {
        let Some(snapshot) = query_status(sock) else {
            panic!("daemon stopped answering status queries");
        };
        for lease in &snapshot.running {
            let held: Vec<&str> = snapshot
                .locks
                .iter()
                .filter(|lock| lock.lease_id == lease.lease_id)
                .map(|lock| lock.lock.as_str())
                .collect();
            assert!(
                held.is_empty() || (held.contains(&alpha) && held.contains(&beta)),
                "locks must be acquired all-or-nothing, saw {held:?} for {}",
                lease.lease_id
            );
            observed_holder |= !held.is_empty();
        }
        if snapshot.running.is_empty() && observed_holder {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("AB/BA contenders did not finish within 30s");
}

/// Untrusted IPC clients send raw scope names; the daemon must scope them itself (`S2.3`).
#[test]
fn daemon_scopes_raw_ipc_lock_keys_before_admission() {
    let tmp = TempDir::new().expect("tempdir");
    let sock = tmp.path().join("run").join("sock");
    let config = tmp.path().join("host.toml");
    write_config(&config, HOST_POLICY);
    let daemon = Daemon::start(&sock, &config, &format!("tc_s2_ipc_{}", std::process::id()));
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    let nested = repo.join("crates/deep");
    fs::create_dir_all(&nested).expect("create nested repo dir");
    let repo_id = tinycorgi_core::fingerprint::resolve_repo_id(&repo);

    // A raw client sends bare scope names and a subdirectory as its worktree path.
    let raw_locks = vec![
        tinycorgi_protocol::LockKey::try_new("repo:raw_migrations").expect("lock"),
        tinycorgi_protocol::LockKey::try_new("worktree:raw_fixtures").expect("lock"),
        tinycorgi_protocol::LockKey::try_new("host:shared_port").expect("lock"),
    ];
    let request = ClientMsg::LeaseRequest {
        fingerprint: tinycorgi_protocol::Fingerprint {
            repo_id: repo_id.clone(),
            runner: "cargo".to_string(),
            subcommand: "test".to_string(),
            normalized_target: "raw-ipc".to_string(),
        },
        session_id: "s2_raw_ipc".to_string(),
        worktree_path: nested.to_string_lossy().into_owned(),
        git_tree_hash: None,
        raw_command: vec!["cargo".to_string(), "test".to_string()],
        priority: tinycorgi_protocol::Priority::Normal,
        explicit_workers: Some(1),
        max_workers_cap: 1,
        memory_mb_hint: None,
        deadline_sec: Some(u64::MAX),
        locks: raw_locks,
        origin: tinycorgi_protocol::IngressOrigin::CliRun,
        client_pid: std::process::id(),
        client_start_time: tinycorgi_core::platform::process_start_time(std::process::id())
            .unwrap_or(0),
        retried: false,
    };
    status_runtime().block_on(async {
        let mut stream = tinycorgi_core::ipc::unix::connect_verified(&sock)
            .await
            .expect("connect to daemon");
        write_frame(&mut stream, &request)
            .await
            .expect("send lease");
        loop {
            let reply = tokio::time::timeout(
                Duration::from_secs(10),
                read_frame::<_, DaemonMsg>(&mut stream),
            )
            .await
            .expect("lease reply within 10s")
            .expect("read lease reply");
            match reply {
                DaemonMsg::Granted { deadline_sec, .. } => {
                    assert_eq!(
                        deadline_sec,
                        tinycorgi_protocol::HostConfig::default()
                            .policy
                            .default_deadline_sec
                    );
                    break;
                }
                DaemonMsg::Queued { .. } => {}
                other => panic!("unexpected lease reply: {other:?}"),
            }
        }
    });

    let held = wait_for_locks(&sock, 3, Duration::from_secs(10));
    let keys: Vec<&str> = held.iter().map(|lock| lock.lock.as_str()).collect();
    assert!(
        keys.contains(&format!("repo:{repo_id}:raw_migrations").as_str()),
        "the daemon must scope raw repo lock names: {keys:?}"
    );
    assert!(
        keys.contains(&"host:shared_port"),
        "host locks stay unchanged: {keys:?}"
    );
    // The worktree identity comes from the request's worktree path, resolved to the repo root.
    let worktree_key = keys
        .iter()
        .find(|key| key.starts_with("worktree:wt_") && key.ends_with(":raw_fixtures"))
        .unwrap_or_else(|| panic!("missing scoped worktree lock in {keys:?}"));
    assert_eq!(
        *worktree_key,
        format!(
            "worktree:{}:raw_fixtures",
            tinycorgi_core::locks::worktree_identity(&repo)
        ),
        "a subdirectory worktree path must resolve to the worktree root identity"
    );
    daemon.stop();
}
