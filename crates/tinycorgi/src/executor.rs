//! Managed client execution engine (`INV-02`, `INV-03`, `INV-07`, `INV-10`).
//!
//! Handles daemon auto-start (`<= 2s`), fail-open fallback, adaptive worker shaping,
//! OS-level containment spawning, daemon-crash reconnection + `Reannounce`, and
//! `SIGINT`/`SIGTERM` signal forwarding to the contained process tree.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use tinycorgi_core::adapters::{
    AdapterCapabilities, InspectedCommand, RunnerKind, inspect_command,
    probe_pytest_xdist_available, shape_command,
};
use tinycorgi_core::config_loader::{RepoHintsLoad, load_repo_hints, select_clamped_profile};
use tinycorgi_core::fingerprint::{
    build_fingerprint, git_worktree_is_clean, resolve_git_tree_hash, resolve_repo_id,
};
use tinycorgi_core::ipc::{
    IpcError, LocalIpcStream, connect_local_verified, read_frame, send_and_recv, write_frame,
};
use tinycorgi_core::locks::normalize_lock_keys;
#[cfg(target_os = "macos")]
use tinycorgi_core::platform::PlatformError;
use tinycorgi_core::platform::{
    ContainedChild, ContainmentSpec, ContainmentStats, ExitStatusSummary, PlatformBackend,
    PreparedCommand, StatsReader, StdioPolicy, current_backend, process_start_time,
};
use tinycorgi_core::scheduler::ratchet_reservation_mb;
use tinycorgi_core::session::resolve_session;
use tinycorgi_protocol::{
    ClampedProfileHints, ClientMsg, ContainmentHandle, DaemonMsg, DeadlineCpuWindow,
    DiagnosisPayload, Fingerprint, HostConfig, IngressOrigin, LeaseId, LockKey, Priority,
    ReannouncedLease, SessionId, UnavailablePolicy,
};
use tokio::process::Command;
use tokio::time::timeout;

use crate::config::{load_host_config, resolve_socket_path};

mod diagnostic_capture;
mod retry;
use diagnostic_capture::{CpuSample, DiagnosticCapture, DiagnosticTails};
use retry::{RetryInputs, RetryPlan, plan_retry};

const AUTOSTART_DEADLINE: Duration = Duration::from_secs(2);
const AUTOSTART_POLL_INTERVAL: Duration = Duration::from_millis(25);
pub(crate) const DAEMON_RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
const QUEUE_NOTICE_TIMEOUT: Duration = Duration::from_secs(4);
const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 2_000;
const RECONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(150);
const JOB_TRACE_ENV: &str = "TINYCORGI_BENCH_JOB_TRACE";

/// How the managed client launches the workload after the daemon grants a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchMode {
    /// Execute `program` directly with the shaped argv.
    Direct,
    /// Windows: execute a resolved `.cmd`/`.bat` `program` through the system `cmd.exe`.
    #[cfg(windows)]
    WindowsBatch,
}

/// Input specification for executing one command under `tinycorgi` supervision.
#[derive(Debug, Clone)]
pub struct ExecutionRequest {
    /// Executable path or name to run.
    pub program: PathBuf,
    /// Arguments passed after the executable.
    pub raw_args: Vec<String>,
    /// Working directory for execution and fingerprinting.
    pub cwd: PathBuf,
    /// Scheduling priority class; `None` leaves room for a host-clamped repo hint.
    pub priority: Option<Priority>,
    /// Exclusive lock key strings (`host:...`, `repo:...`, `worktree:...`).
    pub locks: Vec<String>,
    /// Disable automatic `tinycorgi daemon` startup if socket is absent.
    pub no_autostart: bool,
    /// Optional daemon IPC socket override.
    pub socket: Option<PathBuf>,
    /// Optional host config TOML override.
    pub config: Option<PathBuf>,
    /// Optional upper bound on worker count (never overrides explicit runner flags).
    pub max_workers: Option<u32>,
    /// Ingress path tag reported to the daemon (`cli_run` or `direct_shim`).
    pub origin: IngressOrigin,
    /// Launch strategy selected before lease negotiation.
    pub launch: LaunchMode,
    /// Recursion level for a PATH shim invocation.
    #[cfg(any(unix, windows))]
    pub shim_depth: Option<u8>,
    /// Detached job registry entry updated by this executor, if present.
    pub job_dir: Option<PathBuf>,
}

/// Executes a command under daemon scheduling and containment, failing open on outage.
pub async fn execute_managed_command(req: ExecutionRequest) -> anyhow::Result<i32> {
    // INV-07: Nested command already running inside a parent tinycorgi lease passes straight through.
    if std::env::var("TINYCORGI_LEASE").is_ok_and(|id| LeaseId::try_new(id).is_ok()) {
        return run_unmanaged(&req).await;
    }

    let cfg = load_host_config(req.config.as_deref())?;
    let socket_path = resolve_socket_path(req.socket.as_deref());
    let allow_autostart = !req.no_autostart
        && std::env::var_os("TINYCORGI_DISABLE_AUTOSTART").is_none_or(|v| v != "1");

    let stream = match connect_or_autostart(&socket_path, allow_autostart, req.config.as_deref())
        .await
    {
        Ok(stream) => stream,
        Err(error) => {
            if let Some(IpcError::Io(error)) = error.downcast_ref::<IpcError>()
                && error.kind() == std::io::ErrorKind::PermissionDenied
            {
                eprintln!(
                    "[tinycorgi] daemon IPC permission denied: {error}. If your shell sandbox blocks the connection, use the `tinycorgi_run` MCP tool if configured."
                );
            }
            return handle_daemon_unavailable(&cfg, &req).await;
        }
    };

    run_managed(stream, &cfg, &req, &socket_path, allow_autostart).await
}

struct PreparedLeaseMeta {
    fingerprint: Fingerprint,
    session_id: SessionId,
    locks: Vec<LockKey>,
    request_msg: ClientMsg,
    clean_tree: Option<(PathBuf, String)>,
}

struct ReannounceContext {
    lease_id: LeaseId,
    fingerprint: Fingerprint,
    session_id: SessionId,
    reservation_mb: u64,
    allocated_workers: u32,
    locks: Vec<LockKey>,
    handle: ContainmentHandle,
    started: Instant,
    started_at_unix_s: i64,
    deadline_cpu: Option<DeadlineCpuWindow>,
    clean_tree: Option<(PathBuf, String)>,
    deadline_sec: u64,
    socket_path: PathBuf,
    config_path: Option<PathBuf>,
    allow_autostart: bool,
    retried: bool,
    retry_deadline: Option<Instant>,
}

impl ReannounceContext {
    fn to_reannounced(&self) -> ReannouncedLease {
        ReannouncedLease {
            lease_id: self.lease_id.clone(),
            fingerprint: self.fingerprint.clone(),
            session_id: self.session_id.clone(),
            reservation_mb: self.reservation_mb,
            allocated_workers: self.allocated_workers,
            locks: self.locks.clone(),
            handle: self.handle.clone(),
            started_at_unix_s: self.started_at_unix_s,
            deadline_sec: Some(self.deadline_sec),
            retried: self.retried,
        }
    }
}

struct GrantedLease {
    lease_id: LeaseId,
    allocated_workers: u32,
    reservation_mb: u64,
    memory_high_mb: Option<u64>,
    memory_max_mb: Option<u64>,
    cpu_weight: u32,
    deadline_sec: u64,
}

enum LeaseNegotiation {
    Granted(GrantedLease),
    Rejected {
        reason: String,
        exit_code_suggestion: i32,
        agent_hint: String,
        diagnosis_id: Option<LeaseId>,
    },
}

enum NegotiationError {
    Unavailable(anyhow::Error),
    QueueDisconnected(anyhow::Error),
}

async fn handle_daemon_unavailable(
    cfg: &HostConfig,
    req: &ExecutionRequest,
) -> anyhow::Result<i32> {
    if req.job_dir.is_some() {
        eprintln!("[tinycorgi] detached execution requires a verified daemon lease");
        return Ok(1);
    }
    match cfg.policy.on_daemon_unavailable {
        UnavailablePolicy::Run => {
            eprintln!(
                "[tinycorgi] warning: daemon unavailable within {}s; executing unmanaged fail-open",
                AUTOSTART_DEADLINE.as_secs()
            );
            run_unmanaged(req).await
        }
        UnavailablePolicy::Fail => {
            eprintln!("[tinycorgi] error: daemon unavailable and policy is fail-closed");
            Ok(1)
        }
    }
}

async fn build_lease_meta(
    cfg: &HostConfig,
    req: &ExecutionRequest,
    inspected: &InspectedCommand,
    backend: &dyn PlatformBackend,
) -> anyhow::Result<PreparedLeaseMeta> {
    let cwd_owned = req.cwd.clone();
    let (repo_id, git_tree_hash, clean_tree, hints, session_id) =
        tokio::task::spawn_blocking(move || {
            let hash = resolve_git_tree_hash(&cwd_owned);
            let clean = hash
                .as_ref()
                .filter(|_| git_worktree_is_clean(&cwd_owned))
                .map(|tree| (cwd_owned.clone(), tree.clone()));
            (
                resolve_repo_id(&cwd_owned),
                hash,
                clean,
                load_repo_hints(&cwd_owned),
                resolve_session(&cwd_owned),
            )
        })
        .await?;

    if let RepoHintsLoad::Invalid { path, error } = &hints {
        eprintln!(
            "[tinycorgi] warning: ignoring untrusted repo hints {} ({error})",
            path.display()
        );
    }
    // Hints are applied only when the host budget is known, so their clamping is always enforced.
    let hint_profile = match &hints {
        RepoHintsLoad::Loaded { .. } => {
            backend
                .sample_host_pressure()
                .await
                .ok()
                .and_then(|sample| {
                    select_clamped_profile(
                        cfg,
                        &hints,
                        inspected.runner.as_str(),
                        &req.raw_args,
                        sample.mem_total_mb,
                    )
                })
        }
        RepoHintsLoad::NotFound | RepoHintsLoad::Invalid { .. } => None,
    };

    let fingerprint = build_fingerprint(
        &repo_id,
        inspected.runner.as_str(),
        &inspected.subcommand,
        &req.raw_args,
    );
    let admission = effective_admission(cfg, req.priority, req.max_workers, hint_profile.as_ref());
    let locks = normalize_lock_keys(
        &merge_locks(parse_locks(&req.locks)?, hint_profile.as_ref()),
        &repo_id,
        &req.cwd,
    );
    let mut raw_command = Vec::with_capacity(1 + req.raw_args.len());
    raw_command.push(req.program.to_string_lossy().into_owned());
    raw_command.extend(req.raw_args.iter().cloned());

    let request_msg = ClientMsg::LeaseRequest {
        fingerprint: fingerprint.clone(),
        session_id: session_id.as_str().to_string(),
        worktree_path: req.cwd.to_string_lossy().into_owned(),
        git_tree_hash,
        raw_command,
        priority: admission.priority,
        explicit_workers: inspected.explicit_workers,
        max_workers_cap: admission.max_workers_cap,
        memory_mb_hint: admission.memory_mb_hint,
        deadline_sec: hint_profile.as_ref().map(|hints| hints.deadline_sec),
        locks: locks.clone(),
        origin: req.origin,
        client_pid: std::process::id(),
        client_start_time: process_start_time(std::process::id()).unwrap_or(0),
        retried: false,
    };

    Ok(PreparedLeaseMeta {
        fingerprint,
        session_id,
        locks,
        request_msg,
        clean_tree,
    })
}

/// Admission inputs for one lease request after host-clamped repo hints are applied.
struct EffectiveAdmission {
    priority: Priority,
    max_workers_cap: u32,
    memory_mb_hint: Option<u64>,
}

/// Resolves priority and worker cap with explicit CLI flags winning over repo hints (`INV-05`).
fn effective_admission(
    cfg: &HostConfig,
    explicit_priority: Option<Priority>,
    explicit_max_workers: Option<u32>,
    hints: Option<&ClampedProfileHints>,
) -> EffectiveAdmission {
    EffectiveAdmission {
        priority: explicit_priority
            .or_else(|| hints.map(|hints| hints.priority))
            .unwrap_or(Priority::Normal),
        max_workers_cap: explicit_max_workers
            .unwrap_or_else(|| {
                hints.map_or(cfg.host.default_max_workers, |hints| hints.max_workers)
            })
            .clamp(1, cfg.host.default_max_workers),
        memory_mb_hint: hints.and_then(|hints| hints.memory_mb_hint),
    }
}

/// Unions explicit `--lock` flags with repo hint locks without duplicating a resource.
fn merge_locks(explicit: Vec<LockKey>, hints: Option<&ClampedProfileHints>) -> Vec<LockKey> {
    let mut merged = explicit;
    if let Some(hints) = hints {
        for lock in &hints.locks {
            if !merged.contains(lock) {
                merged.push(lock.clone());
            }
        }
    }
    merged
}

/// Opt-in per-job benchmark trace (`TINYCORGI_BENCH_JOB_TRACE`).
///
/// Every `*_ms` field is an offset from the start of the managed executor path and stays `None`
/// (serialized as `null`) until its milestone is reached. `record_json` is the wire contract
/// consumed by `tinycorgi-bench`; keep field names and types stable.
struct JobTrace {
    path: PathBuf,
    origin: Instant,
    request_ms: Option<u64>,
    grant_ms: Option<u64>,
    workload_started_ms: Option<u64>,
    workload_exited_ms: Option<u64>,
    allocated_workers: u32,
    lease_id: String,
    queue_reasons: Vec<String>,
}

impl JobTrace {
    /// Returns the opt-in trace path when `TINYCORGI_BENCH_JOB_TRACE` names a non-empty file.
    fn path_from_env() -> Option<PathBuf> {
        std::env::var_os(JOB_TRACE_ENV)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    }

    /// Names the retry attempt's sibling artifact so the first attempt keeps the configured path.
    fn retry_path(path: &Path) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push(".retry");
        PathBuf::from(name)
    }

    fn at_path(path: PathBuf) -> Self {
        Self {
            path,
            origin: Instant::now(),
            request_ms: None,
            grant_ms: None,
            workload_started_ms: None,
            workload_exited_ms: None,
            allocated_workers: 0,
            lease_id: String::new(),
            queue_reasons: Vec::new(),
        }
    }

    fn offset_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn mark_request(&mut self) {
        self.request_ms = Some(self.offset_ms());
    }

    fn mark_granted(&mut self, lease_id: &LeaseId, allocated_workers: u32) {
        self.grant_ms = Some(self.offset_ms());
        lease_id.as_str().clone_into(&mut self.lease_id);
        self.allocated_workers = allocated_workers;
    }

    fn mark_workload_started(&mut self) {
        self.workload_started_ms = Some(self.offset_ms());
    }

    fn mark_workload_exited(&mut self) {
        self.workload_exited_ms = Some(self.offset_ms());
    }

    /// Records each distinct queue reason once, preserving first-seen order.
    fn observe_queue_reason(&mut self, reason: &str) {
        if !self.queue_reasons.iter().any(|seen| seen == reason) {
            self.queue_reasons.push(reason.to_owned());
        }
    }

    /// Builds the contract record; `client_finished_ms` is the offset at serialization time.
    fn record_json(&self, exit_code: i32, stats: &ContainmentStats) -> serde_json::Value {
        serde_json::json!({
            "request_ms": self.request_ms,
            "grant_ms": self.grant_ms,
            "workload_started_ms": self.workload_started_ms,
            "workload_exited_ms": self.workload_exited_ms,
            "client_finished_ms": self.offset_ms(),
            "allocated_workers": self.allocated_workers,
            "lease_id": self.lease_id,
            "queue_reasons": self.queue_reasons,
            "memory_high_events": stats.cgroup_memory_high_events,
            "oom_kills": stats.cgroup_oom_kills,
            "exit_code": exit_code,
        })
    }

    /// Writes one JSON object best-effort; telemetry failures never change the job outcome.
    fn finish(self, exit_code: i32, stats: &ContainmentStats) {
        let record = self.record_json(exit_code, stats);
        match serde_json::to_vec(&record) {
            Ok(bytes) => {
                use std::io::Write;

                let result = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&self.path)
                    .and_then(|mut file| file.write_all(&bytes));
                if let Err(error) = result {
                    tracing::debug!(
                        path = %self.path.display(),
                        %error,
                        "bench job trace write failed"
                    );
                }
            }
            Err(error) => {
                tracing::debug!(
                    path = %self.path.display(),
                    %error,
                    "bench job trace serialization failed"
                );
            }
        }
    }
}

/// Terminal state of one managed attempt.
enum AttemptOutcome {
    /// The daemon classified the finished workload, so an opt-in retry may still apply.
    Classified(Box<ClassifiedAttempt>),
    /// The attempt ended without a classification; the exit code is final.
    Finished(i32),
}

/// Evidence about a finished attempt that the opt-in retry decision is made from.
struct ClassifiedAttempt {
    exit_code: i32,
    granted: GrantedLease,
    /// Instant the original request was sent; the daemon counts the lease deadline from its own
    /// grant, so anchoring the budget here stays on the conservative side of the real deadline.
    requested_at: Instant,
    retry_diagnosis: Option<Box<DiagnosisPayload>>,
}

/// Opt-in retry request bound to the exit code the earlier attempt already earned.
#[derive(Debug, Clone, Copy)]
struct RetryRequest<'a> {
    plan: &'a RetryPlan,
    previous_exit: i32,
}

type SignalWait<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

async fn run_managed(
    stream: LocalIpcStream,
    cfg: &HostConfig,
    req: &ExecutionRequest,
    socket_path: &Path,
    allow_autostart: bool,
) -> anyhow::Result<i32> {
    let backend = current_backend();
    let inspected = inspect_command(&req.program, &req.raw_args);
    let lease_meta = build_lease_meta(cfg, req, &inspected, backend.as_ref()).await?;
    let caps = probe_adapter_capabilities(req, &inspected).await;
    let trace_path = JobTrace::path_from_env();

    let mut signals: SignalWait<'_> = match req.job_dir.as_deref() {
        Some(job_dir) => Box::pin(async move {
            tokio::select! {
                () = wait_forward_signal() => {},
                () = crate::jobs::wait_cancel_request(job_dir) => {},
            }
        }),
        None => Box::pin(wait_forward_signal()),
    };
    let mut trace = trace_path.clone().map(JobTrace::at_path);
    let first = match run_attempt(
        stream,
        cfg,
        req,
        &inspected,
        caps,
        &lease_meta,
        backend.as_ref(),
        socket_path,
        allow_autostart,
        &mut trace,
        &mut signals,
        None,
    )
    .await?
    {
        AttemptOutcome::Classified(attempt) => attempt,
        AttemptOutcome::Finished(exit_code) => return Ok(exit_code),
    };

    let plan = first.retry_diagnosis.as_deref().and_then(|diagnosis| {
        let deadline = first
            .requested_at
            .checked_add(Duration::from_secs(first.granted.deadline_sec))?;
        plan_retry(
            &cfg.policy.retry_on,
            &inspected,
            diagnosis,
            RetryInputs {
                requested_args: &req.raw_args,
                caps,
                granted_workers: first.granted.allocated_workers,
                deadline,
                now: Instant::now(),
            },
        )
    });
    let Some(plan) = plan else {
        return Ok(first.exit_code);
    };
    eprintln!(
        "[tinycorgi] environmental OOM pressure; retrying once with at most {} worker(s)",
        plan.max_workers_cap
    );

    // Report completes its IPC connection. Negotiate a fresh lease on a new connection.
    let connection = tokio::select! {
        biased;
        () = &mut signals => return Ok(first.exit_code),
        connection = connect_local_verified(socket_path) => connection,
    };
    let Ok(stream) = connection else {
        eprintln!("[tinycorgi] retry skipped: daemon unavailable");
        return Ok(first.exit_code);
    };
    let mut retry_trace = trace_path.map(|path| JobTrace::at_path(JobTrace::retry_path(&path)));
    let outcome = run_attempt(
        stream,
        cfg,
        req,
        &inspected,
        caps,
        &lease_meta,
        backend.as_ref(),
        socket_path,
        allow_autostart,
        &mut retry_trace,
        &mut signals,
        Some(RetryRequest {
            plan: &plan,
            previous_exit: first.exit_code,
        }),
    )
    .await?;
    Ok(match outcome {
        AttemptOutcome::Classified(attempt) => attempt.exit_code,
        AttemptOutcome::Finished(exit_code) => exit_code,
    })
}

/// Builds this attempt's lease request; a retry keeps the original invocation, session, and locks.
fn lease_request_for_attempt(base: &ClientMsg, plan: Option<&RetryPlan>) -> ClientMsg {
    let mut request = base.clone();
    let Some(plan) = plan else {
        return request;
    };
    if let ClientMsg::LeaseRequest {
        max_workers_cap,
        deadline_sec,
        retried,
        ..
    } = &mut request
    {
        *max_workers_cap = plan.max_workers_cap;
        *deadline_sec = Some(plan.deadline_sec);
        *retried = true;
    }
    request
}

/// Negotiates one lease, supervises its workload, and reports the outcome.
#[expect(
    clippy::too_many_arguments,
    reason = "one attempt reuses the caller's prepared request, adapter capabilities, and telemetry"
)]
async fn run_attempt(
    mut stream: LocalIpcStream,
    cfg: &HostConfig,
    req: &ExecutionRequest,
    inspected: &InspectedCommand,
    caps: AdapterCapabilities,
    lease_meta: &PreparedLeaseMeta,
    backend: &dyn PlatformBackend,
    socket_path: &Path,
    allow_autostart: bool,
    trace: &mut Option<JobTrace>,
    signals: &mut SignalWait<'_>,
    retry: Option<RetryRequest<'_>>,
) -> anyhow::Result<AttemptOutcome> {
    let requested_at = Instant::now();
    if let Some(trace) = trace.as_mut() {
        trace.mark_request();
    }
    let request = lease_request_for_attempt(&lease_meta.request_msg, retry.map(|r| r.plan));
    let negotiation = wait_for_lease_grant(
        &mut stream,
        &request,
        trace,
        retry.map(|request| request.plan.queue_reserve),
    );
    let grant = if retry.is_some() || req.job_dir.is_some() {
        let cancelled = retry.map_or(crate::jobs::CANCELLED_EXIT_CODE, |retry| {
            retry.previous_exit
        });
        tokio::select! {
            biased;
            () = &mut *signals => return Ok(AttemptOutcome::Finished(cancelled)),
            grant = negotiation => grant,
        }
    } else {
        negotiation.await
    };
    let granted = match grant {
        Ok(LeaseNegotiation::Granted(granted)) => {
            crate::jobs::record_grant(req.job_dir.as_deref(), &granted.lease_id);
            granted
        }
        Ok(LeaseNegotiation::Rejected {
            reason,
            exit_code_suggestion,
            agent_hint,
            diagnosis_id,
        }) => {
            let exit_code = print_rejection(
                &reason,
                &agent_hint,
                diagnosis_id.as_ref(),
                exit_code_suggestion,
                trace.take(),
            );
            return Ok(AttemptOutcome::Finished(
                retry.map_or(exit_code, |request| request.previous_exit),
            ));
        }
        Err(NegotiationError::Unavailable(err)) => {
            let Some(request) = retry else {
                // Unleased fail-open: no trace file is written so consumers see missing telemetry.
                drop(stream);
                tracing::debug!(%err, "daemon did not acknowledge the lease request");
                return Ok(AttemptOutcome::Finished(
                    handle_daemon_unavailable(cfg, req).await?,
                ));
            };
            eprintln!("[tinycorgi] retry skipped: daemon unavailable ({err:#})");
            return Ok(AttemptOutcome::Finished(request.previous_exit));
        }
        Err(NegotiationError::QueueDisconnected(err)) => {
            let Some(request) = retry else {
                eprintln!("[tinycorgi] lease queue disconnected: {err:#}; retry the command");
                if let Some(trace) = trace.take() {
                    trace.finish(75, &ContainmentStats::default());
                }
                return Ok(AttemptOutcome::Finished(75));
            };
            eprintln!("[tinycorgi] retry skipped: {err:#}");
            return Ok(AttemptOutcome::Finished(request.previous_exit));
        }
    };

    let invocation = match build_prepared_invocation(req, inspected, &granted, caps) {
        Ok(invocation) => invocation,
        Err(error) => {
            let exit_code = fail_launch(&mut stream, &granted, &error, trace).await;
            return Ok(AttemptOutcome::Finished(
                retry.map_or(exit_code, |request| request.previous_exit),
            ));
        }
    };
    run_granted_attempt(
        stream,
        cfg,
        req,
        inspected,
        lease_meta,
        backend,
        socket_path,
        allow_autostart,
        trace,
        signals,
        retry,
        granted,
        invocation,
        requested_at,
    )
    .await
}

/// Launches, supervises, and reports the workload of an already negotiated lease.
#[expect(
    clippy::too_many_arguments,
    reason = "the granted attempt only forwards the caller's prepared request and telemetry"
)]
async fn run_granted_attempt(
    mut stream: LocalIpcStream,
    cfg: &HostConfig,
    req: &ExecutionRequest,
    inspected: &InspectedCommand,
    lease_meta: &PreparedLeaseMeta,
    backend: &dyn PlatformBackend,
    socket_path: &Path,
    allow_autostart: bool,
    trace: &mut Option<JobTrace>,
    signals: &mut SignalWait<'_>,
    retry: Option<RetryRequest<'_>>,
    granted: GrantedLease,
    mut invocation: PreparedInvocation,
    requested_at: Instant,
) -> anyhow::Result<AttemptOutcome> {
    invocation.prepared.stdio = diagnostic_capture::stdio(cfg, inspected.runner);
    if let Some(retry) = retry {
        let cancelled = tokio::select! {
            biased;
            () = &mut *signals => true,
            () = std::future::ready(()) => false,
        };
        if cancelled {
            report_launch_failed(&mut stream, &granted.lease_id, requested_at, trace).await;
            return Ok(AttemptOutcome::Finished(retry.previous_exit));
        }
        if !retry
            .plan
            .grant_fits_budget(granted.deadline_sec, Instant::now())
        {
            let error = anyhow::anyhow!(
                "retry skipped: granted {}s lease exceeds the original deadline budget",
                granted.deadline_sec
            );
            fail_launch(&mut stream, &granted, &error, trace).await;
            return Ok(AttemptOutcome::Finished(retry.previous_exit));
        }
    }

    let started = Instant::now();
    let started_unix_s = unix_timestamp_secs();
    let mut child = match spawn_managed(backend, invocation, &mut stream, trace, started).await {
        Ok(child) => child,
        Err(error) => {
            let Some(request) = retry else {
                return Err(error);
            };
            eprintln!("[tinycorgi] retry launch failed: {error:#}");
            return Ok(AttemptOutcome::Finished(request.previous_exit));
        }
    };
    let capture = DiagnosticCapture::start(&mut child, cfg.policy.max_log_bytes_per_job);
    if let Some(trace) = trace.as_mut() {
        trace.mark_workload_started();
    }
    let handle = child.handle().clone();
    #[cfg(target_os = "macos")]
    let mut active_stream = Some(stream);
    #[cfg(not(target_os = "macos"))]
    let mut active_stream = announce_attachment(stream, &granted.lease_id, &handle).await;

    let mut reannounce_ctx = ReannounceContext {
        lease_id: granted.lease_id.clone(),
        fingerprint: lease_meta.fingerprint.clone(),
        session_id: lease_meta.session_id.clone(),
        reservation_mb: granted.reservation_mb,
        allocated_workers: granted.allocated_workers,
        locks: lease_meta.locks.clone(),
        handle,
        started,
        started_at_unix_s: started_unix_s,
        deadline_cpu: None,
        clean_tree: lease_meta.clean_tree.clone(),
        deadline_sec: granted.deadline_sec,
        socket_path: socket_path.to_path_buf(),
        config_path: req.config.clone(),
        allow_autostart,
        retried: retry.is_some(),
        retry_deadline: retry.map(|request| request.plan.budget_end),
    };

    let ((summary, stats), cleanup_confirmed, stopped) = supervise_child(
        &mut child,
        &mut active_stream,
        backend,
        &mut reannounce_ctx,
        Duration::from_secs(cfg.policy.kill_grace_sec),
        trace,
        signals,
    )
    .await?;

    let tails = capture.finish(cleanup_confirmed).await;
    let retry_diagnosis =
        report_completed_job(active_stream, &reannounce_ctx, &summary, &stats, tails).await;

    let exit_code = exit_code_from_summary(&summary);
    if let Some(trace) = trace.take() {
        trace.finish(exit_code, &stats);
    }
    if stopped || retry.is_some() {
        return Ok(AttemptOutcome::Finished(exit_code));
    }
    Ok(AttemptOutcome::Classified(Box::new(ClassifiedAttempt {
        exit_code,
        granted,
        requested_at,
        retry_diagnosis,
    })))
}

struct PreparedInvocation {
    prepared: PreparedCommand,
    spec: ContainmentSpec,
    /// Verbatim Windows `/s /c` operand for a batch runner.
    raw_arg: Option<String>,
}

#[cfg_attr(
    not(windows),
    expect(
        clippy::unnecessary_wraps,
        reason = "Windows validates batch quoting here"
    )
)]
fn build_prepared_invocation(
    req: &ExecutionRequest,
    inspected: &InspectedCommand,
    granted: &GrantedLease,
    caps: AdapterCapabilities,
) -> anyhow::Result<PreparedInvocation> {
    let shaped = shape_command(
        inspected,
        &req.raw_args,
        granted.allocated_workers,
        granted.lease_id.as_str(),
        caps,
    );
    if std::env::var_os("TINYCORGI_QUIET").is_none_or(|quiet| quiet != "1") {
        for warning in &shaped.warnings {
            eprintln!("[tinycorgi] warning: {warning}");
        }
    }
    let env_overrides = shaped.env_overrides;
    #[cfg(any(unix, windows))]
    let env_overrides = {
        let mut env_overrides = env_overrides;
        if let Some(depth) = req.shim_depth {
            env_overrides.insert(crate::cmd::shim::DEPTH_ENV.into(), depth.to_string());
        }
        env_overrides
    };
    let (program, args, raw_arg) = match req.launch {
        LaunchMode::Direct => (req.program.clone(), shaped.args, None),
        #[cfg(windows)]
        LaunchMode::WindowsBatch => {
            let os_args = shaped
                .args
                .iter()
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>();
            let (shell, switches, command_line) =
                crate::cmd::shim::batch_launch(&req.program, &os_args)
                    .map_err(anyhow::Error::msg)?
                    .into_prepared_parts();
            (shell, switches, Some(command_line))
        }
    };
    let prepared = PreparedCommand {
        program,
        args,
        cwd: req.cwd.clone(),
        env_overrides,
        stdio: StdioPolicy::Inherit,
    };
    let spec = ContainmentSpec {
        lease_id: granted.lease_id.clone(),
        memory_high_mb: granted.memory_high_mb,
        memory_max_mb: granted.memory_max_mb,
        memory_swap_max_mb: None,
        cpu_weight: granted.cpu_weight,
    };
    Ok(PreparedInvocation {
        prepared,
        spec,
        raw_arg,
    })
}

/// Reports a pre-spawn launch failure to the daemon and returns the not-run exit code.
async fn fail_launch(
    stream: &mut LocalIpcStream,
    granted: &GrantedLease,
    error: &anyhow::Error,
    trace: &mut Option<JobTrace>,
) -> i32 {
    eprintln!("[tinycorgi] {error:#}");
    report_launch_failed(stream, &granted.lease_id, Instant::now(), trace).await;
    crate::cmd::shim::EXIT_NOT_RUN
}

fn print_rejection(
    reason: &str,
    agent_hint: &str,
    diagnosis_id: Option<&LeaseId>,
    exit_code: i32,
    trace: Option<JobTrace>,
) -> i32 {
    eprintln!("[tinycorgi] rejected: {reason}");
    if !agent_hint.is_empty() {
        eprintln!("[tinycorgi] hint: {agent_hint}");
    }
    if let Some(id) = diagnosis_id {
        eprintln!("[tinycorgi] diagnosis job={}", id.as_str());
    }
    if let Some(trace) = trace {
        trace.finish(exit_code, &ContainmentStats::default());
    }
    exit_code
}

async fn wait_for_lease_grant(
    stream: &mut LocalIpcStream,
    request: &ClientMsg,
    trace: &mut Option<JobTrace>,
    queue_limit: Option<Duration>,
) -> Result<LeaseNegotiation, NegotiationError> {
    let queue_deadline = queue_limit.map(|limit| Instant::now() + limit);
    let first_reply = timeout(DAEMON_RESPONSE_TIMEOUT, send_and_recv(stream, request))
        .await
        .context("timed out waiting for the first lease reply")
        .and_then(|reply| reply.context("requesting a lease"))
        .map_err(NegotiationError::Unavailable)?;
    let mut reply = first_reply;
    let mut printed_wait = false;
    loop {
        match reply {
            DaemonMsg::Queued {
                position,
                reason,
                headroom_mb,
                ..
            } => {
                if !printed_wait {
                    eprintln!(
                        "[tinycorgi] queued at position {position} ({reason}, headroom {headroom_mb} MB)"
                    );
                    printed_wait = true;
                }
                if let Some(trace) = trace.as_mut() {
                    trace.observe_queue_reason(&reason);
                }
            }
            DaemonMsg::Granted {
                lease_id,
                allocated_workers,
                reservation_mb,
                memory_high_mb,
                memory_max_mb,
                cpu_weight,
                deadline_sec,
                ..
            } => {
                if let Some(trace) = trace.as_mut() {
                    trace.mark_granted(&lease_id, allocated_workers);
                }
                return Ok(LeaseNegotiation::Granted(GrantedLease {
                    lease_id,
                    allocated_workers,
                    reservation_mb,
                    memory_high_mb,
                    memory_max_mb,
                    cpu_weight,
                    deadline_sec,
                }));
            }
            DaemonMsg::Rejected {
                reason,
                exit_code_suggestion,
                agent_hint,
                diagnosis_id,
            } => {
                return Ok(LeaseNegotiation::Rejected {
                    reason,
                    exit_code_suggestion,
                    agent_hint,
                    diagnosis_id,
                });
            }
            unexpected => {
                return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                    "unexpected lease reply: {unexpected:?}"
                )));
            }
        }
        let notice_wait = match queue_deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                        "retry queue window closed before a grant"
                    )));
                }
                remaining.min(QUEUE_NOTICE_TIMEOUT)
            }
            None => QUEUE_NOTICE_TIMEOUT,
        };
        reply = timeout(notice_wait, read_frame(stream))
            .await
            .context("timed out waiting for a queue update")
            .and_then(|result| result.context("reading a queue update"))
            .map_err(NegotiationError::QueueDisconnected)?;
    }
}

async fn supervise_child(
    child: &mut ContainedChild,
    stream: &mut Option<LocalIpcStream>,
    backend: &dyn PlatformBackend,
    ctx: &mut ReannounceContext,
    kill_grace: Duration,
    trace: &mut Option<JobTrace>,
    signals: &mut SignalWait<'_>,
) -> anyhow::Result<((ExitStatusSummary, ContainmentStats), bool, bool)> {
    let stats_reader = child.stats_reader();
    let retry_deadline = ctx.retry_deadline;
    let (exited, grace) = tokio::select! {
        status = child.wait_for_exit() => (Some(status), Duration::ZERO),
        () = &mut *signals => (None, kill_grace),
        reason = watch_daemon(stream, ctx, stats_reader.as_ref()) => {
            if let Some(reason) = reason {
                eprintln!("[tinycorgi] cancelling workload: {reason}");
            }
            (None, kill_grace)
        }
        () = async {
            match retry_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending().await,
            }
        } => {
            eprintln!("[tinycorgi] cancelling retry: original deadline exceeded");
            (None, Duration::ZERO)
        }
    };
    let stopped = exited.is_none();
    let (status, cleanup_confirmed) = if let Some(status) = exited {
        // Root exit time is recorded before cleanup so it excludes termination/grace work.
        if let Some(trace) = trace.as_mut() {
            trace.mark_workload_exited();
        }
        // A successful root exit can leave children running in the containment.
        #[cfg(not(target_os = "macos"))]
        let cleanup = backend.terminate_handle(&ctx.handle, Duration::ZERO).await;
        #[cfg(target_os = "macos")]
        let cleanup = child
            .terminate_and_wait(backend, Duration::ZERO)
            .await
            .map(|_| ());
        if let Err(ref error) = cleanup {
            tracing::warn!(lease = %ctx.lease_id, %error, "local cleanup unconfirmed; daemon will retry");
        }
        (status, cleanup.is_ok())
    } else {
        let status = child.terminate_and_wait(backend, grace).await?;
        if let Some(trace) = trace.as_mut() {
            trace.mark_workload_exited();
        }
        (Ok(status), true)
    };
    Ok((child.finish(status?).await, cleanup_confirmed, stopped))
}

async fn watch_daemon(
    stream: &mut Option<LocalIpcStream>,
    ctx: &mut ReannounceContext,
    stats: &dyn StatsReader,
) -> Option<String> {
    let mut previous_cpu: Option<CpuSample> = None;
    let mut latest_window = None;
    loop {
        if stream.is_none() {
            let usage_mb = stats.snapshot().current_mb;
            ctx.reservation_mb = ratchet_reservation_mb(ctx.reservation_mb, usage_mb);
            match try_reconnect_and_reannounce(ctx).await {
                Ok(new_stream) => *stream = new_stream,
                Err(CancelOnReannounce(reason)) => return reason,
            }
            if stream.is_none() {
                tokio::time::sleep(RECONNECT_RETRY_INTERVAL).await;
                continue;
            }
        } else {
            tokio::time::sleep(client_heartbeat_interval()).await;
        }

        // Never reuse a stream whose frame read or write was cancelled by child exit or timeout.
        let Some(mut live) = stream.take() else {
            continue;
        };
        let snapshot = stats.snapshot();
        let usage_mb = snapshot.current_mb;
        ctx.reservation_mb = ratchet_reservation_mb(ctx.reservation_mb, usage_mb);
        let sample = if ctx.started.elapsed().saturating_add(Duration::from_secs(5))
            >= Duration::from_secs(ctx.deadline_sec)
        {
            timeout(
                Duration::from_millis(100),
                CpuSample::read(&ctx.handle, snapshot.win32_job_cpu_sample),
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };
        if let Some(window) = sample
            .as_ref()
            .zip(previous_cpu.as_ref())
            .and_then(|(last, first)| last.window_since(first))
        {
            latest_window = Some((Instant::now(), window));
        }
        let heartbeat = ClientMsg::Heartbeat {
            lease_id: ctx.lease_id.clone(),
            usage_mb,
            cpu_pct: 0.0,
        };
        match timeout(
            DAEMON_RESPONSE_TIMEOUT,
            send_and_recv(&mut live, &heartbeat),
        )
        .await
        {
            Ok(Ok(DaemonMsg::HeartbeatAck {
                should_cancel: true,
                cancel_reason,
            })) => {
                *stream = Some(live);
                if cancel_reason.as_deref() == Some("deadline exceeded") {
                    ctx.deadline_cpu = latest_window
                        .filter(|(observed_at, _)| observed_at.elapsed() <= Duration::from_secs(3))
                        .map(|(_, window)| window);
                }
                return cancel_reason;
            }
            Ok(Ok(DaemonMsg::HeartbeatAck {
                should_cancel: false,
                ..
            })) => {
                *stream = Some(live);
                if sample.is_some() && previous_cpu.as_ref().is_none_or(CpuSample::window_ready) {
                    // Retain a baseline long enough to classify short heartbeat intervals.
                    previous_cpu = sample;
                }
            }
            _ => {
                tracing::warn!(lease = %ctx.lease_id, "daemon heartbeat unavailable; keeping child alive and reconnecting");
            }
        }
    }
}

struct CancelOnReannounce(Option<String>);

async fn try_reconnect_and_reannounce(
    ctx: &ReannounceContext,
) -> Result<Option<LocalIpcStream>, CancelOnReannounce> {
    let mut new_stream = connect_or_autostart(
        &ctx.socket_path,
        ctx.allow_autostart,
        ctx.config_path.as_deref(),
    )
    .await
    .ok();

    let Some(ref mut s) = new_stream else {
        return Ok(None);
    };

    let msg = ClientMsg::Reannounce {
        active_leases: vec![ctx.to_reannounced()],
    };
    match timeout(DAEMON_RESPONSE_TIMEOUT, send_and_recv(s, &msg)).await {
        Ok(Ok(DaemonMsg::HeartbeatAck {
            should_cancel: true,
            cancel_reason,
        })) => Err(CancelOnReannounce(cancel_reason)),
        Ok(Ok(DaemonMsg::HeartbeatAck {
            should_cancel: false,
            ..
        })) => Ok(new_stream),
        _ => Ok(None),
    }
}

#[cfg(not(target_os = "macos"))]
async fn announce_attachment(
    mut stream: LocalIpcStream,
    lease_id: &LeaseId,
    handle: &ContainmentHandle,
) -> Option<LocalIpcStream> {
    let attached = ClientMsg::Attached {
        lease_id: lease_id.clone(),
        handle: handle.clone(),
    };
    timeout(DAEMON_RESPONSE_TIMEOUT, write_frame(&mut stream, &attached))
        .await
        .ok()?
        .ok()?;
    Some(stream)
}

#[cfg(target_os = "macos")]
async fn confirm_pre_exec_attachment(
    stream: &mut LocalIpcStream,
    lease_id: LeaseId,
    handle: ContainmentHandle,
) -> Result<(), PlatformError> {
    // The daemon dispatches these frames on the same connection in order. A successful
    // heartbeat confirms the actor processed the preceding attachment for the active lease.
    let response = timeout(DAEMON_RESPONSE_TIMEOUT, async {
        write_frame(
            stream,
            &ClientMsg::Attached {
                lease_id: lease_id.clone(),
                handle,
            },
        )
        .await?;
        send_and_recv(
            stream,
            &ClientMsg::Heartbeat {
                lease_id,
                usage_mb: 0,
                cpu_pct: 0.0,
            },
        )
        .await
    })
    .await;
    match response {
        Ok(Ok(DaemonMsg::HeartbeatAck {
            should_cancel: false,
            ..
        })) => Ok(()),
        Ok(Ok(DaemonMsg::HeartbeatAck { cancel_reason, .. })) => {
            Err(PlatformError::ContainmentSetupFailed(
                cancel_reason
                    .unwrap_or_else(|| "lease cancelled before Darwin workload launch".into()),
            ))
        }
        _ => Err(PlatformError::ContainmentSetupFailed(
            "daemon did not confirm Darwin attachment".into(),
        )),
    }
}

async fn spawn_managed(
    #[cfg_attr(target_os = "macos", allow(unused_variables))] backend: &dyn PlatformBackend,
    invocation: PreparedInvocation,
    stream: &mut LocalIpcStream,
    trace: &mut Option<JobTrace>,
    started: Instant,
) -> anyhow::Result<ContainedChild> {
    let PreparedInvocation {
        prepared,
        spec,
        raw_arg,
    } = invocation;
    let lease_id = spec.lease_id.clone();
    #[cfg(target_os = "macos")]
    let spawned = {
        debug_assert!(raw_arg.is_none());
        tinycorgi_core::platform::spawn_after_attachment(prepared, spec, |handle| {
            confirm_pre_exec_attachment(stream, lease_id.clone(), handle)
        })
        .await
    };
    #[cfg(not(target_os = "macos"))]
    let spawned = match raw_arg {
        Some(raw_arg) => {
            backend
                .spawn_contained_with_raw_arg(prepared, spec, raw_arg)
                .await
        }
        None => backend.spawn_contained(prepared, spec).await,
    };
    let error = match spawned {
        Ok(child) => return Ok(child),
        Err(error) => error,
    };
    report_launch_failed(stream, &lease_id, started, trace).await;
    Err(error.into())
}

async fn report_launch_failed(
    stream: &mut LocalIpcStream,
    lease_id: &LeaseId,
    started: Instant,
    trace: &mut Option<JobTrace>,
) {
    if let Some(trace) = trace.take() {
        trace.finish(1, &ContainmentStats::default());
    }
    eprintln!("[tinycorgi] contained launch failed job={lease_id}");
    let report = ClientMsg::Report {
        lease_id: lease_id.clone(),
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        exit_code: None,
        signal: None,
        peak_mb: None,
        cgroup_peak_mb: None,
        launch_failed: true,
        deadline_cpu: None,
        verified_git_tree_hash: None,
        cgroup_oom_kills: 0,
        cgroup_memory_high_events: 0,
        win32_job_memory_limit_hit: false,
        matched_log_patterns: Vec::new(),
        stderr_tail: String::new(),
        stdout_tail: String::new(),
    };
    // The daemon keeps an unattached lease until the owner exits and discovery confirms cleanup.
    let _ = timeout(DAEMON_RESPONSE_TIMEOUT, write_frame(stream, &report)).await;
}

async fn report_completed_job(
    stream: Option<LocalIpcStream>,
    ctx: &ReannounceContext,
    summary: &ExitStatusSummary,
    stats: &ContainmentStats,
    tails: DiagnosticTails,
) -> Option<Box<DiagnosisPayload>> {
    let duration_ms = u64::try_from(ctx.started.elapsed().as_millis()).unwrap_or(u64::MAX);
    timeout(
        DAEMON_RESPONSE_TIMEOUT,
        report_completion(stream, ctx, duration_ms, summary, stats, tails),
    )
    .await
    .ok()
    .flatten()
}

async fn report_completion(
    stream: Option<LocalIpcStream>,
    ctx: &ReannounceContext,
    duration_ms: u64,
    summary: &ExitStatusSummary,
    stats: &ContainmentStats,
    tails: DiagnosticTails,
) -> Option<Box<DiagnosisPayload>> {
    let mut stream = match stream {
        Some(stream) => stream,
        None => try_reconnect_and_reannounce(ctx).await.ok()??,
    };
    let report = ClientMsg::Report {
        lease_id: ctx.lease_id.clone(),
        duration_ms,
        exit_code: summary.exit_code,
        signal: summary.signal_name.clone(),
        peak_mb: stats.peak_mb,
        cgroup_peak_mb: stats.cgroup_peak_mb,
        launch_failed: false,
        deadline_cpu: ctx.deadline_cpu,
        verified_git_tree_hash: verified_completed_tree(ctx.clean_tree.clone()).await,
        cgroup_oom_kills: stats.cgroup_oom_kills,
        cgroup_memory_high_events: stats.cgroup_memory_high_events,
        win32_job_memory_limit_hit: stats.win32_job_memory_limit_hit,
        matched_log_patterns: Vec::new(),
        stderr_tail: tails.stderr,
        stdout_tail: tails.stdout,
    };

    write_frame(&mut stream, &report).await.ok()?;
    let DaemonMsg::DiagnosisResult {
        diagnosis,
        retry_allowed,
    } = read_frame(&mut stream).await.ok()?
    else {
        return None;
    };
    if diagnosis.job_id != ctx.lease_id {
        return None;
    }
    if diagnosis.classification.should_emit_stderr_diagnosis() {
        eprintln!(
            "[tinycorgi] outcome={} job={} action={}",
            diagnosis.classification.as_str(),
            diagnosis.job_id,
            diagnosis.recommended_action.message
        );
    }
    retry_allowed.then_some(diagnosis)
}

async fn verified_completed_tree(clean_tree: Option<(PathBuf, String)>) -> Option<String> {
    let (cwd, expected) = clean_tree?;
    timeout(
        Duration::from_millis(400),
        tokio::task::spawn_blocking(move || {
            (resolve_git_tree_hash(&cwd).as_deref() == Some(expected.as_str())
                && git_worktree_is_clean(&cwd))
            .then_some(expected)
        }),
    )
    .await
    .ok()?
    .ok()
    .flatten()
}

async fn probe_adapter_capabilities(
    req: &ExecutionRequest,
    inspected: &InspectedCommand,
) -> AdapterCapabilities {
    #[cfg(windows)]
    if req.launch == LaunchMode::WindowsBatch {
        // Running --help would execute the wrapper before the contained launch.
        return AdapterCapabilities {
            pytest_xdist_available: false,
        };
    }
    if inspected.runner == RunnerKind::Pytest && inspected.explicit_workers.is_none() {
        let prog = req.program.clone();
        let xdist = tokio::task::spawn_blocking(move || probe_pytest_xdist_available(&prog))
            .await
            .unwrap_or(false);
        return AdapterCapabilities {
            pytest_xdist_available: xdist,
        };
    }
    AdapterCapabilities::default()
}

pub(crate) async fn connect_or_autostart(
    socket_path: &Path,
    allow_autostart: bool,
    config_path: Option<&Path>,
) -> anyhow::Result<LocalIpcStream> {
    timeout(AUTOSTART_DEADLINE, async {
        match connect_local_verified(socket_path).await {
            Ok(stream) => return Ok(stream),
            Err(error @ IpcError::UnsafePermissions { .. }) => {
                eprintln!("[tinycorgi] {error}");
                return Err(error.into());
            }
            Err(error @ IpcError::Io(_)) if daemon_connection_denied(&error) => {
                return Err(error.into());
            }
            Err(error) if !allow_autostart => return Err(error.into()),
            Err(_) => {}
        }
        spawn_detached_daemon(socket_path, config_path)?;
        loop {
            match connect_local_verified(socket_path).await {
                Ok(stream) => return Ok(stream),
                Err(error) if daemon_connection_denied(&error) => return Err(error.into()),
                Err(_) => tokio::time::sleep(AUTOSTART_POLL_INTERVAL).await,
            }
        }
    })
    .await?
}

fn daemon_connection_denied(error: &IpcError) -> bool {
    matches!(error, IpcError::Io(source) if source.kind() == std::io::ErrorKind::PermissionDenied)
}

fn spawn_detached_daemon(socket_path: &Path, config_path: Option<&Path>) -> anyhow::Result<()> {
    let exe = std::env::current_exe()?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("daemon").arg("--socket").arg(socket_path);
    if let Some(cfg) = config_path {
        cmd.arg("--config").arg(cfg);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: `libc::setsid()` is async-signal-safe and detaches the auto-started daemon from
        // the caller's controlling terminal/session.
        unsafe {
            cmd.pre_exec(|| {
                let _ = libc::setsid();
                Ok(())
            });
        }
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NO_WINDOW);
    }

    let _child = cmd.spawn()?;
    Ok(())
}

async fn run_unmanaged(req: &ExecutionRequest) -> anyhow::Result<i32> {
    #[cfg(any(unix, windows))]
    if let Some(depth) = req.shim_depth {
        return Ok(crate::cmd::shim::exec_runner(
            &req.program,
            &req.raw_args,
            &req.cwd,
            depth,
        ));
    }
    let status = Command::new(&req.program)
        .args(&req.raw_args)
        .current_dir(&req.cwd)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .await;

    match status {
        Ok(st) => Ok(exit_code_from_std_status(st)),
        Err(err) => {
            eprintln!(
                "[tinycorgi] failed to execute {}: {err}",
                req.program.display()
            );
            Ok(127)
        }
    }
}

async fn wait_forward_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let ctrl_c = tokio::signal::ctrl_c();
        tokio::select! {
            _ = ctrl_c => {}
            () = async {
                if let Some(ref mut term) = sigterm {
                    term.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn parse_locks(raw_locks: &[String]) -> anyhow::Result<Vec<LockKey>> {
    raw_locks
        .iter()
        .map(|s| LockKey::try_new(s.clone()).map_err(anyhow::Error::from))
        .collect()
}

fn client_heartbeat_interval() -> Duration {
    let ms = std::env::var("TINYCORGI_CLIENT_HEARTBEAT_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map_or(DEFAULT_HEARTBEAT_INTERVAL_MS, |v| v.clamp(50, 10_000));
    Duration::from_millis(ms)
}

fn unix_timestamp_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

fn exit_code_from_summary(summary: &ExitStatusSummary) -> i32 {
    summary
        .exit_code
        .or_else(|| summary.signal.map(|sig| 128 + sig))
        .unwrap_or(1)
}

fn exit_code_from_std_status(status: ExitStatus) -> i32 {
    exit_code_from_summary(&ExitStatusSummary::from_exit_status(
        status,
        ContainmentStats::default(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_trace() -> JobTrace {
        JobTrace::at_path(PathBuf::from("unused-bench-job-trace.json"))
    }

    fn hint_profile() -> ClampedProfileHints {
        ClampedProfileHints {
            priority: Priority::Background,
            memory_mb_hint: Some(4096),
            max_workers: 4,
            deadline_sec: 60,
            locks: vec![LockKey::try_new("repo:build").expect("lock")],
        }
    }

    #[test]
    fn explicit_flags_win_over_repo_hint_admission() {
        let cfg = HostConfig::default();
        let hints = hint_profile();
        let admission =
            effective_admission(&cfg, Some(Priority::Interactive), Some(2), Some(&hints));
        assert_eq!(admission.priority, Priority::Interactive);
        assert_eq!(admission.max_workers_cap, 2);
        assert_eq!(
            admission.memory_mb_hint,
            Some(4096),
            "memory hints are a reservation input, not a CLI override target"
        );
    }

    #[test]
    fn repo_hint_applies_when_flags_are_absent() {
        let cfg = HostConfig::default();
        let hints = hint_profile();
        let admission = effective_admission(&cfg, None, None, Some(&hints));
        assert_eq!(admission.priority, Priority::Background);
        assert_eq!(admission.max_workers_cap, 4);
        assert_eq!(admission.memory_mb_hint, Some(4096));
    }

    #[test]
    fn admission_defaults_without_flags_or_hints() {
        let cfg = HostConfig::default();
        let admission = effective_admission(&cfg, None, None, None);
        assert_eq!(admission.priority, Priority::Normal);
        assert_eq!(admission.max_workers_cap, cfg.host.default_max_workers);
        assert_eq!(admission.memory_mb_hint, None);
    }

    #[test]
    fn explicit_worker_cap_stays_inside_host_policy() {
        let cfg = HostConfig::default();
        assert_eq!(
            effective_admission(&cfg, None, Some(u32::MAX), None).max_workers_cap,
            cfg.host.default_max_workers
        );
        assert_eq!(
            effective_admission(&cfg, None, Some(0), None).max_workers_cap,
            1
        );
    }

    #[test]
    fn hint_locks_are_unioned_with_explicit_locks() {
        let hints = hint_profile();
        let explicit = vec![
            LockKey::try_new("repo:build").expect("lock"),
            LockKey::try_new("host:port:5432").expect("lock"),
        ];
        let merged = merge_locks(explicit, Some(&hints));
        assert_eq!(merged.len(), 2, "duplicate resource requests collapse");
        assert_eq!(merged[1].as_str(), "host:port:5432");
    }

    #[test]
    fn queue_reasons_are_unique_in_first_seen_order() {
        let mut trace = test_trace();
        trace.observe_queue_reason("lock_conflict:repo:build");
        trace.observe_queue_reason("memory_headroom");
        trace.observe_queue_reason("lock_conflict:repo:build");
        trace.observe_queue_reason("fairness_aging");
        assert_eq!(
            trace.queue_reasons,
            [
                "lock_conflict:repo:build",
                "memory_headroom",
                "fairness_aging"
            ]
        );
    }

    #[test]
    fn record_json_uses_benchmark_contract_fields() {
        let mut trace = test_trace();
        trace.request_ms = Some(4);
        trace.grant_ms = Some(9);
        trace.lease_id = "lease_trace_probe".to_owned();
        trace.allocated_workers = 3;
        trace.observe_queue_reason("memory_headroom");
        let stats = ContainmentStats {
            cgroup_memory_high_events: 7,
            cgroup_oom_kills: 2,
            ..ContainmentStats::default()
        };

        let record = trace.record_json(0, &stats);
        let mut keys: Vec<&str> = record
            .as_object()
            .expect("trace record is an object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "allocated_workers",
                "client_finished_ms",
                "exit_code",
                "grant_ms",
                "lease_id",
                "memory_high_events",
                "oom_kills",
                "queue_reasons",
                "request_ms",
                "workload_exited_ms",
                "workload_started_ms",
            ]
        );
        assert_eq!(record["request_ms"], 4);
        assert_eq!(record["grant_ms"], 9);
        assert!(record["workload_started_ms"].is_null());
        assert!(record["workload_exited_ms"].is_null());
        assert!(record["client_finished_ms"].is_u64());
        assert_eq!(record["allocated_workers"], 3);
        assert_eq!(record["lease_id"], "lease_trace_probe");
        assert_eq!(
            record["queue_reasons"],
            serde_json::json!(["memory_headroom"])
        );
        assert_eq!(record["memory_high_events"], 7);
        assert_eq!(record["oom_kills"], 2);
        assert_eq!(record["exit_code"], 0);
    }
}
