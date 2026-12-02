//! Managed client execution engine (`INV-02`, `INV-03`, `INV-07`, `INV-10`).
//!
//! Handles daemon auto-start (`<= 2s`), fail-open fallback, adaptive worker shaping,
//! OS-level containment spawning, daemon-crash reconnection + `Reannounce`, and
//! `SIGINT`/`SIGTERM` signal forwarding to the contained process tree.

use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use tinycorgi_core::adapters::{
    AdapterCapabilities, InspectedCommand, RunnerKind, inspect_command,
    probe_pytest_xdist_available, shape_command,
};
use tinycorgi_core::fingerprint::{build_fingerprint, resolve_git_tree_hash, resolve_repo_id};
use tinycorgi_core::ipc::{
    IpcError, LocalIpcStream, connect_local_verified, read_frame, send_and_recv, write_frame,
};
use tinycorgi_core::platform::{
    ContainedChild, ContainmentSpec, ContainmentStats, ExitStatusSummary, PlatformBackend,
    PreparedCommand, StatsReader, StdioPolicy, current_backend, process_start_time,
};
use tinycorgi_core::scheduler::ratchet_reservation_mb;
use tinycorgi_protocol::{
    ClientMsg, ContainmentHandle, DaemonMsg, Fingerprint, HostConfig, IngressOrigin, LeaseId,
    LockKey, Priority, ReannouncedLease, SessionId, UnavailablePolicy,
};
use tokio::process::Command;
use tokio::time::timeout;

use crate::config::{load_host_config, resolve_socket_path};

const AUTOSTART_DEADLINE: Duration = Duration::from_secs(2);
const AUTOSTART_POLL_INTERVAL: Duration = Duration::from_millis(25);
pub(crate) const DAEMON_RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);
const QUEUE_NOTICE_TIMEOUT: Duration = Duration::from_secs(4);
const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 2_000;
const RECONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(150);
const JOB_TRACE_ENV: &str = "TINYCORGI_BENCH_JOB_TRACE";

/// Input specification for executing one command under `tinycorgi` supervision.
#[derive(Debug, Clone)]
pub struct ExecutionRequest {
    /// Executable path or name to run.
    pub program: PathBuf,
    /// Arguments passed after the executable.
    pub raw_args: Vec<String>,
    /// Working directory for execution and fingerprinting.
    pub cwd: PathBuf,
    /// Scheduling priority class.
    pub priority: Priority,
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
}

/// Executes a command under daemon scheduling and containment, failing open on outage.
pub async fn execute_managed_command(req: ExecutionRequest) -> anyhow::Result<i32> {
    // INV-07: Nested command already running inside a parent tinycorgi lease passes straight through.
    if std::env::var_os("TINYCORGI_LEASE").is_some_and(|v| !v.is_empty()) {
        return run_unmanaged(&req.program, &req.raw_args, &req.cwd).await;
    }

    let cfg = load_host_config(req.config.as_deref())?;
    let socket_path = resolve_socket_path(req.socket.as_deref());
    let allow_autostart = !req.no_autostart
        && std::env::var_os("TINYCORGI_DISABLE_AUTOSTART").is_none_or(|v| v != "1");

    let Some(stream) =
        connect_or_autostart(&socket_path, allow_autostart, req.config.as_deref()).await
    else {
        return handle_daemon_unavailable(&cfg, &req.program, &req.raw_args, &req.cwd).await;
    };

    run_managed(stream, &cfg, &req, &socket_path, allow_autostart).await
}

struct PreparedLeaseMeta {
    fingerprint: Fingerprint,
    session_id: SessionId,
    locks: Vec<LockKey>,
    request_msg: ClientMsg,
}

struct ReannounceContext {
    lease_id: LeaseId,
    fingerprint: Fingerprint,
    session_id: SessionId,
    reservation_mb: u64,
    allocated_workers: u32,
    locks: Vec<LockKey>,
    handle: ContainmentHandle,
    started_at_unix_s: i64,
    socket_path: PathBuf,
    config_path: Option<PathBuf>,
    allow_autostart: bool,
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
}

enum LeaseNegotiation {
    Granted(GrantedLease),
    Rejected {
        reason: String,
        exit_code_suggestion: i32,
        agent_hint: String,
    },
}

enum NegotiationError {
    Unavailable(anyhow::Error),
    QueueDisconnected(anyhow::Error),
}

async fn handle_daemon_unavailable(
    cfg: &HostConfig,
    program: &Path,
    raw_args: &[String],
    cwd: &Path,
) -> anyhow::Result<i32> {
    match cfg.policy.on_daemon_unavailable {
        UnavailablePolicy::Run => {
            eprintln!(
                "[tinycorgi] warning: daemon unavailable within {}s; executing unmanaged fail-open",
                AUTOSTART_DEADLINE.as_secs()
            );
            run_unmanaged(program, raw_args, cwd).await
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
) -> anyhow::Result<PreparedLeaseMeta> {
    let cwd_owned = req.cwd.clone();
    let (repo_id, git_tree_hash) = tokio::task::spawn_blocking(move || {
        (
            resolve_repo_id(&cwd_owned),
            resolve_git_tree_hash(&cwd_owned),
        )
    })
    .await?;

    let fingerprint = build_fingerprint(
        &repo_id,
        inspected.runner.as_str(),
        &inspected.subcommand,
        &req.raw_args,
    );
    let locks = parse_locks(&req.locks)?;
    let max_workers_cap = req
        .max_workers
        .unwrap_or(cfg.host.default_max_workers)
        .clamp(1, cfg.host.default_max_workers);
    let raw_session = std::env::var("TINYCORGI_SESSION_ID")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("cli_{}", std::process::id()));
    let session_id = normalize_session_id(&raw_session);

    let mut raw_command = Vec::with_capacity(1 + req.raw_args.len());
    raw_command.push(req.program.to_string_lossy().into_owned());
    raw_command.extend(req.raw_args.iter().cloned());

    let request_msg = ClientMsg::LeaseRequest {
        fingerprint: fingerprint.clone(),
        session_id: session_id.as_str().to_string(),
        worktree_path: req.cwd.to_string_lossy().into_owned(),
        git_tree_hash,
        raw_command,
        priority: req.priority,
        explicit_workers: inspected.explicit_workers,
        max_workers_cap,
        memory_mb_hint: None,
        locks: locks.clone(),
        origin: req.origin,
        client_pid: std::process::id(),
        client_start_time: process_start_time(std::process::id()).unwrap_or(0),
    };

    Ok(PreparedLeaseMeta {
        fingerprint,
        session_id,
        locks,
        request_msg,
    })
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
    /// Returns a trace handle when `TINYCORGI_BENCH_JOB_TRACE` names a non-empty file.
    fn from_env() -> Option<Self> {
        let path = std::env::var_os(JOB_TRACE_ENV).filter(|value| !value.is_empty())?;
        Some(Self::at_path(PathBuf::from(path)))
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

async fn run_managed(
    mut stream: LocalIpcStream,
    cfg: &HostConfig,
    req: &ExecutionRequest,
    socket_path: &Path,
    allow_autostart: bool,
) -> anyhow::Result<i32> {
    let mut trace = JobTrace::from_env();
    let backend = current_backend();
    let inspected = inspect_command(&req.program, &req.raw_args);
    let lease_meta = build_lease_meta(cfg, req, &inspected).await?;

    let caps = probe_adapter_capabilities(&req.program, &inspected).await;
    if let Some(trace) = trace.as_mut() {
        trace.mark_request();
    }
    let granted = match wait_for_lease_grant(&mut stream, &lease_meta.request_msg, &mut trace).await
    {
        Ok(LeaseNegotiation::Granted(granted)) => granted,
        Ok(LeaseNegotiation::Rejected {
            reason,
            exit_code_suggestion,
            agent_hint,
        }) => {
            eprintln!("[tinycorgi] rejected: {reason}");
            if !agent_hint.is_empty() {
                eprintln!("[tinycorgi] hint: {agent_hint}");
            }
            if let Some(trace) = trace {
                trace.finish(exit_code_suggestion, &ContainmentStats::default());
            }
            return Ok(exit_code_suggestion);
        }
        Err(NegotiationError::Unavailable(err)) => {
            // Unleased fail-open: no trace file is written so consumers see missing telemetry.
            drop(stream);
            tracing::debug!(%err, "daemon did not acknowledge the lease request");
            return handle_daemon_unavailable(cfg, &req.program, &req.raw_args, &req.cwd).await;
        }
        Err(NegotiationError::QueueDisconnected(err)) => {
            eprintln!("[tinycorgi] lease queue disconnected: {err:#}; retry the command");
            if let Some(trace) = trace {
                trace.finish(75, &ContainmentStats::default());
            }
            return Ok(75);
        }
    };
    let (prepared, spec) = build_prepared_and_spec(req, &inspected, &granted, caps);

    let started = Instant::now();
    let started_unix_s = unix_timestamp_secs();
    let mut child = backend.spawn_contained(prepared, spec).await?;
    if let Some(trace) = trace.as_mut() {
        trace.mark_workload_started();
    }
    let handle = child.handle().clone();
    let attached = ClientMsg::Attached {
        lease_id: granted.lease_id.clone(),
        handle: handle.clone(),
    };
    let mut active_stream =
        match timeout(DAEMON_RESPONSE_TIMEOUT, write_frame(&mut stream, &attached)).await {
            Ok(Ok(())) => Some(stream),
            _ => None,
        };

    let mut reannounce_ctx = ReannounceContext {
        lease_id: granted.lease_id.clone(),
        fingerprint: lease_meta.fingerprint,
        session_id: lease_meta.session_id,
        reservation_mb: granted.reservation_mb,
        allocated_workers: granted.allocated_workers,
        locks: lease_meta.locks,
        handle,
        started_at_unix_s: started_unix_s,
        socket_path: socket_path.to_path_buf(),
        config_path: req.config.clone(),
        allow_autostart,
    };

    let (summary, stats) = supervise_child(
        &mut child,
        &mut active_stream,
        backend.as_ref(),
        &mut reannounce_ctx,
        Duration::from_secs(cfg.policy.kill_grace_sec),
        &mut trace,
    )
    .await?;

    let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let _ = timeout(DAEMON_RESPONSE_TIMEOUT, async {
        if active_stream.is_none() {
            active_stream = try_reconnect_and_reannounce(&reannounce_ctx)
                .await
                .ok()
                .flatten();
        }
        if let Some(ref mut live) = active_stream {
            report_completion(live, &granted.lease_id, duration_ms, &summary, &stats).await;
        }
    })
    .await;

    let exit_code = exit_code_from_summary(&summary);
    if let Some(trace) = trace {
        trace.finish(exit_code, &stats);
    }
    Ok(exit_code)
}

fn build_prepared_and_spec(
    req: &ExecutionRequest,
    inspected: &InspectedCommand,
    granted: &GrantedLease,
    caps: AdapterCapabilities,
) -> (PreparedCommand, ContainmentSpec) {
    let shaped = shape_command(
        inspected,
        &req.raw_args,
        granted.allocated_workers,
        granted.lease_id.as_str(),
        caps,
    );
    let prepared = PreparedCommand {
        program: req.program.clone(),
        args: shaped.args,
        cwd: req.cwd.clone(),
        env_overrides: shaped.env_overrides,
        stdio: StdioPolicy::Inherit,
    };
    let spec = ContainmentSpec {
        lease_id: granted.lease_id.clone(),
        memory_high_mb: granted.memory_high_mb,
        memory_max_mb: granted.memory_max_mb,
        memory_swap_max_mb: None,
        cpu_weight: granted.cpu_weight,
    };
    (prepared, spec)
}

async fn wait_for_lease_grant(
    stream: &mut LocalIpcStream,
    request: &ClientMsg,
    trace: &mut Option<JobTrace>,
) -> Result<LeaseNegotiation, NegotiationError> {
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
                }));
            }
            DaemonMsg::Rejected {
                reason,
                exit_code_suggestion,
                agent_hint,
            } => {
                return Ok(LeaseNegotiation::Rejected {
                    reason,
                    exit_code_suggestion,
                    agent_hint,
                });
            }
            unexpected => {
                return Err(NegotiationError::QueueDisconnected(anyhow::anyhow!(
                    "unexpected lease reply: {unexpected:?}"
                )));
            }
        }
        reply = timeout(QUEUE_NOTICE_TIMEOUT, read_frame(stream))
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
) -> anyhow::Result<(ExitStatusSummary, ContainmentStats)> {
    let stats_reader = child.stats_reader();
    let exited = tokio::select! {
        status = child.wait_for_exit() => Some(status),
        () = wait_forward_signal() => None,
        reason = watch_daemon(stream, ctx, stats_reader.as_ref()) => {
            if let Some(reason) = reason {
                eprintln!("[tinycorgi] cancelling workload: {reason}");
            }
            None
        }
    };
    let status = if let Some(status) = exited {
        // Root exit time is recorded before cleanup so it excludes termination/grace work.
        if let Some(trace) = trace.as_mut() {
            trace.mark_workload_exited();
        }
        // A successful root exit can leave children running in the containment.
        if let Err(error) = backend.terminate_handle(&ctx.handle, Duration::ZERO).await {
            tracing::warn!(lease = %ctx.lease_id, %error, "local cleanup unconfirmed; daemon will retry");
        }
        status
    } else {
        backend.terminate_handle(&ctx.handle, kill_grace).await?;
        let status = child.wait_for_exit().await;
        if let Some(trace) = trace.as_mut() {
            trace.mark_workload_exited();
        }
        status
    };
    Ok(child.finish(status?).await)
}

async fn watch_daemon(
    stream: &mut Option<LocalIpcStream>,
    ctx: &mut ReannounceContext,
    stats: &dyn StatsReader,
) -> Option<String> {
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
        let usage_mb = stats.snapshot().current_mb;
        ctx.reservation_mb = ratchet_reservation_mb(ctx.reservation_mb, usage_mb);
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
                return cancel_reason;
            }
            Ok(Ok(DaemonMsg::HeartbeatAck {
                should_cancel: false,
                ..
            })) => *stream = Some(live),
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
    .await;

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

async fn report_completion(
    stream: &mut LocalIpcStream,
    lease_id: &LeaseId,
    duration_ms: u64,
    summary: &ExitStatusSummary,
    stats: &ContainmentStats,
) {
    let report = ClientMsg::Report {
        lease_id: lease_id.clone(),
        duration_ms,
        exit_code: summary.exit_code,
        signal: summary.signal_name.clone(),
        peak_mb: stats.peak_mb,
        cgroup_oom_kills: stats.cgroup_oom_kills,
        cgroup_memory_high_events: stats.cgroup_memory_high_events,
        win32_job_memory_limit_hit: stats.win32_job_memory_limit_hit,
        matched_log_patterns: Vec::new(),
        stderr_tail: String::new(),
    };

    if write_frame(stream, &report).await.is_err() {
        return;
    }
    if let Ok(DaemonMsg::DiagnosisResult { diagnosis }) = read_frame::<_, DaemonMsg>(stream).await
        && diagnosis.classification.should_emit_stderr_diagnosis()
    {
        eprintln!(
            "[tinycorgi] outcome={} action={}",
            diagnosis.classification.as_str(),
            diagnosis.recommended_action.message
        );
    }
}

async fn probe_adapter_capabilities(
    program: &Path,
    inspected: &InspectedCommand,
) -> AdapterCapabilities {
    if inspected.runner == RunnerKind::Pytest && inspected.explicit_workers.is_none() {
        let prog = program.to_path_buf();
        let xdist = tokio::task::spawn_blocking(move || probe_pytest_xdist_available(&prog))
            .await
            .unwrap_or(false);
        return AdapterCapabilities {
            pytest_xdist_available: xdist,
        };
    }
    AdapterCapabilities::default()
}

async fn connect_or_autostart(
    socket_path: &Path,
    allow_autostart: bool,
    config_path: Option<&Path>,
) -> Option<LocalIpcStream> {
    timeout(AUTOSTART_DEADLINE, async {
        match connect_local_verified(socket_path).await {
            Ok(stream) => return Some(stream),
            Err(IpcError::UnsafePermissions { path, reason }) => {
                eprintln!(
                    "[tinycorgi] unsafe IPC permissions at {}: {reason}",
                    path.display()
                );
                return None;
            }
            Err(_) if !allow_autostart => return None,
            Err(_) => {}
        }
        spawn_detached_daemon(socket_path, config_path).ok()?;
        loop {
            if let Ok(stream) = connect_local_verified(socket_path).await {
                return Some(stream);
            }
            tokio::time::sleep(AUTOSTART_POLL_INTERVAL).await;
        }
    })
    .await
    .ok()
    .flatten()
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

async fn run_unmanaged(program: &Path, raw_args: &[String], cwd: &Path) -> anyhow::Result<i32> {
    let status = Command::new(program)
        .args(raw_args)
        .current_dir(cwd)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .await;

    match status {
        Ok(st) => Ok(exit_code_from_std_status(st)),
        Err(err) => {
            eprintln!("[tinycorgi] failed to execute {}: {err}", program.display());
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

pub(crate) fn normalize_session_id(raw: &str) -> SessionId {
    let cleaned: String = raw
        .bytes()
        .take(120)
        .filter(|b| !b.is_ascii_control() && !b.is_ascii_whitespace())
        .map(char::from)
        .collect();
    SessionId::try_new(if cleaned.is_empty() {
        format!("cli_{}", std::process::id())
    } else {
        cleaned
    })
    .unwrap_or_else(|_| SessionId::try_new("cli_default").unwrap_or_else(|_| unreachable!()))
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
