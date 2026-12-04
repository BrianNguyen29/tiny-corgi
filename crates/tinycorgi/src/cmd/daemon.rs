//! `tinycorgi daemon` — resource-aware control-plane scheduler and orphan reaper (`INV-01`).
//!
//! IMPORTANT (`INV-01` / `ADR-001`): `cmd/daemon.rs` MUST NEVER spawn user workloads or invoke
//! `std::process::Command::new`; user workloads are always spawned locally by client executors.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Args;
use tinycorgi_core::diagnostics::{log_evidence, redact_secrets};
use tinycorgi_core::estimator::{
    HistoricalRunSample, MEMORY_SAFETY_FACTOR, MemoryModel, historical_p90_at,
};
use tinycorgi_core::ipc::{read_frame, write_frame};
use tinycorgi_core::locks::normalize_lock_keys;
use tinycorgi_core::platform::{PlatformBackend, PlatformError, current_backend};
use tinycorgi_core::scheduler::{
    HostPressureSample, QueuedRequest, ScheduleDecision, SchedulerState, decide,
};
use tinycorgi_core::store::{DEFAULT_MAX_SAMPLES_PER_FINGERPRINT, HistoryStore, RecordedRun};
use tinycorgi_protocol::{
    ActiveJobView, ClientMsg, ContainmentHandle, DaemonMsg, DiagnosisPayload, Evidence,
    ExecutionSummary, Fingerprint, HeldLockView, HostConfig, HostStatusSnapshot, IngressOrigin,
    LeaseId, LockKey, OutcomeClass, Priority, QueuedJobView, ReannouncedLease, RecommendedAction,
    RecommendedActionType, SessionId,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::config::{load_host_config, resolve_socket_path};

mod reservation_shadow;
mod scheduler_trace;
use reservation_shadow::{ReservationShadow, ShadowGrant};
use scheduler_trace::SchedulerTrace;

const SCHEDULER_TICK_MS: u64 = 250;
const PRESSURE_SAMPLE_SEC: u64 = 1;
const QUEUE_NOTICE_MIN_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_HEARTBEAT_ORPHAN_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_RECONCILE_WINDOW_MS: u64 = 5_000;
const DEFAULT_ORPHAN_RECLAIM_MS: u64 = 10_000;
const COMPACT_EVERY_N_RUNS: u64 = 50;
const CLEANUP_RETRY_DELAY: Duration = Duration::from_secs(1);
const CANCEL_DELIVERY_GRACE: Duration = Duration::from_secs(4);
const MAX_DIAGNOSIS_PRESSURE_AGE: Duration = Duration::from_secs(3);

/// CLI flags for `tinycorgi daemon`.
#[derive(Debug, Args)]
pub struct DaemonArgs {
    /// Override local IPC socket path (defaults to `$TINYCORGI_SOCKET` or `$XDG_RUNTIME_DIR/tinycorgi/sock`).
    #[arg(long)]
    pub socket: Option<PathBuf>,
    /// Override path to host policy `config.toml`.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Override path to SQLite history/diagnostics database (defaults to `$TINYCORGI_DB` or state dir).
    #[arg(long)]
    pub db: Option<PathBuf>,
    /// Write scheduler inputs to a new JSONL file. On Windows, use a private directory; the file inherits its ACL.
    #[arg(long)]
    pub scheduler_trace: Option<PathBuf>,
    /// Write Linux reservation shadow observations to a new private JSONL file.
    #[arg(long, requires = "reservation_shadow_profile")]
    pub reservation_shadow: Option<PathBuf>,
    /// Cache/toolchain label shared by the commands in this shadow campaign.
    #[arg(long, requires = "reservation_shadow")]
    pub reservation_shadow_profile: Option<String>,
}

/// Starts the single-owner control plane daemon and runs until `SIGINT`/`SIGTERM`.
pub async fn execute(args: DaemonArgs) -> anyhow::Result<()> {
    let cfg = load_host_config(args.config.as_deref())?;
    let socket_path = resolve_socket_path(args.socket.as_deref());
    let db_path = args
        .db
        .clone()
        .unwrap_or_else(HistoryStore::default_db_path);
    let retention_days = cfg.policy.log_retention_days;
    let store_task =
        tokio::task::spawn_blocking(move || init_store_and_worker(&db_path, retention_days));

    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    let (initial_pressure, discovered_handles) = tokio::join!(
        backend.sample_host_pressure(),
        backend.discover_active_handles(),
    );
    let initial_pressure = initial_pressure.context("failed to sample initial host pressure")?;
    let store_init = store_task.await.unwrap_or_default();

    tracing::info!(
        socket = %socket_path.display(),
        os = std::env::consts::OS,
        mem_total_mb = initial_pressure.mem_total_mb,
        mem_available_mb = initial_pressure.mem_available_mb,
        discovered_handles = discovered_handles.len(),
        loaded_fingerprints = store_init.initial_history.len(),
        "starting tinycorgi daemon"
    );

    #[cfg(unix)]
    let listener = tinycorgi_core::ipc::unix::bind_listener(&socket_path)
        .with_context(|| format!("failed to bind IPC listener at {}", socket_path.display()))?;
    #[cfg(windows)]
    let listener = tinycorgi_core::ipc::windows_pipe::bind_listener(&socket_path)
        .with_context(|| format!("failed to bind Named Pipe at {}", socket_path.display()))?;
    let telemetry = DaemonTelemetry::start(&args, &cfg).inspect_err(|_| {
        #[cfg(unix)]
        let _ = std::fs::remove_file(&socket_path);
    })?;

    let (cmd_tx, cmd_rx) = mpsc::channel::<ActorCommand>(256);
    let actor_backend = Arc::clone(&backend);
    let db_worker_handle = store_init.worker;
    let actor_task = tokio::spawn(async move {
        run_scheduler_actor(
            cmd_rx,
            cfg,
            actor_backend,
            initial_pressure,
            discovered_handles,
            store_init.initial_history,
            store_init.tx,
            telemetry,
        )
        .await;
    });

    let pressure_tx = cmd_tx.clone();
    let pressure_backend = Arc::clone(&backend);
    let pressure_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(PRESSURE_SAMPLE_SEC));
        loop {
            interval.tick().await;
            if let Ok(sample) = pressure_backend.sample_host_pressure().await
                && pressure_tx
                    .send(ActorCommand::PressureSample(sample))
                    .await
                    .is_err()
            {
                break;
            }
        }
    });

    let tick_tx = cmd_tx.clone();
    let tick_period = tick_interval_for_timeout(heartbeat_orphan_timeout());
    let tick_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(tick_period);
        loop {
            interval.tick().await;
            if tick_tx.send(ActorCommand::Tick).await.is_err() {
                break;
            }
        }
    });

    #[cfg(unix)]
    accept_loop_unix(listener, &cmd_tx).await;

    #[cfg(windows)]
    accept_loop_windows(listener, &cmd_tx).await;

    #[cfg(not(any(unix, windows)))]
    {
        wait_for_shutdown_signal().await;
    }

    let _ = cmd_tx.send(ActorCommand::Shutdown).await;
    pressure_task.abort();
    tick_task.abort();
    let _ = actor_task.await;
    if let Some(handle) = db_worker_handle {
        let _ = tokio::task::spawn_blocking(move || handle.join()).await;
    }

    #[cfg(unix)]
    {
        let _ = std::fs::remove_file(&socket_path);
    }
    Ok(())
}

#[cfg(unix)]
async fn accept_loop_unix(listener: tokio::net::UnixListener, cmd_tx: &mpsc::Sender<ActorCommand>) {
    loop {
        tokio::select! {
            () = wait_for_shutdown_signal() => {
                tracing::info!("received shutdown signal, stopping daemon accept loop");
                break;
            }
            accepted = tinycorgi_core::ipc::unix::accept_verified(&listener) => {
                match accepted {
                    Ok((stream, _peer)) => {
                        let tx = cmd_tx.clone();
                        tokio::spawn(async move {
                            if let Err(err) = handle_client_connection(stream, tx).await {
                                tracing::debug!(error = %err, "client IPC session closed");
                            }
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "rejected or failed IPC accept");
                    }
                }
            }
        }
    }
}

#[cfg(windows)]
async fn accept_loop_windows(
    mut listener: tinycorgi_core::ipc::windows_pipe::PipeListener,
    cmd_tx: &mpsc::Sender<ActorCommand>,
) {
    loop {
        tokio::select! {
            () = wait_for_shutdown_signal() => {
                tracing::info!("received shutdown signal, stopping Windows pipe accept loop");
                break;
            }
            accepted = tinycorgi_core::ipc::windows_pipe::accept_verified(&mut listener) => {
                match accepted {
                    Ok(stream) => {
                        let tx = cmd_tx.clone();
                        tokio::spawn(async move {
                            if let Err(err) = handle_client_connection(stream, tx).await {
                                tracing::debug!(error = %err, "client pipe IPC session closed");
                            }
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "rejected or failed Windows pipe accept");
                    }
                }
            }
        }
    }
}

async fn wait_for_shutdown_signal() {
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

async fn handle_client_connection<S>(
    mut stream: S,
    cmd_tx: mpsc::Sender<ActorCommand>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    loop {
        let msg: ClientMsg = match read_frame(&mut stream).await {
            Ok(msg) => msg,
            Err(tinycorgi_core::ipc::IpcError::UnexpectedEof) => return Ok(()),
            Err(err) => return Err(err.into()),
        };

        if dispatch_client_message(&mut stream, &cmd_tx, msg).await? {
            return Ok(());
        }
    }
}

/// Dispatches one client IPC frame; returns `true` when the request completes the connection.
async fn dispatch_client_message<S>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    msg: ClientMsg,
) -> anyhow::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    match msg {
        ClientMsg::LeaseRequest { .. } => forward_lease_request_msg(stream, cmd_tx, msg).await,
        ClientMsg::Attached { lease_id, handle } => {
            cmd_tx
                .send(ActorCommand::Attach { lease_id, handle })
                .await
                .context("daemon scheduler actor stopped")?;
            Ok(false)
        }
        ClientMsg::Heartbeat {
            lease_id,
            usage_mb,
            cpu_pct: _,
        } => {
            send_oneshot_rpc(stream, cmd_tx, |reply| ActorCommand::Heartbeat {
                lease_id,
                usage_mb,
                reply,
            })
            .await?;
            Ok(false)
        }
        ClientMsg::Report { .. } => forward_report_msg(stream, cmd_tx, msg).await,
        ClientMsg::Reannounce { active_leases } => {
            send_oneshot_rpc(stream, cmd_tx, |reply| ActorCommand::Reannounce {
                active_leases,
                reply,
            })
            .await?;
            Ok(false)
        }
        ClientMsg::QueryStatus { session_filter } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            cmd_tx
                .send(ActorCommand::QueryStatus {
                    session_filter,
                    reply: reply_tx,
                })
                .await
                .context("daemon scheduler actor stopped")?;
            let snapshot = reply_rx
                .await
                .context("daemon actor dropped status query")?;
            write_frame(stream, &DaemonMsg::StatusSnapshot(snapshot)).await?;
            Ok(true)
        }
        ClientMsg::CancelJob {
            lease_id,
            requester_session_id,
            force,
            reason,
        } => {
            send_oneshot_rpc(stream, cmd_tx, |reply| ActorCommand::CancelJob {
                lease_id,
                requester_session_id,
                force,
                reason,
                reply,
            })
            .await?;
            Ok(true)
        }
    }
}

async fn send_oneshot_rpc<S, F>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    make_cmd: F,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    F: FnOnce(oneshot::Sender<DaemonMsg>) -> ActorCommand,
{
    let (reply_tx, reply_rx) = oneshot::channel();
    cmd_tx
        .send(make_cmd(reply_tx))
        .await
        .context("daemon scheduler actor stopped")?;
    let reply = reply_rx.await.context("daemon actor dropped reply")?;
    write_frame(stream, &reply).await?;
    Ok(())
}

async fn forward_lease_request_msg<S>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    msg: ClientMsg,
) -> anyhow::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let ClientMsg::LeaseRequest {
        fingerprint,
        session_id,
        worktree_path,
        git_tree_hash,
        raw_command,
        priority,
        explicit_workers,
        max_workers_cap,
        memory_mb_hint,
        deadline_sec,
        locks,
        origin,
        client_pid,
        client_start_time,
        retried,
    } = msg
    else {
        return Ok(false);
    };

    // Older clients can send unqualified worktree locks. Resolve their path outside the actor.
    let locks = if locks.is_empty() {
        locks
    } else {
        let lock_repo = fingerprint.repo_id.clone();
        let lock_path = PathBuf::from(&worktree_path);
        tokio::task::spawn_blocking(move || normalize_lock_keys(&locks, &lock_repo, &lock_path))
            .await?
    };
    let (wait_tx, mut wait_rx) = mpsc::channel::<DaemonMsg>(8);
    cmd_tx
        .send(ActorCommand::EnqueueLease(EnqueuePayload {
            fingerprint,
            session_id,
            worktree_path,
            git_tree_hash,
            raw_command,
            priority,
            explicit_workers,
            max_workers_cap,
            memory_mb_hint,
            deadline_sec,
            locks,
            origin,
            client_identity: (client_start_time != 0).then_some((client_pid, client_start_time)),
            retried,
            wait_tx,
        }))
        .await
        .context("daemon scheduler actor stopped")?;

    loop {
        let reply = tokio::select! {
            reply = wait_rx.recv() => reply.context("daemon dropped lease negotiation")?,
            // The client cannot send a follow-up until it has received the grant.
            _ = read_frame::<_, ClientMsg>(stream) => return Ok(true),
        };
        let grant = match &reply {
            DaemonMsg::Granted { lease_id, .. } => Some(lease_id.clone()),
            _ => None,
        };
        if let Err(err) = write_frame(stream, &reply).await {
            if let Some(lease_id) = grant {
                let _ = cmd_tx.send(ActorCommand::AbandonGrant(lease_id)).await;
            }
            return Err(err.into());
        }
        if grant.is_some() || matches!(reply, DaemonMsg::Rejected { .. }) {
            return Ok(false);
        }
    }
}

async fn forward_report_msg<S>(
    stream: &mut S,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    msg: ClientMsg,
) -> anyhow::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let ClientMsg::Report {
        lease_id,
        duration_ms,
        exit_code,
        signal,
        peak_mb,
        cgroup_peak_mb,
        launch_failed,
        deadline_cpu,
        verified_git_tree_hash,
        cgroup_oom_kills,
        cgroup_memory_high_events,
        win32_job_memory_limit_hit,
        matched_log_patterns: _,
        stderr_tail,
        stdout_tail,
    } = msg
    else {
        return Ok(true);
    };

    send_oneshot_rpc(stream, cmd_tx, |reply| {
        ActorCommand::Report(ReportPayload {
            lease_id,
            duration_ms,
            exit_code,
            signal,
            peak_mb,
            cgroup_peak_mb,
            launch_failed,
            deadline_cpu,
            verified_git_tree_hash,
            cgroup_oom_kills,
            cgroup_memory_high_events,
            win32_job_memory_limit_hit,
            stderr_tail,
            stdout_tail,
            pressure_at_report: None,
            reply,
        })
    })
    .await?;
    Ok(true)
}

enum ActorCommand {
    EnqueueLease(EnqueuePayload),
    AbandonGrant(LeaseId),
    Attach {
        lease_id: LeaseId,
        handle: ContainmentHandle,
    },
    Heartbeat {
        lease_id: LeaseId,
        usage_mb: u64,
        reply: oneshot::Sender<DaemonMsg>,
    },
    Report(ReportPayload),
    Reannounce {
        active_leases: Vec<ReannouncedLease>,
        reply: oneshot::Sender<DaemonMsg>,
    },
    QueryStatus {
        session_filter: Option<String>,
        reply: oneshot::Sender<HostStatusSnapshot>,
    },
    CancelJob {
        lease_id: LeaseId,
        requester_session_id: Option<String>,
        force: bool,
        reason: String,
        reply: oneshot::Sender<DaemonMsg>,
    },
    PressureSample(HostPressureSample),
    Tick,
    Shutdown,
}

struct EnqueuePayload {
    fingerprint: Fingerprint,
    session_id: String,
    worktree_path: String,
    git_tree_hash: Option<String>,
    raw_command: Vec<String>,
    priority: Priority,
    explicit_workers: Option<u32>,
    max_workers_cap: u32,
    memory_mb_hint: Option<u64>,
    deadline_sec: Option<u64>,
    locks: Vec<LockKey>,
    origin: IngressOrigin,
    client_identity: Option<(u32, u64)>,
    retried: bool,
    wait_tx: mpsc::Sender<DaemonMsg>,
}

struct ReportPayload {
    lease_id: LeaseId,
    duration_ms: u64,
    exit_code: Option<i32>,
    signal: Option<String>,
    peak_mb: Option<u64>,
    cgroup_peak_mb: Option<u64>,
    launch_failed: bool,
    deadline_cpu: Option<tinycorgi_protocol::DeadlineCpuWindow>,
    verified_git_tree_hash: Option<String>,
    cgroup_oom_kills: u64,
    cgroup_memory_high_events: u64,
    win32_job_memory_limit_hit: bool,
    stderr_tail: String,
    stdout_tail: String,
    pressure_at_report: Option<(HostPressureSample, u32)>,
    reply: oneshot::Sender<DaemonMsg>,
}

struct PendingMeta {
    fingerprint: Fingerprint,
    client_identity: Option<(u32, u64)>,
    worktree_path: String,
    git_tree_hash: Option<String>,
    raw_command: Vec<String>,
    explicit_workers: Option<u32>,
    retried: bool,
    wait_tx: mpsc::Sender<DaemonMsg>,
    last_notice: Option<(Duration, u32, String)>,
}

struct ActiveMeta {
    client_identity: Option<(u32, u64)>,
    worktree_path: String,
    git_tree_hash: Option<String>,
    raw_command: Vec<String>,
    explicit_workers: Option<u32>,
    retried: bool,
    memory_max_mb: Option<u64>,
    handle: Option<ContainmentHandle>,
    #[cfg(target_os = "macos")]
    darwin_tree: Option<Arc<tinycorgi_core::platform::DarwinProcessTree>>,
    cancel_reason: Option<String>,
    shadow_grant: Option<ShadowGrant>,
}

impl ActiveMeta {
    fn attach_handle(&mut self, handle: ContainmentHandle) {
        #[cfg(target_os = "macos")]
        if self.darwin_tree.is_none() {
            self.darwin_tree = tinycorgi_core::platform::DarwinProcessTree::track(&handle);
        }
        self.handle = Some(handle);
    }
}

struct DaemonTelemetry {
    scheduler_trace: Option<SchedulerTrace>,
    reservation_shadow: Option<ReservationShadow>,
}

impl DaemonTelemetry {
    fn start(args: &DaemonArgs, cfg: &HostConfig) -> anyhow::Result<Self> {
        let reservation_shadow = if let Some((path, profile)) = args
            .reservation_shadow
            .as_deref()
            .zip(args.reservation_shadow_profile.as_ref())
        {
            anyhow::ensure!(
                cfg!(target_os = "linux"),
                "reservation shadow requires Linux cgroup peak telemetry"
            );
            Some(ReservationShadow::start(path, profile.clone())?)
        } else {
            None
        };
        Ok(Self {
            scheduler_trace: SchedulerTrace::start(args.scheduler_trace.as_deref(), cfg)?,
            reservation_shadow,
        })
    }
}

struct ContainmentCleanup {
    // None denotes an in-flight backend operation.
    retry_at: Option<Duration>,
    grace: Duration,
    report: Option<ReportPayload>,
}

struct DaemonActor {
    started_at: Instant,
    lease_epoch: u32,
    cfg: HostConfig,
    backend: Arc<dyn PlatformBackend>,
    state: SchedulerState,
    telemetry: DaemonTelemetry,
    last_pressure_at: Duration,
    next_request_id: u64,
    pending: BTreeMap<u64, PendingMeta>,
    active: BTreeMap<LeaseId, ActiveMeta>,
    unclaimed_handles: HashMap<LeaseId, ContainmentHandle>,
    cleaned_recovered_leases: HashSet<LeaseId>,
    cleanups: BTreeMap<LeaseId, ContainmentCleanup>,
    cleanup_tasks: JoinSet<Result<(), PlatformError>>,
    cleanup_leases: HashMap<tokio::task::Id, (LeaseId, bool)>,
    history: HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    db_tx: Option<std::sync::mpsc::Sender<PersistTask>>,
    heartbeat_timeout: Duration,
    reconcile_until: Duration,
    orphan_reclaim_until: Duration,
}

impl DaemonActor {
    fn now_monotonic(&self) -> Duration {
        self.started_at.elapsed()
    }

    fn enqueue_request(&mut self, payload: EnqueuePayload) {
        let now = self.now_monotonic();
        let req_id = self.next_request_id;
        self.next_request_id = self.next_request_id.saturating_add(1);

        let session_id = sanitize_session_id(&payload.session_id);
        let history_slice: Vec<HistoricalRunSample> = self
            .history
            .get(&payload.fingerprint)
            .map(|q| q.iter().copied().collect())
            .unwrap_or_default();
        let capped_workers = payload
            .max_workers_cap
            .clamp(1, self.cfg.host.default_max_workers);
        let memory_mb_hint = payload.memory_mb_hint.map(|hint| {
            let pool_cap_mb = self
                .state
                .pressure
                .mem_total_mb
                .saturating_mul(u64::from(self.cfg.host.max_managed_memory_pct))
                / 100;
            hint.min((pool_cap_mb as f64 / MEMORY_SAFETY_FACTOR) as u64)
        });
        let memory_model = MemoryModel::from_history_or_prior(
            &payload.fingerprint.runner,
            &history_slice,
            memory_mb_hint,
            payload.explicit_workers.unwrap_or(capped_workers),
            self.cfg.host.unknown_job_mb,
        );
        self.pending.insert(
            req_id,
            PendingMeta {
                fingerprint: payload.fingerprint.clone(),
                client_identity: payload.client_identity,
                worktree_path: payload.worktree_path,
                git_tree_hash: payload.git_tree_hash,
                raw_command: payload.raw_command,
                explicit_workers: payload.explicit_workers,
                retried: payload.retried,
                wait_tx: payload.wait_tx,
                last_notice: None,
            },
        );

        self.state.enqueue(QueuedRequest {
            request_id: req_id,
            session_id,
            fingerprint: payload.fingerprint,
            priority: payload.priority,
            explicit_workers: payload.explicit_workers,
            max_workers_cap: capped_workers,
            memory_model,
            locks: payload.locks,
            origin: payload.origin,
            deadline_sec: self.runtime_limit(payload.deadline_sec),
            enqueued_at: now,
            last_wait_reason: None,
        });

        self.run_scheduler_step();
    }

    fn is_reconciling(&self, now: Duration) -> bool {
        !self.unclaimed_handles.is_empty() || (cfg!(windows) && now < self.reconcile_until)
    }

    fn notify_pending_reconciling(&mut self, now: Duration) {
        let headroom_mb = self.state.headroom_mb(&self.cfg);
        let mut pos = 1u32;
        for q in self.state.session_queues.values() {
            for req in q {
                if let Some(meta) = self.pending.get_mut(&req.request_id) {
                    Self::notify_waiter(
                        meta,
                        now,
                        pos,
                        "reconciling active leases".into(),
                        headroom_mb,
                    );
                }
                pos = pos.saturating_add(1);
            }
        }
    }

    fn run_scheduler_step(&mut self) {
        let now = self.now_monotonic();
        self.prune_disconnected_waiters();
        if self.is_reconciling(now) {
            self.notify_pending_reconciling(now);
            return;
        }
        let decisions = match &mut self.telemetry.scheduler_trace {
            Some(trace) => trace.decide(&mut self.state, &self.cfg, now),
            None => decide(&mut self.state, &self.cfg, now),
        };

        for decision in decisions {
            match decision {
                ScheduleDecision::Grant {
                    request_id,
                    lease_id,
                    session_id: _,
                    workers,
                    reservation_mb,
                    memory_high_mb,
                    memory_max_mb,
                    cpu_weight,
                    deadline_sec,
                    degraded_mode,
                } => {
                    if let Some(meta) = self.pending.remove(&request_id) {
                        let memory_max_mb = if cfg!(windows) {
                            self.cfg.pressure.windows_hard_commit_cap.then(|| {
                                reservation_mb
                                    .saturating_mul(2)
                                    .saturating_add(reservation_mb.div_ceil(2))
                            })
                        } else {
                            Some(memory_max_mb)
                        };
                        if meta
                            .wait_tx
                            .try_send(DaemonMsg::Granted {
                                lease_id: lease_id.clone(),
                                allocated_workers: workers,
                                reservation_mb,
                                memory_high_mb: (!cfg!(windows)).then_some(memory_high_mb),
                                memory_max_mb,
                                cpu_weight,
                                deadline_sec,
                                degraded_mode,
                            })
                            .is_ok()
                        {
                            let shadow_grant = self.shadow_grant(
                                &lease_id,
                                meta.git_tree_hash.clone(),
                                memory_high_mb,
                            );
                            self.active.insert(
                                lease_id,
                                ActiveMeta {
                                    client_identity: meta.client_identity,
                                    worktree_path: meta.worktree_path,
                                    git_tree_hash: meta.git_tree_hash,
                                    raw_command: meta.raw_command,
                                    explicit_workers: meta.explicit_workers,
                                    retried: meta.retried,
                                    memory_max_mb,
                                    handle: None,
                                    #[cfg(target_os = "macos")]
                                    darwin_tree: None,
                                    cancel_reason: None,
                                    shadow_grant,
                                },
                            );
                        } else {
                            self.state.release_lease(&lease_id);
                        }
                    } else {
                        self.state.release_lease(&lease_id);
                    }
                }
                ScheduleDecision::Reject {
                    request_id,
                    session_id,
                    reason,
                    agent_hint,
                } => self.reject_admission(request_id, session_id, reason, agent_hint),
                ScheduleDecision::UpdateWait {
                    request_id,
                    position,
                    reason,
                    headroom_mb,
                } => {
                    if let Some(meta) = self.pending.get_mut(&request_id) {
                        Self::notify_waiter(meta, now, position, reason, headroom_mb);
                    }
                }
            }
        }
    }

    fn shadow_grant(
        &self,
        lease_id: &LeaseId,
        git_tree_hash: Option<String>,
        memory_high_mb: u64,
    ) -> Option<ShadowGrant> {
        let shadow = self.telemetry.reservation_shadow.as_ref()?;
        let lease = self.state.running.get(lease_id)?;
        shadow.grant(
            &lease.fingerprint,
            git_tree_hash,
            lease.allocated_workers,
            u64::try_from(lease.granted_at.as_millis()).unwrap_or(u64::MAX),
            lease.reservation_mb,
            memory_high_mb,
        )
    }

    fn notify_waiter(
        meta: &mut PendingMeta,
        now: Duration,
        position: u32,
        reason: String,
        headroom_mb: u64,
    ) {
        let should_notify = meta
            .last_notice
            .as_ref()
            .is_none_or(|(at, prev_pos, prev_reason)| {
                *prev_pos != position
                    || prev_reason != &reason
                    || now.saturating_sub(*at) >= QUEUE_NOTICE_MIN_INTERVAL
            });
        if should_notify
            && meta
                .wait_tx
                .try_send(DaemonMsg::Queued {
                    position,
                    reason: reason.clone(),
                    estimated_wait_sec: None,
                    headroom_mb,
                })
                .is_ok()
        {
            meta.last_notice = Some((now, position, reason));
        }
    }

    fn prune_disconnected_waiters(&mut self) {
        let dead_ids: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(id, meta)| meta.wait_tx.is_closed().then_some(*id))
            .collect();
        if dead_ids.is_empty() {
            return;
        }
        for id in &dead_ids {
            self.pending.remove(id);
        }
        for queue in self.state.session_queues.values_mut() {
            queue.retain(|req| !dead_ids.contains(&req.request_id));
        }
        self.state.session_queues.retain(|_, q| !q.is_empty());
    }

    fn reap_stale_or_expired_leases(&mut self) {
        let now = self.now_monotonic();
        let expired: Vec<_> = self
            .state
            .running
            .iter()
            .filter_map(|(id, lease)| {
                let missed_heartbeat =
                    now.saturating_sub(lease.last_heartbeat_at) >= self.heartbeat_timeout;
                let past_deadline =
                    now.saturating_sub(lease.granted_at) >= Duration::from_secs(lease.deadline_sec);
                (missed_heartbeat || past_deadline)
                    .then(|| (id.clone(), missed_heartbeat, past_deadline))
            })
            .collect();

        for (lease_id, missed_heartbeat, past_deadline) in expired {
            if missed_heartbeat
                && self
                    .active
                    .get(&lease_id)
                    .is_some_and(|meta| meta.handle.is_none())
            {
                // Containment setup may still be in progress. A live owner can still attach it.
                let owner_alive = self
                    .active
                    .get(&lease_id)
                    .and_then(|meta| meta.client_identity)
                    .is_some_and(|(pid, started)| {
                        tinycorgi_core::platform::process_start_time(pid) == Some(started)
                    });
                if !owner_alive {
                    self.abandon_grant(&lease_id);
                } else if past_deadline && !self.cleanups.contains_key(&lease_id) {
                    self.trigger_termination(&lease_id, "deadline exceeded", false);
                }
            } else if !self.cleanups.contains_key(&lease_id) {
                let reason = if past_deadline {
                    "deadline exceeded"
                } else {
                    "heartbeat timeout (client orphaned)"
                };
                tracing::warn!(lease = %lease_id, reason, "reaping expired or orphaned lease");
                self.trigger_termination(&lease_id, reason, missed_heartbeat);
            }
        }

        if now >= self.orphan_reclaim_until {
            for lease_id in self.unclaimed_handles.keys() {
                self.cleanups
                    .entry(lease_id.clone())
                    .or_insert(ContainmentCleanup {
                        retry_at: Some(now),
                        grace: Duration::from_secs(self.cfg.policy.kill_grace_sec),
                        report: None,
                    });
            }
        }
        self.start_due_cleanups(now);
    }

    fn abandon_grant(&mut self, lease_id: &LeaseId) {
        if self
            .active
            .get(lease_id)
            .is_some_and(|meta| meta.handle.is_none())
        {
            let now = self.now_monotonic();
            self.cleanups
                .entry(lease_id.clone())
                .or_insert(ContainmentCleanup {
                    retry_at: Some(now),
                    grace: Duration::ZERO,
                    report: None,
                });
            self.start_due_cleanups(now);
        }
    }

    fn trigger_termination(&mut self, lease_id: &LeaseId, reason: &str, client_unresponsive: bool) {
        let now = self.now_monotonic();
        let Some(meta) = self.active.get_mut(lease_id) else {
            return;
        };
        meta.cancel_reason.get_or_insert_with(|| reason.to_string());
        let grace = Duration::from_secs(self.cfg.policy.kill_grace_sec);
        // A live client can signal its own terminal group. Backstop it from the daemon afterwards.
        let (retry_at, grace) = if client_unresponsive {
            (now, grace)
        } else {
            (now + grace + CANCEL_DELIVERY_GRACE, Duration::ZERO)
        };
        self.cleanups
            .entry(lease_id.clone())
            .or_insert(ContainmentCleanup {
                retry_at: Some(retry_at),
                grace,
                report: None,
            });
        self.start_due_cleanups(now);
    }

    fn start_due_cleanups(&mut self, now: Duration) {
        for (lease_id, cleanup) in &mut self.cleanups {
            if cleanup.retry_at.is_none_or(|at| at > now) {
                continue;
            }
            let handle = self
                .active
                .get(lease_id)
                .and_then(|meta| meta.handle.as_ref())
                .or_else(|| self.unclaimed_handles.get(lease_id));
            let mut handle = handle.cloned();
            if handle.is_none()
                && self.active.get(lease_id).is_some_and(|meta| {
                    meta.client_identity.is_some_and(|(pid, started)| {
                        tinycorgi_core::platform::process_start_time(pid) == Some(started)
                    })
                })
            {
                continue;
            }
            cleanup.retry_at = None;
            let grace = std::mem::take(&mut cleanup.grace);
            let backend = Arc::clone(&self.backend);
            let target = lease_id.clone();
            let had_handle = handle.is_some();
            #[cfg(target_os = "macos")]
            let darwin_tree = self
                .active
                .get(lease_id)
                .and_then(|meta| meta.darwin_tree.clone());
            let task = self.cleanup_tasks.spawn(async move {
                if handle.is_none() {
                    // The client can die after the local spawn but before sending Attached.
                    handle =
                        backend
                            .discover_active_handles()
                            .await
                            .into_iter()
                            .find(|candidate| {
                                lease_id_from_handle(candidate).as_ref() == Some(&target)
                            });
                }
                if let Some(handle) = handle {
                    #[cfg(target_os = "macos")]
                    if let Some(tree) = darwin_tree {
                        return tree.terminate(grace).await;
                    }
                    backend.terminate_handle(&handle, grace).await?;
                }
                Ok(())
            });
            self.cleanup_leases
                .insert(task.id(), (lease_id.clone(), had_handle));
        }
    }

    fn handle_cleanup_result(
        &mut self,
        result: Result<(tokio::task::Id, Result<(), PlatformError>), tokio::task::JoinError>,
    ) {
        let (task_id, result) = match result {
            Ok((id, result)) => (id, result.map_err(anyhow::Error::from)),
            Err(error) => (error.id(), Err(error.into())),
        };
        if let Some((lease_id, had_handle)) = self.cleanup_leases.remove(&task_id) {
            match result {
                Ok(())
                    if !had_handle
                        && self
                            .active
                            .get(&lease_id)
                            .is_some_and(|meta| meta.handle.is_some()) =>
                {
                    // An attachment arrived during discovery. Confirm that handle before release.
                    let now = self.now_monotonic();
                    if let Some(cleanup) = self.cleanups.get_mut(&lease_id) {
                        cleanup.retry_at = Some(now);
                    }
                    self.start_due_cleanups(now);
                }
                Ok(()) => self.finish_reclaimed_lease(&lease_id),
                Err(error) => {
                    let retry_at = self.now_monotonic() + CLEANUP_RETRY_DELAY;
                    if let Some(cleanup) = self.cleanups.get_mut(&lease_id) {
                        cleanup.retry_at = Some(retry_at);
                    }
                    tracing::warn!(lease = %lease_id, %error, "cleanup unconfirmed; retaining lease and locks");
                }
            }
        }
    }

    fn finish_reclaimed_lease(&mut self, lease_id: &LeaseId) {
        self.unclaimed_handles.remove(lease_id);
        if !self.issued_here(lease_id) {
            self.cleaned_recovered_leases.insert(lease_id.clone());
        }
        if let Some(report) = self
            .cleanups
            .remove(lease_id)
            .and_then(|cleanup| cleanup.report)
        {
            self.finish_report(report);
        } else {
            if let Some(grant) = self
                .active
                .remove(lease_id)
                .and_then(|meta| meta.shadow_grant)
                && let Some(shadow) = self.telemetry.reservation_shadow.as_mut()
            {
                shadow.complete(lease_id.clone(), grant, None, None, false);
            }
            self.state.release_lease(lease_id);
            self.run_scheduler_step();
        }
    }

    fn runtime_limit(&self, requested: Option<u64>) -> u64 {
        let default = self.cfg.policy.default_deadline_sec;
        requested.unwrap_or(default).clamp(10, default)
    }

    fn issued_here(&self, lease_id: &LeaseId) -> bool {
        lease_id
            .as_str()
            .split('_')
            .nth(1)
            .and_then(|epoch| u32::from_str_radix(epoch, 16).ok())
            == Some(self.lease_epoch)
    }

    fn handle_reannounce(
        &mut self,
        announced_list: &[ReannouncedLease],
        reply: oneshot::Sender<DaemonMsg>,
    ) {
        let now = self.now_monotonic();
        let mut rejection_reason: Option<String> = None;
        for announced in announced_list {
            let active = self.active.get(&announced.lease_id);
            if announced.lease_id.as_str().starts_with("ta_")
                || self.cleanups.contains_key(&announced.lease_id)
                || self.cleaned_recovered_leases.contains(&announced.lease_id)
                || (active.is_none() && self.issued_here(&announced.lease_id))
                || active
                    .and_then(|meta| meta.handle.as_ref())
                    .is_some_and(|handle| *handle != announced.handle)
            {
                rejection_reason = Some(
                    "reannounce rejected: lease is no longer active or containment changed".into(),
                );
                continue;
            }
            let elapsed_sec = if announced.started_at_unix_s > 0 {
                u64::try_from(unix_timestamp_secs().saturating_sub(announced.started_at_unix_s))
                    .unwrap_or(0)
            } else {
                0
            };
            let remaining_sec = self
                .runtime_limit(announced.deadline_sec)
                .saturating_sub(elapsed_sec);
            match self.state.reannounce_lease(announced, remaining_sec, now) {
                Ok(()) => {
                    self.unclaimed_handles.remove(&announced.lease_id);
                    let meta = self
                        .active
                        .entry(announced.lease_id.clone())
                        .or_insert_with(|| ActiveMeta {
                            client_identity: None,
                            worktree_path: String::new(),
                            git_tree_hash: None,
                            raw_command: Vec::new(),
                            explicit_workers: None,
                            retried: announced.retried,
                            memory_max_mb: None,
                            handle: None,
                            #[cfg(target_os = "macos")]
                            darwin_tree: None,
                            cancel_reason: None,
                            shadow_grant: None,
                        });
                    meta.attach_handle(announced.handle.clone());
                    meta.retried |= announced.retried;
                }
                Err(err) => {
                    rejection_reason = Some(format!("reannounce rejected: {err}"));
                }
            }
        }

        let ack = match rejection_reason {
            Some(reason) => DaemonMsg::HeartbeatAck {
                should_cancel: true,
                cancel_reason: Some(reason),
            },
            None => DaemonMsg::HeartbeatAck {
                should_cancel: false,
                cancel_reason: None,
            },
        };
        let _ = reply.send(ack);
        self.run_scheduler_step();
    }

    fn handle_report(&mut self, mut report: ReportPayload) {
        let now = self.now_monotonic();
        if now.saturating_sub(self.last_pressure_at) <= MAX_DIAGNOSIS_PRESSURE_AGE {
            report.pressure_at_report = Some((
                self.state.pressure,
                u32::try_from(self.state.running.len()).unwrap_or(u32::MAX),
            ));
        }
        if self.active.contains_key(&report.lease_id) {
            let cleanup =
                self.cleanups
                    .entry(report.lease_id.clone())
                    .or_insert(ContainmentCleanup {
                        retry_at: Some(now),
                        grace: Duration::ZERO,
                        report: None,
                    });
            if cleanup.report.is_none() {
                cleanup.report = Some(report);
            }
            if cleanup.retry_at.is_some() {
                cleanup.retry_at = Some(now);
                cleanup.grace = Duration::ZERO;
            }
            // A completion without Attached cannot establish that the process tree is empty.
            self.start_due_cleanups(now);
        }
    }

    fn reject_admission(
        &mut self,
        request_id: u64,
        session_id: SessionId,
        reason: String,
        agent_hint: String,
    ) {
        let Some(meta) = self.pending.remove(&request_id) else {
            return;
        };
        let job_id = LeaseId::try_new(format!("ta_{:08x}_{request_id:016x}", self.lease_epoch))
            .expect("generated admission ID is valid");
        let diagnosis = DiagnosisPayload {
            schema_version: 1,
            job_id,
            session_id,
            fingerprint: meta.fingerprint,
            execution: ExecutionSummary {
                command: Vec::new(),
                cwd: redact_secrets(&meta.worktree_path),
                allocated_workers: 0,
                explicit_workers: meta.explicit_workers,
                reservation_mb: 0,
                duration_ms: 0,
                exit_code: None,
                signal: None,
            },
            classification: OutcomeClass::Timeout,
            retried: meta.retried,
            flaky_candidate: false,
            evidence: vec![Evidence::AdmissionWaitExpired {
                queue_limit_sec: self.cfg.policy.agent_max_queue_wait_sec,
                reason: redact_secrets(&reason),
            }],
            recommended_action: RecommendedAction {
                action_type: RecommendedActionType::RetryAdmission,
                suggested_workers: None,
                suggested_locks: Vec::new(),
                message: "Retry when the lock or resource becomes available.".to_owned(),
            },
        };
        self.persist_diagnosis(PersistTask {
            diagnosis,
            recorded_at_unix_s: unix_timestamp_secs(),
            completion: PersistCompletion::Admission {
                reply: meta.wait_tx,
                reason,
                agent_hint,
            },
        });
    }

    fn persist_diagnosis(&self, task: PersistTask) {
        if let Some(tx) = &self.db_tx {
            if let Err(err) = tx.send(task) {
                err.0.complete(false);
            }
        } else {
            task.complete(false);
        }
    }

    fn finish_report(&mut self, report: ReportPayload) {
        let leased = self.state.release_lease(&report.lease_id);
        let mut meta = self.active.remove(&report.lease_id);
        let diagnosis = self.build_diagnosis(&report, leased.as_ref(), meta.as_ref());
        if let Some(shadow) = self.telemetry.reservation_shadow.as_mut()
            && let Some(meta) = meta.as_mut()
            && let Some(grant) = meta.shadow_grant.take()
        {
            let kernel_peak_mb = match meta.handle {
                Some(ContainmentHandle::SystemdScope { .. }) => report.cgroup_peak_mb,
                _ => None,
            };
            shadow.complete(
                report.lease_id.clone(),
                grant,
                Some(diagnosis.classification),
                kernel_peak_mb,
                report.cgroup_memory_high_events > 0,
            );
        }

        if diagnosis.classification == OutcomeClass::Passed
            && let Some(ref lease) = leased
            && let Some(peak) = report.peak_mb.filter(|p| *p > 0)
        {
            let ring = self.history.entry(lease.fingerprint.clone()).or_default();
            if ring.len() >= DEFAULT_MAX_SAMPLES_PER_FINGERPRINT {
                ring.pop_front();
            }
            ring.push_back(HistoricalRunSample {
                allocated_workers: lease.allocated_workers,
                peak_mb: peak,
            });
        }

        let verified_tree = report.verified_git_tree_hash.filter(|tree| {
            matches!(tree.len(), 40 | 64)
                && tree.bytes().all(|byte| byte.is_ascii_hexdigit())
                && meta
                    .as_ref()
                    .and_then(|active| active.git_tree_hash.as_ref())
                    == Some(tree)
        });
        let retry_candidate = diagnosis.classification
            == OutcomeClass::OomKilledEnvironmentalPressure
            && leased.is_some()
            && !report.launch_failed
            && meta
                .as_ref()
                .is_some_and(|active| active.cancel_reason.is_none());
        self.persist_diagnosis(PersistTask {
            diagnosis,
            recorded_at_unix_s: unix_timestamp_secs(),
            completion: PersistCompletion::Run {
                retry_candidate,
                peak_mb: report.peak_mb.unwrap_or(0),
                verified_tree,
                reply: report.reply,
            },
        });
        self.run_scheduler_step();
    }

    fn build_diagnosis(
        &self,
        report: &ReportPayload,
        lease: Option<&tinycorgi_core::scheduler::RunningLease>,
        meta: Option<&ActiveMeta>,
    ) -> DiagnosisPayload {
        let allocated_workers = lease.map_or(1, |l| l.allocated_workers);
        let reservation_mb = lease.map_or(0, |l| l.reservation_mb);
        let session_id =
            lease.map_or_else(|| sanitize_session_id("unknown"), |l| l.session_id.clone());
        let fingerprint = lease.map_or_else(
            || Fingerprint {
                repo_id: "unknown".to_string(),
                runner: "generic".to_string(),
                subcommand: "exec".to_string(),
                normalized_target: "default".to_string(),
            },
            |l| l.fingerprint.clone(),
        );
        let memory_max_mb = meta.and_then(|m| m.memory_max_mb);

        let mut evidence = Vec::new();
        if report.cgroup_oom_kills > 0 {
            evidence.push(Evidence::CgroupOomKill {
                count: report.cgroup_oom_kills,
                memory_high_events: report.cgroup_memory_high_events,
                memory_max_mb,
            });
        }
        if let Some(ref sig) = report.signal {
            evidence.push(Evidence::SignalKill {
                signal: sig.clone(),
                exit_code: report.exit_code,
            });
        }

        let log_outcome = if report.exit_code == Some(0) {
            None
        } else {
            let (stderr_outcome, stderr_matches) = log_evidence(&report.stderr_tail);
            let (stdout_outcome, stdout_matches) = log_evidence(&report.stdout_tail);
            evidence.extend(stderr_matches);
            for item in stdout_matches {
                if !evidence.contains(&item) {
                    evidence.push(item);
                }
            }
            if stdout_outcome == Some(OutcomeClass::PortOrLockConflict) {
                stdout_outcome
            } else {
                stderr_outcome.or(stdout_outcome)
            }
        };

        let is_oom = report.cgroup_oom_kills > 0 || report.win32_job_memory_limit_hit;
        let classification = if is_oom {
            if report.win32_job_memory_limit_hit
                && let (Some(limit_mb), Some(peak_commit_mb)) = (memory_max_mb, report.peak_mb)
            {
                evidence.push(Evidence::Win32JobMemoryLimit {
                    limit_mb,
                    peak_commit_mb,
                });
            }
            self.classify_reported_oom(report, &fingerprint, allocated_workers, &mut evidence)
        } else if let Some(reason) = meta.and_then(|m| m.cancel_reason.as_ref()) {
            if reason.contains("deadline") {
                evidence.extend(deadline_cpu_evidence(report.deadline_cpu, meta));
                OutcomeClass::Timeout
            } else {
                OutcomeClass::Cancelled
            }
        } else if report.launch_failed && meta.is_some_and(|m| m.handle.is_none()) {
            evidence.push(Evidence::ContainedLaunchFailed);
            OutcomeClass::InfraError
        } else if report.exit_code == Some(0) {
            OutcomeClass::Passed
        } else {
            log_outcome.unwrap_or(OutcomeClass::TestFailure)
        };

        let recommended_action = diagnosis_action(classification, allocated_workers, &evidence);

        DiagnosisPayload {
            schema_version: 1,
            job_id: report.lease_id.clone(),
            session_id,
            fingerprint,
            execution: ExecutionSummary {
                command: meta.map_or_else(Vec::new, |m| {
                    m.raw_command
                        .iter()
                        .map(|arg| redact_secrets(arg))
                        .collect()
                }),
                cwd: meta.map_or_else(String::new, |m| m.worktree_path.clone()),
                allocated_workers,
                explicit_workers: meta.and_then(|m| m.explicit_workers),
                reservation_mb,
                duration_ms: report.duration_ms,
                exit_code: report.exit_code,
                signal: report.signal.clone(),
            },
            classification,
            retried: meta.is_some_and(|meta| meta.retried),
            flaky_candidate: false,
            evidence,
            recommended_action,
        }
    }

    fn classify_reported_oom(
        &self,
        report: &ReportPayload,
        fingerprint: &Fingerprint,
        workers: u32,
        evidence: &mut Vec<Evidence>,
    ) -> OutcomeClass {
        let host_pressure = report
            .pressure_at_report
            .map(|(pressure, concurrent_managed_jobs)| {
                evidence.push(Evidence::HostPressureAtFailure {
                    mem_available_mb: pressure.mem_available_mb,
                    psi_memory_some_avg10: pressure.psi_memory_some_avg10,
                    psi_memory_full_avg10: pressure.psi_memory_full_avg10,
                    concurrent_managed_jobs,
                });
                pressure
                    .triggers_high_watermark(&self.cfg.pressure, self.cfg.host.memory_reserve_mb)
            });
        let peak_ratio = report.peak_mb.and_then(|observed_peak_mb| {
            let history: Vec<_> = self.history.get(fingerprint)?.iter().copied().collect();
            let (historical_p90_mb, sample_count) = historical_p90_at(&history, workers)?;
            if sample_count < 3 || historical_p90_mb == 0 {
                return None;
            }
            let ratio_to_p90 = observed_peak_mb as f64 / historical_p90_mb as f64;
            evidence.push(Evidence::HistoricalComparison {
                observed_peak_mb,
                historical_p90_mb,
                sample_count,
                ratio_to_p90,
            });
            Some(ratio_to_p90)
        });
        classify_oom(peak_ratio, host_pressure)
    }

    fn status_snapshot(&self, session_filter: Option<&str>) -> HostStatusSnapshot {
        let now = self.now_monotonic();
        let running = self
            .state
            .running
            .values()
            .filter(|l| session_filter.is_none_or(|f| l.session_id.as_str() == f))
            .map(|l| ActiveJobView {
                lease_id: l.lease_id.clone(),
                session_id: l.session_id.clone(),
                runner: l.fingerprint.runner.clone(),
                allocated_workers: l.allocated_workers,
                reservation_mb: l.reservation_mb,
                usage_mb: l.usage_mb,
                elapsed_sec: now.saturating_sub(l.granted_at).as_secs(),
            })
            .collect();

        let mut queued = Vec::new();
        let mut pos = 1u32;
        for q in self.state.session_queues.values() {
            for req in q {
                if session_filter.is_none_or(|f| req.session_id.as_str() == f) {
                    queued.push(QueuedJobView {
                        position: pos,
                        session_id: req.session_id.clone(),
                        runner: req.fingerprint.runner.clone(),
                        waited_sec: now.saturating_sub(req.enqueued_at).as_secs(),
                        reason: req
                            .last_wait_reason
                            .clone()
                            .unwrap_or_else(|| "queued".to_string()),
                    });
                }
                pos = pos.saturating_add(1);
            }
        }

        let locks = self
            .state
            .held_locks
            .iter()
            .filter_map(|(lock, lease_id)| {
                self.state
                    .running
                    .get(lease_id)
                    .filter(|lease| session_filter.is_none_or(|id| lease.session_id.as_str() == id))
                    .map(|lease| HeldLockView {
                        lock: lock.clone(),
                        lease_id: lease_id.clone(),
                        session_id: lease.session_id.clone(),
                    })
            })
            .collect();

        HostStatusSnapshot {
            mem_total_mb: self.state.pressure.mem_total_mb,
            mem_available_mb: self.state.pressure.mem_available_mb,
            headroom_mb: self.state.headroom_mb(&self.cfg),
            pressure_throttled: self.state.gate_state
                == tinycorgi_core::scheduler::GateState::Throttled,
            running,
            queued,
            locks,
        }
    }
}

async fn run_scheduler_actor(
    mut cmd_rx: mpsc::Receiver<ActorCommand>,
    cfg: HostConfig,
    backend: Arc<dyn PlatformBackend>,
    initial_pressure: HostPressureSample,
    discovered_handles: Vec<ContainmentHandle>,
    initial_history: HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    db_tx: Option<std::sync::mpsc::Sender<PersistTask>>,
    telemetry: DaemonTelemetry,
) {
    let mut state = SchedulerState::new(initial_pressure);
    let lease_epoch = compute_daemon_lease_epoch();
    state.set_lease_epoch(lease_epoch);
    let mut actor = DaemonActor {
        started_at: Instant::now(),
        lease_epoch,
        cfg,
        backend,
        state,
        telemetry,
        last_pressure_at: Duration::ZERO,
        next_request_id: 1,
        pending: BTreeMap::new(),
        active: BTreeMap::new(),
        unclaimed_handles: index_discovered_handles(discovered_handles),
        cleaned_recovered_leases: HashSet::new(),
        cleanups: BTreeMap::new(),
        cleanup_tasks: JoinSet::new(),
        cleanup_leases: HashMap::new(),
        history: initial_history,
        db_tx,
        heartbeat_timeout: heartbeat_orphan_timeout(),
        reconcile_until: reconcile_window_duration(),
        orphan_reclaim_until: orphan_reclaim_duration(),
    };

    loop {
        let cmd = tokio::select! {
            cmd = cmd_rx.recv() => match cmd {
                Some(ActorCommand::Shutdown) | None => break,
                Some(cmd) => cmd,
            },
            result = actor.cleanup_tasks.join_next_with_id(), if !actor.cleanup_tasks.is_empty() => {
                if let Some(result) = result {
                    actor.handle_cleanup_result(result);
                }
                continue;
            }
        };
        dispatch_actor_command(&mut actor, cmd);
    }
    if let Some(trace) = actor.telemetry.scheduler_trace.take() {
        trace.finish().await;
    }
    if let Some(mut shadow) = actor.telemetry.reservation_shadow.take() {
        for (lease_id, meta) in actor.active {
            if let Some(grant) = meta.shadow_grant {
                shadow.complete(lease_id, grant, None, None, false);
            }
        }
        shadow.finish().await;
    }
}

fn dispatch_actor_command(actor: &mut DaemonActor, cmd: ActorCommand) {
    match cmd {
        ActorCommand::EnqueueLease(payload) => actor.enqueue_request(payload),
        ActorCommand::AbandonGrant(lease_id) => actor.abandon_grant(&lease_id),
        ActorCommand::Attach { lease_id, handle } => {
            let now = actor.now_monotonic();
            if let Some(meta) = actor.active.get_mut(&lease_id)
                && meta.handle.is_none()
            {
                meta.attach_handle(handle);
                actor.state.mark_running(&lease_id, now);
                actor.start_due_cleanups(now);
            }
        }
        ActorCommand::Heartbeat {
            lease_id,
            usage_mb,
            reply,
        } => {
            let now = actor.now_monotonic();
            let known = actor.state.record_heartbeat(&lease_id, usage_mb, now);
            let cancel_reason = if known {
                actor
                    .active
                    .get(&lease_id)
                    .and_then(|meta| meta.cancel_reason.clone())
            } else {
                Some("unknown or expired lease".to_string())
            };
            let _ = reply.send(DaemonMsg::HeartbeatAck {
                should_cancel: cancel_reason.is_some(),
                cancel_reason,
            });
        }
        ActorCommand::Report(report) => actor.handle_report(report),
        ActorCommand::Reannounce {
            active_leases,
            reply,
        } => actor.handle_reannounce(&active_leases, reply),
        ActorCommand::QueryStatus {
            session_filter,
            reply,
        } => {
            let _ = reply.send(actor.status_snapshot(session_filter.as_deref()));
        }
        ActorCommand::CancelJob {
            lease_id,
            requester_session_id,
            force,
            reason,
            reply,
        } => actor.handle_cancel_command(
            &lease_id,
            requester_session_id.as_deref(),
            force,
            &reason,
            reply,
        ),
        ActorCommand::PressureSample(sample) => {
            let now = actor.now_monotonic();
            actor.last_pressure_at = now;
            actor.state.update_pressure(sample, &actor.cfg, now);
            actor.run_scheduler_step();
        }
        ActorCommand::Tick => {
            actor.reap_stale_or_expired_leases();
            actor.run_scheduler_step();
        }
        ActorCommand::Shutdown => unreachable!("shutdown is handled by the actor loop"),
    }
}

impl DaemonActor {
    fn handle_cancel_command(
        &mut self,
        lease_id: &LeaseId,
        requester_session_id: Option<&str>,
        force: bool,
        reason: &str,
        reply: oneshot::Sender<DaemonMsg>,
    ) {
        let owned = self.state.running.get(lease_id).is_some_and(|lease| {
            force || requester_session_id.is_some_and(|s| s == lease.session_id.as_str())
        });
        if owned {
            self.trigger_termination(lease_id, reason, false);
            let _ = reply.send(DaemonMsg::HeartbeatAck {
                should_cancel: true,
                cancel_reason: Some(reason.to_string()),
            });
        } else {
            let _ = reply.send(DaemonMsg::Rejected {
                reason: "lease not found or owned by another session (pass --force)".to_string(),
                exit_code_suggestion: 1,
                agent_hint: "Only owner session can cancel without --force".to_string(),
                diagnosis_id: None,
            });
        }
    }
}

fn deadline_cpu_evidence(
    window: Option<tinycorgi_protocol::DeadlineCpuWindow>,
    meta: Option<&ActiveMeta>,
) -> Option<Evidence> {
    let mut window = window?;
    let handle = meta?.handle.as_ref()?;
    // PSI accounting and userspace monotonic time can differ slightly on virtual machines.
    // Preserve CPU usage when the PSI counter exceeds the tolerated clock difference.
    let max_stall = window.elapsed_us.saturating_add(window.elapsed_us / 10);
    window.stall_us = match handle {
        ContainmentHandle::SystemdScope { .. } => {
            window.stall_us.filter(|stall| *stall <= max_stall)
        }
        ContainmentHandle::Win32Job { .. } => None,
        ContainmentHandle::ProcessGroup { .. } => return None,
    };
    (500_000..=10_000_000)
        .contains(&window.elapsed_us)
        .then_some(Evidence::DeadlineCpu { window })
}

fn diagnosis_action(
    classification: OutcomeClass,
    workers: u32,
    evidence: &[Evidence],
) -> RecommendedAction {
    let mut action = recommend_for_outcome(classification, workers);
    let message = evidence.iter().find_map(|item| match item {
        Evidence::DeadlineCpu { window } => deadline_cpu_guidance(*window),
        _ => None,
    });
    if let Some(message) = message {
        message.clone_into(&mut action.message);
    }
    action
}

fn deadline_cpu_guidance(window: tinycorgi_protocol::DeadlineCpuWindow) -> Option<&'static str> {
    match (window.usage_us, window.stall_us) {
        (_, Some(stall)) if stall >= window.elapsed_us / 5 => Some(
            "Workload exceeded its deadline and had sustained runnable CPU stalls. Check CPU quota or contention.",
        ),
        (usage, Some(stall))
            if usage <= window.elapsed_us / 100 && stall <= window.elapsed_us / 100 =>
        {
            Some(
                "Workload exceeded its deadline with little CPU activity or runnable CPU stall. Check blocking I/O or a hung runner.",
            )
        }
        _ => None,
    }
}

fn classify_oom(peak_ratio: Option<f64>, host_pressure_high: Option<bool>) -> OutcomeClass {
    match (peak_ratio, host_pressure_high) {
        (Some(ratio), _) if ratio < 1.5 => OutcomeClass::OomKilledEnvironmentalPressure,
        (Some(_), Some(true)) => OutcomeClass::OomKilledEnvironmentalPressure,
        (Some(_), Some(false)) => OutcomeClass::OomKilledSuspectedMemoryRegression,
        _ => OutcomeClass::OomKilledUnknown,
    }
}

fn recommend_for_outcome(outcome: OutcomeClass, workers: u32) -> RecommendedAction {
    match outcome {
        OutcomeClass::OomKilledSuspectedMemoryRegression => RecommendedAction {
            action_type: RecommendedActionType::InspectCodeForMemoryLeak,
            suggested_workers: Some(1),
            suggested_locks: Vec::new(),
            message: "Memory peak exceeded 1.5x historical p90; inspect recent memory allocations."
                .to_string(),
        },
        OutcomeClass::OomKilledEnvironmentalPressure if workers <= 1 => RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: "The workload is already at the minimum worker count. Wait for memory pressure to ease or check the effective memory limit before retrying.".into(),
        },
        OutcomeClass::OomKilledUnknown if workers <= 1 => RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: "The workload is already at the minimum worker count. Review the OOM evidence and compare it with prior runs before retrying.".into(),
        },
        OutcomeClass::OomKilledEnvironmentalPressure | OutcomeClass::OomKilledUnknown => {
            let reduced = workers / 2;
            RecommendedAction {
                action_type: RecommendedActionType::RetryWithFewerWorkers,
                suggested_workers: Some(reduced),
                suggested_locks: Vec::new(),
                message: format!(
                    "Containment recorded a memory limit event. Retry with fewer workers ({reduced})."
                ),
            }
        }
        OutcomeClass::PortOrLockConflict => RecommendedAction {
            action_type: RecommendedActionType::AddScopedLock,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: "A port or lock conflict was reported. Identify the shared resource and use a scoped lock for it.".into(),
        },
        OutcomeClass::RunnerWorkerCrashHang => RecommendedAction {
            action_type: RecommendedActionType::IsolateWorkerFailure,
            suggested_workers: Some(1),
            suggested_locks: Vec::new(),
            message: "The runner reported a worker crash. Run without worker parallelism to isolate the failure.".into(),
        },
        OutcomeClass::Timeout => RecommendedAction {
            action_type: RecommendedActionType::CheckDeadlockOrHang,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message:
                "Workload exceeded lease deadline; inspect for deadlocks or increase deadline."
                    .to_string(),
        },
        _ => RecommendedAction {
            action_type: RecommendedActionType::None,
            suggested_workers: None,
            suggested_locks: Vec::new(),
            message: String::new(),
        },
    }
}

fn compute_daemon_lease_epoch() -> u32 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mixed = ((nanos as u64) ^ ((nanos >> 32) as u64)) as u32 ^ std::process::id();
    mixed.max(1)
}

fn sanitize_session_id(raw: &str) -> SessionId {
    if let Ok(session) = SessionId::try_new(raw) {
        return session;
    }
    let cleaned: String = raw
        .bytes()
        .take(120)
        .filter(|b| !b.is_ascii_control() && !b.is_ascii_whitespace())
        .map(char::from)
        .collect();
    SessionId::try_new(if cleaned.is_empty() {
        "cli_default".to_string()
    } else {
        cleaned
    })
    .unwrap_or_else(|_| SessionId::try_new("cli_default").unwrap_or_else(|_| unreachable!()))
}

fn index_discovered_handles(
    handles: Vec<ContainmentHandle>,
) -> HashMap<LeaseId, ContainmentHandle> {
    let mut map = HashMap::new();
    for handle in handles {
        if let Some(id) = lease_id_from_handle(&handle) {
            map.insert(id, handle);
        }
    }
    map
}

fn lease_id_from_handle(handle: &ContainmentHandle) -> Option<LeaseId> {
    match handle {
        ContainmentHandle::SystemdScope { unit_name, .. } => unit_name
            .strip_prefix("tinycorgi-")
            .and_then(|s| s.strip_suffix(".scope"))
            .and_then(|raw| LeaseId::try_new(raw.to_string()).ok()),
        ContainmentHandle::ProcessGroup { .. } | ContainmentHandle::Win32Job { .. } => None,
    }
}

fn env_duration_ms(key: &str, default_ms: u64, min_ms: u64, max_ms: u64) -> Duration {
    let ms = std::env::var(key)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map_or(default_ms, |v| v.clamp(min_ms, max_ms));
    Duration::from_millis(ms)
}

fn heartbeat_orphan_timeout() -> Duration {
    env_duration_ms(
        "TINYCORGI_HEARTBEAT_TIMEOUT_MS",
        DEFAULT_HEARTBEAT_ORPHAN_TIMEOUT_MS,
        200,
        300_000,
    )
}

fn reconcile_window_duration() -> Duration {
    env_duration_ms(
        "TINYCORGI_RECONCILE_WINDOW_MS",
        DEFAULT_RECONCILE_WINDOW_MS,
        0,
        60_000,
    )
}

fn orphan_reclaim_duration() -> Duration {
    env_duration_ms(
        "TINYCORGI_ORPHAN_RECLAIM_MS",
        DEFAULT_ORPHAN_RECLAIM_MS,
        200,
        120_000,
    )
}

fn tick_interval_for_timeout(hb_timeout: Duration) -> Duration {
    let quarter = u64::try_from(hb_timeout.as_millis() / 4).unwrap_or(SCHEDULER_TICK_MS);
    Duration::from_millis(quarter.clamp(50, SCHEDULER_TICK_MS))
}

#[derive(Default)]
struct StoreInit {
    initial_history: HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    tx: Option<std::sync::mpsc::Sender<PersistTask>>,
    worker: Option<std::thread::JoinHandle<()>>,
}

struct PersistTask {
    diagnosis: DiagnosisPayload,
    recorded_at_unix_s: i64,
    completion: PersistCompletion,
}

enum PersistCompletion {
    Run {
        retry_candidate: bool,
        peak_mb: u64,
        verified_tree: Option<String>,
        reply: oneshot::Sender<DaemonMsg>,
    },
    Admission {
        reply: mpsc::Sender<DaemonMsg>,
        reason: String,
        agent_hint: String,
    },
}

impl PersistTask {
    fn complete(self, persisted: bool) {
        match self.completion {
            PersistCompletion::Run {
                retry_candidate,
                reply,
                ..
            } => {
                let _ = reply.send(DaemonMsg::DiagnosisResult {
                    diagnosis: Box::new(self.diagnosis),
                    retry_allowed: retry_candidate && persisted,
                });
            }
            PersistCompletion::Admission {
                reply,
                reason,
                agent_hint,
            } => {
                let _ = reply.try_send(DaemonMsg::Rejected {
                    reason,
                    exit_code_suggestion: 75,
                    agent_hint,
                    diagnosis_id: persisted.then_some(self.diagnosis.job_id),
                });
            }
        }
    }
}

fn init_store_and_worker(db_path: &std::path::Path, retention_days: u32) -> StoreInit {
    let store = match HistoryStore::open_or_recover(db_path) {
        Ok(outcome) => {
            if let Some(q_path) = outcome.quarantined_path {
                tracing::warn!(
                    db = %db_path.display(),
                    quarantined = %q_path.display(),
                    "recovered corrupt history DB without blocking daemon startup"
                );
            }
            outcome.store
        }
        Err(err) => {
            tracing::warn!(
                db = %db_path.display(),
                error = %err,
                "failed opening SQLite store; continuing with in-memory history only"
            );
            return StoreInit::default();
        }
    };

    let initial_history = store
        .load_all_recent_samples(DEFAULT_MAX_SAMPLES_PER_FINGERPRINT)
        .unwrap_or_else(|err| {
            tracing::warn!(error = %err, "failed preloading historical samples");
            HashMap::new()
        });

    let (tx, rx) = std::sync::mpsc::channel::<PersistTask>();
    let worker = std::thread::Builder::new()
        .name("tc-sqlite-wal".to_string())
        .spawn(move || run_store_worker(store, &rx, retention_days))
        .ok();

    if worker.is_none() {
        return StoreInit {
            initial_history,
            tx: None,
            worker: None,
        };
    }

    StoreInit {
        initial_history,
        tx: Some(tx),
        worker,
    }
}

fn run_store_worker(
    mut store: HistoryStore,
    rx: &std::sync::mpsc::Receiver<PersistTask>,
    retention_days: u32,
) {
    if let Err(err) = store.compact(
        DEFAULT_MAX_SAMPLES_PER_FINGERPRINT,
        retention_days,
        unix_timestamp_secs(),
    ) {
        tracing::warn!(error = %err, "startup SQLite compaction failed cleanly");
    }

    let mut persisted_count = 0u64;
    while let Ok(mut task) = rx.recv() {
        let diagnosis = &task.diagnosis;
        let persisted = match &task.completion {
            PersistCompletion::Run {
                peak_mb,
                verified_tree,
                ..
            } => store.record_run_with_tree(
                &RecordedRun {
                    lease_id: diagnosis.job_id.as_str(),
                    fingerprint: &diagnosis.fingerprint,
                    session_id: diagnosis.session_id.as_str(),
                    allocated_workers: diagnosis.execution.allocated_workers,
                    peak_mb: *peak_mb,
                    duration_ms: diagnosis.execution.duration_ms,
                    outcome_class: diagnosis.classification,
                    diagnosis: Some(diagnosis),
                    recorded_at_unix_s: task.recorded_at_unix_s,
                },
                verified_tree.as_deref(),
            ),
            PersistCompletion::Admission { .. } => store
                .record_admission_diagnosis(diagnosis, task.recorded_at_unix_s)
                .map(|()| false),
        };
        if let Err(ref err) = persisted {
            tracing::warn!(job = %diagnosis.job_id, error = %err, "failed persisting diagnosis to SQLite");
        } else {
            persisted_count = persisted_count.saturating_add(1);
            if persisted_count.is_multiple_of(COMPACT_EVERY_N_RUNS) {
                let _ = store.compact(
                    DEFAULT_MAX_SAMPLES_PER_FINGERPRINT,
                    retention_days,
                    task.recorded_at_unix_s,
                );
            }
        }
        task.diagnosis.flaky_candidate = matches!(persisted, Ok(true));
        task.complete(persisted.is_ok());
    }
}

fn unix_timestamp_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::{OutcomeClass, classify_oom, deadline_cpu_guidance, recommend_for_outcome};
    use tinycorgi_protocol::{DeadlineCpuWindow, RecommendedActionType};

    #[test]
    fn timeout_guidance_requires_cpu_evidence_for_its_specific_claim() {
        let idle = DeadlineCpuWindow {
            elapsed_us: 2_000_000,
            usage_us: 10_000,
            stall_us: Some(0),
        };
        assert!(
            deadline_cpu_guidance(idle)
                .is_some_and(|message| message.contains("little CPU activity"))
        );
        let starved = DeadlineCpuWindow {
            stall_us: Some(800_000),
            ..idle
        };
        assert!(
            deadline_cpu_guidance(starved)
                .is_some_and(|message| message.contains("runnable CPU stalls"))
        );
        assert_eq!(
            deadline_cpu_guidance(DeadlineCpuWindow {
                stall_us: None,
                ..idle
            }),
            None
        );
        assert_eq!(
            deadline_cpu_guidance(DeadlineCpuWindow {
                usage_us: 1_900_000,
                ..idle
            }),
            None
        );
    }

    #[test]
    fn oom_worker_recommendation_requires_a_smaller_allocation() {
        for (outcome, guidance) in [
            (
                OutcomeClass::OomKilledEnvironmentalPressure,
                "effective memory limit",
            ),
            (OutcomeClass::OomKilledUnknown, "OOM evidence"),
        ] {
            for workers in [0, 1] {
                let action = recommend_for_outcome(outcome, workers);
                assert_eq!(action.action_type, RecommendedActionType::None);
                assert_eq!(action.suggested_workers, None);
                assert!(action.message.contains(guidance));
            }
            for workers in [2, 3, 4, u32::MAX] {
                let action = recommend_for_outcome(outcome, workers);
                assert_eq!(
                    action.action_type,
                    RecommendedActionType::RetryWithFewerWorkers
                );
                assert_eq!(action.suggested_workers, Some(workers / 2));
            }
        }
    }

    #[test]
    fn oom_regression_requires_baseline_and_normal_host_pressure() {
        assert_eq!(
            classify_oom(Some(1.5), Some(false)),
            OutcomeClass::OomKilledSuspectedMemoryRegression
        );
        assert_eq!(
            classify_oom(Some(2.0), Some(true)),
            OutcomeClass::OomKilledEnvironmentalPressure
        );
        assert_eq!(
            classify_oom(Some(1.2), Some(false)),
            OutcomeClass::OomKilledEnvironmentalPressure
        );
        assert_eq!(
            classify_oom(Some(2.0), None),
            OutcomeClass::OomKilledUnknown
        );
        assert_eq!(
            classify_oom(None, Some(false)),
            OutcomeClass::OomKilledUnknown
        );
    }
}
