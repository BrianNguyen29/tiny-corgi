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
use tinycorgi_core::platform::{PlatformBackend, PlatformError, current_backend};
use tinycorgi_core::scheduler::{
    HostPressureSample, QueuedRequest, ScheduleDecision, SchedulerState, decide,
};
use tinycorgi_core::store::{DEFAULT_MAX_SAMPLES_PER_FINGERPRINT, HistoryStore};
use tinycorgi_protocol::{
    ActiveJobView, ContainmentHandle, DaemonMsg, DiagnosisPayload, Evidence, ExecutionSummary,
    Fingerprint, HeldLockView, HostConfig, HostStatusSnapshot, IngressOrigin, LeaseId, LockKey,
    OutcomeClass, Priority, QueueReasonGroup, QueuedJobView, ReannouncedLease, RecommendedAction,
    RecommendedActionType, SessionId,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::config::{load_host_config, resolve_socket_path};

mod connection;
mod persistence;
use connection::handle_client_connection;
mod reservation_shadow;
use persistence::{PersistCompletion, PersistTask, init_store_and_worker};
mod scheduler_trace;
mod shadow_trace;
use reservation_shadow::{ReservationShadow, ShadowGrant};
use scheduler_trace::SchedulerTrace;
use shadow_trace::{ShadowTrace, outcome_kind};

#[cfg(all(test, target_os = "linux"))]
#[path = "daemon/actor_failure_tests.rs"]
mod actor_failure_tests;

const SCHEDULER_TICK_MS: u64 = 250;
const PRESSURE_SAMPLE_SEC: u64 = 1;
const QUEUE_NOTICE_MIN_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_HEARTBEAT_ORPHAN_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_RECONCILE_WINDOW_MS: u64 = 5_000;
const DEFAULT_ORPHAN_RECLAIM_MS: u64 = 10_000;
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
    /// Write bounded, opt-in live shadow-probe telemetry to a new private JSONL file.
    #[arg(long)]
    pub shadow_trace: Option<PathBuf>,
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
        backend.discover_active_handles_checked(),
    );
    let initial_pressure = initial_pressure.context("failed to sample initial host pressure")?;
    let discovered_handles =
        discovered_handles.context("failed to discover existing containment")?;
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
    let mut listener = tinycorgi_core::ipc::windows_pipe::bind_listener(&socket_path)
        .with_context(|| format!("failed to bind Named Pipe at {}", socket_path.display()))?;
    let telemetry = DaemonTelemetry::start(&args, &cfg).inspect_err(|_| {
        #[cfg(unix)]
        let _ = std::fs::remove_file(&socket_path);
    })?;

    let (cmd_tx, cmd_rx) = mpsc::channel::<ActorCommand>(256);
    #[cfg(target_os = "linux")]
    let host_monitor = cfg
        .policy
        .monitor_host_pressure
        .then(|| tokio::spawn(monitor_admission(cmd_tx.clone())));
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

    let pressure_task = tokio::spawn(sample_host_pressure(backend, cmd_tx.clone()));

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
    let accept = accept_loop_unix(&listener, &cmd_tx);
    #[cfg(windows)]
    let accept = accept_loop_windows(&mut listener, &cmd_tx);
    #[cfg(not(any(unix, windows)))]
    let accept = wait_for_shutdown_signal();

    let result = supervise_actor(accept, &cmd_tx, actor_task).await;
    pressure_task.abort();
    #[cfg(target_os = "linux")]
    if let Some(monitor) = host_monitor {
        monitor.abort();
    }
    tick_task.abort();
    #[cfg(unix)]
    {
        let _ = std::fs::remove_file(&socket_path);
    }
    #[cfg(any(unix, windows))]
    drop(listener);

    if let Some(handle) = db_worker_handle {
        let _ = tokio::task::spawn_blocking(move || handle.join()).await;
    }
    result
}

#[cfg(target_os = "linux")]
async fn monitor_admission(tx: mpsc::Sender<ActorCommand>) {
    let mut recovering = true;
    loop {
        let hold = tinycorgi_core::platform::linux::host_admission_hold(recovering).await;
        recovering = hold.is_some();
        if tx.send(ActorCommand::HostHold(hold)).await.is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn sample_host_pressure(
    backend: Arc<dyn PlatformBackend>,
    cmd_tx: mpsc::Sender<ActorCommand>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(PRESSURE_SAMPLE_SEC));
    loop {
        interval.tick().await;
        if let Ok(sample) = backend.sample_host_pressure().await
            && cmd_tx
                .send(ActorCommand::PressureSample(sample))
                .await
                .is_err()
        {
            break;
        }
    }
}

async fn supervise_actor(
    accept: impl Future<Output = ()>,
    cmd_tx: &mpsc::Sender<ActorCommand>,
    mut actor_task: JoinHandle<()>,
) -> anyhow::Result<()> {
    tokio::select! {
        biased;
        result = &mut actor_task => {
            result.context("scheduler actor task failed")?;
            anyhow::bail!("scheduler actor stopped before daemon shutdown");
        }
        () = accept => {
            let requested = cmd_tx.send(ActorCommand::Shutdown).await.is_ok();
            actor_task.await.context("scheduler actor task failed")?;
            anyhow::ensure!(requested, "scheduler actor stopped before daemon shutdown");
            Ok(())
        }
    }
}

#[cfg(unix)]
async fn accept_loop_unix(
    listener: &tokio::net::UnixListener,
    cmd_tx: &mpsc::Sender<ActorCommand>,
) {
    // Keep the signal subscription alive across accepts. A client can connect
    // and signal the daemon before the next iteration starts.
    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => {
                tracing::info!("received shutdown signal, stopping daemon accept loop");
                break;
            }
            accepted = tinycorgi_core::ipc::unix::accept_verified(listener) => {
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
    listener: &mut tinycorgi_core::ipc::windows_pipe::PipeListener,
    cmd_tx: &mpsc::Sender<ActorCommand>,
) {
    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => {
                tracing::info!("received shutdown signal, stopping Windows pipe accept loop");
                break;
            }
            accepted = tinycorgi_core::ipc::windows_pipe::accept_verified(listener) => {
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

enum ActorCommand {
    EnqueueLease(EnqueuePayload),
    AbandonGrant(LeaseId),
    Attach {
        lease_id: LeaseId,
        handle: ContainmentHandle,
    },
    Heartbeat {
        cpu_pct: f32,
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
    #[cfg(target_os = "linux")]
    HostHold(Option<&'static str>),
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
    client_cancelled: bool,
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
    enqueued_at: Duration,
    fingerprint: Fingerprint,
    client_identity: Option<(u32, u64)>,
    worktree_path: String,
    git_tree_hash: Option<String>,
    raw_command: Vec<String>,
    explicit_workers: Option<u32>,
    retried: bool,
    wait_tx: mpsc::Sender<DaemonMsg>,
    queue_deadline_sec: Option<u64>,
    last_notice: Option<(Duration, u32, String)>,
}

struct ActiveMeta {
    queue_ms: Option<u64>,
    queue_reason: Option<String>,
    cpu_millicores: Option<u32>,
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
    request_id: Option<u64>,
}

impl ActiveMeta {
    fn granted(
        meta: PendingMeta,
        now: Duration,
        memory_max_mb: Option<u64>,
        shadow_grant: Option<ShadowGrant>,
        request_id: Option<u64>,
    ) -> Self {
        Self {
            queue_ms: u64::try_from(now.saturating_sub(meta.enqueued_at).as_millis()).ok(),
            queue_reason: meta
                .last_notice
                .map(|(_, _, reason)| redact_secrets(&reason)),
            cpu_millicores: None,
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
            request_id,
        }
    }

    fn redacted_command(&self) -> Vec<String> {
        self.raw_command
            .iter()
            .map(|arg| redact_secrets(arg))
            .collect()
    }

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
    shadow_trace: Option<ShadowTrace>,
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
            shadow_trace: ShadowTrace::start(args.shadow_trace.as_deref(), cfg).unwrap_or_else(
                |error| {
                    tracing::warn!(%error, "shadow telemetry disabled");
                    None
                },
            ),
        })
    }
}

struct ContainmentCleanup {
    started_at: Duration,
    failures: u32,
    handle_mismatch: bool,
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
        let generic_probe_match = self
            .cfg
            .policy
            .interactive_probe
            .as_ref()
            .and_then(|probe| probe.generic_program.as_ref())
            .is_some_and(
                |program| matches!(payload.raw_command.as_slice(), [arg] if arg == program),
            );
        self.pending.insert(
            req_id,
            PendingMeta {
                enqueued_at: now,
                fingerprint: payload.fingerprint.clone(),
                client_identity: payload.client_identity,
                worktree_path: payload.worktree_path,
                git_tree_hash: payload.git_tree_hash,
                raw_command: payload.raw_command,
                explicit_workers: payload.explicit_workers,
                retried: payload.retried,
                wait_tx: payload.wait_tx,
                queue_deadline_sec: payload
                    .origin
                    .is_agent_bounded_wait()
                    .then_some(self.cfg.policy.agent_max_queue_wait_sec),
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
            generic_probe_match,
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
                        QueueReasonGroup::Other,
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
        if self.cfg.policy.adaptive_cpu_reserve.is_some() {
            for lease in self.state.running.values_mut() {
                lease.cpu_millicores = self
                    .active
                    .get(&lease.lease_id)
                    .and_then(|meta| meta.cpu_millicores)
                    .filter(|_| {
                        now.saturating_sub(lease.last_heartbeat_at) < self.heartbeat_timeout
                    });
            }
        }
        let decisions = self.decide_with_telemetry(now);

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
                                ActiveMeta::granted(
                                    meta,
                                    now,
                                    memory_max_mb,
                                    shadow_grant,
                                    Some(request_id),
                                ),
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
                    reason_group,
                    headroom_mb,
                } => {
                    if let Some(meta) = self.pending.get_mut(&request_id) {
                        Self::notify_waiter(meta, now, position, reason, reason_group, headroom_mb);
                    }
                }
            }
        }
    }

    fn decide_with_telemetry(&mut self, now: Duration) -> Vec<ScheduleDecision> {
        let Self {
            telemetry,
            state,
            cfg,
            ..
        } = self;
        match (
            telemetry.scheduler_trace.as_mut(),
            telemetry.shadow_trace.as_mut(),
        ) {
            (Some(trace), Some(shadow)) => {
                let before = shadow.wants_step(state).then(|| state.clone());
                let decisions = trace.decide(state, cfg, now);
                if let Some(before) = before {
                    shadow.record_step(before, now, &decisions);
                }
                decisions
            }
            (Some(trace), None) => trace.decide(state, cfg, now),
            (None, Some(shadow)) => shadow.decide(state, cfg, now),
            (None, None) => decide(state, cfg, now),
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
        reason_group: QueueReasonGroup,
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
                    reason_group: Some(reason_group),
                    estimated_wait_sec: None,
                    headroom_mb,
                    queue_remaining_ms: meta.queue_deadline_sec.map(|limit| {
                        let elapsed = now.saturating_sub(meta.enqueued_at);
                        Duration::from_secs(limit)
                            .saturating_sub(elapsed)
                            .as_millis()
                            .try_into()
                            .unwrap_or(u64::MAX)
                    }),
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
                        started_at: now,
                        failures: 0,
                        handle_mismatch: false,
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
                    started_at: now,
                    failures: 0,
                    handle_mismatch: false,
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
            (
                now.saturating_add(grace)
                    .saturating_add(CANCEL_DELIVERY_GRACE),
                Duration::ZERO,
            )
        };
        self.cleanups
            .entry(lease_id.clone())
            .or_insert(ContainmentCleanup {
                started_at: now,
                failures: 0,
                handle_mismatch: false,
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
            let grace = cleanup.grace;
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
                    handle = backend
                        .discover_active_handles_checked()
                        .await?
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
        commands: &mut mpsc::Receiver<ActorCommand>,
    ) -> bool {
        let (task_id, result) = match result {
            Ok((id, result)) => (id, result.map_err(anyhow::Error::from)),
            Err(error) => (error.id(), Err(error.into())),
        };
        if let Some((lease_id, had_handle)) = self.cleanup_leases.remove(&task_id) {
            // A ready join can win select! ahead of an already queued Attach. Process
            // the bounded FIFO prefix first so continuous traffic cannot starve cleanup.
            if !had_handle && result.is_ok() {
                for _ in 0..commands.len() {
                    match commands.try_recv() {
                        Ok(ActorCommand::Shutdown) => return false,
                        Ok(command) => dispatch_actor_command(self, command),
                        Err(_) => break,
                    }
                }
            }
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
                    // A reused PID must never be signalled. Recheck less often until
                    // the platform can confirm that the original scope is empty.
                    let now = self.now_monotonic();
                    if let Some(cleanup) = self.cleanups.get_mut(&lease_id) {
                        cleanup.handle_mismatch = matches!(
                            error.downcast_ref::<PlatformError>(),
                            Some(PlatformError::HandleMismatch { .. })
                        );
                        let delay = if cleanup.handle_mismatch {
                            Duration::from_secs(30)
                        } else {
                            (CLEANUP_RETRY_DELAY * (1 << cleanup.failures.min(5)))
                                .min(Duration::from_secs(30))
                        };
                        cleanup.failures = cleanup.failures.saturating_add(1);
                        cleanup.retry_at = Some(now.saturating_add(delay));
                    }
                    tracing::warn!(lease = %lease_id, %error, "cleanup unconfirmed; retaining lease and locks");
                }
            }
        }
        true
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
            if let Some(meta) = self.active.remove(lease_id)
                && let Some(grant) = meta.shadow_grant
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
                            request_id: None,
                            queue_ms: None,
                            queue_reason: None,
                            cpu_millicores: None,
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
                        started_at: now,
                        failures: 0,
                        handle_mismatch: false,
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
                queue_ms: None,
                queue_reason: None,
                peak_mb: None,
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
        if let Some(request_id) = meta.as_ref().and_then(|meta| meta.request_id)
            && let Some(trace) = self.telemetry.shadow_trace.as_mut()
        {
            trace.record_outcome(request_id, outcome_kind(diagnosis.classification));
        }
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
            && !report.client_cancelled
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
        } else if report.client_cancelled {
            OutcomeClass::Cancelled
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
                queue_ms: meta.and_then(|m| m.queue_ms),
                queue_reason: meta.and_then(|m| m.queue_reason.clone()),
                peak_mb: report.peak_mb.filter(|p| *p > 0),
                command: meta.map_or_else(Vec::new, ActiveMeta::redacted_command),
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

    // Observe only. All active sessions consume budget even for a filtered status query.
    fn shadow_available(&self, now: Duration) -> u64 {
        let mut remaining = u64::from(self.state.pressure.logical_cores) * 1000;
        for lease in self.state.running.values() {
            let measured = self
                .active
                .get(&lease.lease_id)
                .and_then(|m| m.cpu_millicores)
                .filter(|_| now.saturating_sub(lease.last_heartbeat_at) < self.heartbeat_timeout);
            let demand = measured.map_or(u64::from(lease.allocated_workers) * 1000, u64::from);
            remaining = remaining.saturating_sub(demand);
        }
        remaining / 1000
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
                cpu_millicores: self
                    .active
                    .get(&l.lease_id)
                    .and_then(|m| m.cpu_millicores)
                    .filter(|_| now.saturating_sub(l.last_heartbeat_at) < self.heartbeat_timeout),
                cleanup: self.cleanups.get(&l.lease_id).map(|cleanup| {
                    tinycorgi_protocol::ipc::CleanupView {
                        failures: cleanup.failures,
                        stalled: cleanup.failures >= 3,
                        elapsed_sec: now.saturating_sub(cleanup.started_at).as_secs(),
                        handle_mismatch: cleanup.handle_mismatch,
                        retry_in_sec: cleanup.retry_at.map(|at| {
                            at.saturating_sub(now)
                                .saturating_add(Duration::from_nanos(999_999_999))
                                .as_secs()
                        }),
                    }
                }),
            })
            .collect();

        let free = u32::try_from(self.shadow_available(now)).unwrap_or(u32::MAX);
        let mut queued = Vec::new();
        let mut pos = 1u32;
        for q in self.state.session_queues.values() {
            for req in q {
                if session_filter.is_none_or(|f| req.session_id.as_str() == f) {
                    queued.push(QueuedJobView {
                        reason_group: Some(self.state.wait_reason_group(
                            req.request_id,
                            req.last_wait_reason.as_deref().unwrap_or("queued"),
                        )),
                        cpu_shadow_workers: Some([2, 1, 0].map(|reserve| {
                            let budget = free.saturating_sub(reserve);
                            match req.explicit_workers {
                                Some(w) if w > budget => 0,
                                Some(w) => w,
                                None => req.max_workers_cap.min(budget),
                            }
                        })),
                        memory_samples: Some(req.memory_model.sample_count),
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
            pressure_throttled: self.state.host_hold.is_some()
                || self.state.gate_state == tinycorgi_core::scheduler::GateState::Throttled,
            running,
            queued,
            locks,
            cpu_total_cores: None,
            cpu_available_cores: None,
            pressure_memory_some_avg10: None,
        }
    }
}

fn new_actor(
    cfg: HostConfig,
    backend: Arc<dyn PlatformBackend>,
    initial_pressure: HostPressureSample,
    discovered_handles: Vec<ContainmentHandle>,
    initial_history: HashMap<Fingerprint, VecDeque<HistoricalRunSample>>,
    db_tx: Option<std::sync::mpsc::Sender<PersistTask>>,
    telemetry: DaemonTelemetry,
) -> DaemonActor {
    let mut state = SchedulerState::new(initial_pressure);
    #[cfg(target_os = "linux")]
    if cfg.policy.monitor_host_pressure {
        state.host_hold = Some("waiting for host pressure sample".to_owned());
    }
    let lease_epoch = compute_daemon_lease_epoch();
    state.set_lease_epoch(lease_epoch);
    DaemonActor {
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
    let mut actor = new_actor(
        cfg,
        backend,
        initial_pressure,
        discovered_handles,
        initial_history,
        db_tx,
        telemetry,
    );

    loop {
        let cmd = tokio::select! {
            cmd = cmd_rx.recv() => match cmd {
                Some(ActorCommand::Shutdown) | None => break,
                Some(cmd) => cmd,
            },
            result = actor.cleanup_tasks.join_next_with_id(), if !actor.cleanup_tasks.is_empty() => {
                if let Some(result) = result && !actor.handle_cleanup_result(result, &mut cmd_rx) {
                    break;
                }
                continue;
            }
        };
        dispatch_actor_command(&mut actor, cmd);
    }
    if let Some(trace) = actor.telemetry.scheduler_trace.take() {
        trace.finish().await;
    }
    if let Some(shadow_trace) = actor.telemetry.shadow_trace.take() {
        shadow_trace.finish().await;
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
            cpu_pct,
            lease_id,
            usage_mb,
            reply,
        } => {
            let now = actor.now_monotonic();
            if let Some(meta) = actor.active.get_mut(&lease_id) {
                meta.cpu_millicores =
                    (cpu_pct.is_finite() && cpu_pct > 0.0).then(|| (cpu_pct * 10.0).round() as u32);
            }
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
        #[cfg(target_os = "linux")]
        ActorCommand::HostHold(reason) => {
            actor.state.host_hold = reason.map(str::to_owned);
            actor.run_scheduler_step();
        }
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
    if classification == OutcomeClass::OomKilledEnvironmentalPressure
        && evidence.iter().any(|item| {
            matches!(item, Evidence::HistoricalComparison { ratio_to_p90, .. } if *ratio_to_p90 >= 1.5)
        })
    {
        action.message.push_str(
            " Peak memory also reached at least 1.5× historical p90. Check recent allocation changes and compare peaks at the same worker count after pressure eases.",
        );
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

fn unix_timestamp_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::{
        ActorCommand, Duration, OutcomeClass, classify_oom, deadline_cpu_guidance, mpsc, oneshot,
        recommend_for_outcome, supervise_actor,
    };
    use tinycorgi_protocol::{DeadlineCpuWindow, RecommendedActionType};

    #[test]
    fn pressure_and_large_peak_prompt_both_checks() {
        let outcome = OutcomeClass::OomKilledEnvironmentalPressure;
        for ratio in [1.49, 1.5, 4.46] {
            let comparison = super::Evidence::HistoricalComparison {
                observed_peak_mb: (100.0 * ratio) as u64,
                historical_p90_mb: 100,
                sample_count: 3,
                ratio_to_p90: ratio,
            };
            let action = super::diagnosis_action(outcome, 1, &[comparison]);
            assert!(action.message.contains("pressure"));
            assert_eq!(action.message.contains("allocation changes"), ratio >= 1.5);
            assert_eq!(action.suggested_workers, None);
        }
    }

    #[tokio::test]
    async fn actor_failure_interrupts_accept() -> anyhow::Result<()> {
        let (tx, _rx) = mpsc::channel(1);
        let actor = tokio::spawn(std::future::pending::<()>());
        actor.abort();
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            supervise_actor(std::future::pending(), &tx, actor),
        )
        .await?
        .expect_err("an interrupted actor must fail the daemon");
        assert_eq!(error.to_string(), "scheduler actor task failed");
        assert!(error.downcast_ref::<tokio::task::JoinError>().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn actor_exit_before_shutdown_fails_the_daemon() {
        let (tx, _rx) = mpsc::channel(1);
        let result = supervise_actor(std::future::pending(), &tx, tokio::spawn(async {})).await;
        assert_eq!(
            result
                .expect_err("actor must serve until shutdown")
                .to_string(),
            "scheduler actor stopped before daemon shutdown"
        );
    }

    #[tokio::test]
    async fn normal_shutdown_waits_for_actor() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let (done_tx, mut done_rx) = oneshot::channel();
        let actor = tokio::spawn(async move {
            assert!(matches!(rx.recv().await, Some(ActorCommand::Shutdown)));
            let _ = done_tx.send(());
        });
        supervise_actor(std::future::ready(()), &tx, actor).await?;
        done_rx.try_recv()?;
        Ok(())
    }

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
