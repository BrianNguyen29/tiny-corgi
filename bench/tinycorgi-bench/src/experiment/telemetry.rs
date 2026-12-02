//! Pre/post PSI+swap washout, Latin-square baseline rotation, daemon status polling, and
//! per-job Step 2 telemetry (`queue_wait_ms`, `exec_ms`, `allocated_workers`, `memory.high`).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tinycorgi_core::ipc::{connect_local_verified, send_and_recv};
use tinycorgi_core::platform::PlatformBackend;
use tinycorgi_core::store::HistoryStore;
use tinycorgi_protocol::{ClientMsg, DaemonMsg};

use crate::{Baseline, WorkloadId};

const SETTLE_PSI_FULL_MAX: f64 = 0.25;
const SETTLE_PSI_SOME_MAX: f64 = 1.0;
const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) const JOB_TRACE_FILE_ENV: &str = "BENCH_JOB_TRACE_FILE";
pub(crate) const CLIENT_TRACE_FILE_ENV: &str = "TINYCORGI_BENCH_JOB_TRACE";

/// Monotonic offsets emitted by the managed client, including completion IPC.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ClientJobTrace {
    pub request_ms: Option<u64>,
    pub grant_ms: Option<u64>,
    pub workload_started_ms: Option<u64>,
    pub workload_exited_ms: Option<u64>,
    pub client_finished_ms: u64,
    pub allocated_workers: u32,
    pub lease_id: String,
    pub queue_reasons: Vec<String>,
    pub memory_high_events: u64,
    pub oom_kills: u64,
    pub exit_code: i32,
}

impl ClientJobTrace {
    pub(crate) fn queue_wait_ms(&self) -> Option<u64> {
        self.grant_ms?.checked_sub(self.request_ms?)
    }

    pub(crate) fn exec_ms(&self) -> Option<u64> {
        self.workload_exited_ms?
            .checked_sub(self.workload_started_ms?)
    }
}

/// Linux swap page counters from `/proc/vmstat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub(crate) struct SwapCounters {
    pub pswpin: u64,
    pub pswpout: u64,
}

/// Host pressure + swap state recorded immediately before an iteration starts (after cooldown).
#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct PreRunPressure {
    pub settled_cleanly: bool,
    pub settle_waited_ms: u64,
    pub psi_some_avg10: f64,
    pub psi_full_avg10: f64,
    pub mem_available_mb: u64,
    pub pswpin: u64,
    pub pswpout: u64,
}

/// Daemon `QueryStatus` telemetry aggregated over a single `B2` iteration.
#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct DaemonStatusTelemetry {
    pub polls: u32,
    pub pressure_throttled_polls: u32,
    pub throttle_ratio_pct: f64,
    pub max_running_jobs: usize,
    pub max_queued_jobs: usize,
    pub min_headroom_mb: Option<u64>,
}

/// Raw JSON written by `tinycorgi-bench worker` inside the workload's cgroup/process boundary.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct JobWorkerTrace {
    pub lease_id: Option<String>,
    pub allocated_workers: u32,
    pub worker_started_unix_ms: u64,
    pub worker_finished_unix_ms: Option<u64>,
    pub exec_ms: Option<u64>,
    pub cgroup_relpath: Option<String>,
    pub cgroup: Option<WorkerCgroupStats>,
}

/// Role played by a job within a phased benchmark scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobRole {
    Interactive,
    Normal,
    Background,
    External,
}

impl JobRole {
    pub(crate) const fn is_interactive(self) -> bool {
        matches!(self, Self::Interactive)
    }

    pub(crate) const fn is_managed(self) -> bool {
        !matches!(self, Self::External)
    }
}

/// Complete per-job diagnostic record combining harness spawn/exit timestamps, worker trace, and SQLite diagnosis.
#[derive(Debug, Serialize)]
pub(crate) struct JobRunRecord {
    pub id: String,
    pub runner: String,
    pub release_ms: u64,
    pub role: JobRole,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub error: Option<String>,
    pub success: bool,
    pub wall_ms: u64,
    pub client_trace: Option<ClientJobTrace>,
    pub queue_wait_ms: Option<u64>,
    pub exec_ms: Option<u64>,
    pub allocated_workers: Option<u32>,
    pub lease_id: Option<String>,
    pub cgroup_memory_high_events: Option<u64>,
    pub cgroup_memory_max_events: Option<u64>,
    pub cgroup_oom_kill_events: Option<u64>,
    pub cgroup_peak_mb: Option<u64>,
    pub cgroup_observation: ScopeObservation,
    pub daemon_reservation_mb: Option<u64>,
    pub daemon_duration_ms: Option<u64>,
    pub outcome_class: Option<String>,
}

/// W2 solo-vs-burst phase breakdown (separates solo `W=4..8` speedup from multi-agent burst behavior).
#[derive(Debug, Clone, Serialize)]
pub(crate) struct W2PhaseSummary {
    pub solo_jobs: usize,
    pub solo_interactive_median_exec_ms: Option<u64>,
    pub solo_interactive_median_wait_ms: Option<u64>,
    pub solo_interactive_workers: Vec<u32>,
    pub burst_interactive_jobs: usize,
    pub burst_interactive_median_exec_ms: Option<u64>,
    pub burst_interactive_median_wait_ms: Option<u64>,
    pub burst_background_jobs: usize,
    pub burst_background_span_ms: Option<u64>,
    pub burst_background_workers: Vec<u32>,
}

/// Extended Step 1 + Step 2 iteration diagnostics paired with standard `IterationMetrics`.
#[derive(Debug, Serialize)]
pub(crate) struct ExperimentIterationDiagnostics {
    pub iteration: usize,
    pub repeat_order: Vec<String>,
    pub order_position: usize,
    pub workload: String,
    pub baseline: String,
    pub pre_run: PreRunPressure,
    pub excluded_reason: Option<String>,
    pub elapsed_ms: Option<u64>,
    pub successful_makespan_ms: Option<u64>,
    pub job_failures: Option<u32>,
    pub expected_jobs: Option<usize>,
    pub task_errors: Vec<String>,
    pub probe_ticks: Vec<super::probe::ProbeTickRecord>,
    pub pswpin_delta: Option<u64>,
    pub pswpout_delta: Option<u64>,
    pub probe_git_p95_ms: Option<f64>,
    pub probe_io_p95_ms: Option<f64>,
    pub probe_failed_ticks: Option<u32>,
    pub daemon_status: Option<DaemonStatusTelemetry>,
    #[serde(flatten)]
    pub job_telemetry: JobTelemetrySummary,
    pub jobs: Vec<JobRunRecord>,
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct JobTelemetrySummary {
    pub median_queue_wait_ms: Option<u64>,
    pub p95_queue_wait_ms: Option<u64>,
    pub median_exec_ms: Option<u64>,
    pub total_cgroup_memory_high_events: Option<u64>,
    pub total_cgroup_oom_kill_events: Option<u64>,
    pub observed_worker_counts: BTreeMap<u32, usize>,
    pub w2_phases: Option<W2PhaseSummary>,
}

/// RAII guard writing `JobWorkerTrace` on worker start and updating cgroup counters on finish.
pub(crate) struct WorkerTraceGuard {
    path: std::path::PathBuf,
    trace: JobWorkerTrace,
    started: Instant,
}

impl WorkerTraceGuard {
    pub(crate) fn enter(workers: u32) -> Option<Self> {
        let path = std::env::var_os(JOB_TRACE_FILE_ENV).map(std::path::PathBuf::from)?;
        let started_unix_ms = unix_time_ms();
        let lease_id = std::env::var("TINYCORGI_LEASE")
            .ok()
            .filter(|v| !v.is_empty());
        let cgroup_relpath = read_self_cgroup_relpath();
        let trace = JobWorkerTrace {
            lease_id,
            allocated_workers: workers,
            worker_started_unix_ms: started_unix_ms,
            worker_finished_unix_ms: None,
            exec_ms: None,
            cgroup_relpath,
            cgroup: None,
        };
        write_trace_atomic(&path, &trace);
        Some(Self {
            path,
            trace,
            started: Instant::now(),
        })
    }
}

impl Drop for WorkerTraceGuard {
    fn drop(&mut self) {
        self.trace.worker_finished_unix_ms = Some(unix_time_ms());
        self.trace.exec_ms =
            Some(u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX));
        self.trace.cgroup = self.trace.sample_managed_cgroup();
        write_trace_atomic(&self.path, &self.trace);
    }
}

fn write_trace_atomic(path: &Path, trace: &JobWorkerTrace) {
    if let Ok(json) = serde_json::to_vec(trace) {
        let tmp = path.with_extension("tmp");
        if fs::write(&tmp, &json).is_ok() {
            let _ = fs::rename(&tmp, path);
        } else {
            let _ = fs::write(path, json);
        }
    }
}

/// Latin-square baseline order rotation across repeats so `B0` pressure never leaks solely onto `B2`.
pub(crate) const fn baseline_rotation_for_repeat(repeat_index: usize) -> [Baseline; 3] {
    match repeat_index % 3 {
        0 => [
            Baseline::B2Tinycorgi,
            Baseline::B1StaticJ2,
            Baseline::B0Unmanaged,
        ],
        1 => [
            Baseline::B1StaticJ2,
            Baseline::B0Unmanaged,
            Baseline::B2Tinycorgi,
        ],
        _ => [
            Baseline::B0Unmanaged,
            Baseline::B2Tinycorgi,
            Baseline::B1StaticJ2,
        ],
    }
}

pub(crate) fn read_vmstat_swap() -> SwapCounters {
    let Ok(raw) = fs::read_to_string("/proc/vmstat") else {
        return SwapCounters::default();
    };
    let mut swap = SwapCounters::default();
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val)) = (parts.next(), parts.next()) else {
            continue;
        };
        if key == "pswpin" {
            swap.pswpin = val.parse().unwrap_or(0);
        } else if key == "pswpout" {
            swap.pswpout = val.parse().unwrap_or(0);
        }
    }
    swap
}

/// Waits for PSI `memory.full/some` AND swap paging (`pswpin`/`pswpout`) to stabilize before running.
pub(crate) async fn wait_for_clean_settle(
    backend: &dyn PlatformBackend,
    max_wait: Duration,
    require_swap_quiet: bool,
) -> PreRunPressure {
    let start = Instant::now();
    let deadline = tokio::time::Instant::now() + max_wait;
    let mut prev_swap = read_vmstat_swap();
    let mut settled_cleanly = false;
    let mut last_sample = backend.sample_host_pressure().await.ok();

    while tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let sample = backend.sample_host_pressure().await.ok();
        let cur_swap = read_vmstat_swap();
        let swap_quiet = !require_swap_quiet || cur_swap == prev_swap;
        prev_swap = cur_swap;

        let psi_ok = sample.as_ref().is_some_and(|s| {
            s.psi_memory_full_avg10
                .is_none_or(|v| v <= SETTLE_PSI_FULL_MAX)
                && s.psi_memory_some_avg10
                    .is_none_or(|v| v <= SETTLE_PSI_SOME_MAX)
        });
        last_sample = sample;

        if psi_ok && swap_quiet {
            settled_cleanly = true;
            break;
        }
    }

    if last_sample.is_none() {
        last_sample = backend.sample_host_pressure().await.ok();
    }
    let final_swap = read_vmstat_swap();
    let s = last_sample.as_ref();

    PreRunPressure {
        settled_cleanly,
        settle_waited_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
        psi_some_avg10: s.and_then(|v| v.psi_memory_some_avg10).unwrap_or(0.0),
        psi_full_avg10: s.and_then(|v| v.psi_memory_full_avg10).unwrap_or(0.0),
        mem_available_mb: s.map_or(0, |v| v.mem_available_mb),
        pswpin: final_swap.pswpin,
        pswpout: final_swap.pswpout,
    }
}

pub(crate) fn spawn_daemon_status_monitor(
    sock_path: &Path,
    stop_flag: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<DaemonStatusTelemetry> {
    let sock = sock_path.to_path_buf();
    tokio::spawn(async move {
        let mut telemetry = DaemonStatusTelemetry::default();
        while !stop_flag.load(Ordering::Relaxed) {
            let reply = tokio::time::timeout(STATUS_POLL_INTERVAL, async {
                let mut stream = connect_local_verified(&sock).await?;
                send_and_recv(
                    &mut stream,
                    &ClientMsg::QueryStatus {
                        session_filter: None,
                    },
                )
                .await
            })
            .await;
            if let Ok(Ok(DaemonMsg::StatusSnapshot(snap))) = reply {
                telemetry.polls = telemetry.polls.saturating_add(1);
                if snap.pressure_throttled {
                    telemetry.pressure_throttled_polls =
                        telemetry.pressure_throttled_polls.saturating_add(1);
                }
                telemetry.max_running_jobs = telemetry.max_running_jobs.max(snap.running.len());
                telemetry.max_queued_jobs = telemetry.max_queued_jobs.max(snap.queued.len());
                telemetry.min_headroom_mb = Some(
                    telemetry
                        .min_headroom_mb
                        .map_or(snap.headroom_mb, |prev| prev.min(snap.headroom_mb)),
                );
            }
            tokio::time::sleep(STATUS_POLL_INTERVAL).await;
        }
        if telemetry.polls > 0 {
            telemetry.throttle_ratio_pct =
                f64::from(telemetry.pressure_throttled_polls) * 100.0 / f64::from(telemetry.polls);
        }
        telemetry
    })
}

/// Cross-checks `B2` job records against daemon-persisted `job_diagnostics` in SQLite.
pub(crate) fn enrich_records_from_sqlite(
    db_path: &Path,
    diagnostics: &mut [ExperimentIterationDiagnostics],
) {
    let Ok(outcome) = HistoryStore::open_or_recover(db_path) else {
        return;
    };
    let store = outcome.store;
    for iter_diag in diagnostics {
        for job in &mut iter_diag.jobs {
            let Some(ref lease_id) = job.lease_id else {
                continue;
            };
            if let Ok(Some(diag)) = store.get_diagnosis(lease_id) {
                job.daemon_reservation_mb = Some(diag.execution.reservation_mb);
                job.daemon_duration_ms = Some(diag.execution.duration_ms);
                job.outcome_class = Some(diag.classification.as_str().to_string());
                if job.allocated_workers.is_none() {
                    job.allocated_workers = Some(diag.execution.allocated_workers);
                }
            }
        }
    }
}

pub(crate) fn summarize_w2_phases(jobs: &[JobRunRecord]) -> Option<W2PhaseSummary> {
    let burst_start_ms = jobs
        .iter()
        .filter(|j| !j.role.is_interactive())
        .map(|j| j.release_ms)
        .min()?;

    let solo: Vec<&JobRunRecord> = jobs
        .iter()
        .filter(|j| j.role.is_interactive() && j.release_ms < burst_start_ms)
        .collect();
    let burst_inter: Vec<&JobRunRecord> = jobs
        .iter()
        .filter(|j| j.role.is_interactive() && j.release_ms >= burst_start_ms)
        .collect();
    let burst_bg: Vec<&JobRunRecord> = jobs
        .iter()
        .filter(|j| !j.role.is_interactive() && j.role.is_managed())
        .collect();

    let burst_background_span_ms = if burst_bg.is_empty() {
        None
    } else {
        let max_end = burst_bg
            .iter()
            .map(|j| j.release_ms.saturating_add(j.wall_ms))
            .max()
            .unwrap_or(burst_start_ms);
        Some(max_end.saturating_sub(burst_start_ms))
    };

    Some(W2PhaseSummary {
        solo_jobs: solo.len(),
        solo_interactive_median_exec_ms: median_opt_u64(solo.iter().filter_map(|j| j.exec_ms)),
        solo_interactive_median_wait_ms: median_opt_u64(
            solo.iter().filter_map(|j| j.queue_wait_ms),
        ),
        solo_interactive_workers: solo.iter().filter_map(|j| j.allocated_workers).collect(),
        burst_interactive_jobs: burst_inter.len(),
        burst_interactive_median_exec_ms: median_opt_u64(
            burst_inter.iter().filter_map(|j| j.exec_ms),
        ),
        burst_interactive_median_wait_ms: median_opt_u64(
            burst_inter.iter().filter_map(|j| j.queue_wait_ms),
        ),
        burst_background_jobs: burst_bg.len(),
        burst_background_span_ms,
        burst_background_workers: burst_bg
            .iter()
            .filter_map(|j| j.allocated_workers)
            .collect(),
    })
}

pub(crate) fn compute_job_telemetry_aggregates(
    workload: WorkloadId,
    jobs: &[JobRunRecord],
) -> JobTelemetrySummary {
    let managed: Vec<&JobRunRecord> = jobs.iter().filter(|j| j.role.is_managed()).collect();
    let waits: Vec<u64> = managed.iter().filter_map(|j| j.queue_wait_ms).collect();
    let execs: Vec<u64> = managed.iter().filter_map(|j| j.exec_ms).collect();

    let median_wait = median_opt_u64(waits.iter().copied());
    let p95_wait = if waits.is_empty() {
        None
    } else {
        let mut sorted = waits;
        sorted.sort_unstable();
        let idx = (((sorted.len() - 1) as f64) * 0.95).ceil() as usize;
        sorted.get(idx.min(sorted.len() - 1)).copied()
    };
    let median_exec = median_opt_u64(execs.into_iter());
    let total_high = managed.iter().map(|j| j.cgroup_memory_high_events).sum();
    let total_oom_kills = managed.iter().map(|j| j.cgroup_oom_kill_events).sum();

    let mut worker_counts = BTreeMap::new();
    for j in &managed {
        if let Some(w) = j.allocated_workers {
            *worker_counts.entry(w).or_insert(0) += 1;
        }
    }

    let w2_phases = (workload == WorkloadId::W2HeavyBurst)
        .then(|| summarize_w2_phases(jobs))
        .flatten();

    JobTelemetrySummary {
        median_queue_wait_ms: median_wait,
        p95_queue_wait_ms: p95_wait,
        median_exec_ms: median_exec,
        total_cgroup_memory_high_events: total_high,
        total_cgroup_oom_kill_events: total_oom_kills,
        observed_worker_counts: worker_counts,
        w2_phases,
    }
}

pub(crate) fn median_opt_u64<I: Iterator<Item = u64>>(iter: I) -> Option<u64> {
    let mut values: Vec<u64> = iter.collect();
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    Some(values[values.len() / 2])
}

pub(crate) fn unix_time_ms() -> u64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(dur.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct WorkerCgroupStats {
    pub high_events: Option<u64>,
    pub max_events: Option<u64>,
    pub oom_kill_events: Option<u64>,
    pub peak_mb: Option<u64>,
    pub observation: ScopeObservation,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct ScopeObservation {
    pub limits: Option<ScopeMemoryLimits>,
    pub peak_sampled_current_mib: Option<u64>,
    pub peak_sampled_swap_mib: Option<u64>,
    pub psi_some_total_us: Option<u64>,
    pub psi_full_total_us: Option<u64>,
    pub local_high_events: Option<u64>,
    pub local_max_events: Option<u64>,
    pub local_oom_events: Option<u64>,
    pub local_oom_kill_events: Option<u64>,
    /// Cumulative pages scanned and reclaimed since the scope was created.
    pub pgscan_pages: Option<u64>,
    pub pgsteal_pages: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ScopeMemoryLimits {
    pub high: Option<String>,
    pub max: Option<String>,
    pub swap_max: Option<String>,
}

impl ScopeMemoryLimits {
    pub(crate) fn read(group: &Path) -> Self {
        let read = |file| {
            fs::read_to_string(group.join(file))
                .ok()
                .map(|raw| raw.trim().to_owned())
        };
        Self {
            high: read("memory.high"),
            max: read("memory.max"),
            swap_max: read("memory.swap.max"),
        }
    }
}

impl WorkerCgroupStats {
    pub(crate) fn merge(&mut self, newer: &Self) {
        self.high_events = self.high_events.max(newer.high_events);
        self.max_events = self.max_events.max(newer.max_events);
        self.oom_kill_events = self.oom_kill_events.max(newer.oom_kill_events);
        self.peak_mb = self.peak_mb.max(newer.peak_mb);
        let current = &mut self.observation;
        let newer = &newer.observation;
        if newer.limits.is_some() {
            current.limits.clone_from(&newer.limits);
        }
        current.peak_sampled_current_mib = current
            .peak_sampled_current_mib
            .max(newer.peak_sampled_current_mib);
        current.peak_sampled_swap_mib = current
            .peak_sampled_swap_mib
            .max(newer.peak_sampled_swap_mib);
        current.psi_some_total_us = current.psi_some_total_us.max(newer.psi_some_total_us);
        current.psi_full_total_us = current.psi_full_total_us.max(newer.psi_full_total_us);
        current.local_high_events = current.local_high_events.max(newer.local_high_events);
        current.local_max_events = current.local_max_events.max(newer.local_max_events);
        current.local_oom_events = current.local_oom_events.max(newer.local_oom_events);
        current.local_oom_kill_events = current
            .local_oom_kill_events
            .max(newer.local_oom_kill_events);
        current.pgscan_pages = current.pgscan_pages.max(newer.pgscan_pages);
        current.pgsteal_pages = current.pgsteal_pages.max(newer.pgsteal_pages);
    }
}

impl JobWorkerTrace {
    pub(crate) fn managed_cgroup_path(&self) -> Option<std::path::PathBuf> {
        let cgroup = Path::new(self.cgroup_relpath.as_deref()?);
        let lease = self.lease_id.as_deref()?;
        let rel = cgroup.strip_prefix("/").ok()?;
        if !rel
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
            || rel.file_name()?.to_str()? != format!("tinycorgi-{lease}.scope")
        {
            return None;
        }
        Some(Path::new("/sys/fs/cgroup").join(rel))
    }

    pub(crate) fn sample_managed_cgroup(&self) -> Option<WorkerCgroupStats> {
        sample_scope(&self.managed_cgroup_path()?)
    }
}

pub(crate) fn sample_scope(group: &Path) -> Option<WorkerCgroupStats> {
    let events = fs::read_to_string(group.join("memory.events")).ok()?;
    let local = fs::read_to_string(group.join("memory.events.local")).ok();
    let psi = fs::read_to_string(group.join("memory.pressure")).ok();
    let stat = fs::read_to_string(group.join("memory.stat")).ok();
    let read_mib = |name| {
        let bytes = fs::read_to_string(group.join(name))
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()?;
        Some(bytes.div_ceil(1024 * 1024))
    };
    Some(WorkerCgroupStats {
        high_events: counter(&events, "high"),
        max_events: counter(&events, "max"),
        oom_kill_events: counter(&events, "oom_kill"),
        peak_mb: read_mib("memory.peak"),
        observation: ScopeObservation {
            limits: Some(ScopeMemoryLimits::read(group)),
            peak_sampled_current_mib: read_mib("memory.current"),
            peak_sampled_swap_mib: read_mib("memory.swap.current"),
            psi_some_total_us: psi.as_deref().and_then(|raw| psi_total(raw, "some")),
            psi_full_total_us: psi.as_deref().and_then(|raw| psi_total(raw, "full")),
            local_high_events: local.as_deref().and_then(|raw| counter(raw, "high")),
            local_max_events: local.as_deref().and_then(|raw| counter(raw, "max")),
            local_oom_events: local.as_deref().and_then(|raw| counter(raw, "oom")),
            local_oom_kill_events: local.as_deref().and_then(|raw| counter(raw, "oom_kill")),
            pgscan_pages: stat.as_deref().and_then(|raw| counter(raw, "pgscan")),
            pgsteal_pages: stat.as_deref().and_then(|raw| counter(raw, "pgsteal")),
        },
    })
}

fn counter(raw: &str, name: &str) -> Option<u64> {
    raw.lines().find_map(|line| {
        let (key, value) = line.split_once(' ')?;
        if key == name {
            value.trim().parse().ok()
        } else {
            None
        }
    })
}

pub(crate) fn psi_total(raw: &str, category: &str) -> Option<u64> {
    raw.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        if fields.next()? != category {
            return None;
        }
        fields.find_map(|field| field.strip_prefix("total=")?.parse().ok())
    })
}

fn read_self_cgroup_relpath() -> Option<String> {
    let raw = fs::read_to_string("/proc/self/cgroup").ok()?;
    for line in raw.lines() {
        if let Some(rel) = line.strip_prefix("0::") {
            let trimmed = rel.trim();
            if trimmed.starts_with('/') {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_stats_preserve_missing_values_and_exclude_shared_cgroups() {
        let mut events = WorkerCgroupStats {
            high_events: Some(7),
            ..WorkerCgroupStats::default()
        };
        events.merge(&WorkerCgroupStats {
            max_events: Some(0),
            ..WorkerCgroupStats::default()
        });
        assert_eq!(events.high_events, Some(7));
        assert_eq!(events.max_events, Some(0));
        assert_eq!(events.oom_kill_events, None);
        let group = tempfile::tempdir().expect("test cgroup directory");
        fs::write(group.path().join("memory.events"), "high 0\n").expect("events");
        fs::write(group.path().join("memory.stat"), "pgscan 9\npgsteal 3\n").expect("stat");
        events.merge(&sample_scope(group.path()).expect("scope sample"));
        fs::remove_file(group.path().join("memory.stat")).expect("scope stat removed");
        events.merge(&sample_scope(group.path()).expect("scope sample without stat"));
        assert_eq!(events.observation.pgscan_pages, Some(9));
        assert_eq!(events.observation.pgsteal_pages, Some(3));
        assert_eq!(counter("high 0\noom_kill 3\n", "high"), Some(0));
        assert_eq!(counter("high 0\n", "oom_kill"), None);
        assert_eq!(
            psi_total(
                "some avg10=0.01 total=123\nfull avg10=0.00 total=4\n",
                "full"
            ),
            Some(4)
        );
        assert_eq!(psi_total("some avg10=0.00\n", "some"), None);
        let mut trace = JobWorkerTrace {
            lease_id: Some("tc_probe".into()),
            cgroup_relpath: Some("/user.slice/tinycorgi-tc_probe.scope".into()),
            ..JobWorkerTrace::default()
        };
        assert!(trace.managed_cgroup_path().is_some());
        for wrong in [
            "/non-systemd",
            "/../tinycorgi-tc_probe.scope",
            "/user.slice/tinycorgi-other.scope",
        ] {
            trace.cgroup_relpath = Some(wrong.into());
            assert!(trace.managed_cgroup_path().is_none());
        }
    }

    #[test]
    fn baseline_rotation_covers_every_position_in_three_repeats() {
        let r0 = baseline_rotation_for_repeat(0);
        let r1 = baseline_rotation_for_repeat(1);
        let r2 = baseline_rotation_for_repeat(2);
        assert_eq!(r0[0], Baseline::B2Tinycorgi);
        assert_eq!(r1[2], Baseline::B2Tinycorgi);
        assert_eq!(r2[1], Baseline::B2Tinycorgi);
        assert_eq!(r0[2], Baseline::B0Unmanaged);
        assert_eq!(r1[1], Baseline::B0Unmanaged);
        assert_eq!(r2[0], Baseline::B0Unmanaged);
    }

    #[test]
    fn reads_host_vmstat_swap_and_self_cgroup() {
        let swap = read_vmstat_swap();
        assert!(swap.pswpin < u64::MAX);
        assert!(swap.pswpout < u64::MAX);
        assert!(read_self_cgroup_relpath().is_some());
    }
}
