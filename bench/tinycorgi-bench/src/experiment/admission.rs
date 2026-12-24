//! Linux admission comparison (`C1`): preset one-slot, preset concurrent, and the real
//! fail-closed daemon on a preconfigured shared cgroup slice.
//!
//! Both preset arms spawn the same explicit `-j N` workload directly in scopes of the shared
//! slice (the one-slot arm only serializes command release). The daemon arm goes through
//! `tinycorgi run --no-autostart` against a fresh daemon/database so the admission decision is
//! the real product path. Every accepted job is verified against its applied sysfs limits and
//! ancestor chain before the round is considered eligible.
//!
//! The slice topology, sysfs readers, and scheduler-trace parsing below are shared with the
//! `B-MATCH` mixed-workload follow-up (`super::mixed`); their behavior here is unchanged.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use tinycorgi_core::estimator::MemoryModel;
use tinycorgi_core::platform::{PlatformBackend, current_backend};
use tinycorgi_core::scheduler::HostPressureSample;
use tinycorgi_core::scheduler_trace::{SCHEMA_VERSION, TraceRecord};
use tinycorgi_protocol::{CapabilityLevel, HostConfig, Priority};
use tokio::process::Command;
use tokio::sync::watch;

use super::probe::{GitIoProbeEnv, ProbeTickRecord, summarize_probe_ticks};
use super::telemetry::{
    CLIENT_TRACE_FILE_ENV, ClientJobTrace, JOB_TRACE_FILE_ENV, JobWorkerTrace, PreRunPressure,
    WorkerCgroupStats, read_vmstat_swap, sample_scope, wait_for_clean_settle,
};
use super::{ExperimentMode, FIXTURE_ENV, scenario, spawn_pressure_sampler};
use crate::{
    Baseline, BenchHarness, CriterionOutcome, GateStatus, WorkloadId, create_runner_wrappers,
    probe_lease_grant, start_bench_daemon, stop_bench_daemon, workload_command,
};

/// Isolated fail-closed host policy with the `C1` reservation and managed memory budget.
pub(crate) const C1_HOST_CONFIG_TOML: &str = r#"schema_version = 1

[host]
memory_reserve_mb = 1280
max_managed_memory_pct = 45

[policy]
on_daemon_unavailable = "fail"
"#;

/// `docs/BENCHMARKS_AND_TESTING.md` requires at least 40 successful probe ticks per arm.
pub(super) const MIN_PROBE_TICKS: usize = 40;
/// Scope units this comparison creates, or that the product creates on its behalf.
const SCOPE_PREFIXES: [&str; 2] = ["c1-", "tinycorgi-"];
/// Number of identical workload copies released in every arm.
const JOB_COUNT: usize = 3;
/// Distinct sessions keep the three copies independent agents for the daemon arm.
const JOB_SESSIONS: [&str; JOB_COUNT] = ["c1_copy_a", "c1_copy_b", "c1_copy_c"];
const JOB_LABELS: [&str; JOB_COUNT] = ["copy_a", "copy_b", "copy_c"];
/// The existing `W1` reference linker fixture, invoked through the `cargo` runner wrapper.
const LINKER_JOB_ID: &str = "linker";
const RUNNER: &str = "cargo";
const TARGET_TAG: &str = "g0_w1_linker";
/// Recommended `C1-MATCH` host size for the documented 45% managed pool.
const PREFLIGHT_MEMORY_GIB: u64 = 14;
/// `C1-CRITERIA`: daemon/slot paired probe p95 ratio.
const MAX_DAEMON_SLOT_P95_RATIO: f64 = 0.90;
/// `C1-CRITERIA`: daemon/slot paired makespan ratio.
const MAX_DAEMON_SLOT_MAKESPAN_RATIO: f64 = 1.10;

#[derive(Debug, Args)]
pub(crate) struct CompareAdmissionArgs {
    /// Canonical cgroup v2 path of the preconfigured shared slice.
    #[arg(long)]
    shared_slice: PathBuf,
    /// New directory for `report.json`, per-job logs, lease logs and scheduler traces.
    #[arg(long)]
    out: PathBuf,
    /// Explicit worker count appended to every job (`-j N`).
    #[arg(long, default_value = "4")]
    workers: NonZeroU32,
    /// Number of balanced rounds. Defaults to all six orders.
    #[arg(long)]
    repeat: Option<NonZeroUsize>,
    /// First round number (1-based) for focused re-runs of a missing order.
    #[arg(long, default_value = "1")]
    first_round: NonZeroUsize,
    /// Fixed Git/I/O probe cadence in milliseconds for every arm.
    #[arg(long, default_value = "400")]
    probe_interval_ms: NonZeroU64,
    /// Maximum seconds to wait for PSI and swap to settle before each arm.
    #[arg(long, default_value = "40")]
    settle_secs: NonZeroU64,
    /// Limit from job release to exit; the managed arm includes daemon admission queueing.
    #[arg(long, default_value = "300")]
    timeout_secs: NonZeroU64,
    /// Fixture scale: `reference` keeps 1:1 RAM, `smoke` uses the scaled 1:64 fast fixture.
    #[arg(long, value_enum, default_value_t = ExperimentMode::Reference)]
    mode: ExperimentMode,
    /// Timing/batch divisor for the reference fixture (memory allocations stay 1:1).
    #[arg(long, default_value = "1")]
    time_divisor: NonZeroU64,
    /// Explicit smoke-fixture hold in milliseconds, to keep at least 40 probe ticks.
    #[arg(long)]
    smoke_hold_ms: Option<NonZeroU64>,
    /// Optional explicit path to `tinycorgi` binary (defaults to sibling `tinycorgi`).
    #[arg(long)]
    tinycorgi_bin: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum AdmissionArm {
    PresetConcurrent,
    PresetOneSlot,
    ManagedDaemon,
}

impl AdmissionArm {
    const fn description(self) -> &'static str {
        match self {
            Self::PresetConcurrent => "preset -j N scopes in the shared slice, all copies released",
            Self::PresetOneSlot => "preset -j N scopes in the shared slice, one command slot",
            Self::ManagedDaemon => "tinycorgi run against a fresh fail-closed daemon",
        }
    }

    const fn one_slot(self) -> bool {
        matches!(self, Self::PresetOneSlot)
    }

    const fn managed(self) -> bool {
        matches!(self, Self::ManagedDaemon)
    }
}

/// Six balanced orders: every arm occupies every position once and precedes each other arm once.
const ORDERS: [&[AdmissionArm]; 6] = {
    use AdmissionArm::{ManagedDaemon as D, PresetConcurrent as P, PresetOneSlot as S};
    [
        &[P, S, D],
        &[S, D, P],
        &[D, P, S],
        &[S, P, D],
        &[P, D, S],
        &[D, S, P],
    ]
};

/// Canonical shared slice supplied by the operator, with limits read from the live kernel.
#[derive(Debug, Clone, Serialize)]
pub(super) struct SharedSlice {
    pub(super) path: PathBuf,
    pub(super) name: String,
    pub(super) limits: ScopeLimits,
    pub(super) ancestors: BTreeMap<PathBuf, ScopeLimits>,
}

impl SharedSlice {
    pub(super) fn resolve(raw: &Path) -> anyhow::Result<Self> {
        let path = raw
            .canonicalize()
            .with_context(|| format!("resolve shared slice {}", raw.display()))?;
        ensure!(
            path.starts_with("/sys/fs/cgroup") && path != Path::new("/sys/fs/cgroup"),
            "shared slice must be a cgroup v2 directory below /sys/fs/cgroup"
        );
        ensure!(
            path.is_dir(),
            "shared slice {} is not a directory",
            path.display()
        );
        let name = slice_name_from_path(&path)?;
        let limits = ScopeLimits::read(&path);
        ensure!(
            limits.high.as_deref() == Some("max"),
            "shared slice needs memory.high=max"
        );
        ensure!(
            parse_limit(limits.max.as_deref()).is_some_and(|bytes| bytes != u64::MAX),
            "shared slice needs a finite memory.max (found {:?})",
            limits.max
        );
        ensure!(
            parse_limit(limits.swap_max.as_deref()).is_some_and(|bytes| bytes != u64::MAX),
            "shared slice needs a finite memory.swap.max (found {:?})",
            limits.swap_max
        );
        let events = fs::read_to_string(path.join("cgroup.events"))
            .context("read shared slice population")?;
        ensure!(
            counter(&events, "populated") == Some(0),
            "shared slice already contains processes"
        );
        let ancestors = ancestor_limits(&path);
        for (group, outer) in &ancestors {
            ensure!(
                parse_limit(outer.high.as_deref()) == Some(u64::MAX)
                    && parse_limit(outer.max.as_deref()) >= parse_limit(limits.max.as_deref())
                    && parse_limit(outer.swap_max.as_deref())
                        >= parse_limit(limits.swap_max.as_deref()),
                "outer cgroup {} would change the shared slice's effective memory limits",
                group.display()
            );
        }
        Ok(Self {
            path,
            name,
            limits,
            ancestors,
        })
    }
}

fn slice_name_from_path(path: &Path) -> anyhow::Result<String> {
    let file = path
        .file_name()
        .and_then(OsStr::to_str)
        .context("shared slice path has no UTF-8 file name")?;
    let stem = file
        .strip_suffix(".slice")
        .context("shared slice path must end with `.slice`")?;
    ensure!(
        !stem.is_empty()
            && stem
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_'),
        "shared slice name {file:?} must use ASCII alphanumerics and `_` only, so the product targets the same cgroup"
    );
    ensure!(
        stem.starts_with("tinycorgi"),
        "shared slice name {file:?} must start with `tinycorgi` so the product places scopes in it"
    );
    Ok(format!("{stem}.slice"))
}

/// Applied cgroup limits including CPU weight, read back from sysfs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ScopeLimits {
    pub(super) high: Option<String>,
    pub(super) max: Option<String>,
    pub(super) swap_max: Option<String>,
    pub(super) cpu_weight: Option<String>,
}

impl ScopeLimits {
    pub(super) fn read(group: &Path) -> Self {
        let read = |file| {
            fs::read_to_string(group.join(file))
                .ok()
                .map(|raw| raw.trim().to_owned())
        };
        Self {
            high: read("memory.high"),
            max: read("memory.max"),
            swap_max: read("memory.swap.max"),
            cpu_weight: read("cpu.weight"),
        }
    }
}

pub(super) fn parse_limit(value: Option<&str>) -> Option<u64> {
    match value? {
        "max" => Some(u64::MAX),
        bytes => bytes.parse().ok(),
    }
}

pub(super) fn bytes(mib: u64) -> String {
    mib.saturating_mul(1024 * 1024).to_string()
}

pub(super) fn ancestor_limits(scope: &Path) -> BTreeMap<PathBuf, ScopeLimits> {
    scope
        .ancestors()
        .skip(1)
        .take_while(|path| {
            path.starts_with("/sys/fs/cgroup") && *path != Path::new("/sys/fs/cgroup")
        })
        .map(|path| (path.to_path_buf(), ScopeLimits::read(path)))
        .collect()
}

/// Shared-slice counters sampled around each arm.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(super) struct SharedCounters {
    pub(super) memory_current_mib: Option<u64>,
    pub(super) memory_peak_mib: Option<u64>,
    pub(super) high_events: Option<u64>,
    pub(super) max_events: Option<u64>,
    pub(super) oom_kill_events: Option<u64>,
    pub(super) pgscan_pages: Option<u64>,
    pub(super) pgsteal_pages: Option<u64>,
}

impl SharedCounters {
    pub(super) fn read(group: &Path) -> Self {
        let events = fs::read_to_string(group.join("memory.events")).ok();
        let stat = fs::read_to_string(group.join("memory.stat")).ok();
        let read_mib = |name| {
            fs::read_to_string(group.join(name))
                .ok()?
                .trim()
                .parse::<u64>()
                .ok()
                .map(|raw| raw.div_ceil(1024 * 1024))
        };
        Self {
            memory_current_mib: read_mib("memory.current"),
            memory_peak_mib: read_mib("memory.peak"),
            high_events: events.as_deref().and_then(|raw| counter(raw, "high")),
            max_events: events.as_deref().and_then(|raw| counter(raw, "max")),
            oom_kill_events: events.as_deref().and_then(|raw| counter(raw, "oom_kill")),
            pgscan_pages: stat.as_deref().and_then(|raw| counter(raw, "pgscan")),
            pgsteal_pages: stat.as_deref().and_then(|raw| counter(raw, "pgsteal")),
        }
    }
}

fn counter(raw: &str, name: &str) -> Option<u64> {
    raw.lines().find_map(|line| {
        let (key, value) = line.split_once(' ')?;
        (key == name).then(|| value.trim().parse().ok())?
    })
}

/// Grant the scheduler must derive for an explicit `-j N` cold-start `cargo` job.
#[derive(Debug, Clone, Serialize)]
pub(super) struct PredictedJob {
    pub(super) runner: &'static str,
    pub(super) workers: u32,
    pub(super) reservation_mb: u64,
    pub(super) memory_high_mib: u64,
    pub(super) memory_max_mib: u64,
    pub(super) cpu_weight: u32,
    pub(super) memory_swap_max: &'static str,
    pub(super) memory_reserve_mb: u64,
    pub(super) max_managed_memory_pct: u8,
    pub(super) model: MemoryModel,
}

impl PredictedJob {
    fn derive(cfg: &HostConfig, workers: u32) -> Self {
        Self::derive_for(cfg, RUNNER, Priority::Normal, workers)
    }

    /// Predicts the grant for an explicit worker count on `runner` at `priority`.
    pub(super) fn derive_for(
        cfg: &HostConfig,
        runner: &'static str,
        priority: Priority,
        workers: u32,
    ) -> Self {
        let model = MemoryModel::from_history_or_prior(
            runner,
            &[],
            None,
            cfg.host.default_max_workers,
            cfg.host.unknown_job_mb,
        );
        let reservation_mb = model.estimate_mb(workers);
        let memory_high_mib = (reservation_mb.saturating_mul(120) / 100).max(reservation_mb);
        let memory_max_mib = (reservation_mb.saturating_mul(150) / 100).max(memory_high_mib);
        Self {
            runner,
            workers,
            reservation_mb,
            memory_high_mib,
            memory_max_mib,
            cpu_weight: priority.linux_cpu_weight(),
            memory_swap_max: "max",
            memory_reserve_mb: cfg.host.memory_reserve_mb,
            max_managed_memory_pct: cfg.host.max_managed_memory_pct,
            model,
        }
    }
}

/// Workload plan shared by every arm: same argv, cwd, and fixture bytes.
#[derive(Debug, Clone)]
struct JobPlan {
    spec: crate::WorkloadJobSpec,
    cwd: PathBuf,
    fixture_env: String,
    fixture: serde_json::Value,
}

impl JobPlan {
    fn build(args: &CompareAdmissionArgs) -> anyhow::Result<Self> {
        let scaled = scenario::jobs_with_time_divisor(
            WorkloadId::W1Light,
            args.mode,
            1,
            args.workers.get(),
            args.time_divisor.get(),
        )
        .into_iter()
        .find(|job| job.id == LINKER_JOB_ID)
        .context("W1 linker fixture missing")?;
        let spec = scaled
            .workload
            .context("W1 linker fixture is not a runner workload")?;
        let mut fixture = serde_json::to_value(scaled.fixture)?;
        if let Some(hold) = args.smoke_hold_ms {
            ensure!(
                args.mode == ExperimentMode::Smoke,
                "--smoke-hold-ms requires --mode smoke"
            );
            fixture["hold_ms"] = serde_json::json!(hold.get());
        }
        Ok(Self {
            spec,
            cwd: std::env::current_dir()?,
            fixture_env: serde_json::to_string(&fixture)?,
            fixture,
        })
    }

    fn argv(wrapper: &Path, workers: u32) -> Vec<String> {
        let mut runner_args = vec!["test".to_string(), "-p".to_string(), TARGET_TAG.to_string()];
        crate::append_explicit_worker_flag(RUNNER, workers, &mut runner_args);
        let mut argv = vec![wrapper.display().to_string()];
        argv.extend(runner_args);
        argv
    }
}

struct ArmContext<'a> {
    args: &'a CompareAdmissionArgs,
    slice: &'a SharedSlice,
    predicted: &'a PredictedJob,
    plan: &'a JobPlan,
    wrappers: &'a BTreeMap<&'static str, PathBuf>,
    config_path: &'a Path,
    tinycorgi_exe: &'a Path,
    self_exe: &'a Path,
    out: &'a Path,
    probe: &'a Arc<GitIoProbeEnv>,
    backend: &'a dyn PlatformBackend,
}

struct DaemonFiles {
    dir: PathBuf,
    socket: PathBuf,
    db: PathBuf,
    lease_log: PathBuf,
    trace: PathBuf,
}

#[derive(Debug, Serialize)]
struct JobRecord {
    label: String,
    session: &'static str,
    argv: Vec<String>,
    cwd: PathBuf,
    release_ms: u64,
    start_ms: Option<u64>,
    /// Client spawn to the first observed applied scope. For the daemon arm this includes
    /// admission queueing; `queue_wait_ms` carries the client's own admission measurement.
    setup_ms: Option<u64>,
    finished_ms: u64,
    termination: &'static str,
    exit_code: Option<i32>,
    signal: Option<i32>,
    reaped: bool,
    success: bool,
    error: Option<String>,
    log: PathBuf,
    scope_path: Option<PathBuf>,
    /// Trace-derived scopes rejected because they are not direct children of the shared slice.
    unverified_scopes: Vec<PathBuf>,
    applied_limits: Option<ScopeLimits>,
    ancestor_limits: BTreeMap<PathBuf, ScopeLimits>,
    scope: WorkerCgroupStats,
    worker_trace: Option<JobWorkerTrace>,
    client_trace: Option<ClientJobTrace>,
    queue_wait_ms: Option<u64>,
    exec_ms: Option<u64>,
    lease_id: Option<String>,
    allocated_workers: Option<u32>,
}

#[derive(Debug, Serialize)]
struct LeaseProbeRecord {
    lease_id: Option<String>,
    exit_code: Option<i32>,
    stderr: String,
}

#[derive(Debug, Serialize)]
pub(super) struct GrantRecord {
    pub(super) lease_id: String,
    pub(super) session_id: String,
    pub(super) workers: u32,
    pub(super) reservation_mb: u64,
    pub(super) memory_high_mb: u64,
    pub(super) memory_max_mb: u64,
    pub(super) cpu_weight: u32,
    pub(super) degraded_mode: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct SchedulerAudit {
    pub(super) trace: PathBuf,
    pub(super) steps: usize,
    pub(super) complete: bool,
    pub(super) grants: Vec<GrantRecord>,
    pub(super) errors: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ArmRecord {
    round: usize,
    position: usize,
    arm: AdmissionArm,
    arm_description: &'static str,
    max_concurrent_commands: usize,
    pre_run: PreRunPressure,
    errors: Vec<String>,
    elapsed_ms: Option<u64>,
    successful_makespan_ms: Option<u64>,
    job_failures: usize,
    probe_samples: Option<usize>,
    probe_p95_ms: Option<f64>,
    probe_failed_ticks: Option<u32>,
    probe_ticks: Vec<ProbeTickRecord>,
    min_available_mib: Option<u64>,
    peak_psi_memory_full_avg10: Option<f64>,
    pswpin_delta: Option<u64>,
    pswpout_delta: Option<u64>,
    shared_before: SharedCounters,
    shared_after: SharedCounters,
    leftover_scopes: Vec<String>,
    jobs: Vec<JobRecord>,
    scheduler: Option<SchedulerAudit>,
    lease_log_ids: Vec<String>,
    lease_probe: Option<LeaseProbeRecord>,
}

impl ArmRecord {
    fn new(round: usize, position: usize, arm: AdmissionArm, pre_run: PreRunPressure) -> Self {
        Self {
            round,
            position,
            arm,
            arm_description: arm.description(),
            max_concurrent_commands: if arm.one_slot() { 1 } else { JOB_COUNT },
            pre_run,
            errors: Vec::new(),
            elapsed_ms: None,
            successful_makespan_ms: None,
            job_failures: 0,
            probe_samples: None,
            probe_p95_ms: None,
            probe_failed_ticks: None,
            probe_ticks: Vec::new(),
            min_available_mib: None,
            peak_psi_memory_full_avg10: None,
            pswpin_delta: None,
            pswpout_delta: None,
            shared_before: SharedCounters::default(),
            shared_after: SharedCounters::default(),
            leftover_scopes: Vec::new(),
            jobs: Vec::new(),
            scheduler: None,
            lease_log_ids: Vec::new(),
            lease_probe: None,
        }
    }

    fn has_measurement(&self) -> bool {
        self.pre_run.settled_cleanly
            && self.errors.is_empty()
            && self.probe_p95_ms.is_some()
            && self
                .probe_samples
                .is_some_and(|samples| samples >= MIN_PROBE_TICKS)
    }

    fn eligible(&self) -> bool {
        self.has_measurement() && self.successful_makespan_ms.is_some()
    }
}

struct Prepared {
    backend: Arc<dyn PlatformBackend>,
    slice: SharedSlice,
    host: HostPressureSample,
    predicted: PredictedJob,
    plan: JobPlan,
    tinycorgi_exe: PathBuf,
    tmp: tempfile::TempDir,
    wrappers: BTreeMap<&'static str, PathBuf>,
    config_path: PathBuf,
    self_exe: PathBuf,
    probe: Arc<GitIoProbeEnv>,
}

async fn prepare(args: &CompareAdmissionArgs) -> anyhow::Result<Prepared> {
    let slice = SharedSlice::resolve(&args.shared_slice)?;
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    ensure!(
        backend.probe_capabilities().await.level == CapabilityLevel::L3Contain,
        "the C1 comparison requires Linux L3 scope containment for the daemon arm"
    );
    let host = backend.sample_host_pressure().await?;
    let cfg = HostConfig::from_toml_str(C1_HOST_CONFIG_TOML).context("parse C1 host config")?;
    let predicted = PredictedJob::derive(&cfg, args.workers.get());
    ensure!(
        parse_limit(slice.limits.max.as_deref())
            .is_some_and(|bytes| bytes >= predicted.memory_max_mib.saturating_mul(1024 * 1024)),
        "shared slice memory.max {:?} is tighter than one job's MemoryMax ({} MiB)",
        slice.limits.max,
        predicted.memory_max_mib
    );
    let plan = JobPlan::build(args)?;
    let tinycorgi_exe = crate::resolve_tinycorgi_bin(args.tinycorgi_bin.as_deref())?;
    let out_parent = args
        .out
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(out_parent)?;
    fs::create_dir(&args.out)
        .with_context(|| format!("create new report directory {}", args.out.display()))?;
    let config_path = args.out.join("host_config.toml");
    fs::write(&config_path, C1_HOST_CONFIG_TOML)?;
    let tmp = tempfile::Builder::new()
        .prefix("tinycorgi_c1_")
        .tempdir()
        .context("create C1 tempdir")?;
    let wrappers = create_runner_wrappers(tmp.path())?;
    let self_exe = std::env::current_exe().context("resolve tinycorgi-bench path")?;
    let probe = Arc::new(GitIoProbeEnv::create()?);
    print_preflight(&slice, &host, &predicted);
    Ok(Prepared {
        backend,
        slice,
        host,
        predicted,
        plan,
        tinycorgi_exe,
        tmp,
        wrappers,
        config_path,
        self_exe,
        probe,
    })
}

fn print_preflight(slice: &SharedSlice, host: &HostPressureSample, predicted: &PredictedJob) {
    if host.mem_total_mb / 1024 < PREFLIGHT_MEMORY_GIB {
        eprintln!(
            "[C1] warning: host has {} MiB (below the {} GiB C1-MATCH preflight); \
             use --mode smoke for a plumbing check or a larger host for C1 measurements",
            host.mem_total_mb, PREFLIGHT_MEMORY_GIB
        );
    }
    eprintln!(
        "[C1] shared slice {} (name={}, max={:?}, swap.max={:?}) host={} MiB cores={}",
        slice.path.display(),
        slice.name,
        slice.limits.max,
        slice.limits.swap_max,
        host.mem_total_mb,
        host.logical_cores
    );
    eprintln!(
        "[C1] predicted cargo -j{} grant: reservation={} MiB high={} MiB max={} MiB cpu.weight={} swap.max={}",
        predicted.workers,
        predicted.reservation_mb,
        predicted.memory_high_mib,
        predicted.memory_max_mib,
        predicted.cpu_weight,
        predicted.memory_swap_max
    );
}

pub(crate) async fn run(args: &CompareAdmissionArgs) -> anyhow::Result<()> {
    let prepared = prepare(args).await?;
    let rounds = rounds_for(args)?;
    let ctx = ArmContext {
        args,
        slice: &prepared.slice,
        predicted: &prepared.predicted,
        plan: &prepared.plan,
        wrappers: &prepared.wrappers,
        config_path: &prepared.config_path,
        tinycorgi_exe: &prepared.tinycorgi_exe,
        self_exe: &prepared.self_exe,
        out: &args.out,
        probe: &prepared.probe,
        backend: prepared.backend.as_ref(),
    };
    let (cancel, cancelled) = watch::channel(false);
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let cancel_task = tokio::spawn(async move {
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
        let _ = cancel.send(true);
    });
    let (records, errors) = measure_rounds(&ctx, prepared.tmp.path(), rounds, &cancelled).await;
    cancel_task.abort();
    let interrupted = *cancelled.borrow();
    let report = comparison_report(&ctx, &prepared.host, &records, &errors, interrupted);
    let report_path = args.out.join("report.json");
    serde_json::to_writer_pretty(File::create(&report_path)?, &report)?;
    print_summary(&report, &report_path);
    if let Some(first) = errors.first() {
        anyhow::bail!("C1 comparison recorded harness errors (first: {first})");
    }
    Ok(())
}

async fn measure_rounds(
    ctx: &ArmContext<'_>,
    tmp: &Path,
    rounds: std::ops::Range<usize>,
    cancelled: &watch::Receiver<bool>,
) -> (Vec<ArmRecord>, Vec<String>) {
    let mut records = Vec::new();
    let mut errors = Vec::new();
    'rounds: for round in rounds {
        let order = ORDERS[round % ORDERS.len()];
        for (index, &arm) in order.iter().enumerate() {
            if *cancelled.borrow() {
                break 'rounds;
            }
            let pre_run = wait_for_clean_settle(
                ctx.backend,
                Duration::from_secs(ctx.args.settle_secs.get()),
                true,
            )
            .await;
            let mut record = ArmRecord::new(round + 1, index + 1, arm, pre_run);
            eprintln!(
                "[C1] round {} position {} {arm:?} settled={}",
                round + 1,
                index + 1,
                record.pre_run.settled_cleanly
            );
            if record.pre_run.settled_cleanly {
                let result = if arm.managed() {
                    run_managed_arm(ctx, &mut record, tmp, cancelled).await
                } else {
                    run_preset_arm(ctx, &mut record, cancelled).await
                };
                if let Err(error) = result {
                    record.errors.push(format!("{error:#}"));
                }
            }
            eprintln!(
                "[C1] round {} {arm:?} makespan={:?} failures={} ticks={:?} errors={}",
                round + 1,
                record.successful_makespan_ms,
                record.job_failures,
                record.probe_samples,
                record.errors.len()
            );
            errors.extend(
                record
                    .errors
                    .iter()
                    .map(|error| format!("round {} {arm:?}: {error}", round + 1)),
            );
            let has_leftovers = !record.leftover_scopes.is_empty();
            records.push(record);
            if has_leftovers {
                break 'rounds;
            }
        }
    }
    (records, errors)
}

fn rounds_for(args: &CompareAdmissionArgs) -> anyhow::Result<std::ops::Range<usize>> {
    let start = args.first_round.get() - 1;
    let count = args.repeat.map_or(ORDERS.len(), NonZeroUsize::get);
    Ok(start
        ..start
            .checked_add(count)
            .context("round range exceeds usize")?)
}

async fn run_preset_arm(
    ctx: &ArmContext<'_>,
    record: &mut ArmRecord,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    run_arm_jobs(ctx, record, None, cancelled).await?;
    verify_arm(ctx, record);
    Ok(())
}

async fn run_managed_arm(
    ctx: &ArmContext<'_>,
    record: &mut ArmRecord,
    tmp: &Path,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let files = daemon_files(tmp, ctx.out, record.round);
    fs::create_dir_all(&files.dir)?;
    let harness = BenchHarness {
        tinycorgi_exe: ctx.tinycorgi_exe,
        wrappers: ctx.wrappers,
        sock_path: &files.socket,
        config_path: ctx.config_path,
        db_path: &files.db,
        lease_log_path: &files.lease_log,
        linux_slice: ctx.slice.name.clone(),
        self_exe: ctx.self_exe.to_path_buf(),
    };
    let daemon = start_bench_daemon(&harness, Some(&files.trace)).await?;
    let result = run_arm_jobs(ctx, record, Some(&harness), cancelled).await;
    let probe = probe_lease_grant(&harness).await;
    record.lease_probe = Some(LeaseProbeRecord {
        lease_id: probe.lease_id,
        exit_code: probe.exit_code,
        stderr: probe.stderr,
    });
    record.lease_log_ids = read_lease_log(&files.lease_log);
    stop_bench_daemon(daemon).await;
    result?;
    record.scheduler = Some(audit_scheduler_trace(&files.trace, record));
    verify_arm(ctx, record);
    Ok(())
}

fn daemon_files(tmp: &Path, out: &Path, round: usize) -> DaemonFiles {
    let dir = tmp.join(format!("daemon_r{round}"));
    DaemonFiles {
        socket: dir.join("sock"),
        db: dir.join("history.sqlite"),
        lease_log: out.join(format!("leases_r{round}.log")),
        trace: out.join(format!("scheduler_r{round}.jsonl")),
        dir,
    }
}

fn read_lease_log(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

async fn run_arm_jobs(
    ctx: &ArmContext<'_>,
    record: &mut ArmRecord,
    harness: Option<&BenchHarness<'_>>,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    // Build every command before starting the samplers so a setup error cannot leak tasks or
    // discard slot records that already completed.
    let planned = job_entries(ctx, record)
        .into_iter()
        .map(|job| build_command(ctx, record.arm, &job, harness).map(|command| (job, command)))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let stop = Arc::new(AtomicBool::new(false));
    let pressure = spawn_pressure_sampler(ctx.backend, Arc::clone(&stop)).await?;
    let probe = ctx.probe.spawn_probe(
        Duration::from_millis(ctx.args.probe_interval_ms.get()),
        Arc::clone(&stop),
    );
    let start = tokio::time::Instant::now();
    record.shared_before = SharedCounters::read(&ctx.slice.path);
    let limit = Duration::from_secs(ctx.args.timeout_secs.get());
    let mut collected = Vec::new();
    if record.arm.one_slot() {
        let mut release_ms = 0;
        for (job, command) in planned {
            let finished = execute_job(
                ctx, record.arm, job, command, release_ms, limit, start, cancelled,
            )
            .await;
            release_ms = finished.finished_ms;
            collected.push(finished);
        }
    } else {
        let arm = record.arm;
        let [(job_a, command_a), (job_b, command_b), (job_c, command_c)]: [(JobEntry, Command);
            JOB_COUNT] = planned
            .try_into()
            .map_err(|_| anyhow::anyhow!("expected {JOB_COUNT} concurrent jobs"))?;
        let (a, b, c) = tokio::join!(
            execute_job(ctx, arm, job_a, command_a, 0, limit, start, cancelled),
            execute_job(ctx, arm, job_b, command_b, 0, limit, start, cancelled),
            execute_job(ctx, arm, job_c, command_c, 0, limit, start, cancelled),
        );
        collected.extend([a, b, c]);
    }
    record.elapsed_ms = Some(elapsed_ms(start));
    if collected.len() == JOB_COUNT {
        record.job_failures = collected.iter().filter(|job| !job.success).count();
        if record.job_failures == 0 {
            record.successful_makespan_ms = collected.iter().map(|job| job.finished_ms).max();
        }
    } else {
        record.errors.push(format!(
            "collected {} of {JOB_COUNT} job records",
            collected.len()
        ));
    }
    record.jobs = collected;
    stop.store(true, Ordering::Relaxed);
    let probe_result = probe.await;
    let pressure_result = pressure.await;
    match probe_result {
        Ok(ticks) => {
            let summary = summarize_probe_ticks(&ticks);
            record.probe_ticks = ticks;
            record.probe_samples = Some(summary.samples);
            record.probe_p95_ms = (summary.samples != 0).then_some(summary.p95_ms);
            record.probe_failed_ticks = Some(summary.failed_ticks);
        }
        Err(error) => record.errors.push(format!("probe task failed: {error}")),
    }
    match pressure_result {
        Ok((min_available, _, psi_full)) => {
            record.min_available_mib = Some(min_available);
            record.peak_psi_memory_full_avg10 = Some(psi_full);
        }
        Err(error) => record
            .errors
            .push(format!("pressure sampler failed: {error}")),
    }
    let post_swap = read_vmstat_swap();
    record.pswpin_delta = Some(post_swap.pswpin.saturating_sub(record.pre_run.pswpin));
    record.pswpout_delta = Some(post_swap.pswpout.saturating_sub(record.pre_run.pswpout));
    record.shared_after = SharedCounters::read(&ctx.slice.path);
    verify_scope_cleanup(&ctx.slice.path, record).await;
    Ok(())
}

async fn verify_scope_cleanup(slice: &Path, record: &mut ArmRecord) {
    let remaining = wait_for_scope_cleanup(slice, &SCOPE_PREFIXES, Duration::from_secs(3)).await;
    if remaining.is_empty() {
        return;
    }
    for scope in record
        .jobs
        .iter()
        .filter_map(|job| job.scope_path.as_deref())
    {
        if scope.parent() == Some(slice)
            && let Some(unit) = scope.file_name().and_then(OsStr::to_str)
            && remaining.iter().any(|leftover| leftover == unit)
        {
            stop_unit(unit).await;
        }
    }
    record.leftover_scopes =
        wait_for_scope_cleanup(slice, &SCOPE_PREFIXES, Duration::from_secs(2)).await;
    if !record.leftover_scopes.is_empty() {
        record.errors.push(format!(
            "scopes remain under shared slice: {:?}",
            record.leftover_scopes
        ));
    }
}

struct JobEntry {
    label: &'static str,
    session: &'static str,
    argv: Vec<String>,
    log: PathBuf,
    worker_trace: PathBuf,
    client_trace: PathBuf,
    expected_scope: Option<PathBuf>,
    unit: Option<String>,
}

fn job_entries(ctx: &ArmContext<'_>, record: &ArmRecord) -> Vec<JobEntry> {
    let wrapper = ctx
        .wrappers
        .get(RUNNER)
        .cloned()
        .unwrap_or_else(|| PathBuf::from(RUNNER));
    (0..JOB_COUNT)
        .map(|index| {
            let stem = format!(
                "r{}-p{}-{}-j{}",
                record.round,
                record.position,
                arm_slug(record.arm),
                index + 1
            );
            let unit =
                (!record.arm.managed()).then(|| format!("c1-{}-{stem}.scope", std::process::id()));
            let expected_scope = unit.as_ref().map(|unit| ctx.slice.path.join(unit));
            JobEntry {
                label: JOB_LABELS[index],
                session: JOB_SESSIONS[index],
                argv: JobPlan::argv(&wrapper, ctx.args.workers.get()),
                log: ctx.out.join(format!("{stem}.log")),
                worker_trace: ctx.out.join(format!("{stem}.worker.json")),
                client_trace: ctx.out.join(format!("{stem}.client.json")),
                expected_scope,
                unit,
            }
        })
        .collect()
}

fn arm_slug(arm: AdmissionArm) -> &'static str {
    match arm {
        AdmissionArm::PresetConcurrent => "preset-concurrent",
        AdmissionArm::PresetOneSlot => "preset-one-slot",
        AdmissionArm::ManagedDaemon => "managed-daemon",
    }
}

fn build_command(
    ctx: &ArmContext<'_>,
    arm: AdmissionArm,
    job: &JobEntry,
    harness: Option<&BenchHarness<'_>>,
) -> anyhow::Result<Command> {
    let stdout = File::create(&job.log)?;
    let stderr = stdout.try_clone()?;
    let mut command = if arm.managed() {
        let harness = harness.context("managed arm requires a daemon harness")?;
        let mut spec = ctx.plan.spec;
        spec.session_name = job.session;
        let mut command = workload_command(
            Baseline::B2Tinycorgi,
            spec,
            Some(ctx.args.workers.get()),
            harness,
            Some(harness.lease_log_path),
            None,
        )?;
        command
            .env(JOB_TRACE_FILE_ENV, &job.worker_trace)
            .env(CLIENT_TRACE_FILE_ENV, &job.client_trace);
        command
    } else {
        let mut command = Command::new("systemd-run");
        let unit = job
            .unit
            .as_deref()
            .context("preset job missing unit name")?;
        command
            .args(["--user", "--scope", "--quiet", "--collect"])
            .arg(format!("--unit={unit}"))
            .arg(format!("--slice={}", ctx.slice.name))
            .arg(format!(
                "--property=MemoryHigh={}M",
                ctx.predicted.memory_high_mib
            ))
            .arg(format!(
                "--property=MemoryMax={}M",
                ctx.predicted.memory_max_mib
            ))
            .arg(format!("--property=CPUWeight={}", ctx.predicted.cpu_weight))
            .arg("--property=MemoryAccounting=yes")
            .arg("--description=tinycorgi-c1 preset arm")
            .arg("--")
            .arg(&job.argv[0])
            .args(&job.argv[1..])
            .env(JOB_TRACE_FILE_ENV, &job.worker_trace)
            .env(FIXTURE_ENV, &ctx.plan.fixture_env);
        command
    };
    command
        .current_dir(&ctx.plan.cwd)
        .env(FIXTURE_ENV, &ctx.plan.fixture_env)
        .env_remove("TINYCORGI_LEASE")
        .stdin(std::process::Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .kill_on_drop(true);
    if !arm.managed() {
        command.env_remove(CLIENT_TRACE_FILE_ENV);
    }
    #[cfg(target_os = "linux")]
    command.process_group(0);
    Ok(command)
}

async fn execute_job(
    ctx: &ArmContext<'_>,
    arm: AdmissionArm,
    job: JobEntry,
    mut command: Command,
    release_ms: u64,
    limit: Duration,
    start: tokio::time::Instant,
    cancelled: &watch::Receiver<bool>,
) -> JobRecord {
    let release_at = start + Duration::from_millis(release_ms);
    tokio::time::sleep_until(release_at).await;
    let mut record = JobRecord {
        label: job.label.to_string(),
        session: job.session,
        argv: job.argv.clone(),
        cwd: ctx.plan.cwd.clone(),
        release_ms,
        start_ms: None,
        setup_ms: None,
        finished_ms: elapsed_ms(start),
        termination: "not_started",
        exit_code: None,
        signal: None,
        reaped: false,
        success: false,
        error: None,
        log: job.log.clone(),
        scope_path: None,
        unverified_scopes: Vec::new(),
        applied_limits: None,
        ancestor_limits: BTreeMap::new(),
        scope: WorkerCgroupStats::default(),
        worker_trace: None,
        client_trace: None,
        queue_wait_ms: None,
        exec_ms: None,
        lease_id: None,
        allocated_workers: None,
    };
    if *cancelled.borrow() {
        record.termination = "interrupted";
        record.error = Some("comparison interrupted before launch".into());
        return record;
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            record.termination = "spawn_error";
            record.error = Some(error.to_string());
            record.finished_ms = elapsed_ms(start);
            return record;
        }
    };
    record.start_ms = Some(elapsed_ms(start));
    let observed = observe_scope(&job, &mut child, limit, cancelled, &ctx.slice.path).await;
    record.setup_ms = observed.setup_ms;
    record.scope_path = observed.scope.path.clone();
    record.unverified_scopes = observed.unverified_scopes;
    record.applied_limits = observed.scope.limits.clone();
    record.ancestor_limits.clone_from(&observed.scope.ancestors);
    record.scope = observed.scope.stats.clone();
    record.termination = observed.termination;
    record.exit_code = observed.exit_code;
    record.signal = observed.signal;
    record.reaped = observed.reaped;
    record.error = observed.error;
    record.success = observed.termination == "exited" && observed.exit_code == Some(0);
    record.finished_ms = elapsed_ms(start);
    record.worker_trace = read_trace_retry::<JobWorkerTrace>(&job.worker_trace, 10).await;
    if arm.managed() {
        record.client_trace = read_trace_retry::<ClientJobTrace>(&job.client_trace, 10).await;
        record.queue_wait_ms = record
            .client_trace
            .as_ref()
            .and_then(ClientJobTrace::queue_wait_ms);
        record.exec_ms = record
            .client_trace
            .as_ref()
            .and_then(ClientJobTrace::exec_ms);
        record.lease_id = record
            .client_trace
            .as_ref()
            .map(|trace| trace.lease_id.clone())
            .filter(|lease| !lease.is_empty())
            .or_else(|| {
                record
                    .worker_trace
                    .as_ref()
                    .and_then(|trace| trace.lease_id.clone())
            });
        record.allocated_workers = record
            .client_trace
            .as_ref()
            .filter(|trace| trace.allocated_workers > 0)
            .map(|trace| trace.allocated_workers)
            .or_else(|| {
                record
                    .worker_trace
                    .as_ref()
                    .map(|trace| trace.allocated_workers)
            });
    } else if let Some(trace) = &record.worker_trace {
        record.exec_ms = trace.exec_ms;
        record.allocated_workers = Some(trace.allocated_workers);
    }
    record
}

struct ObservedScope {
    scope: ScopeObservation,
    unverified_scopes: Vec<PathBuf>,
    setup_ms: Option<u64>,
    termination: &'static str,
    exit_code: Option<i32>,
    signal: Option<i32>,
    reaped: bool,
    error: Option<String>,
}

#[derive(Debug, Default)]
struct ScopeObservation {
    path: Option<PathBuf>,
    limits: Option<ScopeLimits>,
    ancestors: BTreeMap<PathBuf, ScopeLimits>,
    stats: WorkerCgroupStats,
}

impl ScopeObservation {
    fn observe(&mut self, path: &Path) {
        if !path.is_dir() {
            return;
        }
        if self.limits.is_none() {
            let limits = ScopeLimits::read(path);
            if limits.max.is_some() {
                self.limits = Some(limits);
            }
        }
        if self.ancestors.is_empty() {
            let ancestors = ancestor_limits(path);
            if ancestors.values().any(|limits| limits.max.is_some()) {
                self.ancestors = ancestors;
            }
        }
        if let Some(sample) = sample_scope(path) {
            self.stats.merge(&sample);
        }
        self.path = Some(path.to_path_buf());
    }
}

async fn observe_scope(
    job: &JobEntry,
    child: &mut tokio::process::Child,
    limit: Duration,
    cancelled: &watch::Receiver<bool>,
    slice: &Path,
) -> ObservedScope {
    let launched = tokio::time::Instant::now();
    let mut observation = ScopeObservation::default();
    let mut unverified_scopes = Vec::new();
    let mut setup_ms = None;
    let mut resolved: Option<PathBuf> = job.expected_scope.clone();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep_until(launched + limit);
    tokio::pin!(deadline);
    let mut cancelled = cancelled.clone();
    let cancellation = async {
        let _ = cancelled.changed().await;
    };
    tokio::pin!(cancellation);
    let (mut termination, waited, mut error) = loop {
        if resolved.is_none()
            && let Some(path) = read_trace::<JobWorkerTrace>(&job.worker_trace)
                .and_then(|trace| trace.managed_cgroup_path())
        {
            if is_dedicated_scope(&path, slice) {
                resolved = Some(path);
            } else if !unverified_scopes.contains(&path) {
                unverified_scopes.push(path);
            }
        }
        if let Some(path) = resolved.as_deref() {
            let before = observation.limits.is_some();
            observation.observe(path);
            if !before && observation.limits.is_some() && setup_ms.is_none() {
                setup_ms = Some(u64::try_from(launched.elapsed().as_millis()).unwrap_or(u64::MAX));
            }
        }
        tokio::select! {
            status = child.wait() => break ("exited", Some(status), None),
            () = &mut deadline => {
                break ("timeout", None, Some(format!("command timed out after {limit:?}")));
            }
            () = &mut cancellation => {
                break ("interrupted", None, Some("comparison interrupted".into()));
            }
            _ = tick.tick() => {}
        }
    };
    let status = if let Some(status) = waited {
        status
    } else {
        stop_scope(resolved.as_deref(), job.unit.as_deref(), slice).await;
        crate::terminate_benchmark_job(child).await
    };
    let (exit_code, signal, reaped) = match status {
        Ok(status) => (status.code(), status.signal(), true),
        Err(wait_error) => {
            if termination == "exited" {
                termination = "wait_error";
            }
            error = Some(match error {
                Some(reason) => format!("{reason}. Waiting for child failed: {wait_error}"),
                None => wait_error.to_string(),
            });
            (None, None, false)
        }
    };
    if let Some(path) = resolved.as_deref() {
        observation.observe(path);
    }
    ObservedScope {
        scope: observation,
        unverified_scopes,
        setup_ms,
        termination,
        exit_code,
        signal,
        reaped,
        error,
    }
}

/// A scope may only be killed when the kernel path is a direct child of the dedicated slice.
pub(super) fn is_dedicated_scope(scope: &Path, slice: &Path) -> bool {
    scope.parent() == Some(slice)
}

pub(super) async fn stop_scope(scope: Option<&Path>, unit: Option<&str>, slice: &Path) {
    if let Some(unit) = unit {
        stop_unit(unit).await;
    }
    if let Some(path) = scope
        && is_dedicated_scope(path, slice)
        && path.join("cgroup.kill").is_file()
    {
        let _ = fs::write(path.join("cgroup.kill"), "1");
    }
}

pub(super) async fn stop_unit(unit: &str) {
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        Command::new("systemctl")
            .args(["--user", "stop", unit])
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status(),
    )
    .await;
}

pub(super) async fn read_trace_retry<T: serde::de::DeserializeOwned>(
    path: &Path,
    attempts: usize,
) -> Option<T> {
    for _ in 0..attempts {
        if let Some(trace) = read_trace(path) {
            return Some(trace);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
}

pub(super) fn read_trace<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

pub(super) async fn wait_for_scope_cleanup(
    slice: &Path,
    prefixes: &[&str],
    limit: Duration,
) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let leftovers = leftover_scopes(slice, prefixes);
        if leftovers.is_empty() || tokio::time::Instant::now() >= deadline {
            return leftovers;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(super) fn leftover_scopes(slice: &Path, prefixes: &[&str]) -> Vec<String> {
    let Ok(entries) = fs::read_dir(slice) else {
        return Vec::new();
    };
    let mut leftovers: Vec<String> = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            let ours = prefixes.iter().any(|prefix| name.starts_with(prefix));
            let scope = Path::new(&name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("scope"));
            (ours && scope).then_some(name)
        })
        .collect();
    leftovers.sort();
    leftovers
}

/// Parses the scheduler trace into raw grant records without judging any arm's jobs.
pub(super) fn read_scheduler_trace(path: &Path) -> SchedulerAudit {
    let mut audit = SchedulerAudit {
        trace: path.to_path_buf(),
        steps: 0,
        complete: false,
        grants: Vec::new(),
        errors: Vec::new(),
    };
    let Ok(raw) = fs::read_to_string(path) else {
        audit
            .errors
            .push(format!("missing scheduler trace {}", path.display()));
        return audit;
    };
    for (index, line) in raw.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<TraceRecord>(line) {
            Ok(TraceRecord::Header(header)) => {
                if header.schema_version != SCHEMA_VERSION {
                    audit
                        .errors
                        .push(format!("unexpected trace schema {}", header.schema_version));
                }
            }
            Ok(TraceRecord::Step(step)) => {
                audit.steps += 1;
                for decision in step.decisions {
                    if let tinycorgi_core::scheduler::ScheduleDecision::Grant {
                        lease_id,
                        session_id,
                        workers,
                        reservation_mb,
                        memory_high_mb,
                        memory_max_mb,
                        cpu_weight,
                        degraded_mode,
                        ..
                    } = decision
                    {
                        audit.grants.push(GrantRecord {
                            lease_id: lease_id.as_str().to_string(),
                            session_id: session_id.to_string(),
                            workers,
                            reservation_mb,
                            memory_high_mb: memory_high_mb.unwrap_or(0),
                            memory_max_mb: memory_max_mb.unwrap_or(0),
                            cpu_weight,
                            degraded_mode,
                        });
                    }
                }
            }
            Ok(TraceRecord::End { steps }) => {
                audit.complete = steps == audit.steps;
                if !audit.complete {
                    audit.errors.push(format!(
                        "trace end marker counts {steps} steps, read {}",
                        audit.steps
                    ));
                }
            }
            Ok(TraceRecord::Truncated { steps }) => {
                audit
                    .errors
                    .push(format!("scheduler trace truncated after {steps} steps"));
            }
            Err(error) => audit
                .errors
                .push(format!("trace line {}: {error}", index + 1)),
        }
    }
    if !audit.complete {
        audit
            .errors
            .push("scheduler trace has no valid end marker".into());
    }
    audit
}

fn audit_scheduler_trace(path: &Path, record: &ArmRecord) -> SchedulerAudit {
    let mut audit = read_scheduler_trace(path);
    for job in &record.jobs {
        let Some(lease) = job.lease_id.as_deref() else {
            audit
                .errors
                .push(format!("{} has no managed lease id", job.label));
            continue;
        };
        if !audit.grants.iter().any(|grant| grant.lease_id == lease) {
            audit.errors.push(format!(
                "lease {lease} of {} is absent from the trace",
                job.label
            ));
        }
    }
    audit
}

/// Every ancestor limit of the shared slice plus the slice itself, as read at preflight.
pub(super) fn scope_topology(slice: &SharedSlice) -> BTreeMap<PathBuf, ScopeLimits> {
    let mut topology = slice.ancestors.clone();
    topology.insert(slice.path.clone(), slice.limits.clone());
    topology
}

fn verify_arm(ctx: &ArmContext<'_>, record: &mut ArmRecord) {
    let expected_ancestors = scope_topology(ctx.slice);
    let expected_high = bytes(ctx.predicted.memory_high_mib);
    let expected_max = bytes(ctx.predicted.memory_max_mib);
    let expected_weight = ctx.predicted.cpu_weight.to_string();
    let mut errors = Vec::new();
    for job in &record.jobs {
        let label = &job.label;
        if job.start_ms.is_some() && !job.reaped {
            errors.push(format!("{label}: launched child was not confirmed reaped"));
        }
        match (&job.applied_limits, &job.scope_path) {
            (Some(limits), Some(scope)) => {
                if limits.high.as_deref() != Some(expected_high.as_str()) {
                    errors.push(format!(
                        "{label}: memory.high {:?} != {expected_high}",
                        limits.high
                    ));
                }
                if limits.max.as_deref() != Some(expected_max.as_str()) {
                    errors.push(format!(
                        "{label}: memory.max {:?} != {expected_max}",
                        limits.max
                    ));
                }
                if limits.swap_max.as_deref() != Some(ctx.predicted.memory_swap_max) {
                    errors.push(format!(
                        "{label}: memory.swap.max {:?} != {}",
                        limits.swap_max, ctx.predicted.memory_swap_max
                    ));
                }
                if limits.cpu_weight.as_deref() != Some(expected_weight.as_str()) {
                    errors.push(format!(
                        "{label}: cpu.weight {:?} != {expected_weight}",
                        limits.cpu_weight
                    ));
                }
                if job.scope_path.as_deref().and_then(Path::parent)
                    != Some(ctx.slice.path.as_path())
                {
                    errors.push(format!(
                        "{label}: scope {} is not a direct child of {}",
                        scope.display(),
                        ctx.slice.path.display()
                    ));
                }
                if job.ancestor_limits != expected_ancestors {
                    errors.push(format!(
                        "{label}: ancestor limits differ from shared slice preflight"
                    ));
                }
            }
            (None, _) => errors.push(format!("{label}: no applied sysfs limits were observed")),
            (_, None) => errors.push(format!("{label}: no scope path was observed")),
        }
        for rejected in &job.unverified_scopes {
            errors.push(format!(
                "{label}: managed scope {} is outside the dedicated slice; not sampled or killed",
                rejected.display()
            ));
        }
        if job
            .worker_trace
            .as_ref()
            .map(|trace| trace.allocated_workers)
            != Some(ctx.predicted.workers)
        {
            errors.push(format!(
                "{label}: worker trace does not confirm {} workers",
                ctx.predicted.workers
            ));
        }
        if record.arm.managed() {
            verify_managed_job(ctx, job, &mut errors);
        } else {
            verify_preset_job(job, &mut errors);
        }
    }
    if record.arm.managed() {
        verify_managed_arm(ctx, record, &mut errors);
    }
    record.errors.extend(errors);
}

fn verify_preset_job(job: &JobRecord, errors: &mut Vec<String>) {
    let label = &job.label;
    let Some(expected) = job
        .scope_path
        .as_deref()
        .and_then(|path| path.strip_prefix("/sys/fs/cgroup").ok())
    else {
        return;
    };
    match job
        .worker_trace
        .as_ref()
        .and_then(|trace| trace.cgroup_relpath.as_deref())
    {
        Some(observed)
            if Path::new(observed)
                .strip_prefix("/")
                .unwrap_or(Path::new(observed))
                == expected => {}
        Some(observed) => errors.push(format!(
            "{label}: worker cgroup {observed:?} != preset scope {:?}",
            expected.display().to_string()
        )),
        None => errors.push(format!("{label}: worker trace has no cgroup relpath")),
    }
    if job
        .worker_trace
        .as_ref()
        .is_some_and(|trace| trace.lease_id.is_some())
    {
        errors.push(format!(
            "{label}: preset job unexpectedly inherited a lease"
        ));
    }
}

fn verify_managed_job(ctx: &ArmContext<'_>, job: &JobRecord, errors: &mut Vec<String>) {
    let label = &job.label;
    let client_lease = job
        .client_trace
        .as_ref()
        .map(|trace| trace.lease_id.as_str());
    let worker_lease = job
        .worker_trace
        .as_ref()
        .and_then(|trace| trace.lease_id.as_deref());
    match (client_lease, worker_lease) {
        (Some(client), Some(worker)) if client == worker && !client.is_empty() => {}
        _ => errors.push(format!(
            "{label}: managed lease provenance mismatch (client={client_lease:?}, worker={worker_lease:?})"
        )),
    }
    if job.allocated_workers != Some(ctx.predicted.workers) {
        errors.push(format!(
            "{label}: allocated workers {:?} != {}",
            job.allocated_workers, ctx.predicted.workers
        ));
    }
    if let Some(trace) = job.client_trace.as_ref()
        && trace.grant_ms.is_none()
    {
        errors.push(format!("{label}: client trace recorded no grant"));
    }
    if let Some(trace) = job.worker_trace.as_ref()
        && trace.managed_cgroup_path().as_deref() != job.scope_path.as_deref()
    {
        errors.push(format!(
            "{label}: worker scope {:?} != applied scope {:?}",
            trace.managed_cgroup_path(),
            job.scope_path
        ));
    }
}

fn verify_managed_arm(ctx: &ArmContext<'_>, record: &ArmRecord, errors: &mut Vec<String>) {
    let Some(audit) = record.scheduler.as_ref() else {
        errors.push("managed arm has no scheduler audit".into());
        return;
    };
    errors.extend(
        audit
            .errors
            .iter()
            .map(|error| format!("scheduler: {error}")),
    );
    if record.lease_log_ids.len() != JOB_COUNT {
        errors.push(format!(
            "lease log has {} records for {JOB_COUNT} managed jobs",
            record.lease_log_ids.len()
        ));
    }
    let distinct: BTreeSet<&str> = record.lease_log_ids.iter().map(String::as_str).collect();
    if distinct.len() != record.lease_log_ids.len() {
        errors.push("lease log records duplicate lease ids".into());
    }
    for job in &record.jobs {
        let Some(lease) = job.lease_id.as_deref() else {
            continue;
        };
        if !record.lease_log_ids.iter().any(|logged| logged == lease) {
            errors.push(format!(
                "{}: lease {lease} missing from lease log",
                job.label
            ));
        }
        let Some(grant) = audit.grants.iter().find(|grant| grant.lease_id == lease) else {
            errors.push(format!(
                "{}: lease {lease} missing from scheduler trace",
                job.label
            ));
            continue;
        };
        if grant.workers != ctx.predicted.workers {
            errors.push(format!(
                "{}: grant workers {} != {}",
                job.label, grant.workers, ctx.predicted.workers
            ));
        }
        if grant.reservation_mb != ctx.predicted.reservation_mb {
            errors.push(format!(
                "{}: grant reservation {} != {}",
                job.label, grant.reservation_mb, ctx.predicted.reservation_mb
            ));
        }
        if grant.memory_high_mb != ctx.predicted.memory_high_mib
            || grant.memory_max_mb != ctx.predicted.memory_max_mib
            || grant.cpu_weight != ctx.predicted.cpu_weight
        {
            errors.push(format!(
                "{}: grant limits ({}/{}/{}) != predicted ({}/{}/{})",
                job.label,
                grant.memory_high_mb,
                grant.memory_max_mb,
                grant.cpu_weight,
                ctx.predicted.memory_high_mib,
                ctx.predicted.memory_max_mib,
                ctx.predicted.cpu_weight
            ));
        }
        if grant.degraded_mode {
            errors.push(format!(
                "{}: lease {lease} was granted in degraded mode",
                job.label
            ));
        }
    }
    match record.lease_probe.as_ref() {
        Some(probe) if probe.lease_id.is_some() && probe.exit_code == Some(0) => {}
        Some(probe) => errors.push(format!(
            "lease probe failed (exit={:?}, stderr={})",
            probe.exit_code, probe.stderr
        )),
        None => errors.push("managed arm ran no lease probe".into()),
    }
}

fn elapsed_ms(start: tokio::time::Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[derive(Debug, Serialize)]
struct RoundComparison {
    round: usize,
    order_position: BTreeMap<&'static str, usize>,
    one_slot_probe_p95_ms: f64,
    managed_probe_p95_ms: f64,
    probe_p95_ratio: f64,
    one_slot_makespan_ms: u64,
    managed_makespan_ms: u64,
    makespan_ratio: f64,
    one_slot_failures: usize,
    managed_failures: usize,
}

fn evaluate_criteria(
    records: &[ArmRecord],
    comparisons: &[RoundComparison],
    attempted_rounds: usize,
) -> Vec<CriterionOutcome> {
    let median_p95_ratio = comparisons
        .iter()
        .map(|comparison| comparison.probe_p95_ratio)
        .collect::<Vec<_>>();
    let median_makespan_ratio = comparisons
        .iter()
        .map(|comparison| comparison.makespan_ratio)
        .collect::<Vec<_>>();
    let median_probe = median_f64(&median_p95_ratio);
    let median_makespan = median_f64(&median_makespan_ratio);
    let one_slot_failures: usize = records
        .iter()
        .filter(|record| record.arm == AdmissionArm::PresetOneSlot)
        .map(|record| record.job_failures)
        .sum();
    let managed_failures: usize = records
        .iter()
        .filter(|record| record.arm == AdmissionArm::ManagedDaemon)
        .map(|record| record.job_failures)
        .sum();
    let criteria = vec![
        ratio_criterion(
            "c1_probe_p95",
            "median paired daemon/slot probe p95 <= 0.90",
            median_probe,
            MAX_DAEMON_SLOT_P95_RATIO,
            comparisons.len(),
            attempted_rounds,
            |value| format!("{value:.3}"),
        ),
        ratio_criterion(
            "c1_makespan",
            "median paired daemon/slot makespan <= 1.10",
            median_makespan,
            MAX_DAEMON_SLOT_MAKESPAN_RATIO,
            comparisons.len(),
            attempted_rounds,
            |value| format!("{value:.3}"),
        ),
        CriterionOutcome {
            id: "c1_additional_failures",
            requirement: "daemon arm adds no job failures over the one-slot arm",
            measurement: format!("daemon={managed_failures} one_slot={one_slot_failures}"),
            status: if records.is_empty() {
                GateStatus::Incomplete
            } else if managed_failures <= one_slot_failures {
                GateStatus::Pass
            } else {
                GateStatus::Fail
            },
        },
    ];
    criteria
}

fn reference_contract_ok(
    args: &CompareAdmissionArgs,
    host: &HostPressureSample,
    limits: &ScopeLimits,
) -> bool {
    args.mode == ExperimentMode::Reference
        && args.time_divisor.get() == 1
        && args.workers.get() == 4
        && args.probe_interval_ms.get() == 400
        && host.mem_total_mb >= PREFLIGHT_MEMORY_GIB * 1024
        && host.logical_cores >= 4
        && limits.high.as_deref() == Some("max")
        && limits.max.as_deref() == Some("10066329600")
        && limits.swap_max.as_deref() == Some("2147483648")
}

fn matching_rounds(records: &[ArmRecord], matches: impl Fn(&ArmRecord) -> bool) -> Vec<usize> {
    records
        .as_chunks::<JOB_COUNT>()
        .0
        .iter()
        .filter(|round| round.iter().all(&matches))
        .map(|round| round[0].round)
        .collect()
}

fn comparison_report(
    ctx: &ArmContext<'_>,
    host: &HostPressureSample,
    records: &[ArmRecord],
    errors: &[String],
    interrupted: bool,
) -> serde_json::Value {
    let eligible_rounds = matching_rounds(records, ArmRecord::eligible);
    let covered_rounds = matching_rounds(records, ArmRecord::has_measurement);
    let all_orders_measured = (0..ORDERS.len()).all(|order| {
        covered_rounds
            .iter()
            .any(|round| (round - 1) % ORDERS.len() == order)
    });
    let attempted_rounds = matching_rounds(records, |record| record.pre_run.settled_cleanly);
    let comparisons = paired_comparisons(records);
    let paired: BTreeSet<usize> = comparisons
        .iter()
        .map(|comparison| comparison.round)
        .collect();
    let unpaired_rounds = attempted_rounds
        .iter()
        .copied()
        .filter(|round| !paired.contains(round))
        .collect::<Vec<_>>();
    let reference_contract_met = reference_contract_ok(ctx.args, host, &ctx.slice.limits);
    let criteria = evaluate_criteria(records, &comparisons, attempted_rounds.len());
    let criteria_passed = criteria
        .iter()
        .all(|criterion| criterion.status == GateStatus::Pass);
    let pool_mib = host
        .mem_total_mb
        .saturating_mul(u64::from(ctx.predicted.max_managed_memory_pct))
        / 100;
    serde_json::json!({
        "schema_version": 1,
        "experiment": "c1_admission",
        "host": {
            "memory_total_mib": host.mem_total_mb,
            "memory_total_gib": host.mem_total_mb / 1024,
            "memory_available_mib": host.mem_available_mb,
            "logical_cores": host.logical_cores,
            "preflight_memory_gib": PREFLIGHT_MEMORY_GIB,
            "preflight_ok": host.mem_total_mb / 1024 >= PREFLIGHT_MEMORY_GIB,
            "memory_reserve_mib": ctx.predicted.memory_reserve_mb,
            "max_managed_memory_pct": ctx.predicted.max_managed_memory_pct,
            "managed_pool_mib": pool_mib,
            "managed_workers_that_fit": (ctx.predicted.reservation_mb > 0)
                .then(|| pool_mib / ctx.predicted.reservation_mb),
        },
        "host_config_toml": C1_HOST_CONFIG_TOML,
        "shared_slice": ctx.slice,
        "predicted_grant": ctx.predicted,
        "job": {
            "runner": RUNNER,
            "target_tag": TARGET_TAG,
            "argv": JobPlan::argv(
                &ctx.wrappers.get(RUNNER).cloned().unwrap_or_else(|| PathBuf::from(RUNNER)),
                ctx.args.workers.get()
            ),
            "cwd": ctx.plan.cwd,
            "fixture": ctx.plan.fixture,
            "sessions": JOB_SESSIONS,
            "release_policy": "concurrent arms release all copies at t=0; the one-slot arm releases the next copy when the previous exits",
        },
        "mode": ctx.args.mode,
        "time_divisor": ctx.args.time_divisor,
        "smoke_hold_ms": ctx.args.smoke_hold_ms,
        "workers": ctx.args.workers,
        "orders": ORDERS,
        "first_round": ctx.args.first_round,
        "requested_rounds": ctx.args.repeat.map_or(ORDERS.len(), NonZeroUsize::get),
        "probe_interval_ms": ctx.args.probe_interval_ms,
        "min_probe_ticks": MIN_PROBE_TICKS,
        "settle_secs": ctx.args.settle_secs,
        "timeout_secs": ctx.args.timeout_secs,
        "eligible_rounds": eligible_rounds,
        "covered_rounds": covered_rounds,
        "attempted_rounds": attempted_rounds,
        "paired_rounds": comparisons.len(),
        "unpaired_rounds": unpaired_rounds,
        "all_orders_measured": all_orders_measured,
        "interrupted": interrupted,
        "errors": errors,
        "comparisons": comparisons,
        "criteria": criteria,
        "reference_contract_met": reference_contract_met,
        "comparison_complete": reference_contract_met && all_orders_measured && errors.is_empty() && !interrupted,
        "criteria_passed": criteria_passed,
        "arms": records,
    })
}

fn ratio_criterion(
    id: &'static str,
    requirement: &'static str,
    median: Option<f64>,
    limit: f64,
    paired_rounds: usize,
    attempted_rounds: usize,
    format: impl Fn(f64) -> String,
) -> CriterionOutcome {
    let (status, measurement) = match median {
        // A failed or timed-out arm leaves no paired ratio for that round. Never let the
        // remaining rounds stand in for the missing observation.
        Some(_) if paired_rounds < attempted_rounds => (
            GateStatus::Incomplete,
            format!(
                "only {paired_rounds} of {attempted_rounds} attempted rounds paired; unpaired rounds stay in arms"
            ),
        ),
        Some(value) if paired_rounds > 0 => (
            if value <= limit {
                GateStatus::Pass
            } else {
                GateStatus::Fail
            },
            format!(
                "median={} over {paired_rounds} paired of {attempted_rounds} attempted rounds (limit {limit})",
                format(value)
            ),
        ),
        _ => (
            GateStatus::Incomplete,
            format!("no paired rounds across {attempted_rounds} attempted rounds"),
        ),
    };
    CriterionOutcome {
        id,
        requirement,
        measurement,
        status,
    }
}

/// Arithmetic median: the mean of the two middle values for an even sample count.
fn median_f64(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let middle = sorted.len() / 2;
    Some(if sorted.len().is_multiple_of(2) {
        f64::midpoint(sorted[middle - 1], sorted[middle])
    } else {
        sorted[middle]
    })
}

fn paired_comparisons(records: &[ArmRecord]) -> Vec<RoundComparison> {
    let mut comparisons = Vec::new();
    for round in records.as_chunks::<JOB_COUNT>().0 {
        let Some(one_slot) = round
            .iter()
            .find(|record| record.arm == AdmissionArm::PresetOneSlot && record.eligible())
        else {
            continue;
        };
        let Some(managed) = round
            .iter()
            .find(|record| record.arm == AdmissionArm::ManagedDaemon && record.eligible())
        else {
            continue;
        };
        let (Some(slot_p95), Some(managed_p95), Some(slot_makespan), Some(managed_makespan)) = (
            one_slot.probe_p95_ms,
            managed.probe_p95_ms,
            one_slot.successful_makespan_ms,
            managed.successful_makespan_ms,
        ) else {
            continue;
        };
        if slot_p95 <= 0.0 {
            continue;
        }
        comparisons.push(RoundComparison {
            round: one_slot.round,
            order_position: round
                .iter()
                .map(|record| (arm_slug(record.arm), record.position))
                .collect(),
            one_slot_probe_p95_ms: slot_p95,
            managed_probe_p95_ms: managed_p95,
            probe_p95_ratio: managed_p95 / slot_p95,
            one_slot_makespan_ms: slot_makespan,
            managed_makespan_ms: managed_makespan,
            makespan_ratio: f64_from_u64(managed_makespan) / f64_from_u64(slot_makespan),
            one_slot_failures: one_slot.job_failures,
            managed_failures: managed.job_failures,
        });
    }
    comparisons
}

#[allow(clippy::cast_precision_loss)]
fn f64_from_u64(value: u64) -> f64 {
    value as f64
}

fn print_summary(report: &serde_json::Value, path: &Path) {
    println!(
        "\nC1 admission comparison: {} (coverage_complete={}, criteria_passed={}, eligible_rounds={}, all_orders={})",
        path.display(),
        report["comparison_complete"],
        report["criteria_passed"],
        report["eligible_rounds"],
        report["all_orders_measured"]
    );
    println!(
        "{:<20} {:>8} {:>12} {:>12} {:>10} {:>10}",
        "Arm", "Round", "Makespan", "ProbeP95", "Failures", "Errors"
    );
    if let Some(arms) = report["arms"].as_array() {
        for arm in arms {
            println!(
                "{:<20} {:>8} {:>12} {:>12} {:>10} {:>10}",
                arm["arm"].as_str().unwrap_or("-"),
                arm["round"],
                arm["successful_makespan_ms"],
                arm["probe_p95_ms"],
                arm["job_failures"],
                arm["errors"].as_array().map_or(0, Vec::len),
            );
        }
    }
    for comparison in report["comparisons"].as_array().into_iter().flatten() {
        println!(
            "  round {}: p95 daemon/slot={:.3}, makespan daemon/slot={:.3}",
            comparison["round"],
            comparison["probe_p95_ratio"].as_f64().unwrap_or_default(),
            comparison["makespan_ratio"].as_f64().unwrap_or_default()
        );
    }
    for criterion in report["criteria"].as_array().into_iter().flatten() {
        println!(
            "  [{:?}] {} — {}",
            criterion["status"], criterion["requirement"], criterion["measurement"]
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn six_orders_balance_positions_and_successors() {
        assert_eq!(
            ORDERS
                .into_iter()
                .map(<[AdmissionArm]>::to_vec)
                .collect::<BTreeSet<_>>()
                .len(),
            6
        );
        for position in 0..JOB_COUNT {
            for arm in ORDERS[0] {
                assert_eq!(
                    ORDERS
                        .iter()
                        .filter(|order| order[position] == *arm)
                        .count(),
                    2
                );
            }
        }
        for pair in ORDERS[0].windows(2) {
            assert_eq!(
                ORDERS
                    .iter()
                    .filter(|order| order.windows(2).any(|other| other == pair))
                    .count(),
                2
            );
        }
    }

    #[test]
    fn predicted_reference_linker_grant_matches_c1_match_limits() {
        let cfg = HostConfig::from_toml_str(C1_HOST_CONFIG_TOML).expect("valid C1 config");
        let predicted = PredictedJob::derive(&cfg, 4);
        assert_eq!(predicted.runner, "cargo");
        assert_eq!(predicted.reservation_mb, 2944);
        assert_eq!(predicted.memory_high_mib, 3532);
        assert_eq!(predicted.memory_max_mib, 4416);
        assert_eq!(predicted.cpu_weight, 50);
        assert_eq!(predicted.memory_swap_max, "max");
        assert!(predicted.model.is_cold_start);
    }

    #[test]
    fn shared_slice_names_must_match_the_product_slice_rules() {
        assert_eq!(
            slice_name_from_path(Path::new(
                "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/tinycorgi_c1.slice"
            ))
            .expect("valid slice path"),
            "tinycorgi_c1.slice"
        );
        for (path, reason) in [
            ("/sys/fs/cgroup/user.slice/tinycorgi-c1.slice", "ASCII"),
            ("/sys/fs/cgroup/user.slice/other.slice", "tinycorgi"),
            ("/sys/fs/cgroup/user.slice/tinycorgi_c1", ".slice"),
        ] {
            let error = slice_name_from_path(Path::new(path)).expect_err("reject slice path");
            assert!(
                error.to_string().contains(reason),
                "{path}: {error:#} should mention {reason}"
            );
        }
    }

    #[test]
    fn scope_limits_read_all_four_files_and_ancestors_skip_the_root() {
        let root = tempfile::tempdir().expect("temp scope");
        fs::write(root.path().join("memory.high"), "3532\n").expect("high");
        fs::write(root.path().join("memory.max"), "4416\n").expect("max");
        fs::write(root.path().join("memory.swap.max"), "max\n").expect("swap");
        fs::write(root.path().join("cpu.weight"), "50\n").expect("weight");
        fs::write(
            root.path().join("memory.events"),
            "high 1\nmax 0\noom_kill 0\n",
        )
        .expect("events");
        fs::write(root.path().join("memory.stat"), "pgscan 7\npgsteal 3\n").expect("stat");
        let limits = ScopeLimits::read(root.path());
        assert_eq!(limits.high.as_deref(), Some("3532"));
        assert_eq!(limits.max.as_deref(), Some("4416"));
        assert_eq!(limits.swap_max.as_deref(), Some("max"));
        assert_eq!(limits.cpu_weight.as_deref(), Some("50"));
        assert_eq!(parse_limit(limits.swap_max.as_deref()), Some(u64::MAX));
        let counters = SharedCounters::read(root.path());
        assert_eq!(counters.high_events, Some(1));
        assert_eq!(counters.pgscan_pages, Some(7));
        assert_eq!(counters.pgsteal_pages, Some(3));
        let scope = Path::new("/sys/fs/cgroup/a.slice/b.scope");
        let ancestors = ancestor_limits(scope);
        assert!(ancestors.contains_key(Path::new("/sys/fs/cgroup/a.slice")));
        assert!(!ancestors.contains_key(Path::new("/sys/fs/cgroup")));
    }

    #[test]
    fn smoke_fixture_scales_memory_and_applies_an_explicit_hold_override() {
        let args = test_args();
        let reference = JobPlan::build(&args).expect("reference plan");
        assert_eq!(reference.fixture["peak_mb"], 3800);
        assert_eq!(reference.fixture["hold_ms"], 25_000);
        assert_eq!(
            JobPlan::argv(Path::new("/w/cargo"), 4)
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["/w/cargo", "test", "-p", "g0_w1_linker", "-j", "4"]
        );

        let mut smoke = args;
        smoke.mode = ExperimentMode::Smoke;
        smoke.smoke_hold_ms = Some(NonZeroU64::new(12_000).expect("nonzero hold"));
        let plan = JobPlan::build(&smoke).expect("smoke plan");
        assert_eq!(plan.fixture["peak_mb"], 60);
        assert_eq!(plan.fixture["work_batches"], 1250);
        assert_eq!(plan.fixture["hold_ms"], 12_000);
    }

    #[test]
    fn reference_coverage_requires_full_fixture_host_and_limits() {
        let mut args = test_args();
        let mut host = HostPressureSample {
            mem_total_mb: 15_700,
            mem_available_mb: 14_000,
            logical_cores: 4,
            psi_memory_some_avg10: None,
            psi_memory_full_avg10: None,
            windows_commit_pct: None,
            mac_pressure_level: None,
        };
        let mut limits = ScopeLimits {
            high: Some("max".into()),
            max: Some(bytes(9600)),
            swap_max: Some(bytes(2048)),
            cpu_weight: None,
        };
        assert!(reference_contract_ok(&args, &host, &limits));
        args.mode = ExperimentMode::Smoke;
        assert!(!reference_contract_ok(&args, &host, &limits));
        args.mode = ExperimentMode::Reference;
        args.time_divisor = NonZeroU64::new(2).expect("divisor");
        assert!(!reference_contract_ok(&args, &host, &limits));
        args.time_divisor = NonZeroU64::MIN;
        limits.max = Some(bytes(7680));
        assert!(!reference_contract_ok(&args, &host, &limits));
        limits.max = Some(bytes(9600));
        host.mem_total_mb = 12_288;
        assert!(!reference_contract_ok(&args, &host, &limits));
    }

    #[test]
    fn held_smoke_fixture_requires_smoke_mode() {
        let mut args = test_args();
        args.smoke_hold_ms = Some(NonZeroU64::new(5_000).expect("nonzero hold"));
        let error = JobPlan::build(&args).expect_err("reference mode must reject the override");
        assert!(error.to_string().contains("--mode smoke"));
    }

    #[test]
    fn only_direct_children_of_the_dedicated_slice_are_sampled_or_killed() {
        let slice = Path::new(
            "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/tinycorgi_c1.slice",
        );
        assert!(is_dedicated_scope(&slice.join("c1-scope.scope"), slice));
        assert!(!is_dedicated_scope(
            &slice.join("nested").join("scope.scope"),
            slice
        ));
        assert!(!is_dedicated_scope(
            Path::new(
                "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/tinycorgi_other.slice/scope.scope"
            ),
            slice
        ));
        assert!(!is_dedicated_scope(
            Path::new("/sys/fs/cgroup/scope.scope"),
            slice
        ));
    }

    #[test]
    fn arithmetic_median_averages_the_two_middle_values() {
        assert_eq!(median_f64(&[]), None);
        assert_eq!(median_f64(&[7.0]), Some(7.0));
        assert_eq!(median_f64(&[3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(median_f64(&[4.0, 1.0, 3.0, 2.0]), Some(2.5));
    }

    #[test]
    fn missing_paired_rounds_keep_ratio_criteria_incomplete() {
        let arm = |round: usize, arm: AdmissionArm, makespan: u64| {
            let mut record = ArmRecord::new(
                round,
                1,
                arm,
                PreRunPressure {
                    settled_cleanly: true,
                    ..PreRunPressure::default()
                },
            );
            record.probe_p95_ms = Some(10.0);
            record.probe_samples = Some(MIN_PROBE_TICKS);
            record.successful_makespan_ms = Some(makespan);
            record
        };
        let failed = |round: usize| {
            let mut record = arm(round, AdmissionArm::ManagedDaemon, 0);
            record.successful_makespan_ms = None;
            record.job_failures = JOB_COUNT;
            record
        };
        let records = vec![
            arm(1, AdmissionArm::PresetConcurrent, 100),
            arm(1, AdmissionArm::PresetOneSlot, 100),
            arm(1, AdmissionArm::ManagedDaemon, 90),
            arm(2, AdmissionArm::PresetConcurrent, 100),
            arm(2, AdmissionArm::PresetOneSlot, 100),
            failed(2),
        ];
        let comparisons = paired_comparisons(&records);
        assert_eq!(comparisons.len(), 1);
        let criteria = evaluate_criteria(&records, &comparisons, 2);
        let probe = criteria
            .iter()
            .find(|criterion| criterion.id == "c1_probe_p95")
            .expect("probe criterion");
        assert_eq!(probe.status, GateStatus::Incomplete);
        assert!(probe.measurement.contains("1 of 2 attempted rounds"));
        let failures = criteria
            .iter()
            .find(|criterion| criterion.id == "c1_additional_failures")
            .expect("failure criterion");
        assert_eq!(failures.status, GateStatus::Fail);
        assert!(failed(2).successful_makespan_ms.is_none());
    }

    #[test]
    fn paired_criteria_use_medians_and_require_enough_probe_ticks() {
        let record = |arm, p95: f64, makespan: u64, ticks: usize| {
            let mut record = ArmRecord::new(
                1,
                1,
                arm,
                PreRunPressure {
                    settled_cleanly: true,
                    ..PreRunPressure::default()
                },
            );
            record.probe_p95_ms = Some(p95);
            record.probe_samples = Some(ticks);
            record.successful_makespan_ms = Some(makespan);
            record
        };
        let records = vec![
            record(AdmissionArm::PresetConcurrent, 10.0, 50_000, 40),
            record(AdmissionArm::PresetOneSlot, 10.0, 50_000, 40),
            record(AdmissionArm::ManagedDaemon, 8.0, 52_000, 40),
        ];
        let comparisons = paired_comparisons(&records);
        assert_eq!(comparisons.len(), 1);
        assert!((comparisons[0].probe_p95_ratio - 0.8).abs() < f64::EPSILON);
        assert!((comparisons[0].makespan_ratio - 1.04).abs() < f64::EPSILON);
        assert!(records.iter().all(ArmRecord::eligible));

        let mut short = records;
        short[1].probe_samples = Some(MIN_PROBE_TICKS - 1);
        assert!(!short[1].eligible());
        assert!(paired_comparisons(&short).is_empty());
    }

    fn test_args() -> CompareAdmissionArgs {
        CompareAdmissionArgs {
            shared_slice: PathBuf::from("/sys/fs/cgroup/user.slice/tinycorgi_c1.slice"),
            out: PathBuf::from("/tmp/c1-out"),
            workers: NonZeroU32::new(4).expect("nonzero workers"),
            repeat: None,
            first_round: NonZeroUsize::new(1).expect("nonzero first round"),
            probe_interval_ms: NonZeroU64::new(400).expect("nonzero interval"),
            settle_secs: NonZeroU64::new(40).expect("nonzero settle"),
            timeout_secs: NonZeroU64::new(300).expect("nonzero timeout"),
            mode: ExperimentMode::Reference,
            time_divisor: NonZeroU64::new(1).expect("nonzero divisor"),
            smoke_hold_ms: None,
            tinycorgi_bin: None,
        }
    }
}
