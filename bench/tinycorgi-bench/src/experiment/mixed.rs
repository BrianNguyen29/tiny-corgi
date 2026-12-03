//! Linux mixed-workload admission follow-up (`B-MATCH`): preset one-slot, preset two-slot,
//! preset fully concurrent, and the real fail-closed daemon over operator-supplied real commands.
//!
//! Every arm runs the same manifest `argv`/`cwd` with the same explicit worker control, inside
//! direct children of one operator-verified cgroup slice. The preset arms apply the sysfs limits
//! derived from the daemon's documented grant formula (`MemoryHigh = 1.2R`, `MemoryMax = 1.5R`,
//! `memory.swap.max = max`, `cpu.weight = priority weight`); the daemon arm must produce exactly
//! those limits as raw scheduler grants *and* show them in the running scope's sysfs files. Any
//! difference is recorded as an error, never repaired or skipped.
//!
//! Real commands are not instrumented, so a managed job is matched to its scope by the product's
//! documented unit name (`tinycorgi-<lease_id>.scope`) under the dedicated slice, and the harness
//! samples that scope while the job runs. Arms are compared on a common fixed window (the shorter
//! makespan of the paired arms) so a shorter arm never reports a p95 from a different phase.
//!
//! Cold state is isolated, never wiped: a case may write build outputs under the `${scratch}`
//! placeholder, which the harness resolves to a fresh harness-created directory per arm. Nothing
//! under the operator's file system is ever deleted, so a case path or symlink alias cannot destroy
//! user data. Only `--mode reference` runs that meet the pre-registered contract (explicit W=4,
//! 400 ms probe cadence, a `MemoryHigh=max` parent with exactly 9600 MiB RAM and 2048 MiB swap,
//! at least 4 cores and 14 GiB RAM) can score the paired ratios; every other run is smoke evidence.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, ensure};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use tinycorgi_core::adapters::{RunnerKind, inspect_command};
use tinycorgi_core::platform::{PlatformBackend, current_backend};
use tinycorgi_core::scheduler::HostPressureSample;
use tinycorgi_protocol::{CapabilityLevel, HostConfig, Priority};
use tokio::process::Command;
use tokio::sync::watch;

use super::admission::{
    C1_HOST_CONFIG_TOML, GrantRecord, MIN_PROBE_TICKS, PredictedJob, SchedulerAudit, ScopeLimits,
    SharedCounters, SharedSlice, bytes, parse_limit, read_scheduler_trace, read_trace_retry,
    scope_topology, stop_scope, wait_for_scope_cleanup,
};
use super::probe::{GitIoProbeEnv, ProbeTickRecord, summarize_probe_ticks};
use super::telemetry::{
    CLIENT_TRACE_FILE_ENV, ClientJobTrace, PreRunPressure, WorkerCgroupStats, read_vmstat_swap,
    sample_scope, wait_for_clean_settle,
};
use super::{ExperimentMode, spawn_pressure_sampler};
use crate::{
    BenchHarness, CriterionOutcome, GateStatus, probe_lease_grant, start_bench_daemon,
    stop_bench_daemon,
};

/// Arms per balanced round: preset concurrent, preset two-slot, preset one-slot and daemon.
const ARM_COUNT: usize = 4;
/// Prefixes of the scope units this experiment creates under the shared slice.
const SCOPE_PREFIXES: [&str; 2] = ["mixed-", "tinycorgi-"];
/// Cadence of the per-arm sysfs scope sampler: real jobs can be short, so sample faster than `C1`.
const SCOPE_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Placeholder in a case `argv` that resolves to the fresh per-arm scratch directory.
const SCRATCH_PLACEHOLDER: &str = "${scratch}";
/// Pre-registered reference contract: explicit workers per job.
const REFERENCE_WORKERS: u32 = 4;
/// Pre-registered reference contract: fixed Git/I/O probe cadence in milliseconds.
const REFERENCE_PROBE_INTERVAL_MS: u64 = 400;
/// Pre-registered reference contract: dedicated parent `memory.max` in MiB.
const REFERENCE_PARENT_MAX_MIB: u64 = 9600;
/// Pre-registered reference contract: dedicated parent `memory.swap.max` in MiB.
const REFERENCE_PARENT_SWAP_MIB: u64 = 2048;
/// Pre-registered reference contract: minimum host RAM in MiB (14 GiB).
const REFERENCE_MIN_HOST_MIB: u64 = 14 * 1024;
/// Pre-registered reference contract: minimum logical cores.
const REFERENCE_MIN_CORES: u32 = 4;

#[derive(Debug, Args)]
pub(crate) struct CompareMixedAdmissionArgs {
    /// Canonical cgroup v2 path of the preconfigured shared slice.
    #[arg(long)]
    shared_slice: PathBuf,
    /// JSON case with the real jobs (`label`, `runner`, `priority`, `cwd`, `argv`).
    #[arg(long)]
    case: PathBuf,
    /// Root for the fresh per-arm scratch directory substituted into `${scratch}` argv entries.
    #[arg(long)]
    scratch_dir: Option<PathBuf>,
    /// New directory for `report.json`, per-job logs, lease logs and scheduler traces.
    #[arg(long)]
    out: PathBuf,
    /// Explicit worker count appended to every job's runner arguments.
    #[arg(long, default_value = "4")]
    workers: NonZeroU32,
    /// Number of balanced rounds. Defaults to all four mixed orders.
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
    /// Limit from job release to exit; the daemon arm includes admission queueing.
    #[arg(long, default_value = "300")]
    timeout_secs: NonZeroU64,
    /// `reference` requires a registered threshold pair; `smoke` only checks the plumbing.
    #[arg(long, value_enum, default_value_t = ExperimentMode::Reference)]
    mode: ExperimentMode,
    /// Pre-registered bound for the median paired `daemon/one_slot` common-window probe p95.
    #[arg(long)]
    p95_ratio_limit: Option<f64>,
    /// Pre-registered bound for the median paired `daemon/one_slot` makespan ratio.
    #[arg(long)]
    makespan_ratio_limit: Option<f64>,
    /// Compare baseline and interactive-probe daemons against priority-first one/two-slot presets.
    #[arg(long)]
    interactive_admission: bool,
    /// Time after batch release to submit the interactive pytest job (default: simultaneous).
    #[arg(long, requires = "interactive_admission", default_value = "0")]
    interactive_release_delay_ms: u64,
    /// Policy variant the managed interactive-probe arm runs (`control` keeps the EV-040 policy).
    #[arg(
        long,
        value_enum,
        requires = "interactive_admission",
        default_value_t = InteractiveProbeVariant::Control
    )]
    interactive_probe_variant: InteractiveProbeVariant,
    /// Override the micro-stagger delay for a matched experiment.
    #[arg(long, requires = "interactive_admission", value_parser = clap::value_parser!(u64).range(1..60_000))]
    micro_stagger_delay_ms: Option<u64>,
    /// Job submission order applied identically to every arm (default: legacy per-arm order).
    #[arg(
        long,
        value_enum,
        requires = "interactive_admission",
        default_value_t = DispatchPlan::Legacy
    )]
    dispatch_plan: DispatchPlan,
    /// Release the first planned job alone for this many milliseconds, then release the remaining jobs.
    #[arg(
        long,
        requires = "interactive_admission",
        conflicts_with = "interactive_release_delay_ms"
    )]
    ordered_lead_ms: Option<NonZeroU64>,
    /// Optional explicit path to `tinycorgi` binary (defaults to sibling `tinycorgi`).
    #[arg(long)]
    tinycorgi_bin: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum MixedArm {
    PresetConcurrent,
    PresetTwoSlot,
    PresetOneSlot,
    ManagedDaemon,
    ManagedInteractiveProbe,
}

impl MixedArm {
    const fn description(self) -> &'static str {
        match self {
            Self::PresetConcurrent => "preset -j N scopes in the shared slice, all jobs released",
            Self::PresetTwoSlot => "preset -j N scopes in the shared slice, two command slots",
            Self::PresetOneSlot => "preset -j N scopes in the shared slice, one command slot",
            Self::ManagedDaemon => "tinycorgi run against a fresh fail-closed daemon",
            Self::ManagedInteractiveProbe => {
                "fail-closed daemon with one bounded interactive probe"
            }
        }
    }

    const fn max_concurrent(self, jobs: usize) -> usize {
        match self {
            Self::PresetConcurrent | Self::ManagedDaemon | Self::ManagedInteractiveProbe => jobs,
            Self::PresetTwoSlot => {
                if jobs < 2 {
                    jobs
                } else {
                    2
                }
            }
            Self::PresetOneSlot => 1,
        }
    }

    const fn managed(self) -> bool {
        matches!(self, Self::ManagedDaemon | Self::ManagedInteractiveProbe)
    }

    const fn slug(self) -> &'static str {
        match self {
            Self::PresetConcurrent => "preset-concurrent",
            Self::PresetTwoSlot => "preset-two-slot",
            Self::PresetOneSlot => "preset-one-slot",
            Self::ManagedDaemon => "managed-daemon",
            Self::ManagedInteractiveProbe => "managed-interactive-probe",
        }
    }
}

/// Balanced Williams design for four arms: each arm occupies each position once and every ordered
/// pair of arms occurs adjacently exactly once.
const ORDERS: [&[MixedArm]; ARM_COUNT] = {
    use MixedArm::{
        ManagedDaemon as D, PresetConcurrent as C, PresetOneSlot as S, PresetTwoSlot as T,
    };
    [&[C, T, S, D], &[T, D, C, S], &[D, S, T, C], &[S, C, D, T]]
};

const INTERACTIVE_ORDERS: [&[MixedArm]; ARM_COUNT] = {
    use MixedArm::{
        ManagedDaemon as D, ManagedInteractiveProbe as I, PresetOneSlot as S, PresetTwoSlot as T,
    };
    [&[I, T, S, D], &[T, D, I, S], &[D, S, T, I], &[S, I, D, T]]
};
const INTERACTIVE_PROBE_TOML: &str =
    "\n[policy.interactive_probe]\nrunner = 'pytest'\nmax_reservation_mb = 2000\n";
/// Delay used in the EV-042 micro-stagger comparison.
const DEFAULT_MICRO_STAGGER_DELAY_MS: u64 = 3000;
const INTERACTIVE_COMPLETION_LIMIT_MS: u64 = 5000;
/// Exact wake behaviour of the micro-stagger window: the daemon re-runs `decide` on enqueue,
/// heartbeat, finish and pressure samples plus a tick clamped to `<= 250 ms`, so a held exception
/// is released up to one wake after the window closes and never before it closes.
const MICRO_STAGGER_WINDOW_BEHAVIOR: &str = "the delay starts at the competing cold-start lease's \
     grant on the daemon monotonic clock; decide() wakes on enqueue, heartbeat, finish, pressure \
     samples and a tick of at most 250 ms, so the exception can be released up to one wake after \
     the window closes and never early";

/// Policy variant for the managed interactive-probe arm (`R1B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
enum InteractiveProbeVariant {
    /// Probe exception only, identical to the `EV-040` control policy.
    Control,
    /// Probe exception plus the experimental `R1A` micro-stagger.
    MicroStagger,
}

impl InteractiveProbeVariant {
    /// Complete host config the treatment/control daemon arm loads.
    fn host_config(self, delay_ms: Option<u64>) -> String {
        let control = format!("{C1_HOST_CONFIG_TOML}{INTERACTIVE_PROBE_TOML}");
        match self {
            Self::Control => control,
            Self::MicroStagger => {
                let delay = delay_ms.unwrap_or(DEFAULT_MICRO_STAGGER_DELAY_MS);
                format!(
                    "{control}\n[policy.interactive_probe.micro_stagger]\ndelay_ms = {delay}\nmin_competing_reservation_mb = 512\n"
                )
            }
        }
    }
}

/// Planned submission order for the jobs of one arm (`R1B`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
enum DispatchPlan {
    /// Keep the pre-`R1B` behaviour: preset arms release priority-first, daemon arms keep the
    /// manifest order.
    Legacy,
    /// Submit the manifest in file order for every arm (Cargo builds before the pytest job in the
    /// `EV-036` fixture).
    CargoFirst,
    /// Submit interactive jobs before normal and background jobs for every arm.
    InteractiveFirst,
}

/// Resolved submission order for one arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum DispatchOrder {
    /// Manifest order.
    Manifest,
    /// Interactive first, then normal, then background, stable within a class.
    InteractiveFirst,
}

fn resolved_dispatch_order(
    plan: DispatchPlan,
    interactive_admission: bool,
    managed: bool,
) -> DispatchOrder {
    match plan {
        DispatchPlan::InteractiveFirst => DispatchOrder::InteractiveFirst,
        // The legacy interactive design reordered preset arms only.
        DispatchPlan::Legacy if interactive_admission && !managed => {
            DispatchOrder::InteractiveFirst
        }
        DispatchPlan::CargoFirst | DispatchPlan::Legacy => DispatchOrder::Manifest,
    }
}

/// Indices into the manifest, in the order the arm submits the jobs.
fn planned_job_order(jobs: &[PlannedJob], order: DispatchOrder) -> Vec<usize> {
    let mut indices = (0..jobs.len()).collect::<Vec<_>>();
    if order == DispatchOrder::InteractiveFirst {
        indices.sort_by_key(|&index| match jobs[index].priority {
            Priority::Interactive => 0,
            Priority::Normal => 1,
            Priority::Background => 2,
        });
    }
    indices
}

impl CompareMixedAdmissionArgs {
    fn ratio_limits(&self) -> (Option<f64>, Option<f64>) {
        if self.interactive_admission {
            let limit = |value: Option<f64>| Some(value.unwrap_or(1.05).min(1.05));
            (
                limit(self.p95_ratio_limit),
                limit(self.makespan_ratio_limit),
            )
        } else {
            (self.p95_ratio_limit, self.makespan_ratio_limit)
        }
    }

    fn orders(&self) -> &'static [&'static [MixedArm]; ARM_COUNT] {
        if self.interactive_admission {
            &INTERACTIVE_ORDERS
        } else {
            &ORDERS
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedCase {
    label: String,
    jobs: Vec<MixedJobSpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedJobSpec {
    label: String,
    /// Runner the product must classify from `argv`; a different classification is rejected.
    runner: String,
    #[serde(default)]
    priority: Priority,
    /// Working directory relative to the case file, or absolute.
    cwd: PathBuf,
    /// Full command line; `argv[0]` is resolved through `PATH` when it is not absolute, and
    /// `${scratch}` resolves to a fresh per-arm directory so every arm starts cold.
    argv: Vec<String>,
}

/// One real job of the case with its fixed worker control and predicted grant.
#[derive(Debug, Clone)]
struct PlannedJob {
    label: String,
    session: String,
    runner: RunnerKind,
    priority: Priority,
    cwd: PathBuf,
    /// `argv` with any `${scratch}` placeholder still unresolved.
    argv_template: Vec<String>,
    expected: PredictedJob,
}

impl PlannedJob {
    /// Resolves the measured `argv` for one arm; the only difference between arms is the fresh
    /// scratch directory, which is a cache location rather than a measured input.
    fn argv_for(&self, arm_dir: Option<&Path>) -> Vec<String> {
        match arm_dir {
            None => self.argv_template.clone(),
            Some(dir) => {
                let dir = dir.display().to_string();
                self.argv_template
                    .iter()
                    .map(|arg| arg.replace(SCRATCH_PLACEHOLDER, &dir))
                    .collect()
            }
        }
    }
}

#[derive(Debug)]
struct CasePlan {
    label: String,
    path: PathBuf,
    /// Operator-supplied root of the per-arm scratch directories; created fresh per arm.
    scratch_root: Option<PathBuf>,
    jobs: Vec<PlannedJob>,
}

impl CasePlan {
    fn load(
        path: &Path,
        cfg: &HostConfig,
        workers: u32,
        scratch_dir: Option<&Path>,
    ) -> anyhow::Result<Self> {
        let raw = fs::read(path).with_context(|| format!("read case {}", path.display()))?;
        let case: MixedCase =
            serde_json::from_slice(&raw).context("invalid mixed admission case")?;
        ensure!(!case.label.trim().is_empty(), "empty case label");
        ensure!(
            case.jobs.len() >= 2,
            "a mixed admission comparison requires at least two jobs"
        );
        let root = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .canonicalize()
            .with_context(|| format!("resolve case directory of {}", path.display()))?;
        let mut jobs = Vec::with_capacity(case.jobs.len());
        for spec in case.jobs {
            jobs.push(PlannedJob::derive(spec, cfg, workers, &root)?);
        }
        let uses_scratch = jobs
            .iter()
            .flat_map(|job| job.argv_template.iter())
            .any(|arg| arg.contains(SCRATCH_PLACEHOLDER));
        let scratch_root = match (uses_scratch, scratch_dir) {
            (true, Some(dir)) => {
                ensure!(
                    dir.is_absolute(),
                    "--scratch-dir must be an absolute path (got {})",
                    dir.display()
                );
                ensure!(
                    !dir.symlink_metadata()
                        .is_ok_and(|meta| meta.file_type().is_symlink()),
                    "--scratch-dir {} must not be a symbolic link",
                    dir.display()
                );
                Some(dir.to_path_buf())
            }
            (true, None) => anyhow::bail!(
                "the case uses {SCRATCH_PLACEHOLDER} but --scratch-dir was not provided"
            ),
            (false, dir) => dir.map(Path::to_path_buf),
        };
        Ok(Self {
            label: case.label,
            path: path.canonicalize().unwrap_or_else(|_| path.to_path_buf()),
            scratch_root,
            jobs,
        })
    }

    /// Creates the fresh scratch directory this arm may write build outputs into.
    fn prepare_arm_scratch(
        &self,
        round: usize,
        position: usize,
        arm: MixedArm,
    ) -> anyhow::Result<Option<PathBuf>> {
        let Some(root) = self.scratch_root.as_deref() else {
            return Ok(None);
        };
        fs::create_dir_all(root)
            .with_context(|| format!("create scratch root {}", root.display()))?;
        let dir = root.join(format!("r{round}-p{position}-{}", arm.slug()));
        fs::create_dir(&dir).with_context(|| {
            format!(
                "create fresh arm scratch {} (use a new --scratch-dir for every run)",
                dir.display()
            )
        })?;
        Ok(Some(dir))
    }
}

impl PlannedJob {
    fn derive(
        spec: MixedJobSpec,
        cfg: &HostConfig,
        workers: u32,
        root: &Path,
    ) -> anyhow::Result<Self> {
        ensure!(
            !spec.label.trim().is_empty()
                && spec
                    .label
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'),
            "job label {:?} must be non-empty ASCII alphanumerics, `_` or `-`",
            spec.label
        );
        let cwd = if spec.cwd.is_absolute() {
            spec.cwd
        } else {
            root.join(&spec.cwd)
        };
        let cwd = cwd
            .canonicalize()
            .with_context(|| format!("resolve working directory of {}", spec.label))?;
        ensure!(
            cwd.is_dir(),
            "working directory of {} is not a directory",
            spec.label
        );
        let Some((program, trailing)) = spec.argv.split_first() else {
            anyhow::bail!("{}: empty argv", spec.label);
        };
        let program = resolve_program(program)
            .with_context(|| format!("resolve program of {}", spec.label))?;

        // The manifest must not pre-encode a worker control: the harness appends the registered
        // one so every arm runs the same explicit value (`INV-05`).
        let declared = inspect_command(&program, trailing);
        ensure!(
            !declared.worker_control_present,
            "{}: argv already carries an explicit worker flag; the harness appends --workers",
            spec.label
        );
        let mut runner_args = trailing.to_vec();
        match declared.runner {
            RunnerKind::Cargo | RunnerKind::Pytest | RunnerKind::Vitest => {
                crate::append_explicit_worker_flag(
                    declared.runner.as_str(),
                    workers,
                    &mut runner_args,
                );
            }
            RunnerKind::Nextest | RunnerKind::Jest | RunnerKind::Go | RunnerKind::Generic => {
                anyhow::bail!(
                    "{}: runner {} has no fixed worker control in this manifest; use cargo, pytest or vitest",
                    spec.label,
                    declared.runner.as_str()
                );
            }
        }
        let inspected = inspect_command(&program, &runner_args);
        ensure!(
            spec.runner == inspected.runner.as_str(),
            "{}: declared runner {:?} but the product classifies {:?}",
            spec.label,
            spec.runner,
            inspected.runner.as_str()
        );
        ensure!(
            inspected.explicit_workers == Some(workers),
            "{}: the product must parse the appended control as {workers} explicit workers (got {:?})",
            spec.label,
            inspected.explicit_workers
        );

        for arg in &runner_args {
            ensure!(
                !(arg.contains(SCRATCH_PLACEHOLDER) && arg.contains("..")),
                "{}: `{SCRATCH_PLACEHOLDER}` argv entries must not contain `..`",
                spec.label
            );
        }
        let mut argv = Vec::with_capacity(runner_args.len() + 1);
        argv.push(program.display().to_string());
        argv.extend(runner_args);
        Ok(Self {
            session: format!("mixed_{}", spec.label.replace('-', "_")),
            runner: inspected.runner,
            priority: spec.priority,
            cwd,
            argv_template: argv,
            expected: PredictedJob::derive_for(
                cfg,
                inspected.runner.as_str(),
                spec.priority,
                workers,
            ),
            label: spec.label,
        })
    }
}

fn resolve_program(program: &str) -> anyhow::Result<PathBuf> {
    let candidate = Path::new(program);
    ensure!(!program.trim().is_empty(), "empty program");
    if candidate.is_absolute() {
        ensure!(
            candidate.is_file(),
            "program {} is not a file",
            candidate.display()
        );
        return Ok(candidate.to_path_buf());
    }
    let path_var = std::env::var_os("PATH").context("PATH is not set")?;
    for dir in std::env::split_paths(&path_var) {
        let full = dir.join(candidate);
        if full.is_file() {
            return Ok(full);
        }
    }
    anyhow::bail!("program {program:?} not found on PATH; pass an absolute path")
}

/// One job invocation shared by every arm.
struct JobInvocation {
    release_ms: u64,
    label: String,
    session: String,
    runner: RunnerKind,
    priority: Priority,
    cwd: PathBuf,
    argv: Vec<String>,
    expected: PredictedJob,
    log: PathBuf,
    client_trace: PathBuf,
    /// Preset scope unit; `None` on the daemon arm, where the unit follows the lease id.
    unit: Option<String>,
}

#[derive(Debug, Serialize)]
struct MixedJobRecord {
    label: String,
    session: String,
    runner: &'static str,
    priority: Priority,
    argv: Vec<String>,
    cwd: PathBuf,
    expected_grant: PredictedJob,
    release_ms: u64,
    start_ms: Option<u64>,
    finished_ms: u64,
    termination: &'static str,
    exit_code: Option<i32>,
    signal: Option<i32>,
    reaped: bool,
    success: bool,
    error: Option<String>,
    log: PathBuf,
    /// Scope unit observed under the dedicated slice, when the harness saw it.
    scope_unit: Option<String>,
    applied_limits: Option<ScopeLimits>,
    scope: WorkerCgroupStats,
    client_trace: Option<ClientJobTrace>,
    /// Time from arm start to slot dispatch in a preset arm, or request-to-grant in the daemon arm.
    queue_wait_ms: Option<u64>,
    /// Client-measured workload execution on the daemon arm; spawn-to-exit on preset arms.
    exec_ms: Option<u64>,
    allocated_workers: Option<u32>,
    lease_id: Option<String>,
}

#[derive(Debug, Serialize)]
struct LeaseProbeRecord {
    lease_id: Option<String>,
    exit_code: Option<i32>,
    stderr: String,
}

/// Measured submission/grant timing of one job, kept per arm in the report (`R1B`).
#[derive(Debug, Serialize)]
struct DispatchTiming {
    label: String,
    /// Arm-relative time the harness spawned the command.
    spawn_ms: Option<u64>,
    /// Client-observed grant in milliseconds after the client started (daemon arm only).
    grant_ms: Option<u64>,
    /// Client-observed workload start after the client started (daemon arm only).
    workload_started_ms: Option<u64>,
    /// `spawn_ms + grant_ms`: estimated arm-relative time the client received the grant.
    estimated_grant_ms: Option<u64>,
}

/// Planned versus measured dispatch order of one arm (`R1B`).
#[derive(Debug, Serialize)]
struct DispatchOrderAudit {
    /// Resolved order this arm submitted its jobs in.
    order: DispatchOrder,
    /// Clock used for `observed`: the daemon grant estimate or the command spawn time.
    timing_source: &'static str,
    planned: Vec<String>,
    observed: Vec<String>,
    /// One entry per position whose observed job differs from the planned job.
    mismatches: Vec<String>,
    timings: Vec<DispatchTiming>,
}

#[derive(Debug, Serialize)]
struct MixedArmRecord {
    round: usize,
    position: usize,
    arm: MixedArm,
    arm_description: &'static str,
    max_concurrent_commands: usize,
    pre_run: PreRunPressure,
    errors: Vec<String>,
    elapsed_ms: Option<u64>,
    successful_makespan_ms: Option<u64>,
    jobs_attempted: usize,
    jobs_succeeded: usize,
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
    /// Fresh harness-created directory this arm's `${scratch}` entries resolved to.
    scratch_dir: Option<PathBuf>,
    leftover_scopes: Vec<String>,
    jobs: Vec<MixedJobRecord>,
    /// Planned submission order and measured dispatch order for this arm (`R1B`).
    dispatch: Option<DispatchOrderAudit>,
    scheduler: Option<SchedulerAudit>,
    lease_probe: Option<LeaseProbeRecord>,
}

impl MixedArmRecord {
    fn new(
        round: usize,
        position: usize,
        arm: MixedArm,
        jobs: usize,
        pre_run: PreRunPressure,
    ) -> Self {
        Self {
            round,
            position,
            arm,
            arm_description: arm.description(),
            max_concurrent_commands: arm.max_concurrent(jobs),
            pre_run,
            errors: Vec::new(),
            elapsed_ms: None,
            successful_makespan_ms: None,
            jobs_attempted: 0,
            jobs_succeeded: 0,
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
            scratch_dir: None,
            leftover_scopes: Vec::new(),
            jobs: Vec::new(),
            dispatch: None,
            scheduler: None,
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

    /// Whether the arm produced any job evidence at all, washed out or not.
    fn information_gathered(&self) -> bool {
        self.jobs_attempted > 0
    }
}

struct MixedContext<'a> {
    args: &'a CompareMixedAdmissionArgs,
    slice: &'a SharedSlice,
    topology: &'a BTreeMap<PathBuf, ScopeLimits>,
    plan: &'a CasePlan,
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
    /// `BenchHarness` needs the path; real workloads never append to `BENCH_LEASE_LOG`.
    lease_log: PathBuf,
    trace: PathBuf,
}

struct Prepared {
    backend: Arc<dyn PlatformBackend>,
    slice: SharedSlice,
    topology: BTreeMap<PathBuf, ScopeLimits>,
    host: HostPressureSample,
    plan: CasePlan,
    tinycorgi_exe: PathBuf,
    tmp: tempfile::TempDir,
    config_path: PathBuf,
    self_exe: PathBuf,
    probe: Arc<GitIoProbeEnv>,
}

async fn prepare(args: &CompareMixedAdmissionArgs) -> anyhow::Result<Prepared> {
    for (label, limit) in [
        ("--p95-ratio-limit", args.p95_ratio_limit),
        ("--makespan-ratio-limit", args.makespan_ratio_limit),
    ] {
        if let Some(limit) = limit {
            ensure!(
                limit.is_finite() && limit > 0.0,
                "{label} must be a positive finite ratio (got {limit})"
            );
        }
    }
    let slice = SharedSlice::resolve(&args.shared_slice)?;
    let backend: Arc<dyn PlatformBackend> = Arc::from(current_backend());
    ensure!(
        backend.probe_capabilities().await.level == CapabilityLevel::L3Contain,
        "the mixed admission comparison requires Linux L3 scope containment for the daemon arm"
    );
    let host = backend.sample_host_pressure().await?;
    let cfg = HostConfig::from_toml_str(C1_HOST_CONFIG_TOML).context("parse mixed host config")?;
    let plan = CasePlan::load(
        &args.case,
        &cfg,
        args.workers.get(),
        args.scratch_dir.as_deref(),
    )?;
    if args.interactive_admission {
        validate_interactive_case(args, &plan)?;
    }
    for job in &plan.jobs {
        ensure!(
            parse_limit(slice.limits.max.as_deref()).is_some_and(
                |limit| limit >= job.expected.memory_max_mib.saturating_mul(1024 * 1024)
            ),
            "shared slice memory.max {:?} is tighter than {}'s MemoryMax ({} MiB)",
            slice.limits.max,
            job.label,
            job.expected.memory_max_mib
        );
    }
    let topology = scope_topology(&slice);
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
    if args.interactive_admission {
        let config = args
            .interactive_probe_variant
            .host_config(args.micro_stagger_delay_ms);
        HostConfig::from_toml_str(&config).context("parse interactive probe host config")?;
        fs::write(args.out.join("host_config_interactive.toml"), config)?;
    }
    let tmp = tempfile::Builder::new()
        .prefix("tinycorgi_mixed_")
        .tempdir()
        .context("create mixed admission tempdir")?;
    let self_exe = std::env::current_exe().context("resolve tinycorgi-bench path")?;
    let probe = Arc::new(GitIoProbeEnv::create()?);
    print_preflight(&slice, &host, &plan);
    if args.mode == ExperimentMode::Reference && !reference_contract_ok(args, &host, &slice, &plan)
    {
        eprintln!(
            "[B-MATCH] warning: this run does not meet the pre-registered reference contract \
             (W={REFERENCE_WORKERS}, {REFERENCE_PROBE_INTERVAL_MS}ms probe, parent MemoryHigh=max, \
             {REFERENCE_PARENT_MAX_MIB} MiB RAM / {REFERENCE_PARENT_SWAP_MIB} MiB swap, \
             >= {REFERENCE_MIN_CORES} cores, >= {REFERENCE_MIN_HOST_MIB} MiB host); \
             smoke evidence only, paired ratios stay INCOMPLETE"
        );
    }
    Ok(Prepared {
        backend,
        slice,
        topology,
        host,
        plan,
        tinycorgi_exe,
        tmp,
        config_path,
        self_exe,
        probe,
    })
}

fn validate_interactive_case(
    args: &CompareMixedAdmissionArgs,
    plan: &CasePlan,
) -> anyhow::Result<()> {
    let mut interactive = plan
        .jobs
        .iter()
        .filter(|job| job.priority == Priority::Interactive);
    ensure!(
        interactive
            .next()
            .is_some_and(|job| job.runner.as_str() == "pytest")
            && interactive.next().is_none(),
        "interactive admission requires exactly one interactive job, using pytest"
    );
    ensure!(
        Duration::from_millis(args.interactive_release_delay_ms)
            < Duration::from_secs(args.timeout_secs.get()),
        "interactive release delay must be shorter than the command timeout"
    );
    if let Some(lead) = args.ordered_lead_ms {
        ensure!(
            args.dispatch_plan != DispatchPlan::Legacy,
            "--ordered-lead-ms needs an explicit dispatch plan"
        );
        ensure!(
            Duration::from_millis(lead.get()) < Duration::from_secs(args.timeout_secs.get()),
            "ordered lead must be shorter than the command timeout"
        );
        if args.dispatch_plan == DispatchPlan::CargoFirst {
            ensure!(
                plan.jobs
                    .first()
                    .is_some_and(|job| job.runner.as_str() == "cargo"
                        && job.priority != Priority::Interactive),
                "--dispatch-plan cargo-first needs a non-interactive Cargo job first in the case file"
            );
        }
    }
    ensure!(
        args.micro_stagger_delay_ms.is_none()
            || args.interactive_probe_variant == InteractiveProbeVariant::MicroStagger,
        "--micro-stagger-delay-ms needs --interactive-probe-variant micro-stagger"
    );
    if args.interactive_probe_variant == InteractiveProbeVariant::MicroStagger {
        ensure!(
            plan.jobs
                .iter()
                .any(|job| job.priority != Priority::Interactive),
            "the micro-stagger needs a competing cold-start job to open its window"
        );
    }
    Ok(())
}

fn print_preflight(slice: &SharedSlice, host: &HostPressureSample, plan: &CasePlan) {
    eprintln!(
        "[B-MATCH] case {} ({} jobs) shared slice {} (name={}, max={:?}, swap.max={:?}) host={} MiB cores={}",
        plan.label,
        plan.jobs.len(),
        slice.path.display(),
        slice.name,
        slice.limits.max,
        slice.limits.swap_max,
        host.mem_total_mb,
        host.logical_cores
    );
    for job in &plan.jobs {
        eprintln!(
            "[B-MATCH] {} {} {:?}: reservation={} MiB high={} MiB max={} MiB cpu.weight={} swap.max={}",
            job.label,
            job.runner.as_str(),
            job.priority,
            job.expected.reservation_mb,
            job.expected.memory_high_mib,
            job.expected.memory_max_mib,
            job.expected.cpu_weight,
            job.expected.memory_swap_max
        );
    }
}

pub(crate) async fn run(args: &CompareMixedAdmissionArgs) -> anyhow::Result<()> {
    let prepared = prepare(args).await?;
    let rounds = rounds_for(args)?;
    let ctx = MixedContext {
        args,
        slice: &prepared.slice,
        topology: &prepared.topology,
        plan: &prepared.plan,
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
    let report = comparison_report(&ctx, &prepared.host, &records, &errors, *cancelled.borrow());
    let report_path = args.out.join("report.json");
    serde_json::to_writer_pretty(File::create(&report_path)?, &report)?;
    print_summary(&report, &report_path);
    if let Some(first) = errors.first() {
        anyhow::bail!("mixed admission comparison recorded harness errors (first: {first})");
    }
    Ok(())
}

async fn measure_rounds(
    ctx: &MixedContext<'_>,
    tmp: &Path,
    rounds: std::ops::Range<usize>,
    cancelled: &watch::Receiver<bool>,
) -> (Vec<MixedArmRecord>, Vec<String>) {
    let mut records = Vec::new();
    let mut errors = Vec::new();
    'rounds: for round in rounds {
        let orders = ctx.args.orders();
        let order = orders[round % orders.len()];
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
            let mut record =
                MixedArmRecord::new(round + 1, index + 1, arm, ctx.plan.jobs.len(), pre_run);
            eprintln!(
                "[B-MATCH] round {} position {} {arm:?} settled={}",
                round + 1,
                index + 1,
                record.pre_run.settled_cleanly
            );
            // A reference run only measures washed-out rounds; a smoke run still exercises the
            // plumbing on a busy host, where its ratios stay unscored.
            if record.pre_run.settled_cleanly || ctx.args.mode == ExperimentMode::Smoke {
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
                "[B-MATCH] round {} {arm:?} makespan={:?} failures={} succeeded={}/{} ticks={:?} errors={}",
                round + 1,
                record.successful_makespan_ms,
                record.job_failures,
                record.jobs_succeeded,
                record.jobs_attempted,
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

fn rounds_for(args: &CompareMixedAdmissionArgs) -> anyhow::Result<std::ops::Range<usize>> {
    let start = args.first_round.get() - 1;
    let count = args.repeat.map_or(ORDERS.len(), NonZeroUsize::get);
    Ok(start
        ..start
            .checked_add(count)
            .context("round range exceeds usize")?)
}

async fn run_preset_arm(
    ctx: &MixedContext<'_>,
    record: &mut MixedArmRecord,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    run_arm_jobs(ctx, record, None, cancelled).await?;
    verify_arm(ctx, record);
    Ok(())
}

async fn run_managed_arm(
    ctx: &MixedContext<'_>,
    record: &mut MixedArmRecord,
    tmp: &Path,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let treatment = record.arm == MixedArm::ManagedInteractiveProbe;
    let files = daemon_files(tmp, ctx.out, record.round, treatment);
    fs::create_dir_all(&files.dir)?;
    let config;
    let config_path = if treatment {
        config = ctx.out.join("host_config_interactive.toml");
        &config
    } else {
        ctx.config_path
    };
    let no_wrappers = BTreeMap::new();
    let harness = BenchHarness {
        tinycorgi_exe: ctx.tinycorgi_exe,
        wrappers: &no_wrappers,
        sock_path: &files.socket,
        config_path,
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
    stop_bench_daemon(daemon).await;
    result?;
    record.scheduler = Some(read_scheduler_trace(&files.trace));
    verify_arm(ctx, record);
    Ok(())
}

fn daemon_files(tmp: &Path, out: &Path, round: usize, treatment: bool) -> DaemonFiles {
    let suffix = if treatment { "_interactive" } else { "" };
    let dir = tmp.join(format!("daemon_r{round}{suffix}"));
    DaemonFiles {
        socket: dir.join("sock"),
        db: dir.join("history.sqlite"),
        lease_log: out.join(format!("leases_r{round}{suffix}.log")),
        trace: out.join(format!("scheduler_r{round}{suffix}.jsonl")),
        dir,
    }
}

async fn run_arm_jobs(
    ctx: &MixedContext<'_>,
    record: &mut MixedArmRecord,
    harness: Option<&BenchHarness<'_>>,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    // Build every command before the samplers start so a setup error cannot leak tasks or discard
    // jobs that already completed.
    record.scratch_dir = ctx
        .plan
        .prepare_arm_scratch(record.round, record.position, record.arm)?;
    let order = resolved_dispatch_order(
        ctx.args.dispatch_plan,
        ctx.args.interactive_admission,
        record.arm.managed(),
    );
    let (mut pending, planned) = pending_commands(ctx, record, harness, order)?;
    record.jobs_attempted = pending.len();
    let stop = Arc::new(AtomicBool::new(false));
    let pressure = spawn_pressure_sampler(ctx.backend, Arc::clone(&stop)).await?;
    record.shared_before = SharedCounters::read(&ctx.slice.path);
    let start = tokio::time::Instant::now();
    let probe = ctx.probe.spawn_probe_from(
        Duration::from_millis(ctx.args.probe_interval_ms.get()),
        Arc::clone(&stop),
        Some(start.into_std()),
    );
    let limit = Duration::from_secs(ctx.args.timeout_secs.get());
    let mut scopes: BTreeMap<String, ScopeSample> = BTreeMap::new();
    let (completed, task_errors, elapsed) = drain_command_slots(
        ctx,
        record.max_concurrent_commands,
        &mut pending,
        start,
        limit,
        cancelled,
        &mut scopes,
    )
    .await;
    record.elapsed_ms = Some(elapsed);
    sample_slice_scopes(&ctx.slice.path, &mut scopes);
    attach_scope_samples(record, completed, &scopes);
    record.dispatch = Some(dispatch_order_audit(
        record.arm,
        order,
        planned,
        &record.jobs,
    ));
    if !task_errors.is_empty() {
        record
            .errors
            .push(format!("job task(s) failed: {}", task_errors.join("; ")));
    }

    stop.store(true, Ordering::Relaxed);
    match probe.await {
        Ok(ticks) => {
            let summary = summarize_probe_ticks(&ticks);
            record.probe_samples = Some(summary.samples);
            record.probe_p95_ms = (summary.samples != 0).then_some(summary.p95_ms);
            record.probe_failed_ticks = Some(summary.failed_ticks);
            record.probe_ticks = ticks;
        }
        Err(error) => record.errors.push(format!("probe task failed: {error}")),
    }
    match pressure.await {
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
    verify_scope_cleanup(ctx, record).await;
    Ok(())
}

fn pending_commands(
    ctx: &MixedContext<'_>,
    record: &MixedArmRecord,
    harness: Option<&BenchHarness<'_>>,
    order: DispatchOrder,
) -> anyhow::Result<(VecDeque<(JobInvocation, Command)>, Vec<String>)> {
    let mut pending = VecDeque::with_capacity(ctx.plan.jobs.len());
    let mut planned = Vec::with_capacity(ctx.plan.jobs.len());
    let release_times = release_schedule(ctx.plan, ctx.args);
    for index in planned_job_order(&ctx.plan.jobs, order) {
        let job = &ctx.plan.jobs[index];
        let stem = format!(
            "r{}-p{}-{}-{}",
            record.round,
            record.position,
            record.arm.slug(),
            index + 1
        );
        let invocation = JobInvocation {
            release_ms: release_times[&job.label],
            label: job.label.clone(),
            session: job.session.clone(),
            runner: job.runner,
            priority: job.priority,
            cwd: job.cwd.clone(),
            argv: job.argv_for(record.scratch_dir.as_deref()),
            expected: job.expected.clone(),
            log: ctx.out.join(format!("{stem}.log")),
            client_trace: ctx.out.join(format!("{stem}.client.json")),
            unit: (!record.arm.managed()).then(|| format!("mixed-{stem}.scope")),
        };
        let command = build_command(ctx, record.arm, &invocation, harness)?;
        planned.push(job.label.clone());
        pending.push_back((invocation, command));
    }
    Ok((pending, planned))
}

/// Compares the planned submission order with the measured grant (daemon) or spawn order.
fn dispatch_order_audit(
    arm: MixedArm,
    order: DispatchOrder,
    planned: Vec<String>,
    jobs: &[MixedJobRecord],
) -> DispatchOrderAudit {
    let timings = jobs
        .iter()
        .map(|job| {
            let trace = job.client_trace.as_ref();
            let grant_ms = trace.and_then(|trace| trace.grant_ms);
            let estimated_grant_ms = job
                .start_ms
                .zip(grant_ms)
                .map(|(spawn, grant)| spawn.saturating_add(grant));
            DispatchTiming {
                label: job.label.clone(),
                spawn_ms: job.start_ms,
                grant_ms,
                workload_started_ms: trace.and_then(|trace| trace.workload_started_ms),
                estimated_grant_ms,
            }
        })
        .collect::<Vec<_>>();
    let managed = arm.managed();
    let mut measured = timings
        .iter()
        .filter_map(|timing| {
            let clock = if managed {
                timing.estimated_grant_ms
            } else {
                timing.spawn_ms
            };
            clock.map(|ms| (ms, timing))
        })
        .collect::<Vec<_>>();
    measured.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.label.cmp(&b.1.label)));
    let observed = measured
        .iter()
        .map(|(_, timing)| timing.label.clone())
        .collect::<Vec<_>>();
    let mut mismatches = planned
        .iter()
        .zip(observed.iter())
        .enumerate()
        .filter(|(_, (planned, observed))| planned != observed)
        .map(|(position, (planned, observed))| {
            format!(
                "position {}: planned '{planned}', observed '{observed}'",
                position + 1
            )
        })
        .collect::<Vec<_>>();
    if observed.len() != planned.len() {
        mismatches.push(format!(
            "planned {} job(s) but timed {} with a measured {}",
            planned.len(),
            observed.len(),
            if managed { "grant" } else { "spawn" }
        ));
    }
    DispatchOrderAudit {
        order,
        timing_source: if managed {
            "spawn + client grant"
        } else {
            "spawn"
        },
        planned,
        observed,
        mismatches,
        timings,
    }
}

/// Releases jobs into `max_concurrent` slots and samples the slice while they run.
async fn drain_command_slots(
    ctx: &MixedContext<'_>,
    max_concurrent: usize,
    pending: &mut VecDeque<(JobInvocation, Command)>,
    start: tokio::time::Instant,
    limit: Duration,
    cancelled: &watch::Receiver<bool>,
    scopes: &mut BTreeMap<String, ScopeSample>,
) -> (Vec<(usize, MixedJobRecord)>, Vec<String>, u64) {
    let mut active = tokio::task::JoinSet::new();
    let mut completed: Vec<(usize, MixedJobRecord)> = Vec::new();
    let mut task_errors = Vec::new();
    let mut tick = tokio::time::interval(SCOPE_POLL_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut index = 0usize;
    loop {
        while !pending.is_empty() && active.len() < max_concurrent {
            let now_ms = elapsed_ms(start);
            let Some(position) = pending
                .iter()
                .position(|(job, _)| job.release_ms <= now_ms || *cancelled.borrow())
            else {
                break;
            };
            let (invocation, command) = pending.remove(position).expect("ready pending job");
            let remaining = if ctx.args.interactive_admission {
                limit.saturating_sub(Duration::from_millis(
                    now_ms.saturating_sub(invocation.release_ms),
                ))
            } else {
                limit
            };
            let cancelled = cancelled.clone();
            active.spawn(async move {
                (
                    index,
                    execute_job(invocation, command, start, remaining, &cancelled).await,
                )
            });
            index += 1;
        }
        if active.is_empty() && pending.is_empty() {
            break;
        }
        tokio::select! {
            _ = tick.tick() => sample_slice_scopes(&ctx.slice.path, scopes),
            joined = active.join_next(), if !active.is_empty() => {
                match joined {
                    Some(Ok((position, job))) => completed.push((position, job)),
                    Some(Err(error)) => task_errors.push(error.to_string()),
                    None => break,
                }
            }
        }
    }
    let elapsed = elapsed_ms(start);
    completed.sort_by_key(|(position, _)| *position);
    (completed, task_errors, elapsed)
}

fn attach_scope_samples(
    record: &mut MixedArmRecord,
    completed: Vec<(usize, MixedJobRecord)>,
    scopes: &BTreeMap<String, ScopeSample>,
) {
    for (_, mut job) in completed {
        if let Some(unit) = job.scope_unit.as_deref()
            && let Some(sample) = scopes.get(unit)
        {
            job.applied_limits.clone_from(&sample.limits);
            job.scope = sample.stats.clone();
        }
        record.jobs.push(job);
    }
    record.jobs_succeeded = record.jobs.iter().filter(|job| job.success).count();
    record.job_failures = record.jobs.len().saturating_sub(record.jobs_succeeded);
    if record.jobs_attempted > 0
        && record.jobs.len() == record.jobs_attempted
        && record.job_failures == 0
    {
        record.successful_makespan_ms = record.jobs.iter().map(|job| job.finished_ms).max();
    }
}

/// Per-scope sysfs sample accumulated while an arm runs.
#[derive(Debug, Default)]
struct ScopeSample {
    limits: Option<ScopeLimits>,
    stats: WorkerCgroupStats,
}

/// Samples the direct `*.scope` children of the dedicated slice; nested groups are never read.
fn sample_slice_scopes(slice: &Path, into: &mut BTreeMap<String, ScopeSample>) {
    let Ok(entries) = fs::read_dir(slice) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_scope = Path::new(&name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("scope"));
        if !is_scope {
            continue;
        }
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let sample = into.entry(name).or_default();
        let limits = ScopeLimits::read(&path);
        // Scope teardown can make individual cgroup files disappear between reads.
        if limits.high.is_some()
            && limits.max.is_some()
            && limits.swap_max.is_some()
            && limits.cpu_weight.is_some()
        {
            sample.limits = Some(limits);
        }
        if let Some(stats) = sample_scope(&path) {
            sample.stats.merge(&stats);
        }
    }
}

async fn verify_scope_cleanup(ctx: &MixedContext<'_>, record: &mut MixedArmRecord) {
    let remaining =
        wait_for_scope_cleanup(&ctx.slice.path, &SCOPE_PREFIXES, Duration::from_secs(3)).await;
    if remaining.is_empty() {
        return;
    }
    for unit in &remaining {
        let ours = record
            .jobs
            .iter()
            .any(|job| job.scope_unit.as_deref() == Some(unit.as_str()));
        if ours || unit.starts_with("tinycorgi-") {
            let path = ctx.slice.path.join(unit);
            stop_scope(Some(&path), Some(unit), &ctx.slice.path).await;
        }
    }
    record.leftover_scopes =
        wait_for_scope_cleanup(&ctx.slice.path, &SCOPE_PREFIXES, Duration::from_secs(2)).await;
    if !record.leftover_scopes.is_empty() {
        record.errors.push(format!(
            "scopes remain under shared slice: {:?}",
            record.leftover_scopes
        ));
    }
}

fn build_command(
    ctx: &MixedContext<'_>,
    arm: MixedArm,
    invocation: &JobInvocation,
    harness: Option<&BenchHarness<'_>>,
) -> anyhow::Result<Command> {
    let stdout = File::create(&invocation.log)?;
    let stderr = stdout.try_clone()?;
    let mut command = if arm.managed() {
        let harness = harness.context("managed arm requires a daemon harness")?;
        let mut command = Command::new(harness.tinycorgi_exe);
        command
            .args(["run", "--no-autostart", "--priority"])
            .arg(priority_flag(invocation.priority))
            .arg("--socket")
            .arg(harness.sock_path)
            .args(["--config"])
            .arg(harness.config_path)
            .arg("--")
            .args(&invocation.argv)
            .env("TINYCORGI_SESSION_ID", &invocation.session)
            .env("TINYCORGI_SLICE", &harness.linux_slice)
            .env(CLIENT_TRACE_FILE_ENV, &invocation.client_trace);
        command
    } else {
        let unit = invocation
            .unit
            .as_deref()
            .context("preset job missing unit name")?;
        let mut command = Command::new("systemd-run");
        command
            .args(["--user", "--scope", "--quiet", "--collect"])
            .arg(format!("--unit={unit}"))
            .arg(format!("--slice={}", ctx.slice.name))
            .arg(format!(
                "--property=MemoryHigh={}M",
                invocation.expected.memory_high_mib
            ))
            .arg(format!(
                "--property=MemoryMax={}M",
                invocation.expected.memory_max_mib
            ))
            .arg(format!(
                "--property=CPUWeight={}",
                invocation.expected.cpu_weight
            ))
            .arg("--property=MemoryAccounting=yes")
            .arg("--description=tinycorgi bench mixed preset arm")
            .arg("--")
            .args(&invocation.argv);
        command
    };
    command
        .current_dir(&invocation.cwd)
        .env_remove("TINYCORGI_LEASE")
        .stdin(std::process::Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .kill_on_drop(true);
    #[cfg(target_os = "linux")]
    command.process_group(0);
    Ok(command)
}

const fn priority_flag(priority: Priority) -> &'static str {
    match priority {
        Priority::Interactive => "interactive",
        Priority::Normal => "normal",
        Priority::Background => "background",
    }
}

async fn execute_job(
    invocation: JobInvocation,
    mut command: Command,
    arm_start: tokio::time::Instant,
    limit: Duration,
    cancelled: &watch::Receiver<bool>,
) -> MixedJobRecord {
    let mut record = new_job_record(&invocation, invocation.release_ms);
    if *cancelled.borrow() {
        record.termination = "interrupted";
        record.error = Some("comparison interrupted before launch".into());
        return record;
    }
    if limit.is_zero() {
        record.termination = "timeout";
        record.error = Some("command timed out while waiting for a slot".into());
        record.finished_ms = elapsed_ms(arm_start);
        return record;
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            record.termination = "spawn_error";
            record.error = Some(error.to_string());
            record.finished_ms = elapsed_ms(arm_start);
            return record;
        }
    };
    record.start_ms = Some(elapsed_ms(arm_start));
    let (termination, status) = wait_for_job(&mut child, limit, cancelled).await;
    record.termination = termination;
    if termination == "timeout" {
        record.error = Some(format!("command timed out after {limit:?}"));
    } else if termination == "interrupted" {
        record.error = Some("comparison interrupted".into());
    }
    apply_exit_status(&mut record, &status);
    record.finished_ms = elapsed_ms(arm_start);
    record.queue_wait_ms = record
        .start_ms
        .map(|start| start.saturating_sub(record.release_ms));
    record.exec_ms = record
        .start_ms
        .map(|start| record.finished_ms.saturating_sub(start));
    attach_client_trace(&invocation.client_trace, &mut record).await;
    if record.scope_unit.is_none() {
        record.scope_unit = record
            .lease_id
            .as_ref()
            .map(|id| format!("tinycorgi-{id}.scope"));
    }
    record
}

fn new_job_record(invocation: &JobInvocation, release_ms: u64) -> MixedJobRecord {
    MixedJobRecord {
        label: invocation.label.clone(),
        session: invocation.session.clone(),
        runner: invocation.runner.as_str(),
        priority: invocation.priority,
        argv: invocation.argv.clone(),
        cwd: invocation.cwd.clone(),
        expected_grant: invocation.expected.clone(),
        release_ms,
        start_ms: None,
        finished_ms: release_ms,
        termination: "not_started",
        exit_code: None,
        signal: None,
        reaped: false,
        success: false,
        error: None,
        log: invocation.log.clone(),
        scope_unit: invocation.unit.clone(),
        applied_limits: None,
        scope: WorkerCgroupStats::default(),
        client_trace: None,
        queue_wait_ms: None,
        exec_ms: None,
        allocated_workers: None,
        lease_id: None,
    }
}

/// Waits for the released child, terminating its process group when the arm is out of time.
async fn wait_for_job(
    child: &mut tokio::process::Child,
    limit: Duration,
    cancelled: &watch::Receiver<bool>,
) -> (&'static str, std::io::Result<std::process::ExitStatus>) {
    let deadline = tokio::time::sleep_until(tokio::time::Instant::now() + limit);
    tokio::pin!(deadline);
    let mut cancelled = cancelled.clone();
    let cancellation = async {
        let _ = cancelled.wait_for(|cancelled| *cancelled).await;
    };
    tokio::pin!(cancellation);
    let (termination, waited) = tokio::select! {
        status = child.wait() => ("exited", Some(status)),
        () = &mut deadline => ("timeout", None),
        () = &mut cancellation => ("interrupted", None),
    };
    match waited {
        Some(status) => (termination, status),
        None => (termination, crate::terminate_benchmark_job(child).await),
    }
}

fn apply_exit_status(
    record: &mut MixedJobRecord,
    status: &std::io::Result<std::process::ExitStatus>,
) {
    match status {
        Ok(status) => {
            record.exit_code = status.code();
            record.signal = status.signal();
            record.reaped = true;
            record.success = record.termination == "exited" && record.exit_code == Some(0);
        }
        Err(error) => {
            if record.termination == "exited" {
                record.termination = "wait_error";
            }
            let hint = record
                .error
                .take()
                .map_or_else(String::new, |seen| format!("{seen}. "));
            record.error = Some(format!("{hint}waiting for child failed: {error}"));
        }
    }
}

async fn attach_client_trace(path: &Path, record: &mut MixedJobRecord) {
    let Some(trace) = read_trace_retry::<ClientJobTrace>(path, 10).await else {
        return;
    };
    record.lease_id = (!trace.lease_id.is_empty()).then(|| trace.lease_id.clone());
    record.allocated_workers = (trace.allocated_workers > 0).then_some(trace.allocated_workers);
    record.queue_wait_ms = trace.queue_wait_ms().or(record.queue_wait_ms);
    record.exec_ms = trace.exec_ms().or(record.exec_ms);
    record.client_trace = Some(trace);
}

fn verify_arm(ctx: &MixedContext<'_>, record: &mut MixedArmRecord) {
    let mut errors = Vec::new();
    for job in &record.jobs {
        let label = &job.label;
        if job.start_ms.is_some() && !job.reaped {
            errors.push(format!("{label}: launched child was not confirmed reaped"));
        }
        if job.applied_limits.is_none() {
            errors.push(format!(
                "{label}: no applied sysfs limits were observed for {}",
                job.scope_unit.as_deref().unwrap_or("<unresolved scope>")
            ));
        }
        errors.extend(cap_mismatches(std::iter::once(job)));
        if record.arm.managed() {
            errors.extend(grant_mismatches(
                scheduler_grants(record),
                std::iter::once(job),
            ));
        }
    }
    if scope_topology(ctx.slice) != *ctx.topology {
        errors.push("shared slice or ancestor limits changed during the arm".into());
    }
    if record.arm.managed() {
        verify_managed_arm(record, &mut errors);
    }
    record.errors.extend(errors);
}

fn verify_managed_arm(record: &MixedArmRecord, errors: &mut Vec<String>) {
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
    // Real commands never append to `BENCH_LEASE_LOG`, so provenance is the client trace lease id
    // plus the matching raw grant in the scheduler trace.
    let distinct: std::collections::BTreeSet<&str> = record
        .jobs
        .iter()
        .filter_map(|job| job.lease_id.as_deref())
        .collect();
    if distinct.len() != record.jobs.len() {
        errors.push("managed jobs do not hold distinct lease ids".into());
    }
    for job in &record.jobs {
        if job.lease_id.is_none() {
            errors.push(format!("{}: no managed lease id was recorded", job.label));
        }
        if job
            .client_trace
            .as_ref()
            .is_some_and(|trace| trace.grant_ms.is_none())
        {
            errors.push(format!("{}: client trace recorded no grant", job.label));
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

fn scheduler_grants(record: &MixedArmRecord) -> &[GrantRecord] {
    record
        .scheduler
        .as_ref()
        .map_or(&[], |audit| audit.grants.as_slice())
}

/// Compares a job's sysfs limits with the caps its grant formula requires.
fn cap_mismatches<'a>(jobs: impl IntoIterator<Item = &'a MixedJobRecord>) -> Vec<String> {
    let mut errors = Vec::new();
    for job in jobs {
        let Some(limits) = job.applied_limits.as_ref() else {
            continue;
        };
        let expected_high = bytes(job.expected_grant.memory_high_mib);
        let expected_max = bytes(job.expected_grant.memory_max_mib);
        let expected_weight = job.expected_grant.cpu_weight.to_string();
        if limits.high.as_deref() != Some(expected_high.as_str()) {
            errors.push(format!(
                "{}: memory.high {:?} != {expected_high}",
                job.label, limits.high
            ));
        }
        if limits.max.as_deref() != Some(expected_max.as_str()) {
            errors.push(format!(
                "{}: memory.max {:?} != {expected_max}",
                job.label, limits.max
            ));
        }
        if limits.swap_max.as_deref() != Some(job.expected_grant.memory_swap_max) {
            errors.push(format!(
                "{}: memory.swap.max {:?} != {}",
                job.label, limits.swap_max, job.expected_grant.memory_swap_max
            ));
        }
        if limits.cpu_weight.as_deref() != Some(expected_weight.as_str()) {
            errors.push(format!(
                "{}: cpu.weight {:?} != {expected_weight}",
                job.label, limits.cpu_weight
            ));
        }
    }
    errors
}

/// Compares the daemon's raw scheduler grants with the caps the preset arms applied.
fn grant_mismatches<'a>(
    grants: &[GrantRecord],
    jobs: impl IntoIterator<Item = &'a MixedJobRecord>,
) -> Vec<String> {
    let mut errors = Vec::new();
    for job in jobs {
        let Some(lease) = job.lease_id.as_deref() else {
            continue;
        };
        let Some(grant) = grants.iter().find(|grant| grant.lease_id == lease) else {
            errors.push(format!(
                "{}: lease {lease} missing from the scheduler trace",
                job.label
            ));
            continue;
        };
        let expected = &job.expected_grant;
        if grant.workers != expected.workers {
            errors.push(format!(
                "{}: grant workers {} != {}",
                job.label, grant.workers, expected.workers
            ));
        }
        if grant.reservation_mb != expected.reservation_mb {
            errors.push(format!(
                "{}: grant reservation {} MiB != {} MiB",
                job.label, grant.reservation_mb, expected.reservation_mb
            ));
        }
        if grant.memory_high_mb != expected.memory_high_mib
            || grant.memory_max_mb != expected.memory_max_mib
            || grant.cpu_weight != expected.cpu_weight
        {
            errors.push(format!(
                "{}: grant limits ({}/{}/{}) != ({}/{}/{})",
                job.label,
                grant.memory_high_mb,
                grant.memory_max_mb,
                grant.cpu_weight,
                expected.memory_high_mib,
                expected.memory_max_mib,
                expected.cpu_weight
            ));
        }
        if grant.degraded_mode {
            errors.push(format!(
                "{}: lease {lease} was granted in degraded mode",
                job.label
            ));
        }
        if job.allocated_workers != Some(expected.workers) {
            errors.push(format!(
                "{}: client allocated workers {:?} != {}",
                job.label, job.allocated_workers, expected.workers
            ));
        }
    }
    errors
}

/// Bounds a probe sample to the aligned common window of a paired round.
fn window_p95_ms(ticks: &[ProbeTickRecord], window_ms: u64) -> Option<(f64, usize)> {
    let window_ticks =
        ticks.partition_point(|tick| tick.finished_ms.is_some_and(|ms| ms <= window_ms));
    let summary = summarize_probe_ticks(&ticks[..window_ticks]);
    (summary.samples >= MIN_PROBE_TICKS).then_some((summary.p95_ms, summary.samples))
}

#[derive(Debug, Serialize)]
struct RoundComparison {
    round: usize,
    order_position: BTreeMap<&'static str, usize>,
    common_window_ms: u64,
    one_slot_window_probe_ticks: usize,
    managed_window_probe_ticks: usize,
    one_slot_probe_p95_ms: f64,
    managed_probe_p95_ms: f64,
    probe_p95_ratio: f64,
    one_slot_makespan_ms: u64,
    managed_makespan_ms: u64,
    makespan_ratio: f64,
    one_slot_failures: usize,
    managed_failures: usize,
}

fn paired_comparisons(records: &[MixedArmRecord]) -> Vec<RoundComparison> {
    paired_comparisons_of(records, MixedArm::PresetOneSlot, MixedArm::ManagedDaemon)
}

fn paired_comparisons_of(
    records: &[MixedArmRecord],
    baseline: MixedArm,
    treatment: MixedArm,
) -> Vec<RoundComparison> {
    let mut comparisons = Vec::new();
    for round in records.as_chunks::<ARM_COUNT>().0 {
        let Some(one_slot) = round
            .iter()
            .find(|record| record.arm == baseline && record.eligible())
        else {
            continue;
        };
        let Some(managed) = round
            .iter()
            .find(|record| record.arm == treatment && record.eligible())
        else {
            continue;
        };
        let (Some(slot_makespan), Some(managed_makespan)) = (
            one_slot.successful_makespan_ms,
            managed.successful_makespan_ms,
        ) else {
            continue;
        };
        // Never compare one arm's whole-run p95 against a shorter arm's: use a shared window.
        let common_window_ms = slot_makespan.min(managed_makespan);
        let Some((slot_p95, slot_ticks)) = window_p95_ms(&one_slot.probe_ticks, common_window_ms)
        else {
            continue;
        };
        let Some((managed_p95, managed_ticks)) =
            window_p95_ms(&managed.probe_ticks, common_window_ms)
        else {
            continue;
        };
        if slot_p95 <= 0.0 {
            continue;
        }
        comparisons.push(RoundComparison {
            round: one_slot.round,
            order_position: round
                .iter()
                .map(|record| (record.arm.slug(), record.position))
                .collect(),
            common_window_ms,
            one_slot_window_probe_ticks: slot_ticks,
            managed_window_probe_ticks: managed_ticks,
            one_slot_probe_p95_ms: slot_p95,
            managed_probe_p95_ms: managed_p95,
            probe_p95_ratio: managed_p95 / slot_p95,
            one_slot_makespan_ms: slot_makespan,
            managed_makespan_ms: managed_makespan,
            makespan_ratio: ratio_u64(managed_makespan, slot_makespan),
            one_slot_failures: one_slot.job_failures,
            managed_failures: managed.job_failures,
        });
    }
    comparisons
}

#[allow(clippy::cast_precision_loss)]
fn ratio_u64(managed: u64, slot: u64) -> f64 {
    managed as f64 / slot as f64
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

fn evaluate_criteria(
    records: &[MixedArmRecord],
    comparisons: &[RoundComparison],
    attempted_rounds: usize,
    reference_contract: bool,
    args: &CompareMixedAdmissionArgs,
) -> Vec<CriterionOutcome> {
    let median_probe = median_f64(
        &comparisons
            .iter()
            .map(|comparison| comparison.probe_p95_ratio)
            .collect::<Vec<_>>(),
    );
    let median_makespan = median_f64(
        &comparisons
            .iter()
            .map(|comparison| comparison.makespan_ratio)
            .collect::<Vec<_>>(),
    );
    let one_slot_failures: usize = records
        .iter()
        .filter(|record| record.arm == MixedArm::PresetOneSlot)
        .map(|record| record.job_failures)
        .sum();
    let managed_failures: usize = records
        .iter()
        .filter(|record| record.arm == MixedArm::ManagedDaemon)
        .map(|record| record.job_failures)
        .sum();
    let both_failure_arms = records
        .iter()
        .any(|record| record.arm == MixedArm::PresetOneSlot)
        && records
            .iter()
            .any(|record| record.arm == MixedArm::ManagedDaemon);
    vec![
        probe_tick_criterion(records),
        cap_criterion(records),
        grant_criterion(records),
        CriterionOutcome {
            id: "mixed_no_added_failures",
            requirement: "daemon arm adds no job failures over the one-slot arm",
            measurement: format!("daemon={managed_failures} one_slot={one_slot_failures}"),
            status: if !both_failure_arms {
                GateStatus::Incomplete
            } else if managed_failures <= one_slot_failures {
                GateStatus::Pass
            } else {
                GateStatus::Fail
            },
        },
        ratio_criterion(
            "mixed_probe_p95",
            "median paired daemon/one_slot common-window probe p95 within the registered bound",
            median_probe,
            args.p95_ratio_limit,
            comparisons.len(),
            attempted_rounds,
            reference_contract,
            |value| format!("{value:.3}"),
        ),
        ratio_criterion(
            "mixed_makespan",
            "median paired daemon/one_slot makespan within the registered bound",
            median_makespan,
            args.makespan_ratio_limit,
            comparisons.len(),
            attempted_rounds,
            reference_contract,
            |value| format!("{value:.3}"),
        ),
    ]
}

fn probe_tick_criterion(records: &[MixedArmRecord]) -> CriterionOutcome {
    const ID: &str = "mixed_probe_ticks";
    const REQUIREMENT: &str = "every attempted arm records at least 40 successful probe ticks";
    let attempted: Vec<&MixedArmRecord> = records
        .iter()
        .filter(|record| record.information_gathered())
        .collect();
    if attempted.is_empty() {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "no arm attempted any job".to_string(),
            status: GateStatus::Incomplete,
        };
    }
    let short: Vec<String> = attempted
        .iter()
        .filter(|record| record.probe_samples.unwrap_or_default() < MIN_PROBE_TICKS)
        .map(|record| {
            format!(
                "r{} {}={}",
                record.round,
                record.arm.slug(),
                record.probe_samples.unwrap_or_default()
            )
        })
        .collect();
    let status = if short.is_empty() {
        GateStatus::Pass
    } else {
        GateStatus::Incomplete
    };
    let measurement = if short.is_empty() {
        format!(
            "{} arm(s) recorded >= {MIN_PROBE_TICKS} ticks",
            attempted.len()
        )
    } else {
        format!(
            "arms below {MIN_PROBE_TICKS} successful ticks: {}",
            short.join(", ")
        )
    };
    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn cap_criterion(records: &[MixedArmRecord]) -> CriterionOutcome {
    const ID: &str = "mixed_sysfs_caps";
    const REQUIREMENT: &str =
        "every job of every arm ran with the MemoryHigh/MemoryMax/swap/CPU caps of its grant";
    let jobs: Vec<&MixedJobRecord> = records
        .iter()
        .flat_map(|record| record.jobs.iter())
        .collect();
    if jobs.is_empty() {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "no job was attempted".to_string(),
            status: GateStatus::Incomplete,
        };
    }
    let missing = jobs
        .iter()
        .filter(|job| job.applied_limits.is_none())
        .count();
    let mismatches = cap_mismatches(jobs.iter().copied());
    let status = if mismatches.is_empty() && missing == 0 {
        GateStatus::Pass
    } else {
        GateStatus::Fail
    };
    let measurement = if mismatches.is_empty() && missing == 0 {
        format!(
            "{} job(s) matched their grant-derived sysfs caps",
            jobs.len()
        )
    } else {
        format!(
            "{} mismatch(es), {missing} job(s) without an observed scope: {}",
            mismatches.len(),
            summarize(&mismatches)
        )
    };
    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn grant_criterion(records: &[MixedArmRecord]) -> CriterionOutcome {
    const ID: &str = "mixed_daemon_grants";
    const REQUIREMENT: &str =
        "every daemon grant reproduces the caps the preset arms applied, without degradation";
    let managed: Vec<&MixedArmRecord> = records
        .iter()
        .filter(|record| record.arm.managed())
        .collect();
    if managed.is_empty() {
        return CriterionOutcome {
            id: ID,
            requirement: REQUIREMENT,
            measurement: "the daemon arm did not run".to_string(),
            status: GateStatus::Incomplete,
        };
    }
    let mut mismatches = Vec::new();
    let mut jobs = 0usize;
    let mut missing_leases = 0usize;
    for record in &managed {
        jobs = jobs.saturating_add(record.jobs.len());
        missing_leases = missing_leases.saturating_add(
            record
                .jobs
                .iter()
                .filter(|job| job.lease_id.is_none())
                .count(),
        );
        mismatches.extend(grant_mismatches(scheduler_grants(record), &record.jobs));
    }
    if missing_leases > 0 {
        mismatches.push(format!(
            "{missing_leases} managed job(s) recorded no lease id"
        ));
    }
    let status = if mismatches.is_empty() {
        GateStatus::Pass
    } else {
        GateStatus::Fail
    };
    let measurement = if mismatches.is_empty() {
        format!("{jobs} daemon job(s) matched their raw grants")
    } else {
        format!(
            "{} mismatch(es): {}",
            mismatches.len(),
            summarize(&mismatches)
        )
    };
    CriterionOutcome {
        id: ID,
        requirement: REQUIREMENT,
        measurement,
        status,
    }
}

fn summarize(messages: &[String]) -> String {
    const LIMIT: usize = 3;
    let mut text = messages
        .iter()
        .take(LIMIT)
        .cloned()
        .collect::<Vec<_>>()
        .join("; ");
    if messages.len() > LIMIT {
        use std::fmt::Write as _;
        let _ = write!(text, "; (+{} more)", messages.len() - LIMIT);
    }
    text
}

fn ratio_criterion(
    id: &'static str,
    requirement: &'static str,
    median: Option<f64>,
    limit: Option<f64>,
    paired_rounds: usize,
    attempted_rounds: usize,
    reference_contract: bool,
    format: impl Fn(f64) -> String,
) -> CriterionOutcome {
    let (status, measurement) = match limit {
        None => {
            let raw = median.map_or_else(|| "absent".to_string(), &format);
            (
                GateStatus::Incomplete,
                format!("no threshold was pre-registered for this follow-up; raw median={raw}"),
            )
        }
        Some(_) if !reference_contract => (
            GateStatus::Incomplete,
            "smoke or mismatched-scale run: ratios are not scored".to_string(),
        ),
        Some(_) if paired_rounds < attempted_rounds => (
            GateStatus::Incomplete,
            format!(
                "only {paired_rounds} of {attempted_rounds} attempted rounds paired; unpaired rounds stay in arms"
            ),
        ),
        Some(_) if paired_rounds == 0 => (
            GateStatus::Incomplete,
            format!("no paired rounds across {attempted_rounds} attempted rounds"),
        ),
        Some(limit) => {
            let value = median.unwrap_or_default();
            (
                if value <= limit {
                    GateStatus::Pass
                } else {
                    GateStatus::Fail
                },
                format!(
                    "median={} over {paired_rounds} paired of {attempted_rounds} attempted rounds (limit {limit})",
                    format(value)
                ),
            )
        }
    };
    CriterionOutcome {
        id,
        requirement,
        measurement,
        status,
    }
}

/// Pre-registered contract a scored reference run must satisfy: explicit W=4, 400 ms probe
/// cadence, a `MemoryHigh=max` parent with exactly 9600 MiB RAM and 2048 MiB swap, and at least
/// 4 cores / 14 GiB RAM. Anything smaller measures plumbing only and stays smoke evidence.
fn reference_contract_ok(
    args: &CompareMixedAdmissionArgs,
    host: &HostPressureSample,
    slice: &SharedSlice,
    plan: &CasePlan,
) -> bool {
    let (p95_limit, makespan_limit) = args.ratio_limits();
    args.mode == ExperimentMode::Reference
        && args.workers.get() == REFERENCE_WORKERS
        && args.probe_interval_ms.get() == REFERENCE_PROBE_INTERVAL_MS
        && p95_limit.is_some_and(|limit| limit.is_finite() && limit > 0.0)
        && makespan_limit.is_some_and(|limit| limit.is_finite() && limit > 0.0)
        && host.mem_total_mb >= REFERENCE_MIN_HOST_MIB
        && host.logical_cores >= REFERENCE_MIN_CORES
        // This follow-up measures admission only: the shared slice keeps `MemoryHigh=max` and the
        // pre-registered hard/swap caps, so no `MemoryHigh` experiment is folded into these numbers.
        && slice.limits.high.as_deref() == Some("max")
        && parse_limit(slice.limits.max.as_deref())
            == Some(REFERENCE_PARENT_MAX_MIB.saturating_mul(1024 * 1024))
        && parse_limit(slice.limits.swap_max.as_deref())
            == Some(REFERENCE_PARENT_SWAP_MIB.saturating_mul(1024 * 1024))
        && plan.jobs.iter().all(|job| {
            parse_limit(slice.limits.max.as_deref()).is_some_and(|limit| {
                limit >= job.expected.memory_max_mib.saturating_mul(1024 * 1024)
            })
        })
}

fn matching_rounds(
    records: &[MixedArmRecord],
    matches: impl Fn(&MixedArmRecord) -> bool,
) -> Vec<usize> {
    records
        .as_chunks::<ARM_COUNT>()
        .0
        .iter()
        .filter(|round| round.iter().all(&matches))
        .map(|round| round[0].round)
        .collect()
}

fn comparison_report(
    ctx: &MixedContext<'_>,
    host: &HostPressureSample,
    records: &[MixedArmRecord],
    errors: &[String],
    interrupted: bool,
) -> serde_json::Value {
    // Coverage answers "did every arm of this order actually run"; only washed-out arms with a
    // measured makespan become `eligible_rounds` and feed the paired ratios.
    let eligible_rounds = matching_rounds(records, MixedArmRecord::eligible);
    let covered_rounds = matching_rounds(records, MixedArmRecord::information_gathered);
    let orders = ctx.args.orders();
    let all_orders_measured = (0..orders.len()).all(|order| {
        covered_rounds
            .iter()
            .any(|round| (round - 1) % orders.len() == order)
    });
    let attempted_rounds = &covered_rounds;
    let comparisons = if ctx.args.interactive_admission {
        paired_comparisons_of(
            records,
            MixedArm::ManagedDaemon,
            MixedArm::ManagedInteractiveProbe,
        )
    } else {
        paired_comparisons(records)
    };
    let paired: std::collections::BTreeSet<usize> = comparisons
        .iter()
        .map(|comparison| comparison.round)
        .collect();
    let unpaired_rounds = attempted_rounds
        .iter()
        .copied()
        .filter(|round| !paired.contains(round))
        .collect::<Vec<_>>();
    let reference_contract_met = reference_contract_ok(ctx.args, host, ctx.slice, ctx.plan);
    let criteria = if ctx.args.interactive_admission {
        interactive_criteria(
            records,
            &comparisons,
            covered_rounds.len(),
            reference_contract_met && all_orders_measured,
            ctx.args.ratio_limits(),
        )
    } else {
        evaluate_criteria(
            records,
            &comparisons,
            attempted_rounds.len(),
            reference_contract_met,
            ctx.args,
        )
    };
    let criteria_passed = criteria
        .iter()
        .all(|criterion| criterion.status == GateStatus::Pass);
    let mut report = serde_json::json!({
        "schema_version": 1,
        "experiment": "c1b_mixed_admission",
        "host": host_json(host, ctx.plan),
        "host_config_toml": C1_HOST_CONFIG_TOML,
        "shared_slice": ctx.slice,
        "case": case_json(ctx.plan),
        "mode": ctx.args.mode,
        "workers": ctx.args.workers,
        "orders": orders,
        "first_round": ctx.args.first_round,
        "requested_rounds": ctx.args.repeat.map_or(orders.len(), NonZeroUsize::get),
        "probe_interval_ms": ctx.args.probe_interval_ms,
        "min_probe_ticks": MIN_PROBE_TICKS,
        "common_window_policy": "min(one_slot_makespan, daemon_makespan) per paired round; include probes that completed inside the common window",
        "registered_ratio_limits": {
            "probe_p95": ctx.args.p95_ratio_limit,
            "makespan": ctx.args.makespan_ratio_limit,
        },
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
    });
    if ctx.args.interactive_admission {
        annotate_interactive_report(&mut report, ctx.args, ctx.plan, records, &comparisons);
    }
    report
}

fn host_json(host: &HostPressureSample, plan: &CasePlan) -> serde_json::Value {
    let pool_pct = plan
        .jobs
        .first()
        .map_or(0, |job| job.expected.max_managed_memory_pct);
    serde_json::json!({
        "memory_total_mib": host.mem_total_mb,
        "memory_available_mib": host.mem_available_mb,
        "logical_cores": host.logical_cores,
        "memory_reserve_mib": plan.jobs.first().map_or(0, |job| job.expected.memory_reserve_mb),
        "max_managed_memory_pct": pool_pct,
        "managed_pool_mib": host.mem_total_mb.saturating_mul(u64::from(pool_pct)) / 100,
    })
}

fn case_json(plan: &CasePlan) -> serde_json::Value {
    serde_json::json!({
        "label": plan.label,
        "path": plan.path,
        "scratch_root": plan.scratch_root,
        "argv_template": plan.jobs.iter().map(|job| serde_json::json!({
            "label": job.label,
            "argv": job.argv_template,
        })).collect::<Vec<_>>(),
        "jobs": plan.jobs.iter().map(|job| serde_json::json!({
            "label": job.label,
            "runner": job.runner.as_str(),
            "priority": job.priority,
            "cwd": job.cwd,
            "argv": job.argv_template,
            "expected_grant": job.expected,
        })).collect::<Vec<_>>(),
    })
}

fn annotate_interactive_report(
    report: &mut serde_json::Value,
    args: &CompareMixedAdmissionArgs,
    plan: &CasePlan,
    records: &[MixedArmRecord],
    comparisons: &[RoundComparison],
) {
    report["experiment"] = serde_json::json!("mixed_interactive_admission");
    report["interactive_release_delay_ms"] = serde_json::json!(args.interactive_release_delay_ms);
    report["interactive_probe_variant"] = serde_json::json!(args.interactive_probe_variant);
    report["interactive_host_config_toml"] = serde_json::json!(
        args.interactive_probe_variant
            .host_config(args.micro_stagger_delay_ms)
    );
    report["micro_stagger_delay_ms"] = serde_json::json!(
        matches!(
            args.interactive_probe_variant,
            InteractiveProbeVariant::MicroStagger
        )
        .then(|| args
            .micro_stagger_delay_ms
            .unwrap_or(DEFAULT_MICRO_STAGGER_DELAY_MS))
    );
    report["micro_stagger_window_behavior"] = serde_json::json!(MICRO_STAGGER_WINDOW_BEHAVIOR);
    report["dispatch_plan"] = serde_json::json!(args.dispatch_plan);
    if let Some(lead) = args.ordered_lead_ms {
        report["ordered_lead_ms"] = serde_json::json!(lead);
    }
    report["release_schedule_ms"] = serde_json::json!(release_schedule(plan, args));
    let release_mismatches = release_mismatches(records);
    let order_mismatches = dispatch_mismatches(records);
    report["release_mismatches"] = serde_json::json!(release_mismatches);
    report["dispatch_order_mismatches"] = serde_json::json!(order_mismatches);
    report["static_dispatch_policy"] = serde_json::json!(
        "preset slots admit released commands in submission order; FIFO within a slot"
    );
    let (p95, makespan) = args.ratio_limits();
    report["registered_ratio_limits"] = serde_json::json!({"probe_p95": p95, "makespan": makespan, "interactive_completion_ms": INTERACTIVE_COMPLETION_LIMIT_MS});
    report["common_window_policy"] = serde_json::json!(
        "include completed probes up to the earlier successful makespan of the two arms"
    );
    let pairs = |rows: &[RoundComparison]| {
        rows.iter().map(|pair| serde_json::json!({
        "round": pair.round, "order_position": pair.order_position, "common_window_ms": pair.common_window_ms,
        "probe_p95_ratio": pair.probe_p95_ratio, "makespan_ratio": pair.makespan_ratio,
        "baseline_ticks": pair.one_slot_window_probe_ticks, "treatment_ticks": pair.managed_window_probe_ticks,
    })).collect::<Vec<_>>()
    };
    report["comparisons"] = serde_json::json!(pairs(comparisons));
    report["treatment_vs_priority_one_slot"] = serde_json::json!(pairs(&paired_comparisons_of(
        records,
        MixedArm::PresetOneSlot,
        MixedArm::ManagedInteractiveProbe
    )));
    report["treatment_vs_priority_two_slots"] = serde_json::json!(pairs(&paired_comparisons_of(
        records,
        MixedArm::PresetTwoSlot,
        MixedArm::ManagedInteractiveProbe
    )));
    report["interactive_jobs"] = serde_json::json!(records.iter().flat_map(|arm| arm.jobs.iter()
        .filter(|job| job.priority == Priority::Interactive)
        .map(|job| serde_json::json!({"round": arm.round, "arm": arm.arm, "label": job.label, "submit_to_exit_ms": interactive_completion_ms(job)})))
        .collect::<Vec<_>>());
}

fn interactive_completion_ms(job: &MixedJobRecord) -> Option<u64> {
    job.success
        .then(|| job.finished_ms.saturating_sub(job.release_ms))
}

/// Release offset each job of the manifest is planned at; the same schedule is used by every arm.
fn release_schedule(plan: &CasePlan, args: &CompareMixedAdmissionArgs) -> BTreeMap<String, u64> {
    let order = resolved_dispatch_order(args.dispatch_plan, args.interactive_admission, true);
    let leader = planned_job_order(&plan.jobs, order).first().copied();
    plan.jobs
        .iter()
        .enumerate()
        .map(|(index, job)| {
            let release_ms = if let Some(lead) = args.ordered_lead_ms {
                if Some(index) == leader { 0 } else { lead.get() }
            } else if job.priority == Priority::Interactive {
                args.interactive_release_delay_ms
            } else {
                0
            };
            (job.label.clone(), release_ms)
        })
        .collect()
}

/// Verifies every arm of a measured round released the same job at the same offset.
fn release_mismatches(records: &[MixedArmRecord]) -> Vec<String> {
    let mut mismatches = Vec::new();
    for round in records.as_chunks::<ARM_COUNT>().0 {
        let Some(first) = round.first() else {
            continue;
        };
        let expected = first
            .jobs
            .iter()
            .map(|job| (job.label.clone(), job.release_ms))
            .collect::<BTreeMap<_, _>>();
        for arm in &round[1..] {
            for job in &arm.jobs {
                if expected.get(&job.label) != Some(&job.release_ms) {
                    mismatches.push(format!(
                        "round {} {}: {} released at {} ms, first arm at {:?} ms",
                        arm.round,
                        arm.arm.slug(),
                        job.label,
                        job.release_ms,
                        expected.get(&job.label)
                    ));
                }
            }
        }
    }
    mismatches
}

/// Reports each arm whose measured dispatch order differed from its planned order.
fn dispatch_mismatches(records: &[MixedArmRecord]) -> Vec<serde_json::Value> {
    records
        .iter()
        .filter_map(|arm| {
            let dispatch = arm.dispatch.as_ref()?;
            (!dispatch.mismatches.is_empty()).then(|| {
                serde_json::json!({
                    "round": arm.round,
                    "arm": arm.arm,
                    "order": dispatch.order,
                    "timing_source": dispatch.timing_source,
                    "planned": dispatch.planned,
                    "observed": dispatch.observed,
                    "mismatches": dispatch.mismatches,
                })
            })
        })
        .collect()
}

fn interactive_criteria(
    records: &[MixedArmRecord],
    comparisons: &[RoundComparison],
    rounds: usize,
    reference: bool,
    limits: (Option<f64>, Option<f64>),
) -> Vec<CriterionOutcome> {
    let mut completion_ms = Vec::new();
    let mut failed = false;
    for arm in records
        .iter()
        .filter(|arm| arm.arm == MixedArm::ManagedInteractiveProbe)
    {
        failed |= arm.job_failures > 0;
        completion_ms.extend(
            arm.jobs
                .iter()
                .filter(|job| job.priority == Priority::Interactive)
                .filter_map(interactive_completion_ms),
        );
    }
    let completion_status = if !reference || rounds == 0 {
        GateStatus::Incomplete
    } else if failed
        || completion_ms
            .iter()
            .any(|ms| *ms > INTERACTIVE_COMPLETION_LIMIT_MS)
    {
        GateStatus::Fail
    } else if completion_ms.len() != rounds {
        GateStatus::Incomplete
    } else {
        GateStatus::Pass
    };
    let median = |metric: fn(&RoundComparison) -> f64| {
        median_f64(&comparisons.iter().map(metric).collect::<Vec<_>>())
    };
    vec![
        probe_tick_criterion(records),
        cap_criterion(records),
        grant_criterion(records),
        CriterionOutcome {
            id: "interactive_completion",
            requirement: "all treatment jobs succeed and each interactive job finishes within 5000 ms of release",
            measurement: format!("submit-to-exit ms: {completion_ms:?}; job failure: {failed}"),
            status: completion_status,
        },
        ratio_criterion(
            "interactive_probe_p95",
            "paired treatment / current daemon common-window p95",
            median(|pair| pair.probe_p95_ratio),
            limits.0,
            comparisons.len(),
            rounds,
            reference,
            |ratio| format!("{ratio:.3}"),
        ),
        ratio_criterion(
            "interactive_makespan",
            "paired treatment / current daemon makespan",
            median(|pair| pair.makespan_ratio),
            limits.1,
            comparisons.len(),
            rounds,
            reference,
            |ratio| format!("{ratio:.3}"),
        ),
    ]
}

fn print_summary(report: &serde_json::Value, path: &Path) {
    println!(
        "\nB-MATCH mixed admission comparison: {} (reference_contract={}, complete={}, criteria_passed={}, eligible_rounds={}, all_orders={})",
        path.display(),
        report["reference_contract_met"],
        report["comparison_complete"],
        report["criteria_passed"],
        report["eligible_rounds"],
        report["all_orders_measured"]
    );
    println!(
        "{:<20} {:>6} {:>10} {:>12} {:>10} {:>6} {:>7}",
        "Arm", "Round", "Makespan", "ProbeP95", "Succeeded", "Failed", "Errors"
    );
    if let Some(arms) = report["arms"].as_array() {
        for arm in arms {
            let makespan = arm["successful_makespan_ms"]
                .as_u64()
                .map_or_else(|| "-".to_string(), |ms| format!("{ms}ms"));
            let p95 = arm["probe_p95_ms"]
                .as_f64()
                .map_or_else(|| "-".to_string(), |value| format!("{value:.2}ms"));
            println!(
                "{:<20} {:>6} {:>10} {:>12} {:>10} {:>6} {:>7}",
                arm["arm"].as_str().unwrap_or("-"),
                arm["round"],
                makespan,
                p95,
                format!(
                    "{}/{}",
                    arm["jobs_succeeded"].as_u64().unwrap_or_default(),
                    arm["jobs_attempted"].as_u64().unwrap_or_default()
                ),
                arm["job_failures"].as_u64().unwrap_or_default(),
                arm["errors"].as_array().map_or(0, Vec::len),
            );
        }
    }
    for comparison in report["comparisons"].as_array().into_iter().flatten() {
        println!(
            "  round {}: window={}ms paired p95={:.3}, paired makespan={:.3}",
            comparison["round"],
            comparison["common_window_ms"],
            comparison["probe_p95_ratio"].as_f64().unwrap_or_default(),
            comparison["makespan_ratio"].as_f64().unwrap_or_default()
        );
    }
    if let Some(order) = report.get("dispatch_plan") {
        println!(
            "  plan={order} variant={} release_mismatches={} order_mismatches={}",
            report["interactive_probe_variant"].as_str().unwrap_or("-"),
            report["release_mismatches"].as_array().map_or(0, Vec::len),
            report["dispatch_order_mismatches"]
                .as_array()
                .map_or(0, Vec::len),
        );
    }
    for criterion in report["criteria"].as_array().into_iter().flatten() {
        println!(
            "  [{:?}] {} — {}",
            criterion["status"], criterion["requirement"], criterion["measurement"]
        );
    }
}

fn elapsed_ms(start: tokio::time::Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c1_config() -> HostConfig {
        HostConfig::from_toml_str(C1_HOST_CONFIG_TOML).expect("valid C1 host config")
    }

    fn planned(
        cfg: &HostConfig,
        label: &str,
        runner: RunnerKind,
        priority: Priority,
        workers: u32,
    ) -> PlannedJob {
        PlannedJob {
            label: label.to_string(),
            session: format!("mixed_{label}"),
            runner,
            priority,
            cwd: PathBuf::from("/work"),
            argv_template: vec!["/usr/bin/tool".to_string()],
            expected: PredictedJob::derive_for(cfg, runner.as_str(), priority, workers),
        }
    }

    fn plan(cfg: &HostConfig) -> CasePlan {
        CasePlan {
            label: "mixed-unit".to_string(),
            path: PathBuf::from("/cases/mixed.json"),
            scratch_root: None,
            jobs: vec![
                planned(cfg, "build_a", RunnerKind::Cargo, Priority::Normal, 1),
                planned(cfg, "probe_b", RunnerKind::Pytest, Priority::Interactive, 2),
            ],
        }
    }

    fn host(mem_total_mb: u64, logical_cores: u32) -> HostPressureSample {
        HostPressureSample {
            mem_total_mb,
            mem_available_mb: mem_total_mb / 2,
            logical_cores,
            psi_memory_some_avg10: Some(0.0),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        }
    }

    fn slice(high: &str, max_mib: u64, swap_mib: u64, path: &str) -> SharedSlice {
        SharedSlice {
            path: PathBuf::from(path),
            name: "tinycorgi_mixed.slice".to_string(),
            limits: ScopeLimits {
                high: Some(high.to_string()),
                max: Some(bytes(max_mib)),
                swap_max: Some(bytes(swap_mib)),
                cpu_weight: Some("100".to_string()),
            },
            ancestors: BTreeMap::new(),
        }
    }

    fn tick(total_ms: f64, finished_ms: u64) -> ProbeTickRecord {
        ProbeTickRecord {
            total_ms,
            git_ms: total_ms / 2.0,
            io_ms: total_ms / 4.0,
            scheduling_ms: 0.0,
            finished_ms: Some(finished_ms),
            ok: true,
        }
    }

    fn ticks(count: usize, total_ms: f64) -> Vec<ProbeTickRecord> {
        (0..count)
            .map(|index| tick(total_ms, index as u64 * 100))
            .collect()
    }

    fn job_record(
        expected: PredictedJob,
        label: &str,
        runner: RunnerKind,
        applied: Option<ScopeLimits>,
    ) -> MixedJobRecord {
        let unit = format!("mixed-{label}.scope");
        let workers = expected.workers;
        MixedJobRecord {
            label: label.to_string(),
            session: format!("mixed_{label}"),
            runner: runner.as_str(),
            priority: Priority::Normal,
            argv: vec!["/usr/bin/tool".to_string()],
            cwd: PathBuf::from("/work"),
            expected_grant: expected,
            release_ms: 0,
            start_ms: Some(1),
            finished_ms: 10,
            termination: "exited",
            exit_code: Some(0),
            signal: None,
            reaped: true,
            success: true,
            error: None,
            log: PathBuf::from("/out/log"),
            scope_unit: Some(unit),
            applied_limits: applied,
            scope: WorkerCgroupStats::default(),
            client_trace: None,
            queue_wait_ms: Some(0),
            exec_ms: Some(9),
            allocated_workers: Some(workers),
            lease_id: Some(format!("lease-{label}")),
        }
    }

    fn job_with_timing(
        cfg: &HostConfig,
        label: &str,
        runner: RunnerKind,
        spawn_ms: u64,
        grant_ms: Option<u64>,
    ) -> MixedJobRecord {
        let mut record = job_record(
            PredictedJob::derive_for(cfg, runner.as_str(), Priority::Normal, 1),
            label,
            runner,
            None,
        );
        record.start_ms = Some(spawn_ms);
        record.client_trace = grant_ms.map(|grant| ClientJobTrace {
            request_ms: Some(0),
            grant_ms: Some(grant),
            workload_started_ms: Some(grant.saturating_add(5)),
            workload_exited_ms: None,
            client_finished_ms: grant.saturating_add(10),
            allocated_workers: 1,
            lease_id: format!("lease-{label}"),
            queue_reasons: Vec::new(),
            memory_high_events: 0,
            oom_kills: 0,
            exit_code: 0,
        });
        record
    }

    fn granted_limits(expected: &PredictedJob) -> ScopeLimits {
        ScopeLimits {
            high: Some(bytes(expected.memory_high_mib)),
            max: Some(bytes(expected.memory_max_mib)),
            swap_max: Some(expected.memory_swap_max.to_string()),
            cpu_weight: Some(expected.cpu_weight.to_string()),
        }
    }

    fn arm(
        round: usize,
        position: usize,
        arm: MixedArm,
        cfg: &HostConfig,
        makespan: Option<u64>,
        probe_ticks: Vec<ProbeTickRecord>,
    ) -> MixedArmRecord {
        let jobs = plan(cfg)
            .jobs
            .iter()
            .map(|job| {
                let mut record = job_record(
                    job.expected.clone(),
                    &job.label,
                    job.runner,
                    Some(granted_limits(&job.expected)),
                );
                record.finished_ms = makespan.unwrap_or(record.finished_ms);
                record
            })
            .collect::<Vec<_>>();
        let mut record = MixedArmRecord::new(
            round,
            position,
            arm,
            jobs.len(),
            PreRunPressure {
                settled_cleanly: true,
                ..PreRunPressure::default()
            },
        );
        record.jobs = jobs;
        record.jobs_attempted = plan(cfg).jobs.len();
        record.jobs_succeeded = record.jobs_attempted;
        record.successful_makespan_ms = makespan;
        record.probe_samples = Some(probe_ticks.len());
        record.probe_p95_ms = (!probe_ticks.is_empty()).then_some(probe_ticks[0].total_ms);
        record.probe_failed_ticks = Some(0);
        record.probe_ticks = probe_ticks;
        record.scheduler = Some(SchedulerAudit {
            trace: PathBuf::from("/out/trace.jsonl"),
            steps: 1,
            complete: true,
            grants: record
                .jobs
                .iter()
                .filter_map(|job| {
                    let expected = &job.expected_grant;
                    Some(GrantRecord {
                        lease_id: job.lease_id.clone()?,
                        session_id: job.session.clone(),
                        workers: expected.workers,
                        reservation_mb: expected.reservation_mb,
                        memory_high_mb: expected.memory_high_mib,
                        memory_max_mb: expected.memory_max_mib,
                        cpu_weight: expected.cpu_weight,
                        degraded_mode: false,
                    })
                })
                .collect(),
            errors: Vec::new(),
        });
        record.lease_probe = Some(LeaseProbeRecord {
            lease_id: Some("probe-lease".to_string()),
            exit_code: Some(0),
            stderr: String::new(),
        });
        record
    }

    fn args(slice: PathBuf) -> CompareMixedAdmissionArgs {
        CompareMixedAdmissionArgs {
            shared_slice: slice,
            case: PathBuf::from("/cases/mixed.json"),
            scratch_dir: None,
            out: PathBuf::from("/out/mixed"),
            workers: NonZeroU32::new(1).expect("nonzero workers"),
            repeat: None,
            first_round: NonZeroUsize::new(1).expect("nonzero first round"),
            probe_interval_ms: NonZeroU64::new(REFERENCE_PROBE_INTERVAL_MS)
                .expect("nonzero interval"),
            settle_secs: NonZeroU64::new(40).expect("nonzero settle"),
            timeout_secs: NonZeroU64::new(300).expect("nonzero timeout"),
            mode: ExperimentMode::Reference,
            p95_ratio_limit: Some(0.90),
            makespan_ratio_limit: Some(1.10),
            interactive_admission: false,
            interactive_release_delay_ms: 0,
            interactive_probe_variant: InteractiveProbeVariant::Control,
            micro_stagger_delay_ms: None,
            dispatch_plan: DispatchPlan::Legacy,
            ordered_lead_ms: None,
            tinycorgi_bin: None,
        }
    }

    fn registered_args() -> CompareMixedAdmissionArgs {
        args(PathBuf::from("/sys/fs/cgroup/tinycorgi_mixed.slice"))
    }

    #[test]
    fn four_orders_balance_positions_and_adjacent_pairs() {
        let orders = ORDERS
            .into_iter()
            .map(<[MixedArm]>::to_vec)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(orders.len(), ARM_COUNT);
        for position in 0..ARM_COUNT {
            for arm in ORDERS[0] {
                assert_eq!(
                    ORDERS
                        .iter()
                        .filter(|order| order[position] == *arm)
                        .count(),
                    1,
                    "position {position} of {arm:?}"
                );
            }
        }
        for pair in ORDERS[0].windows(2) {
            assert_eq!(
                ORDERS
                    .iter()
                    .filter(|order| order.windows(2).any(|other| other == pair))
                    .count(),
                1,
                "ordered pair {pair:?}"
            );
        }
    }

    #[test]
    fn two_slot_arm_caps_concurrency_at_two_commands() {
        assert_eq!(MixedArm::PresetOneSlot.max_concurrent(3), 1);
        assert_eq!(MixedArm::PresetTwoSlot.max_concurrent(3), 2);
        assert_eq!(MixedArm::PresetTwoSlot.max_concurrent(1), 1);
        assert_eq!(MixedArm::PresetConcurrent.max_concurrent(3), 3);
        assert_eq!(MixedArm::ManagedDaemon.max_concurrent(3), 3);
    }

    #[test]
    fn dispatch_plans_apply_one_order_to_every_arm() {
        assert_eq!(
            resolved_dispatch_order(DispatchPlan::Legacy, false, false),
            DispatchOrder::Manifest
        );
        assert_eq!(
            resolved_dispatch_order(DispatchPlan::Legacy, true, false),
            DispatchOrder::InteractiveFirst
        );
        assert_eq!(
            resolved_dispatch_order(DispatchPlan::Legacy, true, true),
            DispatchOrder::Manifest
        );
        for managed in [true, false] {
            assert_eq!(
                resolved_dispatch_order(DispatchPlan::CargoFirst, true, managed),
                DispatchOrder::Manifest
            );
            assert_eq!(
                resolved_dispatch_order(DispatchPlan::InteractiveFirst, true, managed),
                DispatchOrder::InteractiveFirst
            );
        }

        let cfg = c1_config();
        let jobs = plan(&cfg).jobs;
        assert_eq!(
            planned_job_order(&jobs, DispatchOrder::Manifest),
            vec![0, 1]
        );
        assert_eq!(
            planned_job_order(&jobs, DispatchOrder::InteractiveFirst),
            vec![1, 0]
        );
    }

    #[test]
    fn dispatch_audit_reports_measured_order_mismatches() {
        let cfg = c1_config();
        let labelled = |labels: &[&str]| labels.iter().map(|label| (*label).to_string()).collect();
        let jobs = vec![
            job_with_timing(&cfg, "build_a", RunnerKind::Cargo, 10, Some(500)),
            job_with_timing(&cfg, "probe_b", RunnerKind::Pytest, 12, Some(40)),
        ];
        let audit = dispatch_order_audit(
            MixedArm::ManagedInteractiveProbe,
            DispatchOrder::Manifest,
            labelled(&["build_a", "probe_b"]),
            &jobs,
        );
        assert_eq!(audit.timing_source, "spawn + client grant");
        assert_eq!(audit.observed, labelled(&["probe_b", "build_a"]));
        assert_eq!(audit.mismatches.len(), 2, "{:?}", audit.mismatches);
        assert_eq!(audit.timings[0].estimated_grant_ms, Some(510));
        assert_eq!(audit.timings[0].workload_started_ms, Some(505));

        // Preset arms have no client trace, so their measured order is the spawn order.
        let mut preset = jobs;
        for job in &mut preset {
            job.client_trace = None;
        }
        let audit = dispatch_order_audit(
            MixedArm::PresetOneSlot,
            DispatchOrder::Manifest,
            labelled(&["build_a", "probe_b"]),
            &preset,
        );
        assert_eq!(audit.timing_source, "spawn");
        assert_eq!(audit.observed, audit.planned);
        assert!(audit.mismatches.is_empty(), "{:?}", audit.mismatches);
    }

    #[test]
    fn micro_stagger_variant_adds_only_the_registered_stagger() {
        let control = InteractiveProbeVariant::Control.host_config(None);
        let treatment = InteractiveProbeVariant::MicroStagger.host_config(None);
        let control_cfg = HostConfig::from_toml_str(&control).expect("control host config");
        assert!(
            control_cfg
                .policy
                .interactive_probe
                .as_ref()
                .expect("probe policy")
                .micro_stagger
                .is_none()
        );
        let treatment_cfg = HostConfig::from_toml_str(&treatment).expect("stagger host config");
        let stagger = treatment_cfg
            .policy
            .interactive_probe
            .as_ref()
            .expect("probe policy")
            .micro_stagger
            .expect("micro-stagger policy");
        assert_eq!(stagger.delay_ms, 3_000);
        assert_eq!(stagger.min_competing_reservation_mb, 512);
        assert!(
            treatment.starts_with(&control),
            "the treatment config must differ from the control only by its stagger"
        );
    }

    #[test]
    fn micro_stagger_case_needs_a_competing_job() {
        let cfg = c1_config();
        let full_plan = plan(&cfg);
        let mut only_interactive = plan(&cfg);
        only_interactive
            .jobs
            .retain(|job| job.priority == Priority::Interactive);
        let mut args = registered_args();
        args.interactive_admission = true;
        args.interactive_probe_variant = InteractiveProbeVariant::MicroStagger;
        let error = validate_interactive_case(&args, &only_interactive)
            .expect_err("the stagger needs a competing job");
        assert!(
            error.to_string().contains("competing cold-start job"),
            "{error:#}"
        );
        validate_interactive_case(&args, &full_plan).expect("the mixed manifest has a competitor");
        args.interactive_probe_variant = InteractiveProbeVariant::Control;
        validate_interactive_case(&args, &only_interactive)
            .expect("the control policy needs no competitor");
    }

    #[test]
    fn partial_scope_sample_does_not_replace_verified_limits() -> anyhow::Result<()> {
        let slice = tempfile::tempdir()?;
        let scope = slice.path().join("tinycorgi-test.scope");
        fs::create_dir(&scope)?;
        fs::write(scope.join("memory.high"), "128\n")?;
        fs::write(scope.join("memory.max"), "256\n")?;
        fs::write(scope.join("memory.swap.max"), "max\n")?;
        let mut samples = BTreeMap::new();
        sample_slice_scopes(slice.path(), &mut samples);
        assert!(samples["tinycorgi-test.scope"].limits.is_none());
        fs::write(scope.join("cpu.weight"), "50\n")?;
        sample_slice_scopes(slice.path(), &mut samples);
        let complete = samples["tinycorgi-test.scope"].limits.clone();
        assert_eq!(
            complete
                .as_ref()
                .and_then(|sample| sample.cpu_weight.as_deref()),
            Some("50")
        );
        fs::remove_file(scope.join("cpu.weight"))?;
        sample_slice_scopes(slice.path(), &mut samples);
        assert_eq!(samples["tinycorgi-test.scope"].limits, complete);
        Ok(())
    }

    #[test]
    fn release_schedule_is_recorded_and_jobs_never_part_per_arm() {
        let cfg = c1_config();
        let mut args = registered_args();
        args.interactive_admission = true;
        args.interactive_release_delay_ms = 3_000;
        let schedule = release_schedule(&plan(&cfg), &args);
        assert_eq!(schedule.get("build_a"), Some(&0));
        assert_eq!(schedule.get("probe_b"), Some(&3_000));

        let mut records = vec![
            arm(
                1,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(2_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(2_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(8_000),
                ticks(80, 4.0),
            ),
            arm(
                1,
                4,
                MixedArm::ManagedDaemon,
                &cfg,
                Some(4_000),
                ticks(80, 2.0),
            ),
        ];
        assert_eq!(release_mismatches(&records), [] as [String; 0]);
        records[1].jobs[0].release_ms = 5;
        assert_eq!(release_mismatches(&records).len(), 1);
    }

    #[test]
    fn predicted_grants_track_the_product_prior_per_runner_and_priority() {
        let cfg = c1_config();
        let cargo = PredictedJob::derive_for(&cfg, "cargo", Priority::Normal, 1);
        assert_eq!(cargo.reservation_mb, 1178);
        assert_eq!(cargo.memory_high_mib, 1413);
        assert_eq!(cargo.memory_max_mib, 1767);
        assert_eq!(cargo.cpu_weight, Priority::Normal.linux_cpu_weight());
        assert_eq!(cargo.memory_swap_max, "max");

        let pytest = PredictedJob::derive_for(&cfg, "pytest", Priority::Interactive, 2);
        assert_eq!(pytest.reservation_mb, 1030);
        assert_eq!(pytest.memory_high_mib, 1236);
        assert_eq!(pytest.memory_max_mib, 1545);
        assert_eq!(pytest.cpu_weight, Priority::Interactive.linux_cpu_weight());
        assert_ne!(cargo.memory_max_mib, pytest.memory_max_mib);
    }

    #[test]
    fn manifest_rejects_argv_that_already_fixes_workers() {
        let root = tempfile::tempdir().expect("temp case dir");
        let program = root.path().join("cargo");
        fs::write(&program, "#!/bin/sh\n").expect("write fake cargo");
        let mut perms = fs::metadata(&program).expect("metadata").permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
        fs::set_permissions(&program, perms).expect("chmod");

        let spec = |argv: Vec<&str>| MixedJobSpec {
            label: "build_a".to_string(),
            runner: "cargo".to_string(),
            priority: Priority::Normal,
            cwd: PathBuf::from("."),
            argv: argv.into_iter().map(str::to_string).collect(),
        };
        let error = PlannedJob::derive(
            spec(vec![program.to_str().expect("utf8"), "build", "-j", "4"]),
            &c1_config(),
            2,
            root.path(),
        )
        .expect_err("an explicit worker flag must be rejected");
        assert!(
            error.to_string().contains("explicit worker flag"),
            "{error:#}"
        );

        let error = PlannedJob::derive(
            MixedJobSpec {
                runner: "pytest".to_string(),
                ..spec(vec![program.to_str().expect("utf8"), "build"])
            },
            &c1_config(),
            2,
            root.path(),
        )
        .expect_err("a runner the product does not classify must be rejected");
        assert!(
            error.to_string().contains("product classifies"),
            "{error:#}"
        );
    }

    #[test]
    fn manifest_appends_the_registered_worker_control_and_names_sessions() {
        let root = tempfile::tempdir().expect("temp case dir");
        let program = root.path().join("cargo");
        fs::write(&program, "#!/bin/sh\n").expect("write fake cargo");
        let plan = PlannedJob::derive(
            MixedJobSpec {
                label: "build-a".to_string(),
                runner: "cargo".to_string(),
                priority: Priority::Background,
                cwd: PathBuf::from("."),
                argv: vec![program.to_str().expect("utf8").to_string(), "build".into()],
            },
            &c1_config(),
            3,
            root.path(),
        )
        .expect("plan a cargo job");
        let inspected =
            inspect_command(Path::new(&plan.argv_template[0]), &plan.argv_template[1..]);
        assert_eq!(inspected.explicit_workers, Some(3));
        assert_eq!(plan.session, "mixed_build_a");
        assert_eq!(
            plan.expected.cpu_weight,
            Priority::Background.linux_cpu_weight()
        );
    }

    #[test]
    fn manifest_rejects_generic_runners_without_a_fixed_worker_control() {
        let root = tempfile::tempdir().expect("temp case dir");
        let program = root.path().join("go");
        fs::write(&program, "#!/bin/sh\n").expect("write fake go");
        let error = PlannedJob::derive(
            MixedJobSpec {
                label: "go_test".to_string(),
                runner: "go".to_string(),
                priority: Priority::Normal,
                cwd: PathBuf::from("."),
                argv: vec![program.to_str().expect("utf8").to_string(), "test".into()],
            },
            &c1_config(),
            2,
            root.path(),
        )
        .expect_err("go is classified generic and has no fixed worker control");
        assert!(
            error.to_string().contains("no fixed worker control"),
            "{error:#}"
        );
    }

    #[test]
    fn scratch_placeholder_resolves_to_a_fresh_arm_directory_and_never_deletes() {
        let root = tempfile::tempdir().expect("temp scratch root");
        let case_dir = tempfile::tempdir().expect("temp case dir");
        let checkout = case_dir.path().join("checkout");
        fs::create_dir(&checkout).expect("checkout");
        let program = case_dir.path().join("cargo");
        fs::write(&program, "#!/bin/sh\n").expect("fake cargo");
        let case = case_dir.path().join("case.json");
        fs::write(
            &case,
            serde_json::json!({
                "label": "scratch-unit",
                "jobs": [
                    {"label": "build-a", "runner": "cargo", "cwd": "checkout",
                     "argv": [program, "build", "--target-dir", "${scratch}/target-a"]},
                    {"label": "build-b", "runner": "cargo", "cwd": "checkout",
                     "argv": [program, "build", "--target-dir", "${scratch}/target-b"]}
                ]
            })
            .to_string(),
        )
        .expect("write case");
        let plan = CasePlan::load(&case, &c1_config(), 2, Some(root.path()))
            .expect("load case with scratch");
        assert_eq!(plan.scratch_root.as_deref(), Some(root.path()));

        let first = plan
            .prepare_arm_scratch(1, 1, MixedArm::PresetConcurrent)
            .expect("first arm scratch")
            .expect("scratch configured");
        assert!(first.is_dir());
        assert!(first.starts_with(root.path()));
        // Writing build output into the arm directory is the measured command's own doing.
        fs::create_dir_all(first.join("target-a")).expect("arm build output");
        let resolved = plan.jobs[0].argv_for(Some(&first));
        assert_eq!(
            resolved[3],
            format!("{}/target-a", first.display()),
            "the placeholder must resolve to the fresh arm directory"
        );
        // A second arm gets a different directory, so it starts cold without deleting anything.
        let second = plan
            .prepare_arm_scratch(1, 2, MixedArm::PresetTwoSlot)
            .expect("second arm scratch")
            .expect("scratch configured");
        assert_ne!(first, second);
        assert!(first.join("target-a").is_dir(), "nothing is deleted");
        let again = plan.prepare_arm_scratch(1, 1, MixedArm::PresetConcurrent);
        assert!(again.is_err(), "an existing arm directory is never reused");
    }

    #[test]
    fn scratch_placeholder_requires_an_operator_scratch_root() {
        let case_dir = tempfile::tempdir().expect("temp case dir");
        let checkout = case_dir.path().join("checkout");
        fs::create_dir(&checkout).expect("checkout");
        let program = case_dir.path().join("cargo");
        fs::write(&program, "#!/bin/sh\n").expect("fake cargo");
        let case = case_dir.path().join("case.json");
        fs::write(
            &case,
            serde_json::json!({
                "label": "scratch-unit",
                "jobs": [
                    {"label": "build-a", "runner": "cargo", "cwd": "checkout",
                     "argv": [program, "build", "--target-dir", "${scratch}"]},
                    {"label": "build-b", "runner": "cargo", "cwd": "checkout",
                     "argv": [program, "build"]}
                ]
            })
            .to_string(),
        )
        .expect("write case");
        let error = CasePlan::load(&case, &c1_config(), 2, None)
            .expect_err("a case using ${scratch} needs --scratch-dir");
        assert!(error.to_string().contains("--scratch-dir"), "{error:#}");

        let error = CasePlan::load(&case, &c1_config(), 2, Some(Path::new("relative/scratch")))
            .expect_err("the scratch root must be absolute");
        assert!(error.to_string().contains("absolute"), "{error:#}");
    }

    #[test]
    fn scratch_entries_must_not_escape_their_arm_directory() {
        let case_dir = tempfile::tempdir().expect("temp case dir");
        let checkout = case_dir.path().join("checkout");
        fs::create_dir(&checkout).expect("checkout");
        let program = case_dir.path().join("cargo");
        fs::write(&program, "#!/bin/sh\n").expect("fake cargo");
        let error = PlannedJob::derive(
            MixedJobSpec {
                label: "build-a".to_string(),
                runner: "cargo".to_string(),
                priority: Priority::Normal,
                cwd: PathBuf::from("checkout"),
                argv: vec![
                    program.to_str().expect("utf8").to_string(),
                    "build".into(),
                    "--target-dir".into(),
                    "${scratch}/../escape".into(),
                ],
            },
            &c1_config(),
            2,
            case_dir.path(),
        )
        .expect_err("a template entry may not walk out of the arm directory");
        assert!(
            error.to_string().contains("must not contain `..`"),
            "{error:#}"
        );
    }

    #[test]
    fn common_window_truncates_ticks_and_requires_forty_successful_samples() {
        let mut samples = ticks(40, 5.0);
        samples.extend((0..40).map(|index| tick(500.0, 4_150 + index * 500)));
        let (p95, count) = window_p95_ms(&samples, 4_000).expect("window p95");
        assert_eq!(count, 40);
        assert!((p95 - 5.0).abs() < f64::EPSILON);
        assert!(
            window_p95_ms(&samples, 1_000).is_none(),
            "11 ticks inside the window stay INCOMPLETE"
        );
        assert!(
            window_p95_ms(&ticks(39, 5.0), 10_000).is_none(),
            "a window with fewer than {MIN_PROBE_TICKS} ticks is not evidence"
        );
    }

    #[test]
    fn paired_rounds_use_the_shorter_arm_and_skip_ineligible_rounds() {
        let cfg = c1_config();
        let records = vec![
            arm(
                1,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(2_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(2_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(8_000),
                ticks(80, 4.0),
            ),
            arm(
                1,
                4,
                MixedArm::ManagedDaemon,
                &cfg,
                Some(4_000),
                ticks(80, 2.0),
            ),
            arm(
                2,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(2_000),
                ticks(40, 9.0),
            ),
            arm(
                2,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(2_000),
                ticks(40, 9.0),
            ),
            arm(
                2,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(8_000),
                ticks(80, 4.0),
            ),
            arm(2, 4, MixedArm::ManagedDaemon, &cfg, None, ticks(80, 2.0)),
        ];
        let comparisons = paired_comparisons(&records);
        assert_eq!(comparisons.len(), 1, "round 2 has no daemon makespan");
        let comparison = &comparisons[0];
        assert_eq!(comparison.round, 1);
        assert_eq!(comparison.common_window_ms, 4_000);
        assert_eq!(comparison.one_slot_window_probe_ticks, 41);
        assert_eq!(comparison.managed_window_probe_ticks, 41);
        assert!((comparison.probe_p95_ratio - 0.5).abs() < 1e-9);
        assert!((comparison.makespan_ratio - 0.5).abs() < 1e-9);
    }

    #[test]
    fn cap_and_grant_mismatches_are_reported_per_job() {
        let cfg = c1_config();
        let expected = PredictedJob::derive_for(&cfg, "cargo", Priority::Normal, 1);
        let mut wrong = granted_limits(&expected);
        wrong.max = Some(bytes(expected.memory_max_mib + 1));
        wrong.swap_max = Some(bytes(1024));
        let job = job_record(expected.clone(), "build_a", RunnerKind::Cargo, Some(wrong));
        let caps = cap_mismatches(std::iter::once(&job));
        assert_eq!(caps.len(), 2, "{caps:?}");
        assert!(caps.iter().any(|error| error.contains("memory.max")));
        assert!(caps.iter().any(|error| error.contains("memory.swap.max")));

        let job = job_record(
            expected.clone(),
            "build_a",
            RunnerKind::Cargo,
            Some(granted_limits(&expected)),
        );
        assert_eq!(cap_mismatches(std::iter::once(&job)), Vec::<String>::new());
        let mut grant = GrantRecord {
            lease_id: "lease-build_a".to_string(),
            session_id: "mixed_build_a".to_string(),
            workers: 4,
            reservation_mb: expected.reservation_mb,
            memory_high_mb: expected.memory_high_mib,
            memory_max_mb: expected.memory_max_mib,
            cpu_weight: expected.cpu_weight,
            degraded_mode: true,
        };
        let errors = grant_mismatches(std::slice::from_ref(&grant), std::iter::once(&job));
        assert!(errors.iter().any(|error| error.contains("grant workers 4")));
        assert!(errors.iter().any(|error| error.contains("degraded mode")));
        grant.workers = expected.workers;
        grant.degraded_mode = false;
        assert_eq!(
            grant_mismatches(std::slice::from_ref(&grant), std::iter::once(&job)),
            Vec::<String>::new()
        );
        let missing = grant_mismatches(&[], std::iter::once(&job));
        assert!(missing[0].contains("missing from the scheduler trace"));
    }

    #[test]
    fn criteria_stay_incomplete_without_pre_registered_thresholds() {
        let cfg = c1_config();
        let records = vec![
            arm(
                1,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(4_000),
                ticks(40, 4.0),
            ),
            arm(
                1,
                4,
                MixedArm::ManagedDaemon,
                &cfg,
                Some(4_000),
                ticks(40, 2.0),
            ),
        ];
        let comparisons = paired_comparisons(&records);
        let mut unregistered = registered_args();
        unregistered.p95_ratio_limit = None;
        unregistered.makespan_ratio_limit = None;
        let criteria = evaluate_criteria(&records, &comparisons, 1, true, &unregistered);
        let probe = criteria
            .iter()
            .find(|criterion| criterion.id == "mixed_probe_p95")
            .expect("probe criterion");
        assert_eq!(probe.status, GateStatus::Incomplete);
        assert!(
            probe
                .measurement
                .contains("no threshold was pre-registered")
        );
        let caps = criteria
            .iter()
            .find(|criterion| criterion.id == "mixed_sysfs_caps")
            .expect("caps criterion");
        assert_eq!(caps.status, GateStatus::Pass);
        let grants = criteria
            .iter()
            .find(|criterion| criterion.id == "mixed_daemon_grants")
            .expect("grants criterion");
        assert_eq!(grants.status, GateStatus::Pass);

        let criteria = evaluate_criteria(&records, &comparisons, 1, true, &registered_args());
        let probe = criteria
            .iter()
            .find(|criterion| criterion.id == "mixed_probe_p95")
            .expect("probe criterion");
        assert_eq!(probe.status, GateStatus::Pass, "{}", probe.measurement);
        let makespan = criteria
            .iter()
            .find(|criterion| criterion.id == "mixed_makespan")
            .expect("makespan criterion");
        assert_eq!(
            makespan.status,
            GateStatus::Pass,
            "{}",
            makespan.measurement
        );
    }

    #[test]
    fn smoke_runs_never_score_the_registered_ratios() {
        let cfg = c1_config();
        let records = vec![
            arm(
                1,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(4_000),
                ticks(40, 4.0),
            ),
            arm(
                1,
                4,
                MixedArm::ManagedDaemon,
                &cfg,
                Some(4_000),
                ticks(40, 2.0),
            ),
        ];
        let comparisons = paired_comparisons(&records);
        let criteria = evaluate_criteria(&records, &comparisons, 1, false, &registered_args());
        for id in ["mixed_probe_p95", "mixed_makespan"] {
            let criterion = criteria
                .iter()
                .find(|criterion| criterion.id == id)
                .expect("ratio criterion");
            assert_eq!(criterion.status, GateStatus::Incomplete, "{id}");
            assert!(criterion.measurement.contains("not scored"));
        }
    }

    #[test]
    fn unpaired_attempted_rounds_keep_ratio_criteria_incomplete() {
        let cfg = c1_config();
        let records = vec![
            arm(
                1,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(4_000),
                ticks(40, 4.0),
            ),
            arm(
                1,
                4,
                MixedArm::ManagedDaemon,
                &cfg,
                Some(4_000),
                ticks(40, 2.0),
            ),
        ];
        let comparisons = paired_comparisons(&records);
        let criteria = evaluate_criteria(&records, &comparisons, 2, true, &registered_args());
        let probe = criteria
            .iter()
            .find(|criterion| criterion.id == "mixed_probe_p95")
            .expect("probe criterion");
        assert_eq!(probe.status, GateStatus::Incomplete);
        assert!(
            probe
                .measurement
                .contains("only 1 of 2 attempted rounds paired")
        );
    }

    #[test]
    fn probe_tick_criterion_reports_short_arms_as_incomplete() {
        let cfg = c1_config();
        let records = vec![
            arm(
                1,
                1,
                MixedArm::PresetConcurrent,
                &cfg,
                Some(4_000),
                ticks(40, 9.0),
            ),
            arm(
                1,
                2,
                MixedArm::PresetTwoSlot,
                &cfg,
                Some(4_000),
                ticks(39, 9.0),
            ),
            arm(
                1,
                3,
                MixedArm::PresetOneSlot,
                &cfg,
                Some(4_000),
                ticks(40, 4.0),
            ),
            arm(
                1,
                4,
                MixedArm::ManagedDaemon,
                &cfg,
                Some(4_000),
                ticks(40, 2.0),
            ),
        ];
        let criterion = probe_tick_criterion(&records);
        assert_eq!(criterion.status, GateStatus::Incomplete);
        assert!(criterion.measurement.contains("preset-two-slot=39"));
    }

    #[test]
    fn reference_contract_requires_the_pre_registered_host_workers_and_parent_caps() {
        let cfg = c1_config();
        let plan = plan(&cfg);
        let reference_slice = slice("max", 9_600, 2_048, "/sys/fs/cgroup/tinycorgi_mixed.slice");
        let reference_host = host(14_336, 4);
        let reference_args = || {
            let mut args = registered_args();
            args.workers = NonZeroU32::new(REFERENCE_WORKERS).expect("nonzero workers");
            args
        };

        assert!(reference_contract_ok(
            &reference_args(),
            &reference_host,
            &reference_slice,
            &plan
        ));

        let mut smoke = reference_args();
        smoke.mode = ExperimentMode::Smoke;
        assert!(!reference_contract_ok(
            &smoke,
            &reference_host,
            &reference_slice,
            &plan
        ));

        let mut unregistered = reference_args();
        unregistered.p95_ratio_limit = None;
        assert!(!reference_contract_ok(
            &unregistered,
            &reference_host,
            &reference_slice,
            &plan
        ));

        let mut small_workers = reference_args();
        small_workers.workers = NonZeroU32::new(2).expect("nonzero workers");
        assert!(!reference_contract_ok(
            &small_workers,
            &reference_host,
            &reference_slice,
            &plan
        ));

        let mut fast_probe = reference_args();
        fast_probe.probe_interval_ms = NonZeroU64::new(100).expect("nonzero interval");
        assert!(!reference_contract_ok(
            &fast_probe,
            &reference_host,
            &reference_slice,
            &plan
        ));

        assert!(
            !reference_contract_ok(&reference_args(), &host(8_192, 4), &reference_slice, &plan),
            "a smaller WSL host is smoke only"
        );
        assert!(
            !reference_contract_ok(&reference_args(), &host(14_336, 2), &reference_slice, &plan),
            "fewer than four cores is smoke only"
        );

        // A finite parent `MemoryHigh` means a MemoryHigh experiment is in play.
        for (limits, reason) in [
            (
                slice("3532", 9_600, 2_048, "/sys/fs/cgroup/tinycorgi_mixed.slice"),
                "finite MemoryHigh",
            ),
            (
                slice("max", 7_680, 2_048, "/sys/fs/cgroup/tinycorgi_mixed.slice"),
                "reduced parent RAM cap",
            ),
            (
                slice("max", 9_600, 1_024, "/sys/fs/cgroup/tinycorgi_mixed.slice"),
                "reduced parent swap cap",
            ),
        ] {
            assert!(
                !reference_contract_ok(&reference_args(), &reference_host, &limits, &plan),
                "{reason} must not score as reference"
            );
        }
    }
}
