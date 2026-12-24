//! Paired comparison of real commands with fixed worker arguments.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use tinycorgi_core::platform::current_backend;
use tokio::process::Command;
use tokio::sync::watch;

use super::probe::{GitIoProbeEnv, ProbeTickRecord, summarize_probe_ticks};
use super::telemetry::{PreRunPressure, read_vmstat_swap, wait_for_clean_settle};

#[derive(Debug, Args)]
pub(crate) struct CompareArgs {
    /// JSON case with job working directories and argv for each static worker policy.
    #[arg(long)]
    case: PathBuf,
    /// New directory for report.json and per-job logs.
    #[arg(long)]
    out: PathBuf,
    /// Number of paired rounds. Defaults to six, or four with `--with-static-slot`.
    #[arg(long)]
    repeat: Option<std::num::NonZeroUsize>,
    /// Include -j2 with a shared slot in a four-round counterbalanced comparison.
    #[arg(long)]
    with_static_slot: bool,
    /// Compare one, two and pressure-adjusted slots, all with the same j2 controls.
    #[arg(long, conflicts_with = "with_static_slot")]
    adaptive_slots: bool,
    /// Exercise commands without requiring clean washout. Measurements remain ineligible.
    #[arg(long, requires = "adaptive_slots")]
    adaptive_slots_smoke: bool,
    /// First round number (1-based). Use with `--repeat 1` to repeat a missing order.
    #[arg(long, default_value = "1")]
    first_round: std::num::NonZeroUsize,
    /// Fixed Git/I/O probe cadence in milliseconds for every arm.
    #[arg(long, default_value = "1000")]
    probe_interval_ms: std::num::NonZeroU64,
    /// Maximum seconds to wait for PSI and swap to settle before each arm.
    #[arg(long, default_value = "40")]
    settle_secs: std::num::NonZeroU64,
    /// Limit on a command after it starts, excluding time spent waiting for a slot.
    #[arg(long, default_value = "300")]
    timeout_secs: std::num::NonZeroU64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    label: String,
    cache_state: Option<CacheState>,
    jobs: Vec<Job>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CacheState {
    Cold,
    Warm,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    label: String,
    cwd: PathBuf,
    j2: Vec<String>,
    preset: Vec<String>,
}

impl Case {
    fn load(path: &Path) -> anyhow::Result<Self> {
        let raw = fs::read(path).with_context(|| format!("read {}", path.display()))?;
        let mut case: Self =
            serde_json::from_slice(&raw).context("invalid preset comparison case")?;
        ensure!(!case.label.trim().is_empty(), "empty case label");
        ensure!(
            case.jobs.len() >= 2,
            "a comparison requires at least two jobs"
        );
        let root = path.parent().unwrap_or_else(|| Path::new("."));
        let mut labels = BTreeSet::new();
        for job in &mut case.jobs {
            ensure!(
                !job.label.trim().is_empty() && labels.insert(job.label.clone()),
                "job labels must be non-empty and distinct"
            );
            for argv in [&job.j2, &job.preset] {
                ensure!(
                    argv.first().is_some_and(|program| !program.is_empty()),
                    "missing program for {}",
                    job.label
                );
            }
            job.cwd = root
                .join(&job.cwd)
                .canonicalize()
                .with_context(|| format!("resolve working directory for {}", job.label))?;
            ensure!(
                job.cwd.is_dir(),
                "working directory for {} is not a directory",
                job.label
            );
        }
        Ok(case)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Arm {
    StaticJ2,
    StaticJ2OneSlot,
    StaticJ2TwoSlots,
    StaticJ2AdaptiveSlots,
    HostPreset,
    HostPresetOneSlot,
}

impl Arm {
    const fn description(self) -> &'static str {
        match self {
            Self::StaticJ2 => "fixed j2 worker controls, concurrent commands",
            Self::StaticJ2OneSlot => "fixed j2 worker controls, a shared command slot",
            Self::StaticJ2TwoSlots => "fixed j2 worker controls, two command slots",
            Self::StaticJ2AdaptiveSlots => {
                "fixed j2 worker controls, one or two slots based on pressure"
            }
            Self::HostPreset => "preset worker controls, concurrent commands",
            Self::HostPresetOneSlot => "preset worker controls, a shared command slot",
        }
    }
    const fn static_workers(self) -> bool {
        matches!(
            self,
            Self::StaticJ2
                | Self::StaticJ2OneSlot
                | Self::StaticJ2TwoSlots
                | Self::StaticJ2AdaptiveSlots
        )
    }
}

const MIN_PROBE_SAMPLES: usize = 40;

const ORDERS: [&[Arm]; 6] = {
    use Arm::{HostPreset as P, HostPresetOneSlot as S, StaticJ2 as J};
    [
        &[J, P, S],
        &[P, S, J],
        &[S, J, P],
        &[S, P, J],
        &[P, J, S],
        &[J, S, P],
    ]
};

// Each arm occurs once per position and precedes each other arm once.
const STATIC_SLOT_ORDERS: [&[Arm]; 4] = {
    use Arm::{HostPreset as P, HostPresetOneSlot as S, StaticJ2 as J, StaticJ2OneSlot as T};
    [&[J, P, T, S], &[P, S, J, T], &[S, T, P, J], &[T, J, S, P]]
};

const ADAPTIVE_SLOT_ORDERS: [&[Arm]; 6] = {
    use Arm::{StaticJ2AdaptiveSlots as A, StaticJ2OneSlot as S, StaticJ2TwoSlots as T};
    [
        &[S, T, A],
        &[T, A, S],
        &[A, S, T],
        &[S, A, T],
        &[T, S, A],
        &[A, T, S],
    ]
};

impl CompareArgs {
    fn orders(&self) -> &[&[Arm]] {
        if self.adaptive_slots {
            &ADAPTIVE_SLOT_ORDERS
        } else if self.with_static_slot {
            &STATIC_SLOT_ORDERS
        } else {
            &ORDERS
        }
    }

    fn rounds(&self) -> usize {
        self.repeat
            .map_or(self.orders().len(), std::num::NonZeroUsize::get)
    }
}

#[derive(Debug, Serialize)]
struct JobRecord {
    label: String,
    cwd: PathBuf,
    argv: Vec<String>,
    release_ms: u64,
    start_ms: Option<u64>,
    finished_ms: u64,
    exit_code: Option<i32>,
    signal: Option<i32>,
    error: Option<String>,
    log: PathBuf,
}

#[derive(Debug, Serialize)]
struct ArmRecord {
    round: usize,
    position: usize,
    arm: Arm,
    arm_description: &'static str,
    max_concurrent_commands: usize,
    pre_run: PreRunPressure,
    errors: Vec<String>,
    elapsed_ms: Option<u64>,
    successful_makespan_ms: Option<u64>,
    probe_samples: Option<usize>,
    probe_p95_ms: Option<f64>,
    probe_scheduling_p95_ms: Option<f64>,
    probe_failed_ticks: Option<u32>,
    probe_ticks: Vec<ProbeTickRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    activity_phases: Option<Vec<ActivityPhase>>,
    min_available_mib: Option<u64>,
    peak_psi_memory_full_avg10: Option<f64>,
    pswpin_delta: Option<u64>,
    pswpout_delta: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    slot_changes: Vec<SlotChange>,
    #[serde(skip_serializing_if = "Option::is_none")]
    slot_feedback_samples: Option<SlotFeedbackSamples>,
    jobs: Vec<JobRecord>,
}

impl ArmRecord {
    fn new(round: usize, position: usize, arm: Arm, jobs: usize, pre_run: PreRunPressure) -> Self {
        Self {
            round,
            position,
            arm,
            arm_description: arm.description(),
            max_concurrent_commands: match arm {
                Arm::StaticJ2TwoSlots | Arm::StaticJ2AdaptiveSlots => 2.min(jobs),
                Arm::StaticJ2OneSlot | Arm::HostPresetOneSlot => 1,
                _ => jobs,
            },
            pre_run,
            errors: Vec::new(),
            elapsed_ms: None,
            successful_makespan_ms: None,
            probe_samples: None,
            probe_p95_ms: None,
            probe_scheduling_p95_ms: None,
            probe_failed_ticks: None,
            probe_ticks: Vec::new(),
            activity_phases: None,
            min_available_mib: None,
            peak_psi_memory_full_avg10: None,
            pswpin_delta: None,
            pswpout_delta: None,
            slot_changes: Vec::new(),
            slot_feedback_samples: (arm == Arm::StaticJ2AdaptiveSlots)
                .then(SlotFeedbackSamples::default),
            jobs: Vec::new(),
        }
    }

    fn eligible(&self) -> bool {
        self.pre_run.settled_cleanly
            && self.successful_makespan_ms.is_some()
            && self.probe_p95_ms.is_some()
            && self
                .probe_samples
                .is_some_and(|samples| samples >= MIN_PROBE_SAMPLES)
            && self.errors.is_empty()
            && (self.arm != Arm::StaticJ2AdaptiveSlots
                || self
                    .slot_feedback_samples
                    .as_ref()
                    .is_some_and(|samples| samples.usable > 0))
    }
}

pub(crate) async fn run(args: &CompareArgs) -> anyhow::Result<()> {
    let case = Case::load(&args.case)?;
    let start = args.first_round.get() - 1;
    let rounds = start
        ..start
            .checked_add(args.rounds())
            .context("round range exceeds usize")?;
    let out_parent = args
        .out
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(out_parent)?;
    fs::create_dir(&args.out)
        .with_context(|| format!("create new report directory {}", args.out.display()))?;
    let backend = current_backend();
    let host = backend.sample_host_pressure().await?;
    let probe_env = Arc::new(GitIoProbeEnv::create()?);
    let (cancel, cancelled) = watch::channel(false);
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let cancel_task = tokio::spawn(async move {
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        let _ = cancel.send(true);
    });
    let mut records = Vec::new();
    let orders = args.orders();
    for round in rounds {
        for (position, &arm) in orders[round % orders.len()].iter().enumerate() {
            if *cancelled.borrow() {
                break;
            }
            let pre_run = wait_for_clean_settle(
                backend.as_ref(),
                Duration::from_secs(args.settle_secs.get()),
                true,
            )
            .await;
            let mut record = ArmRecord::new(round + 1, position + 1, arm, case.jobs.len(), pre_run);
            if args.adaptive_slots_smoke {
                record.pre_run.settled_cleanly = false;
            }
            if (record.pre_run.settled_cleanly || args.adaptive_slots_smoke)
                && !*cancelled.borrow()
                && let Err(error) = run_arm(
                    &mut record,
                    &case.jobs,
                    &args.out,
                    &probe_env,
                    backend.as_ref(),
                    args,
                    &cancelled,
                )
                .await
            {
                record.errors.push(format!("{error:#}"));
            }
            eprintln!(
                "[preset comparison] round {} {:?} settled={} makespan={:?}",
                round + 1,
                arm,
                record.pre_run.settled_cleanly,
                record.successful_makespan_ms
            );
            records.push(record);
        }
        if *cancelled.borrow() {
            break;
        }
    }
    let report = comparison_report(args, &case, &host, &records, *cancelled.borrow());
    cancel_task.abort();
    let path = args.out.join("report.json");
    serde_json::to_writer_pretty(File::create(&path)?, &report)?;
    println!("{}", path.display());
    Ok(())
}

fn comparison_report(
    args: &CompareArgs,
    case: &Case,
    host: &tinycorgi_core::scheduler::HostPressureSample,
    records: &[ArmRecord],
    interrupted: bool,
) -> serde_json::Value {
    let orders = args.orders();
    let eligible_rounds = records
        .chunks_exact(orders[0].len())
        .filter(|round| round.iter().all(ArmRecord::eligible))
        .map(|round| round[0].round)
        .collect::<Vec<_>>();
    let balanced = (0..orders.len()).all(|order| {
        eligible_rounds
            .iter()
            .any(|round| (round - 1) % orders.len() == order)
    });
    let mut report = serde_json::json!({
        "schema_version": 1,
        "eligible_rounds": eligible_rounds,
        "all_orders_measured": balanced,
        "case": case.label,
        "cache_state": case.cache_state,
        "requested_rounds": args.rounds(),
        "planned_orders": orders,
        "first_round": args.first_round,
        "probe_interval_ms": args.probe_interval_ms,
        "min_probe_samples": MIN_PROBE_SAMPLES,
        "host_logical_cores": host.logical_cores,
        "host_memory_total_mib": host.mem_total_mb,
        "interrupted": interrupted,
        "arms": records,
    });
    if args.adaptive_slots {
        report["adaptive_slot_policy"] = serde_json::json!({
            "sample_interval_ms": SLOT_SAMPLE_INTERVAL.as_millis(),
            "open_io_some_stall_pct": SLOT_OPEN_STALL_PCT,
            "close_io_some_stall_pct": SLOT_CLOSE_STALL_PCT,
            "clear_samples_required": SLOT_CLEAR_SAMPLES,
            "min_available_mb": SLOT_MIN_AVAILABLE_MB,
            "max_memory_full_avg10_pct": 1.0,
        });
        report["adaptive_slots_smoke"] = serde_json::json!(args.adaptive_slots_smoke);
        report["adaptive_slot_pairs"] = serde_json::json!(adaptive_slot_pairs(records));
    }
    report
}

#[allow(clippy::cast_precision_loss)]
fn adaptive_slot_pairs(records: &[ArmRecord]) -> Vec<serde_json::Value> {
    let mut pairs = Vec::new();
    for round in records
        .as_chunks::<3>()
        .0
        .iter()
        .filter(|round| round.iter().all(ArmRecord::eligible))
    {
        let find = |arm| round.iter().find(|record| record.arm == arm);
        let Some(adaptive) = find(Arm::StaticJ2AdaptiveSlots) else {
            continue;
        };
        for baseline in [Arm::StaticJ2OneSlot, Arm::StaticJ2TwoSlots] {
            let Some(record) = find(baseline) else {
                continue;
            };
            let baseline_p95 = record.probe_p95_ms.expect("eligible baseline has p95");
            let baseline_makespan = record
                .successful_makespan_ms
                .expect("eligible baseline has makespan");
            if baseline_p95 <= 0.0 || baseline_makespan == 0 {
                continue;
            }
            pairs.push(serde_json::json!({
                "round": adaptive.round,
                "baseline": baseline,
                "full_batch_probe_p95_ratio": adaptive.probe_p95_ms.expect("eligible treatment has p95") / baseline_p95,
                "makespan_ratio": adaptive.successful_makespan_ms.expect("eligible treatment has makespan") as f64 / baseline_makespan as f64,
                "activity_phase_pairs": compare_activity_phases(adaptive, record),
            }));
        }
    }
    pairs
}

#[derive(Debug, Serialize)]
struct ActivityPhase {
    active_commands: usize,
    duration_ms: u64,
    probe_samples: usize,
    probe_p95_ms: Option<f64>,
}

fn activity_phases(jobs: &[JobRecord], ticks: &[ProbeTickRecord]) -> Vec<ActivityPhase> {
    let mut edges = jobs
        .iter()
        .filter_map(|job| job.start_ms.map(|start| [start, job.finished_ms]))
        .flatten()
        .collect::<Vec<_>>();
    edges.sort_unstable();
    edges.dedup();
    let mut phases = std::collections::BTreeMap::<usize, (u64, Vec<ProbeTickRecord>)>::new();
    for span in edges.windows(2) {
        let (start, end) = (span[0], span[1]);
        let active = jobs
            .iter()
            .filter(|job| job.start_ms.is_some_and(|time| time <= start) && job.finished_ms >= end)
            .count();
        let (duration, samples) = phases.entry(active).or_default();
        *duration += end - start;
        samples.extend(
            ticks
                .iter()
                .filter(|tick| {
                    tick.finished_ms.is_some_and(|finished| {
                        finished > start
                            && finished <= end
                            && (finished - start) as f64 >= tick.total_ms.ceil()
                    })
                })
                .cloned(),
        );
    }
    phases
        .into_iter()
        .map(|(active_commands, (duration_ms, ticks))| {
            let summary = summarize_probe_ticks(&ticks);
            ActivityPhase {
                active_commands,
                duration_ms,
                probe_samples: summary.samples,
                probe_p95_ms: (summary.samples > 0).then_some(summary.p95_ms),
            }
        })
        .collect()
}

fn compare_activity_phases(treatment: &ArmRecord, baseline: &ArmRecord) -> Vec<serde_json::Value> {
    let (Some(treatment), Some(baseline)) = (&treatment.activity_phases, &baseline.activity_phases)
    else {
        return Vec::new();
    };
    treatment
        .iter()
        .filter_map(|test| {
            let control = baseline
                .iter()
                .find(|base| base.active_commands == test.active_commands)?;
            let p95_ratio =
                control
                    .probe_p95_ms
                    .zip(test.probe_p95_ms)
                    .and_then(|(base, treatment)| {
                        (base > 0.0
                            && test.probe_samples.min(control.probe_samples)
                                >= MIN_PROBE_SAMPLES / 2)
                            .then_some(treatment / base)
                    });
            Some(serde_json::json!({"active_commands": test.active_commands,
            "duration_ms": [control.duration_ms, test.duration_ms],
            "probe_samples": [control.probe_samples, test.probe_samples], "p95_ratio": p95_ratio}))
        })
        .collect()
}

async fn run_arm(
    record: &mut ArmRecord,
    jobs: &[Job],
    out: &Path,
    probe_env: &Arc<GitIoProbeEnv>,
    backend: &dyn tinycorgi_core::platform::PlatformBackend,
    args: &CompareArgs,
    cancelled: &watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let logs: Vec<_> = (0..jobs.len())
        .map(|index| {
            let path = out.join(format!(
                "r{}-a{}-j{}.log",
                record.round,
                record.position,
                index + 1
            ));
            let file = File::create(&path)?;
            Ok::<_, std::io::Error>((path, file.try_clone()?, file))
        })
        .collect::<Result<_, _>>()?;
    let stop = Arc::new(AtomicBool::new(false));
    let pressure = super::spawn_pressure_sampler(backend, Arc::clone(&stop)).await?;
    let start = Instant::now();
    let probe = probe_env.spawn_probe_from(
        Duration::from_millis(args.probe_interval_ms.get()),
        Arc::clone(&stop),
        args.adaptive_slots.then_some(start),
    );
    let limit = Duration::from_secs(args.timeout_secs.get());
    run_pending_jobs(
        record,
        jobs.iter().cloned().zip(logs),
        limit,
        start,
        backend,
        cancelled,
    )
    .await;
    record.elapsed_ms = Some(elapsed_ms(start));
    if record.jobs.len() == jobs.len() && record.jobs.iter().all(|job| job.exit_code == Some(0)) {
        record.successful_makespan_ms = record.jobs.iter().map(|job| job.finished_ms).max();
    }
    stop.store(true, Ordering::Relaxed);
    record.probe_ticks = probe.await?;
    if args.adaptive_slots {
        record.activity_phases = Some(activity_phases(&record.jobs, &record.probe_ticks));
    }
    let probe = summarize_probe_ticks(&record.probe_ticks);
    let (available, _, psi_full) = pressure.await?;
    let post_swap = read_vmstat_swap();
    record.probe_samples = Some(probe.samples);
    record.probe_p95_ms = (probe.samples != 0).then_some(probe.p95_ms);
    record.probe_scheduling_p95_ms =
        (probe.samples != 0 || probe.failed_ticks != 0).then_some(probe.scheduling_p95_ms);
    record.probe_failed_ticks = Some(probe.failed_ticks);
    record.min_available_mib = Some(available);
    record.peak_psi_memory_full_avg10 = backend
        .sample_host_pressure()
        .await
        .ok()
        .and_then(|sample| sample.psi_memory_full_avg10)
        .map(|_| psi_full);
    record.pswpin_delta = Some(post_swap.pswpin.saturating_sub(record.pre_run.pswpin));
    record.pswpout_delta = Some(post_swap.pswpout.saturating_sub(record.pre_run.pswpout));
    Ok(())
}

async fn run_pending_jobs(
    record: &mut ArmRecord,
    pending: impl Iterator<Item = (Job, (PathBuf, File, File))>,
    limit: Duration,
    start: Instant,
    backend: &dyn tinycorgi_core::platform::PlatformBackend,
    cancelled: &watch::Receiver<bool>,
) {
    let arm = record.arm;
    let mut active = tokio::task::JoinSet::new();
    let mut pending = pending.peekable();
    let mut slots = SlotFeedback::default();
    let adaptive = arm == Arm::StaticJ2AdaptiveSlots;
    let mut interval = tokio::time::interval(SLOT_SAMPLE_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut io_sample = (start, adaptive.then(read_io_stall_us).flatten());
    if adaptive {
        record.slot_changes.push(SlotChange {
            elapsed_ms: 0,
            slots: slots.limit,
            io_stall_pct: None,
        });
    }
    loop {
        let concurrency = if adaptive {
            slots.limit
        } else {
            record.max_concurrent_commands
        };
        while active.len() < concurrency {
            let Some((job, (log, stdout, stderr))) = pending.next() else {
                break;
            };
            let result = JobRecord {
                label: job.label,
                cwd: job.cwd,
                argv: if arm.static_workers() {
                    job.j2
                } else {
                    job.preset
                },
                release_ms: 0,
                start_ms: None,
                finished_ms: 0,
                exit_code: None,
                signal: None,
                error: None,
                log,
            };
            active.spawn(execute_job(
                result,
                stdout,
                stderr,
                limit,
                cancelled.clone(),
                start,
            ));
        }
        if active.is_empty() {
            break;
        }
        tokio::select! {
            result = active.join_next() => {
                match result {
                    Some(Ok(result)) => record.jobs.push(result),
                    Some(Err(error)) => record.errors.push(error.to_string()),
                    None => break,
                }
            }
            _ = interval.tick(), if adaptive && pending.peek().is_some() => {
                let now = Instant::now();
                let total = read_io_stall_us();
                let io_stall_pct = stall_pct(io_sample, (now, total));
                io_sample = (now, total);
                let host = backend.sample_host_pressure().await.ok();
                let healthy_memory = host.and_then(|sample| {
                    sample.psi_memory_full_avg10.map(|full| {
                        sample.mem_available_mb >= SLOT_MIN_AVAILABLE_MB && full < 1.0
                    })
                });
                if let Some(samples) = &mut record.slot_feedback_samples {
                    samples.record(io_stall_pct.is_some(), healthy_memory.is_some());
                }
                if slots.update(io_stall_pct, healthy_memory.unwrap_or(false)) {
                    record.slot_changes.push(SlotChange { elapsed_ms: elapsed_ms(start), slots: slots.limit, io_stall_pct });
                }
            }
        }
    }
}

const SLOT_SAMPLE_INTERVAL: Duration = Duration::from_millis(200);
const SLOT_MIN_AVAILABLE_MB: u64 = 2048;
const SLOT_OPEN_STALL_PCT: f64 = 1.0;
const SLOT_CLOSE_STALL_PCT: f64 = 5.0;
const SLOT_CLEAR_SAMPLES: u8 = 4;

#[derive(Debug, Serialize)]
struct SlotChange {
    elapsed_ms: u64,
    slots: usize,
    io_stall_pct: Option<f64>,
}

#[derive(Debug, Default, Serialize)]
struct SlotFeedbackSamples {
    attempted: usize,
    valid_io_deltas: usize,
    valid_memory_samples: usize,
    usable: usize,
}

impl SlotFeedbackSamples {
    fn record(&mut self, io: bool, memory: bool) {
        self.attempted += 1;
        self.valid_io_deltas += usize::from(io);
        self.valid_memory_samples += usize::from(memory);
        self.usable += usize::from(io && memory);
    }
}

struct SlotFeedback {
    limit: usize,
    clear_samples: u8,
}

impl Default for SlotFeedback {
    fn default() -> Self {
        Self {
            limit: 1,
            clear_samples: 0,
        }
    }
}

impl SlotFeedback {
    fn update(&mut self, stall_pct: Option<f64>, healthy_memory: bool) -> bool {
        let previous = self.limit;
        match stall_pct.filter(|_| healthy_memory) {
            Some(ratio) if ratio <= SLOT_OPEN_STALL_PCT => {
                self.clear_samples = self.clear_samples.saturating_add(1);
                if self.clear_samples >= SLOT_CLEAR_SAMPLES {
                    self.limit = 2;
                }
            }
            Some(ratio) if ratio < SLOT_CLOSE_STALL_PCT => self.clear_samples = 0,
            _ => {
                self.clear_samples = 0;
                self.limit = 1;
            }
        }
        self.limit != previous
    }
}

fn read_io_stall_us() -> Option<u64> {
    super::telemetry::psi_total(&fs::read_to_string("/proc/pressure/io").ok()?, "some")
}

#[allow(clippy::cast_precision_loss)]
fn stall_pct(previous: (Instant, Option<u64>), next: (Instant, Option<u64>)) -> Option<f64> {
    let interval = next.0.checked_duration_since(previous.0)?.as_secs_f64();
    let stalled_us = next.1?.checked_sub(previous.1?)?;
    (interval >= SLOT_SAMPLE_INTERVAL.as_secs_f64() / 2.0)
        .then_some(100.0 * stalled_us as f64 / (interval * 1_000_000.0))
}

async fn execute_job(
    mut result: JobRecord,
    stdout: File,
    stderr: File,
    limit: Duration,
    mut cancelled: watch::Receiver<bool>,
    start: Instant,
) -> JobRecord {
    if *cancelled.borrow() {
        result.error = Some("comparison interrupted before launch".into());
        result.finished_ms = elapsed_ms(start);
        return result;
    }
    let (program, args) = result.argv.split_first().expect("validated argv");
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(&result.cwd)
        .stdin(std::process::Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .process_group(0)
        .kill_on_drop(true)
        .env_remove("TINYCORGI_LEASE");
    let launched_at_ms = elapsed_ms(start);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            result.error = Some(error.to_string());
            result.finished_ms = elapsed_ms(start);
            return result;
        }
    };
    result.start_ms = Some(launched_at_ms);
    let status = tokio::select! {
        status = tokio::time::timeout(limit, child.wait()) => status.map_err(|_| "command timeout"),
        _ = cancelled.changed() => Err("comparison interrupted"),
    };
    match status {
        Ok(Ok(status)) => {
            result.exit_code = status.code();
            result.signal = status.signal();
        }
        Ok(Err(error)) => result.error = Some(error.to_string()),
        Err(reason) => {
            result.error = Some(reason.to_string());
            let _ = crate::terminate_benchmark_job(&mut child).await;
        }
    }
    result.finished_ms = elapsed_ms(start);
    result
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn six_rounds_balance_every_arm_order() {
        assert_eq!(ORDERS.into_iter().collect::<BTreeSet<_>>().len(), 6);
        for position in 0..3 {
            for &arm in ORDERS[0] {
                assert_eq!(
                    ORDERS.iter().filter(|order| order[position] == arm).count(),
                    2
                );
            }
        }
    }

    #[test]
    fn activity_phases_count_real_overlap_and_exclude_boundary_ticks() {
        let job = |start, end| JobRecord {
            label: String::new(),
            cwd: PathBuf::new(),
            argv: vec![],
            release_ms: 0,
            start_ms: Some(start),
            finished_ms: end,
            exit_code: Some(0),
            signal: None,
            error: None,
            log: PathBuf::new(),
        };
        let tick = |end, duration| ProbeTickRecord {
            total_ms: duration,
            git_ms: duration,
            io_ms: 0.0,
            scheduling_ms: 0.0,
            finished_ms: Some(end),
            ok: true,
        };
        let phases = activity_phases(
            &[job(0, 50), job(20, 60)],
            &[tick(15, 3.0), tick(24, 10.0), tick(40, 5.0), tick(57, 2.0)],
        );
        let durations = phases
            .iter()
            .map(|phase| {
                (
                    phase.active_commands,
                    phase.duration_ms,
                    phase.probe_samples,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(durations, [(1, 30, 2), (2, 30, 1)]);
    }

    #[test]
    fn adaptive_arm_requires_feedback_but_can_stay_at_one_slot() {
        let mut arm = ArmRecord::new(
            1,
            1,
            Arm::StaticJ2AdaptiveSlots,
            2,
            PreRunPressure {
                settled_cleanly: true,
                ..PreRunPressure::default()
            },
        );
        arm.successful_makespan_ms = Some(3000);
        arm.probe_p95_ms = Some(2.0);
        arm.probe_samples = Some(MIN_PROBE_SAMPLES);
        assert!(!arm.eligible());
        if let Some(samples) = &mut arm.slot_feedback_samples {
            samples.record(true, false);
        }
        assert!(!arm.eligible());
        if let Some(samples) = &mut arm.slot_feedback_samples {
            samples.record(true, true);
        }
        assert!(arm.eligible());
    }

    #[test]
    fn adaptive_slot_hysteresis_and_missing_signal() {
        let mut feedback = SlotFeedback::default();
        for _ in 0..SLOT_CLEAR_SAMPLES - 1 {
            assert!(!feedback.update(Some(0.5), true));
        }
        assert!(feedback.update(Some(1.0), true));
        assert_eq!(feedback.limit, 2);
        assert!(!feedback.update(Some(4.9), true));
        assert!(feedback.update(Some(5.0), true));
        assert_eq!(feedback.limit, 1);
        for _ in 0..SLOT_CLEAR_SAMPLES {
            feedback.update(Some(0.5), true);
        }
        assert!(feedback.update(None, true));
        for _ in 0..SLOT_CLEAR_SAMPLES {
            feedback.update(Some(0.5), true);
        }
        assert!(feedback.update(Some(0.5), false));
    }

    #[test]
    fn stall_pct_uses_actual_elapsed_time_and_rejects_bad_deltas() {
        let start = Instant::now();
        let end = start + Duration::from_millis(250);
        assert_eq!(stall_pct((start, Some(100)), (end, Some(2600))), Some(1.0));
        assert_eq!(stall_pct((start, Some(100)), (end, Some(0))), None);
        assert_eq!(stall_pct((start, Some(100)), (start, Some(200))), None);
        assert_eq!(stall_pct((start, None), (end, Some(2600))), None);
    }

    #[test]
    fn static_slot_orders_balance_positions_and_adjacent_pairs() {
        let mut pairs = BTreeSet::new();
        for order in STATIC_SLOT_ORDERS {
            for pair in order.windows(2) {
                assert!(pairs.insert((pair[0], pair[1])));
            }
        }
        assert_eq!(pairs.len(), 12);
        for position in 0..4 {
            let arms: BTreeSet<_> = STATIC_SLOT_ORDERS
                .iter()
                .map(|order| order[position])
                .collect();
            assert_eq!(arms.len(), 4);
        }
        assert!(Arm::StaticJ2OneSlot.static_workers());
        assert!(Arm::StaticJ2OneSlot.static_workers());
    }

    #[test]
    fn report_requires_forty_successful_probe_ticks_on_every_arm() {
        let args = CompareArgs {
            case: PathBuf::new(),
            out: PathBuf::new(),
            repeat: None,
            with_static_slot: false,
            adaptive_slots: false,
            adaptive_slots_smoke: false,
            first_round: 1.try_into().expect("nonzero first round"),
            probe_interval_ms: 500.try_into().expect("nonzero interval"),
            settle_secs: 40.try_into().expect("nonzero settle window"),
            timeout_secs: 300.try_into().expect("nonzero timeout"),
        };
        let case = Case {
            label: "fixture".into(),
            cache_state: None,
            jobs: Vec::new(),
        };
        let host = tinycorgi_core::scheduler::HostPressureSample {
            mem_total_mb: 8192,
            mem_available_mb: 8192,
            logical_cores: 4,
            psi_memory_some_avg10: Some(0.0),
            psi_memory_full_avg10: Some(0.0),
            windows_commit_pct: None,
            mac_pressure_level: None,
        };
        let mut records = Vec::new();
        for (round, order) in ORDERS.into_iter().enumerate() {
            for (position, &arm) in order.iter().enumerate() {
                let pressure = PreRunPressure {
                    settled_cleanly: true,
                    ..PreRunPressure::default()
                };
                let mut record = ArmRecord::new(round + 1, position + 1, arm, 2, pressure);
                record.successful_makespan_ms = Some(20_000);
                record.probe_p95_ms = Some(100.0);
                record.probe_samples = Some(40);
                records.push(record);
            }
        }
        records[1].probe_samples = Some(39);
        let incomplete = comparison_report(&args, &case, &host, &records, false);
        assert_eq!(incomplete["min_probe_samples"], 40);
        assert_eq!(
            incomplete["eligible_rounds"],
            serde_json::json!([2, 3, 4, 5, 6])
        );
        assert_eq!(incomplete["all_orders_measured"], false);
        assert_eq!(incomplete["arms"][1]["successful_makespan_ms"], 20_000);

        records[1].probe_samples = Some(40);
        let complete = comparison_report(&args, &case, &host, &records, false);
        assert_eq!(
            complete["eligible_rounds"],
            serde_json::json!([1, 2, 3, 4, 5, 6])
        );
        assert_eq!(complete["all_orders_measured"], true);
    }

    #[test]
    fn case_rejects_missing_command_and_duplicate_labels() {
        let root = tempfile::tempdir().expect("temporary case directory");
        let path = root.path().join("case.json");
        fs::write(&path, r#"{"label":"case","jobs":[{"label":"one","cwd":".","j2":[],"preset":["true"]},{"label":"two","cwd":".","j2":["true"],"preset":["true"]}]}"#).expect("write missing program case");
        assert!(
            Case::load(&path)
                .expect_err("reject missing program")
                .to_string()
                .contains("missing program")
        );
        fs::write(&path, r#"{"label":"case","jobs":[{"label":"one","cwd":".","j2":["true"],"preset":["true"]},{"label":"one","cwd":".","j2":["true"],"preset":["true"]}]}"#).expect("write duplicate label case");
        assert!(
            Case::load(&path)
                .expect_err("reject duplicate labels")
                .to_string()
                .contains("distinct")
        );
    }
}
