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
    HostPreset,
    HostPresetOneSlot,
}

impl Arm {
    const fn description(self) -> &'static str {
        match self {
            Self::StaticJ2 => "fixed j2 worker controls, concurrent commands",
            Self::StaticJ2OneSlot => "fixed j2 worker controls, a shared command slot",
            Self::HostPreset => "preset worker controls, concurrent commands",
            Self::HostPresetOneSlot => "preset worker controls, a shared command slot",
        }
    }
    const fn one_slot(self) -> bool {
        matches!(self, Self::StaticJ2OneSlot | Self::HostPresetOneSlot)
    }

    const fn static_workers(self) -> bool {
        matches!(self, Self::StaticJ2 | Self::StaticJ2OneSlot)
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

impl CompareArgs {
    fn orders(&self) -> &[&[Arm]] {
        if self.with_static_slot {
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
    min_available_mib: Option<u64>,
    peak_psi_memory_full_avg10: Option<f64>,
    pswpin_delta: Option<u64>,
    pswpout_delta: Option<u64>,
    jobs: Vec<JobRecord>,
}

impl ArmRecord {
    fn new(round: usize, position: usize, arm: Arm, jobs: usize, pre_run: PreRunPressure) -> Self {
        Self {
            round,
            position,
            arm,
            arm_description: arm.description(),
            max_concurrent_commands: if arm.one_slot() { 1 } else { jobs },
            pre_run,
            errors: Vec::new(),
            elapsed_ms: None,
            successful_makespan_ms: None,
            probe_samples: None,
            probe_p95_ms: None,
            probe_scheduling_p95_ms: None,
            probe_failed_ticks: None,
            probe_ticks: Vec::new(),
            min_available_mib: None,
            peak_psi_memory_full_avg10: None,
            pswpin_delta: None,
            pswpout_delta: None,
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
            if record.pre_run.settled_cleanly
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
    serde_json::json!({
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
    })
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
    let probe = probe_env.spawn_probe(
        Duration::from_millis(args.probe_interval_ms.get()),
        Arc::clone(&stop),
    );
    let limit = Duration::from_secs(args.timeout_secs.get());
    let start = Instant::now();
    let arm = record.arm;
    let mut active = tokio::task::JoinSet::new();
    for (job, (log, stdout, stderr)) in jobs.iter().cloned().zip(logs) {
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
        let run = execute_job(result, stdout, stderr, limit, cancelled.clone(), start);
        if arm.one_slot() {
            record.jobs.push(run.await);
        } else {
            active.spawn(run);
        }
    }
    while let Some(result) = active.join_next().await {
        match result {
            Ok(result) => record.jobs.push(result),
            Err(error) => record.errors.push(error.to_string()),
        }
    }
    record.elapsed_ms = Some(elapsed_ms(start));
    if record.jobs.len() == jobs.len() && record.jobs.iter().all(|job| job.exit_code == Some(0)) {
        record.successful_makespan_ms = record.jobs.iter().map(|job| job.finished_ms).max();
    }
    stop.store(true, Ordering::Relaxed);
    record.probe_ticks = probe.await?;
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
        assert!(Arm::StaticJ2OneSlot.one_slot());
    }

    #[test]
    fn report_requires_forty_successful_probe_ticks_on_every_arm() {
        let args = CompareArgs {
            case: PathBuf::new(),
            out: PathBuf::new(),
            repeat: None,
            with_static_slot: false,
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
